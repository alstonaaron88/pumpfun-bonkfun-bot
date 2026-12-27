"""Multiplexed PumpPortal trade feed shared by all token-screening workers.

One WebSocket connection carries concurrent token subscriptions. A single reader
routes each trade to the observation queue for its mint.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
from collections import deque
from contextlib import suppress
from typing import TYPE_CHECKING, Any

import websockets
from websockets.asyncio.client import ClientConnection

from trading.checks.base import CheckContext, CheckUnavailable, PreBuyCheck
from utils.logger import get_logger

if TYPE_CHECKING:
    from interfaces.core import TokenInfo

logger = get_logger(__name__)
PUMPPORTAL_WS = "wss://pumpportal.fun/api/data"


def _number(value: object) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return 0.0
    return parsed if math.isfinite(parsed) and parsed > 0 else 0.0


class PumpPortalMomentumCheck(PreBuyCheck):
    """Require verified buy pressure, sharing one socket across screening workers."""

    name = "pumpportal_momentum"
    reads_chain = False

    def __init__(
        self,
        observation_seconds: float = 15.0,
        min_unique_buyers: int = 5,
        min_buy_trades: int = 5,
        min_buy_sell_ratio: float = 1.5,
        api_key_env: str = "PUMPPORTAL_API_KEY",
        max_events_per_hour: int = 5000,
    ) -> None:
        if observation_seconds <= 0:
            raise ValueError("observation_seconds must be positive")
        if min_unique_buyers < 1 or min_buy_trades < 1:
            raise ValueError("buyer and trade minimums must be positive")
        if min_buy_sell_ratio <= 0:
            raise ValueError("min_buy_sell_ratio must be positive")
        if max_events_per_hour < 1:
            raise ValueError("max_events_per_hour must be positive")
        self.observation_seconds = float(observation_seconds)
        self.min_unique_buyers = int(min_unique_buyers)
        self.min_buy_trades = int(min_buy_trades)
        self.min_buy_sell_ratio = float(min_buy_sell_ratio)
        self.api_key_env = api_key_env
        self.max_events_per_hour = int(max_events_per_hour)
        self._hourly_events: deque[float] = deque()
        self._socket: ClientConnection | None = None
        self._connect_lock = asyncio.Lock()
        self._send_lock = asyncio.Lock()
        self._pending: dict[str, asyncio.Queue[dict[str, Any] | Exception]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._connect_failures = 0
        self._retry_after = 0.0

    def fork(self) -> PumpPortalMomentumCheck:
        """All screening workers share this one connection and dispatcher."""
        return self

    async def _ensure_reader(self) -> None:
        async with self._connect_lock:
            if (
                self._socket is not None
                and self._socket.close_code is None
                and self._reader_task is not None
                and not self._reader_task.done()
            ):
                return
            # Let a failed reader finish routing its terminal error before a
            # replacement connection can register new token subscriptions.
            if self._reader_task is not None and not self._reader_task.done():
                await self._reader_task
            now = asyncio.get_running_loop().time()
            if now < self._retry_after:
                raise CheckUnavailable(
                    f"PumpPortal reconnect cooling down for "
                    f"{self._retry_after - now:.0f}s"
                )
            api_key = os.getenv(self.api_key_env)
            if not api_key:
                raise CheckUnavailable(
                    f"missing {self.api_key_env}; PumpPortal feed is not configured"
                )
            try:
                self._socket = await websockets.connect(
                    f"{PUMPPORTAL_WS}?api-key={api_key}",
                    open_timeout=8,
                    close_timeout=2,
                    ping_interval=20,
                    ping_timeout=20,
                    max_queue=2048,
                )
            except Exception as exc:
                self._socket = None
                self._connect_failures = min(self._connect_failures + 1, 6)
                cooldown = min(5.0 * (2 ** (self._connect_failures - 1)), 120.0)
                self._retry_after = asyncio.get_running_loop().time() + cooldown
                raise CheckUnavailable(
                    f"PumpPortal websocket connection failed "
                    f"({type(exc).__name__}); retry in {cooldown:.0f}s"
                ) from exc
            self._connect_failures = 0
            self._retry_after = 0.0
            self._reader_task = asyncio.create_task(
                self._read_messages(self._socket), name="pumpportal-shared-reader"
            )
            logger.info("PumpPortal shared trade WebSocket connected")

    async def _read_messages(self, socket: ClientConnection) -> None:
        failure: Exception | None = None
        try:
            async for raw in socket:
                try:
                    event = json.loads(raw)
                except (TypeError, ValueError):
                    logger.warning("PumpPortal sent a non-JSON websocket message")
                    continue
                if not isinstance(event, dict):
                    continue
                mint = event.get("mint")
                if not isinstance(mint, str):
                    if event.get("error"):
                        logger.warning(
                            "PumpPortal control error: %s", str(event["error"])[:160]
                        )
                    elif event.get("message"):
                        logger.debug(
                            "PumpPortal control response: %s",
                            str(event["message"])[:160],
                        )
                    continue
                self._dispatch(event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failure = CheckUnavailable(
                f"PumpPortal shared stream failed ({type(exc).__name__})"
            )
        finally:
            if self._socket is socket:
                self._socket = None
                for queue in tuple(self._pending.values()):
                    queue.put_nowait(
                        failure or CheckUnavailable("PumpPortal websocket closed")
                    )
                with suppress(Exception):
                    await socket.close()

    async def _send(self, payload: dict[str, Any]) -> None:
        async with self._send_lock:
            socket = self._socket
            if socket is None or socket.close_code is not None:
                raise CheckUnavailable("PumpPortal websocket is not connected")
            await socket.send(json.dumps(payload))

    def _dispatch(self, event: dict[str, Any]) -> None:
        """Route one already-decoded message; kept small for deterministic tests."""
        mint = event.get("mint")
        if isinstance(mint, str) and (queue := self._pending.get(mint)) is not None:
            queue.put_nowait(event)

    async def check(self, coin: TokenInfo, _ctx: CheckContext) -> str | None:
        await self._ensure_reader()
        mint = str(coin.mint)
        if mint in self._pending:
            raise CheckUnavailable("duplicate active PumpPortal observation for mint")
        queue: asyncio.Queue[dict[str, Any] | Exception] = asyncio.Queue()
        self._pending[mint] = queue
        buyers: set[str] = set()
        buy_volume = sell_volume = 0.0
        buy_trades = events = 0
        subscribed = False
        try:
            await self._send({"method": "subscribeTokenTrade", "keys": [mint]})
            subscribed = True
            deadline = asyncio.get_running_loop().time() + self.observation_seconds
            while True:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=remaining)
                except TimeoutError:
                    break
                if isinstance(item, Exception):
                    raise CheckUnavailable(str(item)) from item
                now = asyncio.get_running_loop().time()
                while self._hourly_events and now - self._hourly_events[0] >= 3600:
                    self._hourly_events.popleft()
                if len(self._hourly_events) >= self.max_events_per_hour:
                    return f"PumpPortal event budget reached ({self.max_events_per_hour}/hour)"
                self._hourly_events.append(now)
                tx_type = str(item.get("txType", "")).lower()
                sol_amount = _number(item.get("solAmount"))
                if tx_type not in ("buy", "sell") or sol_amount <= 0:
                    continue
                events += 1
                if tx_type == "buy":
                    buy_trades += 1
                    buy_volume += sol_amount
                    trader = item.get("traderPublicKey") or item.get("user")
                    if isinstance(trader, str) and trader:
                        buyers.add(trader)
                else:
                    sell_volume += sol_amount

            ratio = buy_volume / sell_volume if sell_volume > 0 else (
                math.inf if buy_volume > 0 else 0.0
            )
            if events == 0:
                logger.warning(
                    "PumpPortal subscription for %s returned no trade events "
                    "in %.1fs on shared socket",
                    coin.symbol, self.observation_seconds,
                )
            logger.info(
                "PumpPortal momentum %s: %d events, %d buy trades, %d unique "
                "buyers, buy %.4f SOL / sell %.4f SOL (ratio %s)",
                coin.symbol, events, buy_trades, len(buyers), buy_volume, sell_volume,
                "inf" if math.isinf(ratio) else f"{ratio:.2f}",
            )
            if len(buyers) < self.min_unique_buyers:
                return f"only {len(buyers)} unique buyers; need {self.min_unique_buyers}"
            if buy_trades < self.min_buy_trades:
                return f"only {buy_trades} buy trades; need {self.min_buy_trades}"
            if ratio < self.min_buy_sell_ratio:
                return (
                    f"buy/sell volume ratio {ratio:.2f} below "
                    f"{self.min_buy_sell_ratio:.2f}"
                )
            return None
        except asyncio.CancelledError:
            raise
        except CheckUnavailable:
            raise
        except Exception as exc:
            raise CheckUnavailable(
                f"PumpPortal trade stream failed ({type(exc).__name__})"
            ) from exc
        finally:
            self._pending.pop(mint, None)
            if subscribed and self._socket is not None and self._socket.close_code is None:
                with suppress(Exception):
                    await self._send(
                        {"method": "unsubscribeTokenTrade", "keys": [mint]}
                    )
