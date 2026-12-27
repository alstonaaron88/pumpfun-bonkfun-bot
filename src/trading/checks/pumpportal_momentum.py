"""PumpPortal-backed momentum gate for fresh Pump.fun launches.

One websocket is reused for sequential token subscriptions. Missing API credentials,
stream failures, and incomplete observations fail closed: a token is not bought.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
from collections import deque
from contextlib import suppress
from typing import TYPE_CHECKING

import websockets
from websockets.asyncio.client import ClientConnection

from trading.checks.base import CheckContext, CheckUnavailable, PreBuyCheck
from utils.logger import get_logger

if TYPE_CHECKING:
    from interfaces.core import TokenInfo

logger = get_logger(__name__)

PUMPPORTAL_WS = "wss://pumpportal.fun/api/data"


def _number(value: object) -> float:
    """A finite non-negative trade amount, or zero for malformed input."""
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return 0.0
    return parsed if math.isfinite(parsed) and parsed > 0 else 0.0


class PumpPortalMomentumCheck(PreBuyCheck):
    """Require sustained real-time buy pressure before a new-launch entry."""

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
        self._lock = asyncio.Lock()
        self._connect_failures = 0
        self._retry_after = 0.0

    def fork(self) -> PumpPortalMomentumCheck:
        """Give an intake worker its own socket and lock, sharing API budget."""
        worker = type(self)(
            observation_seconds=self.observation_seconds,
            min_unique_buyers=self.min_unique_buyers,
            min_buy_trades=self.min_buy_trades,
            min_buy_sell_ratio=self.min_buy_sell_ratio,
            api_key_env=self.api_key_env,
            max_events_per_hour=self.max_events_per_hour,
        )
        # Keep the configured hourly cap global across all worker sockets.
        worker._hourly_events = self._hourly_events
        return worker

    async def _connection(self) -> ClientConnection:
        """Return the reusable socket, backing off after rejected handshakes."""
        if self._socket is not None and self._socket.close_code is None:
            return self._socket
        now = asyncio.get_running_loop().time()
        if now < self._retry_after:
            remaining = self._retry_after - now
            raise CheckUnavailable(
                f"PumpPortal reconnect cooling down for {remaining:.0f}s "
                "after a failed handshake"
            )
        api_key = os.getenv(self.api_key_env)
        if not api_key:
            raise CheckUnavailable(
                f"missing {self.api_key_env}; PumpPortal momentum feed is not configured"
            )
        try:
            self._socket = await websockets.connect(
                f"{PUMPPORTAL_WS}?api-key={api_key}",
                open_timeout=8,
                close_timeout=2,
                ping_interval=20,
                ping_timeout=20,
                max_queue=512,
            )
        except Exception as exc:
            self._socket = None
            self._connect_failures = min(self._connect_failures + 1, 6)
            cooldown = min(5.0 * (2 ** (self._connect_failures - 1)), 120.0)
            self._retry_after = asyncio.get_running_loop().time() + cooldown
            logger.warning(
                "PumpPortal websocket handshake failed (%s); retry paused for %.0fs",
                type(exc).__name__,
                cooldown,
            )
            raise CheckUnavailable(
                f"PumpPortal websocket connection failed ({type(exc).__name__}); "
                f"retrying after {cooldown:.0f}s cooldown"
            ) from exc
        self._connect_failures = 0
        self._retry_after = 0.0
        return self._socket

    async def _verify_connection(self, socket: ClientConnection) -> None:
        """Confirm the persistent socket is still responsive after a quiet window."""
        if socket.close_code is not None:
            self._socket = None
            raise CheckUnavailable("PumpPortal websocket closed during observation")
        try:
            pong = await socket.ping()
            await asyncio.wait_for(pong, timeout=5.0)
        except Exception as exc:
            self._socket = None
            with suppress(Exception):
                await socket.close()
            raise CheckUnavailable(
                f"PumpPortal websocket heartbeat failed ({type(exc).__name__}); "
                "connection reset for the next token"
            ) from exc

    async def check(self, coin: TokenInfo, _ctx: CheckContext) -> str | None:
        """Observe this mint's trades, then accept only verified buy pressure."""
        async with self._lock:
            socket = await self._connection()
            mint = str(coin.mint)
            buyers: set[str] = set()
            buy_volume = 0.0
            sell_volume = 0.0
            buy_trades = 0
            events = 0

            try:
                await socket.send(
                    json.dumps({"method": "subscribeTokenTrade", "keys": [mint]})
                )
                deadline = asyncio.get_running_loop().time() + self.observation_seconds
                while True:
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        break
                    try:
                        raw = await asyncio.wait_for(socket.recv(), timeout=remaining)
                    except TimeoutError:
                        break
                    now = asyncio.get_running_loop().time()
                    while self._hourly_events and now - self._hourly_events[0] >= 3600:
                        self._hourly_events.popleft()
                    if len(self._hourly_events) >= self.max_events_per_hour:
                        return (
                            f"PumpPortal event budget reached "
                            f"({self.max_events_per_hour} messages/hour)"
                        )
                    self._hourly_events.append(now)
                    try:
                        event = json.loads(raw)
                    except (TypeError, ValueError):
                        logger.warning(
                            "PumpPortal returned a non-JSON message for %s",
                            coin.symbol,
                        )
                        continue

                    if isinstance(event, dict) and event.get("mint") != mint:
                        error = event.get("error")
                        if error:
                            raise CheckUnavailable(
                                "PumpPortal rejected the trade subscription: "
                                f"{str(error)[:160]}"
                            )
                        message = event.get("message")
                        if message:
                            logger.info(
                                "PumpPortal control response for %s: %s",
                                coin.symbol,
                                str(message)[:160],
                            )
                        continue
                    if not isinstance(event, dict):
                        if isinstance(event, str) and "error" in event.lower():
                            raise CheckUnavailable(
                                f"PumpPortal rejected the trade subscription: {event[:160]}"
                            )
                        continue

                    tx_type = str(event.get("txType", "")).lower()
                    sol_amount = _number(event.get("solAmount"))
                    if tx_type not in ("buy", "sell") or sol_amount <= 0:
                        continue
                    events += 1
                    if tx_type == "buy":
                        buy_trades += 1
                        buy_volume += sol_amount
                        trader = event.get("traderPublicKey") or event.get("user")
                        if isinstance(trader, str) and trader:
                            buyers.add(trader)
                    else:
                        sell_volume += sol_amount

                await self._verify_connection(socket)
                if events == 0:
                    logger.warning(
                        "PumpPortal subscription for %s returned no trade events "
                        "in %.1fs; socket heartbeat passed",
                        coin.symbol,
                        self.observation_seconds,
                    )

                ratio = buy_volume / sell_volume if sell_volume > 0 else (
                    math.inf if buy_volume > 0 else 0.0
                )
                logger.info(
                    "PumpPortal momentum %s: %d events, %d buy trades, %d unique "
                    "buyers, buy %.4f SOL / sell %.4f SOL (ratio %s)",
                    coin.symbol,
                    events,
                    buy_trades,
                    len(buyers),
                    buy_volume,
                    sell_volume,
                    "inf" if math.isinf(ratio) else f"{ratio:.2f}",
                )

                if len(buyers) < self.min_unique_buyers:
                    return (
                        f"only {len(buyers)} unique buyers; "
                        f"need {self.min_unique_buyers}"
                    )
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
                self._socket = None
                with suppress(Exception):
                    await socket.close()
                raise
            except Exception as exc:
                self._socket = None
                with suppress(Exception):
                    await socket.close()
                raise CheckUnavailable(
                    f"PumpPortal trade stream failed ({type(exc).__name__})"
                ) from exc
            finally:
                if self._socket is socket and socket.close_code is None:
                    with suppress(Exception):
                        await socket.send(
                            json.dumps(
                                {"method": "unsubscribeTokenTrade", "keys": [mint]}
                            )
                        )
