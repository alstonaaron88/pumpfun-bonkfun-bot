"""Offline checks for the momentum position's trailing-stop behaviour."""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from solders.pubkey import Pubkey  # noqa: E402
from trading.position import ExitReason, Position  # noqa: E402


def main() -> int:
    position = Position.create_from_buy_result(
        mint=Pubkey.default(),
        symbol="TEST",
        entry_price=1.0,
        quantity=100.0,
        take_profit_percentage=0.20,
        stop_loss_percentage=0.12,
        trailing_stop_percentage=0.10,
    )

    # The activation threshold is not a fixed take-profit sell.
    assert position.should_exit(1.19) == (False, None)
    assert position.take_profit_price is None

    # At +20%, trailing protection arms and records the high-water mark.
    assert position.should_exit(1.20) == (False, None)
    assert position.peak_price == 1.20

    # New highs raise the trail; a 10% retracement from the peak exits.
    assert position.should_exit(1.40) == (False, None)
    assert position.peak_price == 1.40
    assert position.should_exit(1.25) == (True, ExitReason.TRAILING_STOP)

    hard_stop = Position.create_from_buy_result(
        mint=Pubkey.default(),
        symbol="TEST",
        entry_price=1.0,
        quantity=100.0,
        take_profit_percentage=0.20,
        stop_loss_percentage=0.12,
        trailing_stop_percentage=0.10,
    )
    assert hard_stop.should_exit(0.87) == (True, ExitReason.STOP_LOSS)
    print("PASS: trailing activation, peak tracking, retracement, and hard stop")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
