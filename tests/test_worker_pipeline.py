import asyncio
import unittest

from trading.checks import CheckContext, CheckPipeline, ConfiguredCheck
from trading.checks.pumpportal_momentum import PumpPortalMomentumCheck


class WorkerPipelineTests(unittest.TestCase):
    def test_workers_share_one_momentum_check_and_socket_owner(self) -> None:
        check = PumpPortalMomentumCheck(
            observation_seconds=1.0,
            min_unique_buyers=2,
            min_buy_trades=2,
            min_buy_sell_ratio=1.25,
            max_events_per_hour=100,
        )
        context = CheckContext(client=None)
        pipeline = CheckPipeline([ConfiguredCheck(check, budget=3.0)], context)

        first = pipeline.fork()
        second = pipeline.fork()

        self.assertIs(first.checks[0].check, check)
        self.assertIs(second.checks[0].check, check)
        self.assertIs(first.checks[0].check, second.checks[0].check)
        self.assertIs(first.ctx, context)
        self.assertEqual(first.checks[0].budget, 3.0)
        self.assertEqual(second.checks[0].check.observation_seconds, 1.0)

    def test_dispatch_routes_events_only_to_matching_mint(self) -> None:
        check = PumpPortalMomentumCheck(observation_seconds=1.0)
        first = asyncio.Queue()
        second = asyncio.Queue()
        check._pending["mint-one"] = first
        check._pending["mint-two"] = second

        event = {"mint": "mint-two", "txType": "buy", "solAmount": 0.1}
        check._dispatch(event)

        self.assertTrue(first.empty())
        self.assertEqual(second.get_nowait(), event)


if __name__ == "__main__":
    unittest.main()
