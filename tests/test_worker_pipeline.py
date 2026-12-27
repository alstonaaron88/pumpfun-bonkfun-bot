import unittest

from trading.checks import CheckContext, CheckPipeline, ConfiguredCheck
from trading.checks.pumpportal_momentum import PumpPortalMomentumCheck


class WorkerPipelineTests(unittest.TestCase):
    def test_fork_gives_each_worker_an_independent_momentum_check(self) -> None:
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

        self.assertIsNot(first.checks[0].check, second.checks[0].check)
        self.assertIsNot(first.checks[0].check, check)
        self.assertIs(first.ctx, context)
        self.assertEqual(first.checks[0].budget, 3.0)
        self.assertEqual(second.checks[0].check.observation_seconds, 1.0)


if __name__ == "__main__":
    unittest.main()
