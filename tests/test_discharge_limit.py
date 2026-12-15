import os
import sys
import unittest

if sys.version_info < (3, 10):  # dashboard_server usa `dict | None`
    raise unittest.SkipTest("requiere Python 3.10+")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test")
os.environ.setdefault("TELEGRAM_CHAT_ID", "0")

import dashboard_server  # noqa: E402


class DischargeLimitTests(unittest.TestCase):
    def test_reads_the_limit_set_on_the_device(self):
        self.assertEqual(dashboard_server.get_min_discharge_soc({"bms_emsStatus.minDsgSoc": 15}), 15)

    def test_zero_means_limit_removed_and_is_kept(self):
        self.assertEqual(dashboard_server.get_min_discharge_soc({"bms_emsStatus.minDsgSoc": 0}), 0)

    def test_missing_field_is_none(self):
        self.assertIsNone(dashboard_server.get_min_discharge_soc({"bms_bmsStatus.soc": 80}))

    def test_effective_limit_follows_the_device(self):
        self.assertEqual(dashboard_server.effective_discharge_limit({"bms_emsStatus.minDsgSoc": 22.0}), 22)

    def test_effective_limit_keeps_zero(self):
        self.assertEqual(dashboard_server.effective_discharge_limit({"bms_emsStatus.minDsgSoc": 0}), 0)

    def test_effective_limit_falls_back_when_the_device_sends_nothing(self):
        self.assertEqual(dashboard_server.effective_discharge_limit({}), dashboard_server.DEFAULT_DISCHARGE_LIMIT)


class DischargeRateTests(unittest.TestCase):
    def test_rate_is_percent_of_capacity_burned_per_hour(self):
        # 102.4 W sobre una batería de 1024 Wh = 10 % por hora
        self.assertAlmostEqual(dashboard_server._discharge_pct_per_h(-102.4, 1), 10.0)

    def test_two_batteries_burn_half_the_percent(self):
        self.assertAlmostEqual(dashboard_server._discharge_pct_per_h(-102.4, 2), 5.0)

    def test_no_rate_when_charging_idle_or_unknown(self):
        for net_w in (50, 0, None):
            self.assertIsNone(dashboard_server._discharge_pct_per_h(net_w, 1))


if __name__ == "__main__":
    unittest.main()
