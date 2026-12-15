import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test")
os.environ.setdefault("TELEGRAM_CHAT_ID", "0")

import reserve_alert  # noqa: E402
import shared_state  # noqa: E402
import dashboard_server  # noqa: E402
import telegram_bot  # noqa: E402
from datetime import datetime  # noqa: E402
from unittest import mock  # noqa: E402

FRESH = {"acked": False, "last_sent": None}


class ReserveAlertStepTests(unittest.TestCase):
    def test_alerts_right_away_in_quiet_hours_when_the_limit_is_zero(self):
        state, send = reserve_alert.step(FRESH, in_quiet=True, limit=0, now=1000.0)
        self.assertTrue(send)
        self.assertEqual(state["last_sent"], 1000.0)

    def test_repeats_every_five_minutes_and_not_before(self):
        state, _ = reserve_alert.step(FRESH, True, 0, 1000.0)
        state, send = reserve_alert.step(state, True, 0, 1000.0 + 299)
        self.assertFalse(send)
        state, send = reserve_alert.step(state, True, 0, 1000.0 + 300)
        self.assertTrue(send)
        self.assertEqual(state["last_sent"], 1300.0)

    def test_no_alert_once_the_user_said_it_is_fine(self):
        state = {"acked": True, "last_sent": None}
        state, send = reserve_alert.step(state, True, 0, 1000.0)
        self.assertFalse(send)
        self.assertTrue(state["acked"])

    def test_no_alert_outside_quiet_hours(self):
        _, send = reserve_alert.step(FRESH, in_quiet=False, limit=0, now=1000.0)
        self.assertFalse(send)

    def test_no_alert_when_the_limit_is_above_zero(self):
        _, send = reserve_alert.step(FRESH, True, 15, 1000.0)
        self.assertFalse(send)

    def test_raising_the_limit_clears_the_ack_and_the_timer(self):
        state = {"acked": True, "last_sent": 900.0}
        state, send = reserve_alert.step(state, True, 15, 1000.0)
        self.assertFalse(send)
        self.assertEqual(state, {"acked": False, "last_sent": None})

    def test_unknown_limit_changes_nothing_and_stays_quiet(self):
        state = {"acked": True, "last_sent": 900.0}
        new_state, send = reserve_alert.step(state, True, None, 1000.0)
        self.assertFalse(send)
        self.assertEqual(new_state, state)

    def test_leaving_quiet_hours_resets_so_the_next_night_asks_again(self):
        state = {"acked": True, "last_sent": 900.0}
        state, send = reserve_alert.step(state, in_quiet=False, limit=0, now=1000.0)
        self.assertFalse(send)
        self.assertEqual(state, {"acked": False, "last_sent": None})

    def test_step_does_not_mutate_its_input(self):
        original = {"acked": False, "last_sent": None}
        reserve_alert.step(original, True, 0, 1000.0)
        self.assertEqual(original, {"acked": False, "last_sent": None})


class ReserveAckTests(unittest.TestCase):
    def test_ack_while_the_alert_is_active_is_accepted(self):
        state, result = reserve_alert.acknowledge(FRESH, in_quiet=True, limit=0)
        self.assertEqual(result, "ok")
        self.assertTrue(state["acked"])

    def test_ack_twice_says_already(self):
        state, _ = reserve_alert.acknowledge(FRESH, True, 0)
        state, result = reserve_alert.acknowledge(state, True, 0)
        self.assertEqual(result, "already")
        self.assertTrue(state["acked"])

    def test_ack_with_nothing_to_confirm_changes_nothing(self):
        for in_quiet, limit in [(False, 0), (True, 15), (True, None)]:
            state, result = reserve_alert.acknowledge(FRESH, in_quiet, limit)
            self.assertEqual(result, "nothing")
            self.assertFalse(state["acked"])

    def test_message_names_the_zero_and_the_command_to_confirm(self):
        text = reserve_alert.alert_text()
        self.assertIn("0 %", text)
        self.assertIn("/reservaok", text)
        self.assertIn("5 min", text)


class QuietHoursTests(unittest.TestCase):
    def _at(self, h, m):
        return datetime(2026, 12, 15, h, m, tzinfo=shared_state.TZ)

    def test_quiet_window_crosses_midnight(self):
        self.assertTrue(shared_state.in_quiet_hours(self._at(23, 30)))
        self.assertTrue(shared_state.in_quiet_hours(self._at(3, 0)))
        self.assertTrue(shared_state.in_quiet_hours(self._at(6, 59)))

    def test_without_arguments_it_uses_the_current_local_time(self):
        self.assertIn(shared_state.in_quiet_hours(), (True, False))
        with mock.patch.object(shared_state, "datetime") as fake:
            fake.now.return_value = self._at(2, 0)
            self.assertTrue(shared_state.in_quiet_hours())
            fake.now.return_value = self._at(12, 0)
            self.assertFalse(shared_state.in_quiet_hours())

    def test_outside_the_quiet_window(self):
        self.assertFalse(shared_state.in_quiet_hours(self._at(23, 29)))
        self.assertFalse(shared_state.in_quiet_hours(self._at(7, 0)))
        self.assertFalse(shared_state.in_quiet_hours(self._at(12, 0)))


class ReserveOkCommandTests(unittest.TestCase):
    def setUp(self):
        self.sent = []
        patches = [
            mock.patch.object(telegram_bot, "send_telegram", lambda text, chat_id=None: self.sent.append(text)),
            mock.patch.object(shared_state, "_save_persisted_state", lambda: None),
            mock.patch.object(shared_state, "RESERVE_ZERO_ACK", False),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def _run(self, in_quiet, limit):
        with mock.patch.object(shared_state, "in_quiet_hours", lambda now=None: in_quiet), mock.patch.object(
            dashboard_server, "current_min_dsg_soc", lambda: limit
        ):
            telegram_bot.handle_command("/reservaok", "0")

    def test_confirms_and_remembers_when_the_alert_is_active(self):
        self._run(True, 0)
        self.assertTrue(shared_state.RESERVE_ZERO_ACK)
        self.assertIn("Anotado", self.sent[-1])

    def test_second_confirmation_says_it_was_already_noted(self):
        self._run(True, 0)
        self._run(True, 0)
        self.assertIn("Ya estaba anotado", self.sent[-1])

    def test_nothing_to_confirm_outside_the_alert(self):
        self._run(False, 0)
        self.assertFalse(shared_state.RESERVE_ZERO_ACK)
        self.assertIn("ningún aviso", self.sent[-1])

    def test_listed_in_the_bot_menu_and_help(self):
        self.assertIn("/reservaok", telegram_bot.HELP_TEXT)


class CurrentLimitTests(unittest.TestCase):
    def _limit(self, metrics, ready=True):
        with mock.patch.object(dashboard_server, "ECOFLOW_READY", ready), mock.patch.object(
            dashboard_server, "_gather_metrics", lambda passive=False: metrics
        ):
            return dashboard_server.current_min_dsg_soc()

    def test_rounds_the_limit_reported_by_the_device(self):
        self.assertEqual(self._limit({"min_dsg_soc": 0.0}), 0)

    def test_unknown_limit_is_none(self):
        self.assertIsNone(self._limit({"min_dsg_soc": None}))

    def test_not_configured_is_none(self):
        self.assertIsNone(self._limit({"min_dsg_soc": 0}, ready=False))


if __name__ == "__main__":
    unittest.main()
