import datetime
import importlib.util
from pathlib import Path
import unittest
from unittest import mock


SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "QMT_LARGE_ORDER_LIMIT_UP_QUEUE_TRACKER.py"
)
SPEC = importlib.util.spec_from_file_location("qmt_queue_tracker_drain", SCRIPT)
QMT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QMT)
DATETIME = datetime.datetime


class FakeContext:
    def __init__(self):
        self.subscribed = []
        self.unsubscribed = []

    def subscribe_quote(self, code, **kwargs):
        self.subscribed.append((code, kwargs))
        return 1000 + len(self.subscribed)

    def unsubscribe_quote(self, subscription_id):
        self.unsubscribed.append(subscription_id)
        return True


class L2OrderDrainAndResubscribeTests(unittest.TestCase):
    def setUp(self):
        self.context = FakeContext()
        self.logs = []
        self.patches = [
            mock.patch.object(QMT, "_C", self.context),
            mock.patch.object(QMT, "_log", self.logs.append),
            mock.patch.object(QMT, "ENABLE_LIVE_ORDERS", False),
            mock.patch.object(QMT, "ACCOUNT_ID", "TEST_ACCOUNT"),
            mock.patch.object(QMT, "_submit"),
        ]
        for patch in self.patches:
            patch.start()
        self.addCleanup(self.cleanup)
        QMT._INSTANCES.clear()
        QMT._SUBSCRIPTIONS[:] = []
        QMT._SUB_SUCCESS = QMT._SUB_FAILED = 0
        QMT._SESSION_STRATEGY_STOPPED = False
        QMT._L2ORDER_STRATEGY_ENABLED = True
        QMT._L2ORDER_FRESHNESS_ENABLED = False
        QMT._LATEST_EVENT_EPOCH.clear()
        QMT._STARTUP_EVENT_WATERMARK.clear()
        QMT._FRESHNESS_DROPS.clear()
        QMT._FRESHNESS_LAST_LOG.clear()
        QMT._ENTRY_DROPS.clear()
        QMT._CALLBACK_COUNTS.clear()
        self.inst = self.make_instance("002364.SZ", "中恒电气")

    def cleanup(self):
        QMT._INSTANCES.clear()
        QMT._SUBSCRIPTIONS[:] = []
        for patch in reversed(self.patches):
            patch.stop()

    def make_instance(self, code="002364.SZ", name="中恒电气"):
        inst = QMT._new_instance(code, 31000.0)
        inst.update({
            "name": name,
            "state": QMT.STATE_READY,
            "limit_up": 26.0,
            "last_close": 23.64,
            "open_price": 24.0,
            "day_low": 23.5,
            "l2order_sub_attempts": 1,
            "l2order_subscription_generation": 1,
            "sub_ids": [6527],
            "sub_periods": {6527: "l2order"},
            "l2order_subscription_metrics": {
                1: {
                    "requested_at": self.epoch(10, 24, 33),
                    "sub_id": 6527,
                    "resubscribe_attempt": 0,
                    "raw_first_at": self.epoch(10, 24, 34),
                    "fresh_first_at": self.epoch(10, 24, 34),
                    "stale_count": 0,
                    "stale_logged_count": 0,
                    "stale_since_last_log": 0,
                    "drain_last_log_at": None,
                    "drain_log_count": 0,
                }
            },
        })
        QMT._INSTANCES[code] = inst
        QMT._SUBSCRIPTIONS.append(6527)
        QMT._STARTUP_EVENT_WATERMARK[("l2order", code)] = self.epoch(10, 24, 33)
        return inst

    def epoch(self, hour, minute, second, millisecond=0):
        return DATETIME(2026, 12, 15, hour, minute, second,
                        millisecond * 1000).timestamp()

    def send_l2order(self, code, received_at, event_at, generation=None):
        payload = {
            "time": str(int(round(event_at * 1000))),
            "stime": DATETIME.fromtimestamp(event_at).strftime(
                "%Y%m%d%H%M%S.%f")[:-3],
            "price": 25.0,
            "volume": 100,
            "entrustDirection": 1,
            "entrustNo": int(round(event_at * 1000)),
        }
        with mock.patch.object(QMT.time, "time", return_value=received_at):
            QMT._handle_l2order(code, payload, subscription_generation=generation)

    def test_steady_state_stale_recovers_and_later_afternoon_stale_never_resubscribes(self):
        self.inst["l2order_stream_ready"] = True
        self.inst["l2order_drain_until"] = None

        # 11:08:35 transient stale burst (1800ms delay)
        t_morning_stale = self.epoch(11, 8, 35, 800)
        self.send_l2order("002364.SZ", t_morning_stale, t_morning_stale - 1.8, generation=1)
        self.assertEqual(self.inst["l2order_stale_since"], t_morning_stale)
        self.assertIsNone(self.inst["l2order_drain_until"])
        self.assertEqual(self.context.unsubscribed, [])
        self.assertEqual(self.context.subscribed, [])
        self.assertTrue(any("mode=drain_only" in line and "retry_until=none" in line
                            for line in self.logs))

        # 11:08:36 fresh event clears stale tracking and logs recovery
        t_morning_fresh = self.epoch(11, 8, 36, 500)
        self.send_l2order("002364.SZ", t_morning_fresh, t_morning_fresh - 0.2, generation=1)
        self.assertIsNone(self.inst["l2order_stale_since"])
        self.assertIsNone(self.inst["l2order_stale_first_delay_ms"])
        self.assertIsNone(self.inst["l2order_drain_until"])
        self.assertTrue(any("[L2ORDER_DRAIN_RECOVERED]" in line for line in self.logs))

        # 13:00:01..13:00:10 sustained afternoon congestion does not resubscribe
        for sec in range(1, 10):
            t_pm = self.epoch(13, 0, sec, 500)
            self.send_l2order("002364.SZ", t_pm, t_pm - 2.0, generation=1)
        self.assertEqual(self.inst["l2order_stale_since"], self.epoch(13, 0, 1, 500))
        self.assertIsNone(self.inst["l2order_drain_until"])
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 0)
        self.assertEqual(self.context.unsubscribed, [])
        self.assertEqual(self.context.subscribed, [])

        # Recovery at 13:00:10 clears stale state cleanly
        t_pm_fresh = self.epoch(13, 0, 10, 200)
        self.send_l2order("002364.SZ", t_pm_fresh, t_pm_fresh - 0.5, generation=1)
        self.assertIsNone(self.inst["l2order_stale_since"])
        self.assertIsNone(self.inst["l2order_drain_until"])

    def test_initial_unready_stream_keeps_fixed_deadline_and_resubscribes_after_window(self):
        self.inst["l2order_stream_ready"] = False
        self.inst["l2order_subscription_metrics"][1]["fresh_first_at"] = None
        t0 = self.epoch(10, 24, 34, 0)
        self.inst["l2order_drain_until"] = t0 + QMT.L2ORDER_DRAIN_WINDOW_SECONDS

        # Continuous stale callbacks within 5s must NOT push drain_until forward
        for offset in (1.0, 2.0, 3.0, 4.0):
            t = t0 + offset
            self.send_l2order("002364.SZ", t, t - 2.5, generation=1)
            self.assertEqual(
                self.inst["l2order_drain_until"],
                t0 + QMT.L2ORDER_DRAIN_WINDOW_SECONDS,
            )
            self.assertEqual(self.inst["l2order_resubscribe_attempts"], 0)

        # At t0 + 5.1s, fixed deadline is reached -> resubscribe attempt 1/2
        t_retry1 = t0 + 5.1
        self.send_l2order("002364.SZ", t_retry1, t_retry1 - 2.5, generation=1)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 1)
        self.assertEqual(self.inst["l2order_subscription_generation"], 2)
        self.assertEqual(self.context.unsubscribed, [6527])
        self.assertEqual(len(self.context.subscribed), 1)
        self.assertEqual(
            self.inst["l2order_drain_until"],
            t_retry1 + QMT.L2ORDER_DRAIN_WINDOW_SECONDS,
        )

        # Exhaust second attempt and verify further stale events clear drain_until
        t_retry2 = t_retry1 + 5.1
        self.send_l2order("002364.SZ", t_retry2, t_retry2 - 2.5, generation=2)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 2)
        self.assertEqual(self.inst["l2order_subscription_generation"], 3)

        t_exhausted = t_retry2 + 5.1
        self.send_l2order("002364.SZ", t_exhausted, t_exhausted - 2.5, generation=3)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 2)
        self.assertIsNone(self.inst["l2order_drain_until"])

        t_after_exhausted = t_exhausted + 0.5
        self.send_l2order("002364.SZ", t_after_exhausted, t_after_exhausted - 2.5, generation=3)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 2)
        self.assertIsNone(self.inst["l2order_drain_until"])

    def test_old_generation_stale_callback_cannot_trigger_resubscribe_on_new_generation(self):
        self.inst["l2order_stream_ready"] = False
        self.inst["l2order_subscription_generation"] = 2
        self.inst["l2order_drain_until"] = self.epoch(10, 24, 35)

        t_late = self.epoch(10, 24, 45)
        self.send_l2order("002364.SZ", t_late, t_late - 3.0, generation=1)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 0)
        self.assertIsNone(self.inst["l2order_stale_since"])
        self.assertEqual(self.inst["l2order_drain_until"], self.epoch(10, 24, 35))

    def test_done_and_queue_capture_active_never_resubscribe(self):
        t0 = self.epoch(11, 10, 0)
        self.inst["l2order_stream_ready"] = False
        self.inst["l2order_drain_until"] = t0 - 1.0

        self.inst["state"] = QMT.STATE_DONE
        self.send_l2order("002364.SZ", t0, t0 - 3.0, generation=1)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 0)
        self.assertFalse(QMT._resubscribe_l2order(self.context, self.inst, t0, None))

        self.inst["state"] = QMT.STATE_READY
        self.inst["queue_capture_active"] = True
        self.send_l2order("002364.SZ", t0 + 1.0, t0 - 2.0, generation=1)
        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 0)
        self.assertFalse(QMT._resubscribe_l2order(self.context, self.inst, t0 + 1.0, None))

    def test_preopen_freshness_stage_still_skips_fresh_and_resubscribes_unready(self):
        QMT._L2ORDER_STRATEGY_ENABLED = False
        QMT._L2ORDER_FRESHNESS_ENABLED = True
        self.inst["l2order_stream_ready"] = False
        self.inst["l2order_drain_until"] = self.epoch(9, 30, 18)
        self.inst["l2order_stale_since"] = self.epoch(9, 30, 15)
        QMT._STARTUP_EVENT_WATERMARK[("l2order", "002364.SZ")] = self.epoch(9, 29, 50)

        t_fresh = self.epoch(9, 30, 17)
        self.send_l2order("002364.SZ", t_fresh, t_fresh - 0.3, generation=1)
        self.assertTrue(self.inst["l2order_stream_ready"])
        self.assertEqual(self.inst["l2order_recovery_fresh_generation"], 1)
        self.assertIsNone(self.inst["l2order_drain_until"])
        self.assertIsNone(self.inst["l2order_stale_since"])

        unready = self.make_instance("001212.SZ", "中旗新材")
        unready["l2order_stream_ready"] = False
        unready["l2order_recovery_fresh_generation"] = None

        with mock.patch.object(QMT.time, "time", return_value=self.epoch(9, 30, 20)):
            QMT._run_l2order_resubscribe_stage(
                self.context, QMT.L2ORDER_FIRST_RESUBSCRIBE_SECONDS
            )

        self.assertEqual(self.inst["l2order_resubscribe_attempts"], 0)
        self.assertEqual(unready["l2order_resubscribe_attempts"], 1)


if __name__ == "__main__":
    unittest.main()
