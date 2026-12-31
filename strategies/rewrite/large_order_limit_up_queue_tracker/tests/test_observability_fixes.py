import datetime
import importlib.util
from pathlib import Path
import unittest
from unittest import mock


SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "QMT_LARGE_ORDER_LIMIT_UP_QUEUE_TRACKER.py"
)
SPEC = importlib.util.spec_from_file_location("qmt_queue_tracker_obs", SCRIPT)
QMT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QMT)
DATETIME = datetime.datetime


def _ts_ms(hour, minute, second, millisecond=0):
    dt = DATETIME(2026, 12, 28, hour, minute, second, millisecond * 1000)
    return int(dt.timestamp() * 1000), dt.timestamp()


class FakeContext:
    def __init__(self):
        self.subscribed = []
        self.unsubscribed = []

    def subscribe_quote(self, code, **kwargs):
        self.subscribed.append((code, kwargs))
        return 2000 + len(self.subscribed)

    def unsubscribe_quote(self, subscription_id):
        self.unsubscribed.append(subscription_id)
        return True


class ObservabilityFixesTests(unittest.TestCase):
    def setUp(self):
        self.context = FakeContext()
        self.logs = []
        self.clock = _ts_ms(9, 33, 20, 800)[1]

        def fake_now():
            return self.clock

        self.patches = [
            mock.patch.object(QMT, "_C", self.context),
            mock.patch.object(QMT, "_log", self.logs.append),
            mock.patch.object(QMT, "ENABLE_LIVE_ORDERS", False),
            mock.patch.object(QMT, "ACCOUNT_ID", "TEST_ACCOUNT"),
            mock.patch.object(QMT, "_SESSION_STRATEGY_STOPPED", False),
            mock.patch.object(QMT, "_L2ORDER_STRATEGY_ENABLED", True),
            mock.patch.object(QMT, "_L2ORDER_FRESHNESS_ENABLED", True),
            mock.patch.object(QMT, "_INSTANCES", {}),
            mock.patch.object(QMT, "_SUBSCRIPTIONS", []),
            mock.patch.object(QMT, "_COUNTERS", {"orders": 0, "deals": 0, "cancels": 0, "l2": 0}),
            mock.patch.object(QMT, "_PERIOD_COUNTS", {}),
            mock.patch.object(QMT, "_CALLBACK_COUNTS", {}),
            mock.patch.object(QMT, "_FIRST_CALLBACKS", {}),
            mock.patch.object(QMT, "_LAST_EVENT_TIMES", {}),
            mock.patch.object(QMT, "_LAST_RECEIVED_AT", {}),
            mock.patch.object(QMT, "_LATENCY_STATS", {}),
            mock.patch.object(QMT, "_LATENCY_LAST_WARN", {}),
            mock.patch.object(QMT, "_GAP_STATS", {}),
            mock.patch.object(QMT, "_FRESHNESS_DROPS", {}),
            mock.patch.object(QMT, "_ENTRY_DROPS", {}),
            mock.patch.object(QMT, "_LATEST_EVENT_EPOCH", {}),
            mock.patch.object(QMT, "_STARTUP_EVENT_WATERMARK", {}),
            mock.patch.object(QMT, "_FRESHNESS_LAST_LOG", {}),
            mock.patch.object(QMT, "_now", side_effect=fake_now),
            mock.patch.object(QMT.time, "time", side_effect=fake_now),
        ]
        for patch in self.patches:
            patch.start()

    def tearDown(self):
        for patch in reversed(self.patches):
            patch.stop()

    def _make_inst(self, code="002645.SZ", name="华宏科技"):
        inst = QMT._new_instance(code, 31000.0)
        inst["name"] = name
        inst["state"] = QMT.STATE_READY
        inst["last_close"] = 13.54
        inst["limit_up"] = 14.89
        QMT._INSTANCES[code] = inst
        return inst

    def test_l2transaction_counts_all_callbacks_and_matched_queue_cancels_without_double_count(self):
        inst = self._make_inst("002645.SZ", "华宏科技")
        inst["state"] = QMT.STATE_DONE
        inst["l2transaction_monitor_active"] = True
        inst["l2transaction_requested_at"] = _ts_ms(9, 33, 20, 670)[1]
        inst["trigger_order_id"] = "TRIG_1"
        inst["queue_tracked_orders"] = {
            "TRIG_1": {
                "index": 1,
                "order_id": "TRIG_1",
                "volume": 500000.0,
                "cancel_volume": 0.0,
                "window_cancel_volume": 0.0,
                "cancel_event_keys": set(),
            },
            "ORD_22": {
                "index": 22,
                "order_id": "ORD_22",
                "volume": 164700.0,
                "cancel_volume": 0.0,
                "window_cancel_volume": 0.0,
                "cancel_event_keys": set(),
            },
        }

        ev_ms, ev_ts = _ts_ms(9, 33, 20, 720)
        self.clock = ev_ts + 0.08

        # 1. Normal trade (tradeFlag="1") increments raw ingress_transaction only
        QMT._handle_l2transaction("002645.SZ", {
            "time": ev_ms,
            "tradeFlag": "1",
            "buyNo": "OTHER",
            "volume": 100,
            "price": 14.89,
        })
        self.assertEqual(QMT._CALLBACK_COUNTS.get("l2transaction"), 1)
        self.assertEqual(QMT._PERIOD_COUNTS.get("l2transaction", 0), 0)

        # 2. Matched non-trigger queue cancel (tradeFlag="3", buyNo="ORD_22")
        QMT._handle_l2transaction("002645.SZ", {
            "time": ev_ms,
            "tradeFlag": "3",
            "buyNo": "ORD_22",
            "volume": 153100,
            "price": 14.89,
        })
        self.assertEqual(QMT._CALLBACK_COUNTS.get("l2transaction"), 2)
        self.assertEqual(QMT._PERIOD_COUNTS.get("l2transaction"), 1)
        self.assertEqual(QMT._LAST_EVENT_TIMES.get("l2transaction"), "093320")
        self.assertIn("l2transaction", QMT._FIRST_CALLBACKS)
        self.assertIsNotNone(inst["l2transaction_first_callback_at"])
        self.assertEqual(inst["queue_tracked_orders"]["ORD_22"]["cancel_volume"], 153100.0)

        # 3. Matched trigger order cancel in STATE_DONE (no double-count in _PERIOD_COUNTS)
        QMT._handle_l2transaction("002645.SZ", {
            "time": ev_ms + 10,
            "tradeFlag": "3",
            "buyNo": "TRIG_1",
            "volume": 100000,
            "price": 14.89,
        })
        self.assertEqual(QMT._CALLBACK_COUNTS.get("l2transaction"), 3)
        self.assertEqual(QMT._PERIOD_COUNTS.get("l2transaction"), 2)

        # Verify summary reflects non-zero l2transaction callbacks and ingress_transaction
        QMT._summary()
        self.assertTrue(any("[汇总][回调]" in line and "l2transaction:2" in line for line in self.logs))
        self.assertTrue(any("[L2ORDER_COVERAGE]" in line and "ingress_transaction=3" in line for line in self.logs))

    def test_2min_cancel_reason_matches_45pct_threshold_and_rearms(self):
        self.assertEqual(QMT.QUEUE_CANCEL_RATIO_2MIN_CANCEL_REASON, "queue_cancel_ratio_2min_45pct")
        inst = self._make_inst("603906.SH", "龙蟠科技")
        inst["state"] = QMT.STATE_WAIT_RESEAL
        inst["submit_token"] = "TOK_603906"
        inst["our_order_id"] = "69339"
        inst["our_order_qty"] = 1000
        inst["our_traded_qty"] = 0

        window = {
            "generation": 1,
            "submit_token": "TOK_603906",
            "trigger_event": "103626.300",
            "boundary_complete": True,
            "main_submit_accepted": True,
            "threshold_triggered": False,
            "orders": [
                {"order_id": "O1", "volume": 1000.0, "window_cancel_volume": 450.0},
            ],
        }
        inst["queue_cancel_window_active"] = window

        requested = []
        with mock.patch.object(QMT, "_request_cancel", side_effect=lambda i, reason, c: requested.append(reason)):
            triggered = QMT._queue_cancel_window_check(inst, window, self.context)
        self.assertTrue(triggered)
        self.assertEqual(requested, ["queue_cancel_ratio_2min_45pct"])

        # Confirm zero-fill cancel with this reason sets rearm_quote_cutoff instead of STATE_DONE
        inst["cancel_due_reason"] = QMT.QUEUE_CANCEL_RATIO_2MIN_CANCEL_REASON
        inst["queue_cancel_window_triggered"] = False
        inst["queue_cancel_ratio_triggered"] = False
        QMT._confirm_cancel(inst, status="54")
        self.assertEqual(inst["state"], QMT.STATE_WAIT_RESEAL)
        self.assertIsNotNone(inst["rearm_quote_cutoff"])

    def test_resubscribe_prunes_old_sub_ids_and_stopped_stock_summary_does_not_tick_waiting(self):
        inst = self._make_inst("002104.SZ", "恒宝股份")
        inst["sub_ids"] = [1540, 1848]
        inst["sub_periods"] = {1540: "l2quote", 1848: "l2order"}
        QMT._SUBSCRIPTIONS.extend([1540, 1848])

        # Resubscribe twice: 1848 -> 2001 -> 2002
        ok1 = QMT._resubscribe_l2order(self.context, inst, self.clock, None, trigger="opening_09:30:20")
        self.assertTrue(ok1)
        self.assertEqual(inst["sub_ids"], [1540, 2001])

        ok2 = QMT._resubscribe_l2order(self.context, inst, self.clock + 10.0, None, trigger="opening_09:30:30")
        self.assertTrue(ok2)
        self.assertEqual(inst["sub_ids"], [1540, 2002])

        # Negative return exit must only unsubscribe active [1540, 2002], never old [1848, 2001]
        self.context.unsubscribed.clear()
        self.logs.clear()
        inst["last_close"] = 13.43
        skipped = QMT._skip_negative_latest(inst, 13.00, "l2quote")
        self.assertTrue(skipped)
        self.assertEqual(self.context.unsubscribed, [1540, 2002])
        self.assertFalse(any("period=unknown" in line for line in self.logs))
        self.assertIsNone(inst["l2order_drain_until"])

        # Stopped stock with fresh_first_at=None must show fresh_first=stopped, drain_until=none
        exited = self._make_inst("002702.SZ", "海欣食品")
        exited["state"] = QMT.STATE_SKIPPED
        exited["subscriptions_stopped"] = True
        exited["l2order_subscription_generation"] = 1
        exited["l2order_drain_until"] = self.clock + 5.0
        exited["l2order_subscription_metrics"] = {
            1: {
                "requested_at": _ts_ms(9, 29, 51, 0)[1],
                "sub_id": 1866,
                "resubscribe_attempt": 0,
                "raw_first_at": _ts_ms(9, 30, 0, 134)[1],
                "fresh_first_at": None,
                "stale_count": 0,
                "stale_logged_count": 0,
                "stale_since_last_log": 0,
                "drain_last_log_at": None,
                "drain_log_count": 0,
            }
        }

        # Active stock still waiting for fresh_first keeps waiting:...
        active = self._make_inst("002235.SZ", "安妮股份")
        active["sub_ids"] = [2083]
        active["sub_periods"] = {2083: "l2order"}
        active["l2order_subscription_generation"] = 1
        active["l2order_drain_until"] = self.clock + 5.0
        active["l2order_subscription_metrics"] = {
            1: {
                "requested_at": self.clock - 3.0,
                "sub_id": 2083,
                "resubscribe_attempt": 0,
                "raw_first_at": self.clock - 2.0,
                "fresh_first_at": None,
                "stale_count": 0,
                "stale_logged_count": 0,
                "stale_since_last_log": 0,
                "drain_last_log_at": None,
                "drain_log_count": 0,
            }
        }

        self.logs.clear()
        QMT._summary()
        exited_lines = [l for l in self.logs if "[L2ORDER_STOCK]" in l and "002702.SZ" in l]
        active_lines = [l for l in self.logs if "[L2ORDER_STOCK]" in l and "002235.SZ" in l]
        self.assertEqual(len(exited_lines), 1)
        self.assertIn("fresh_first=stopped", exited_lines[0])
        self.assertIn("drain_until=none", exited_lines[0])
        self.assertNotIn("waiting:", exited_lines[0])
        self.assertEqual(len(active_lines), 1)
        self.assertIn("fresh_first=waiting:", active_lines[0])

    def test_cancel_ratio_reason_matches_threshold_and_pre_subscribed_flag(self):
        self.assertEqual(
            QMT.QUEUE_CANCEL_RATIO_CANCEL_REASON,
            "queue_cancel_ratio_exceeded_%dpct"
            % int(round(QMT.QUEUE_CANCEL_RATIO_THRESHOLD * 100.0)),
        )
        source_text = SCRIPT.read_text(encoding="gbk")
        self.assertNotIn("queue_cancel_ratio_exceeded_50pct", source_text)

        def _fake_passorder(*_args, **_kwargs):
            return 0

        dummy_order = {
            "order_id": "15524018",
            "price": 20.82,
            "volume": 409000,
            "amount": 8_515_380.0,
            "direction": "B",
            "event_raw": _ts_ms(10, 50, 35, 670)[0],
        }
        with mock.patch.object(QMT, "ACCOUNT_ID", "TEST_ACC"), \
             mock.patch.object(QMT, "ENABLE_LIVE_ORDERS", True), \
             mock.patch.object(QMT, "_C", self.context), \
             mock.patch.object(QMT, "passorder", _fake_passorder, create=True), \
             mock.patch.object(QMT, "_queue_capture_start", return_value=False), \
             mock.patch.object(QMT, "_request_cancel", return_value=None), \
             mock.patch.object(QMT, "_schedule_order_lookup", return_value=None):
            # Case 1: SZ stock without pre-subscribed l2transaction -> pre_subscribed=false
            post_inst = self._make_inst("001257.SZ", "盛龙股份")
            post_inst["state"] = QMT.STATE_READY
            post_inst["limit_up"] = 20.82
            post_inst["plan_amount"] = 20_000.0
            self.logs.clear()
            QMT._submit(
                post_inst, "首封大单",
                trigger_order_key="k1", trigger_order=dummy_order,
            )
            armed_post = [l for l in self.logs if "[L2TRANSACTION_MONITOR_ARMED]" in l]
            self.assertEqual(len(armed_post), 1)
            self.assertIn("pre_subscribed=false", armed_post[0])

            # Case 2: SZ stock already pre-subscribed -> pre_subscribed=true
            pre_inst = self._make_inst("002116.SZ", "中国海诚")
            pre_inst["state"] = QMT.STATE_READY
            pre_inst["limit_up"] = 7.35
            pre_inst["plan_amount"] = 20_000.0
            pre_inst["sub_ids"] = [2381]
            pre_inst["sub_periods"] = {2381: "l2transaction"}
            pre_inst["l2transaction_subscribed_at"] = self.clock - 10.0
            self.logs.clear()
            QMT._submit(
                pre_inst, "首封大单",
                trigger_order_key="k2",
                trigger_order=dict(dummy_order, order_id="4093786", price=7.35),
            )
            armed_pre = [l for l in self.logs if "[L2TRANSACTION_MONITOR_ARMED]" in l]
            self.assertEqual(len(armed_pre), 1)
            self.assertIn("pre_subscribed=true", armed_pre[0])


if __name__ == "__main__":
    unittest.main()
