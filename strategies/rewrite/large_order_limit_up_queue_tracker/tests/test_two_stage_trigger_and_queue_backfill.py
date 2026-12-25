import datetime
import importlib.util
from pathlib import Path
import unittest
from unittest import mock


SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "QMT_LARGE_ORDER_LIMIT_UP_QUEUE_TRACKER.py"
)
SPEC = importlib.util.spec_from_file_location("qmt_queue_tracker_two_stage", SCRIPT)
QMT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QMT)
DATETIME = datetime.datetime


def _ts_ms(hour, minute, second, millisecond=0):
    dt = DATETIME(2026, 12, 25, hour, minute, second, millisecond * 1000)
    return int(dt.timestamp() * 1000), dt.timestamp()


class FakeContext:
    def __init__(self):
        self.scheduled = []

    def schedule_run(self, func, *args, **kwargs):
        key = "TIMER_%d" % (len(self.scheduled) + 1)
        self.scheduled.append((key, func, args, kwargs))
        return key

    def cancel_schedule_run(self, key):
        return True


class TwoStageTriggerAndQueueBackfillTests(unittest.TestCase):
    def setUp(self):
        self.context = FakeContext()
        self.logs = []
        self.submitted = []
        self.clock = _ts_ms(9, 30, 0)[1]

        def fake_now():
            return self.clock

        def fake_submit(inst, reason, event_key, order_info):
            self.submitted.append((inst["code"], reason, event_key, dict(order_info)))
            inst["submit_reason"] = reason
            inst["our_order_id"] = "ORD_%d" % len(self.submitted)
            inst["our_order_qty"] = 1000
            inst["our_traded_qty"] = 0
            inst["submission_pending"] = True
            return True

        self.patches = [
            mock.patch.object(QMT, "_C", self.context),
            mock.patch.object(QMT, "_log", self.logs.append),
            mock.patch.object(QMT, "ENABLE_LIVE_ORDERS", False),
            mock.patch.object(QMT, "ACCOUNT_ID", "TEST_ACCOUNT"),
            mock.patch.object(QMT, "_SESSION_STRATEGY_STOPPED", False),
            mock.patch.object(QMT, "_L2ORDER_STRATEGY_ENABLED", True),
            mock.patch.object(QMT, "_L2ORDER_FRESHNESS_ENABLED", True),
            mock.patch.object(QMT, "_INSTANCES", {}),
            mock.patch.object(QMT, "_CALLBACK_COUNTS", {}),
            mock.patch.object(QMT, "_PERIOD_COUNTS", {}),
            mock.patch.object(QMT, "_FRESHNESS_DROPS", {}),
            mock.patch.object(QMT, "_ENTRY_DROPS", {}),
            mock.patch.object(QMT, "_FIRST_CALLBACKS", {}),
            mock.patch.object(QMT, "_LAST_EVENT_TIMES", {}),
            mock.patch.object(QMT, "_LAST_RECEIVED_AT", {}),
            mock.patch.object(QMT, "_LATENCY_STATS", {}),
            mock.patch.object(QMT, "_LATENCY_LAST_WARN", {}),
            mock.patch.object(QMT, "_GAP_STATS", {}),
            mock.patch.object(QMT, "_LATEST_EVENT_EPOCH", {}),
            mock.patch.object(QMT, "_STARTUP_EVENT_WATERMARK", {}),
            mock.patch.object(QMT, "_FRESHNESS_LAST_LOG", {}),
            mock.patch.object(QMT, "_now", side_effect=fake_now),
            mock.patch.object(QMT.time, "time", side_effect=fake_now),
            mock.patch.object(QMT, "_submit", side_effect=fake_submit),
            mock.patch.object(QMT, "_try_subscribe_l2order", return_value=False),
            mock.patch.object(QMT, "_try_subscribe_l2transaction_pretrigger", return_value=False),
        ]
        for patch in self.patches:
            patch.start()

    def tearDown(self):
        for patch in reversed(self.patches):
            patch.stop()

    def _make_inst(self, code="600376.SH", name="首开股份", state=QMT.STATE_READY,
                   open_price=10.00, day_low=9.80, limit_up=10.00, last_close=9.09):
        inst = QMT._new_instance(code, 31000.0)
        inst["name"] = name
        inst["state"] = state
        inst["open_price"] = open_price
        inst["day_low"] = day_low
        inst["limit_up"] = limit_up
        inst["last_close"] = last_close
        inst["l2order_stream_ready"] = True
        QMT._INSTANCES[code] = inst
        return inst

    def _send_quote(self, code, hour, minute, second, bid, bid_vol, open_price=10.00,
                    low=9.80, limit_up=10.00, last_close=9.09):
        event_ms, now_ts = _ts_ms(hour, minute, second, 0)
        self.clock = now_ts + 0.2
        payload = {
            "time": event_ms,
            "upLimit": limit_up,
            "downLimit": round(last_close * 0.9, 2),
            "lastClose": last_close,
            "open": open_price,
            "low": low,
            "lastPrice": bid,
            "bidPrice": [bid],
            "bidVol": [bid_vol],
            "askPrice": [limit_up if bid < limit_up else 0.0],
        }
        QMT._handle_quote(code, "l2quote", payload)

    def _send_order(self, code, hour, minute, second, ms=0, price=10.00, volume=600000,
                    order_id="O1", direction="B"):
        event_ms, now_ts = _ts_ms(hour, minute, second, ms)
        self.clock = now_ts + 0.05
        payload = {
            "time": event_ms,
            "price": price,
            "volume": volume,
            "entrustDirection": direction,
            "entrustNo": order_id,
        }
        QMT._handle_l2order(code, payload)

    def _send_sz_tx_cancel(self, code, hour, minute, second, ms=0, buy_no="O1", volume=600000):
        event_ms, now_ts = _ts_ms(hour, minute, second, ms)
        self.clock = now_ts + 0.05
        payload = {
            "time": event_ms,
            "tradeFlag": "3",
            "buyNo": buy_no,
            "volume": volume,
            "price": 10.00,
        }
        QMT._handle_l2transaction(code, payload)

    def test_lone_large_order_does_not_submit_and_exact_150w_does_not_confirm(self):
        inst = self._make_inst()
        self._send_quote("600376.SH", 9, 35, 0, bid=10.00, bid_vol=50000)

        # First >5M order (6M) starts pending_trigger without submitting
        self._send_order("600376.SH", 9, 35, 1, ms=0, price=10.00, volume=600000, order_id="LEAD_6M")
        self.assertEqual(self.submitted, [])
        self.assertIsNotNone(inst["pending_trigger"])
        self.assertFalse(inst["first_seal_window_triggered"])

        # Follow order of exactly 1.5M (150,000 * 10 = 1,500,000) must NOT confirm (strictly > 1.5M)
        self._send_order("600376.SH", 9, 35, 1, ms=300, price=10.00, volume=150000, order_id="EXACT_150W")
        self.assertEqual(self.submitted, [])
        self.assertIsNotNone(inst["pending_trigger"])

        # Follow order of 1.51M within 1s (at +600ms) confirms and submits
        self._send_order("600376.SH", 9, 35, 1, ms=600, price=10.00, volume=151000, order_id="CONFIRM_151W")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "首封大单")
        self.assertEqual(self.submitted[0][2], "CONFIRM_151W")
        self.assertIsNone(inst["pending_trigger"])
        self.assertTrue(inst["first_seal_window_triggered"])
        pre_ids = [o["order_id"] for o in self.submitted[0][3]["pre_captured_orders"]]
        self.assertEqual(pre_ids, ["LEAD_6M", "EXACT_150W", "CONFIRM_151W"])

    def test_confirm_after_1s_expires_and_new_lead_rearms_within_4s_window(self):
        inst = self._make_inst()
        self._send_quote("600376.SH", 9, 35, 0, bid=10.00, bid_vol=50000)

        # Lead at 09:35:00.500 (expires at 09:35:01.500)
        self._send_order("600376.SH", 9, 35, 0, ms=500, price=10.00, volume=600000, order_id="LEAD_1")
        self.assertEqual(self.submitted, [])

        # Confirm order at 09:35:01.600 (+1.1s > 1.0s) -> expires pending, does NOT submit
        self._send_order("600376.SH", 9, 35, 1, ms=600, price=10.00, volume=200000, order_id="LATE_2M")
        self.assertEqual(self.submitted, [])
        self.assertIsNone(inst["pending_trigger"])

        # New lead at 09:35:02.000 (still inside 4s seal window ending 09:35:04.000) + confirm at +0.5s -> submits!
        self._send_order("600376.SH", 9, 35, 2, ms=0, price=10.00, volume=550000, order_id="LEAD_2")
        self.assertEqual(self.submitted, [])
        self._send_order("600376.SH", 9, 35, 2, ms=500, price=10.00, volume=160000, order_id="CONFIRM_2")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][2], "CONFIRM_2")

    def test_confirm_outside_4s_seal_window_is_blocked(self):
        inst = self._make_inst()
        # 4s window: 09:35:00.000 ~ 09:35:04.000
        self._send_quote("600376.SH", 9, 35, 0, bid=10.00, bid_vol=50000)

        # Lead at 09:35:03.600 (inside 4s window)
        self._send_order("600376.SH", 9, 35, 3, ms=600, price=10.00, volume=600000, order_id="LEAD_LATE")
        self.assertIsNotNone(inst["pending_trigger"])

        # Confirm at 09:35:04.200 (only +0.6s after lead, but OUTSIDE 4s seal window) -> blocked!
        self._send_order("600376.SH", 9, 35, 4, ms=200, price=10.00, volume=200000, order_id="OUT_OF_4S")
        self.assertEqual(self.submitted, [])
        self.assertIsNone(inst["pending_trigger"])
        self.assertTrue(inst["first_seal_window_passed"])

    def test_first_order_self_cancel_aborts_pending_for_sh_and_sz(self):
        # Case A: SH l2order cancel aborts pending
        inst_sh = self._make_inst(code="600376.SH", name="首开股份")
        self._send_quote("600376.SH", 9, 35, 0, bid=10.00, bid_vol=50000)
        self._send_order("600376.SH", 9, 35, 1, ms=0, price=10.00, volume=600000, order_id="SH_LEAD")
        self.assertIsNotNone(inst_sh["pending_trigger"])
        # Lead cancels itself at +200ms
        self._send_order("600376.SH", 9, 35, 1, ms=200, price=10.00, volume=600000,
                         order_id="SH_LEAD", direction="CANCEL")
        self.assertIsNone(inst_sh["pending_trigger"])
        # Subsequent 2M order at +400ms must NOT trigger
        self._send_order("600376.SH", 9, 35, 1, ms=400, price=10.00, volume=200000, order_id="SH_FOLLOW")
        self.assertEqual(self.submitted, [])

        # Case B: SZ l2transaction tradeFlag=3 cancel aborts pending
        inst_sz = self._make_inst(code="000586.SZ", name="汇源通信")
        self._send_quote("000586.SZ", 9, 35, 0, bid=10.00, bid_vol=50000)
        self._send_order("000586.SZ", 9, 35, 1, ms=0, price=10.00, volume=600000, order_id="SZ_LEAD")
        self.assertIsNotNone(inst_sz["pending_trigger"])
        self._send_sz_tx_cancel("000586.SZ", 9, 35, 1, ms=200, buy_no="SZ_LEAD", volume=600000)
        self.assertIsNone(inst_sz["pending_trigger"])
        self._send_order("000586.SZ", 9, 35, 1, ms=400, price=10.00, volume=200000, order_id="SZ_FOLLOW")
        self.assertEqual(self.submitted, [])

    def test_board_open_clears_pending_trigger(self):
        inst = self._make_inst()
        self._send_quote("600376.SH", 9, 35, 0, bid=10.00, bid_vol=50000)
        self._send_order("600376.SH", 9, 35, 1, ms=0, price=10.00, volume=600000, order_id="LEAD_OPEN")
        self.assertIsNotNone(inst["pending_trigger"])

        # Board opens at 09:35:01 (wait: next second 09:35:02) -> clears pending
        self._send_quote("600376.SH", 9, 35, 2, bid=9.95, bid_vol=1000)
        self.assertIsNone(inst["pending_trigger"])

    def test_low_price_stock_volume_lead_with_150w_confirm_and_reseal_two_stage(self):
        # Low-price stock (limit_up=3.84): 1,000,000 shares = 3.84M (<5M, qualifies by >900,000 shares)
        # Confirm order: 400,000 shares * 3.84 = 1.536M (>1.5M)
        inst = self._make_inst(code="600376.SH", name="首开股份", state=QMT.STATE_WAIT_RESEAL,
                               open_price=3.80, day_low=3.74, limit_up=3.84, last_close=3.49)
        inst["reseal_ready"] = True
        inst["break_started"] = _ts_ms(9, 56, 53)[1]
        inst["reseal_break_event"] = 9 * 3600 + 56 * 60 + 53

        self._send_quote("600376.SH", 9, 57, 11, bid=3.84, bid_vol=30000,
                         open_price=3.80, low=3.74, limit_up=3.84, last_close=3.49)
        self._send_order("600376.SH", 9, 57, 12, ms=0, price=3.84, volume=1000000, order_id="LOWP_LEAD")
        self.assertEqual(self.submitted, [])
        self._send_order("600376.SH", 9, 57, 12, ms=400, price=3.84, volume=400000, order_id="LOWP_CONFIRM")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")
        self.assertEqual(self.submitted[0][2], "LOWP_CONFIRM")

    def test_queue_capture_backfills_pre_orders_and_pre_cancels_for_follow_verify_and_cancel_ratios(self):
        inst = self._make_inst(code="600376.SH", name="首开股份")
        self._send_quote("600376.SH", 9, 35, 0, bid=10.00, bid_vol=50000)

        # Lead 6M at 09:35:01.000
        self._send_order("600376.SH", 9, 35, 1, ms=0, price=10.00, volume=600000, order_id="Q_LEAD_6M")
        # Intermediate 3M order (would not confirm if <= 1.5M; use 1.2M * 3 = 3.6M so let's send three 1.2M orders!)
        self._send_order("600376.SH", 9, 35, 1, ms=100, price=10.00, volume=120000, order_id="Q_MID_1")
        self._send_order("600376.SH", 9, 35, 1, ms=150, price=10.00, volume=120000, order_id="Q_MID_2")
        # Intermediate Q_MID_1 cancels during pending window!
        self._send_order("600376.SH", 9, 35, 1, ms=200, price=10.00, volume=120000,
                         order_id="Q_MID_1", direction="CANCEL")
        # Confirm 2M at 09:35:01.300 -> triggers submit!
        self._send_order("600376.SH", 9, 35, 1, ms=300, price=10.00, volume=200000, order_id="Q_CONFIRM_2M")
        self.assertEqual(len(self.submitted), 1)

        # Now feed the captured submit_order_info into real _queue_capture_start to verify backfill end-to-end!
        submit_order_info = self.submitted[0][3]
        inst["submit_token"] = "TOK_TEST"
        started = QMT._queue_capture_start(inst, "Q_CONFIRM_2M", submit_order_info)
        self.assertTrue(started)

        # All 4 orders must be in queue_capture_orders in exact order, starting with lead 6M
        ids = [r["order_id"] for r in inst["queue_capture_orders"]]
        self.assertEqual(ids, ["Q_LEAD_6M", "Q_MID_1", "Q_MID_2", "Q_CONFIRM_2M"])
        # Total qualifying (>1M) amount = 6M + 1.2M + 1.2M + 2M = 10.4M > 10M!
        qual_amount = sum(
            r["amount"] for r in inst["queue_capture_orders"]
            if r["amount"] > QMT.QUEUE_FOLLOW_VERIFY_ORDER_MIN_AMOUNT
        )
        self.assertGreater(qual_amount, QMT.QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT)

        # Pre-cancel of Q_MID_1 must already be replayed into both cumulative and 2-min window tracking!
        mid1 = inst["queue_tracked_orders"]["Q_MID_1"]
        self.assertEqual(mid1["cancel_volume"], 120000.0)
        self.assertEqual(mid1["window_cancel_volume"], 120000.0)
        cancelled_vol, total_vol = QMT._queue_cancel_window_totals(inst["queue_cancel_window_active"])
        self.assertEqual(total_vol, 1040000.0)
        self.assertEqual(cancelled_vol, 120000.0)

        # Lead order is also tracked in queue_tracked_orders, so a later cancel of lead updates ratios
        QMT._queue_track_cancel(inst, "Q_LEAD_6M", 600000.0, "l2order", _ts_ms(9, 35, 5, 0)[0])
        cancelled_vol2, _ = QMT._queue_cancel_window_totals(inst["queue_cancel_window_active"])
        self.assertEqual(cancelled_vol2, 720000.0)


if __name__ == "__main__":
    unittest.main()
