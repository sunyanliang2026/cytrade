import datetime
import importlib.util
from pathlib import Path
import unittest
from unittest import mock


SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "QMT_LARGE_ORDER_LIMIT_UP_QUEUE_TRACKER.py"
)
SPEC = importlib.util.spec_from_file_location("qmt_queue_tracker_sm", SCRIPT)
QMT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QMT)
DATETIME = datetime.datetime


def _ts_ms(hour, minute, second, millisecond=0):
    dt = DATETIME(2026, 12, 18, hour, minute, second, millisecond * 1000)
    return int(dt.timestamp() * 1000), dt.timestamp()


class FakeContext:
    def __init__(self):
        self.subscribed = []
        self.unsubscribed = []
        self.full_tick_map = {}

    def subscribe_quote(self, code, **kwargs):
        self.subscribed.append((code, kwargs))
        return 1000 + len(self.subscribed)

    def unsubscribe_quote(self, subscription_id):
        self.unsubscribed.append(subscription_id)
        return True

    def get_full_tick(self, codes):
        return {c: self.full_tick_map[c] for c in codes if c in self.full_tick_map}


class FirstSealAndResealStateMachineTests(unittest.TestCase):
    def setUp(self):
        self.context = FakeContext()
        self.logs = []
        self.submitted = []
        self.clock = _ts_ms(9, 30, 0)[1]

        def fake_now():
            return self.clock

        def fake_submit(inst, reason, event_key, order_info):
            self.submitted.append((inst["code"], reason, order_info.get("order_id"), order_info.get("event_raw")))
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
            mock.patch.object(QMT, "_L2ORDER_FRESHNESS_ENABLED", True),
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
                   open_price=3.80, day_low=3.74, limit_up=3.84, last_close=3.49):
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

    def _send_quote(self, code, hour, minute, second, bid, bid_vol, last=None, low=None,
                    open_price=3.80, limit_up=3.84, last_close=3.49):
        event_ms, now_ts = _ts_ms(hour, minute, second, 0)
        self.clock = now_ts + 0.2
        payload = {
            "time": event_ms,
            "upLimit": limit_up,
            "downLimit": 3.14,
            "lastClose": last_close,
            "open": open_price,
            "low": low if low is not None else min(open_price, bid),
            "lastPrice": last if last is not None else bid,
            "bidPrice": [bid],
            "bidVol": [bid_vol],
            "askPrice": [limit_up if bid < limit_up else 0.0],
        }
        QMT._handle_quote(code, "l2quote", payload)

    def _send_order(self, code, hour, minute, second, ms=100, price=3.84, volume=1000000,
                    order_id="10001"):
        event_ms, now_ts = _ts_ms(hour, minute, second, ms)
        self.clock = now_ts + 0.05
        payload = {
            "time": event_ms,
            "price": price,
            "volume": volume,
            "entrustDirection": "B",
            "entrustNo": order_id,
        }
        QMT._handle_l2order(code, payload)

    def _send_confirmed_trigger(self, code, hour, minute, second, ms=100, price=3.84,
                                volume=1000000, order_id="10001"):
        self._send_order(code, hour, minute, second, ms=ms, price=price,
                         volume=volume, order_id=order_id + "_LEAD")
        confirm_vol = int((1600000.0 / price) // 100 + 1) * 100
        total_ms = ms + 200
        c_sec = second + total_ms // 1000
        c_ms = total_ms % 1000
        c_min = minute + c_sec // 60
        c_sec = c_sec % 60
        self._send_order(code, hour, c_min, c_sec, ms=c_ms, price=price,
                         volume=confirm_vol, order_id=order_id)

    def test_state_wait_reopen_removed(self):
        self.assertFalse(hasattr(QMT, "STATE_WAIT_REOPEN"))

    def test_unqualified_seals_reset_to_ready_and_later_seal_triggers_first_seal(self):
        inst = self._make_inst()
        # 09:30:08 first seal (weak peak ~7.75M < 100M)
        self._send_quote("600376.SH", 9, 30, 8, bid=3.84, bid_vol=20180)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertIsNotNone(inst["first_seal_window_start_seconds"])

        # 09:30:14 window passed -> stays READY, locked until open
        self._send_quote("600376.SH", 9, 30, 14, bid=3.84, bid_vol=30000)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertTrue(inst["first_seal_window_passed"])

        # Large order while locked must NOT trigger
        self._send_confirmed_trigger("600376.SH", 9, 30, 20, order_id="LOCKED_1")
        self.assertEqual(self.submitted, [])

        # 09:30:29 opens (duration 21s > 10s, but peak ~11.5M < 100M -> unqualified)
        self._send_quote("600376.SH", 9, 30, 29, bid=3.80, bid_vol=4478)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertFalse(inst["first_seal_window_passed"])
        self.assertIsNone(inst["first_seal_window_start_seconds"])
        self.assertEqual(inst["first_seal_reset_event"], 9 * 3600 + 30 * 60 + 29)

        # 09:30:47 second weak seal -> 09:30:56 opens after 9s (< 10s)
        self._send_quote("600376.SH", 9, 30, 47, bid=3.84, bid_vol=8697)
        self._send_quote("600376.SH", 9, 30, 56, bid=3.80, bid_vol=1144, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertFalse(inst["first_seal_window_passed"])

        # 09:35:02 third seal -> should trigger first-seal buy!
        self._send_quote("600376.SH", 9, 35, 2, bid=3.84, bid_vol=214007, low=3.74)
        self._send_confirmed_trigger("600376.SH", 9, 35, 3, ms=200, order_id="REAL_FIRST_SEAL")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "首封大单")
        self.assertEqual(self.submitted[0][2], "REAL_FIRST_SEAL")

    def test_stale_order_at_or_before_open_reset_timestamp_is_blocked(self):
        inst = self._make_inst()
        self._send_quote("600376.SH", 9, 30, 8, bid=3.84, bid_vol=20000)
        self._send_quote("600376.SH", 9, 30, 14, bid=3.84, bid_vol=25000)
        # Opens at 09:30:29.000
        self._send_quote("600376.SH", 9, 30, 29, bid=3.80, bid_vol=1000, low=3.74)

        # Order timestamp <= 09:30:29.000 must be blocked even via first_seal_before_quote
        self._send_order("600376.SH", 9, 30, 28, ms=900, order_id="OLD_1")
        self._send_order("600376.SH", 9, 30, 29, ms=0, order_id="OLD_2")
        self.assertEqual(self.submitted, [])

        # Order strictly after 09:30:29.000 is allowed
        self._send_confirmed_trigger("600376.SH", 9, 30, 29, ms=200, order_id="NEW_1")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "首封大单")
        self.assertEqual(self.submitted[0][2], "NEW_1")

    def test_qualified_seal_open_promotes_to_wait_reseal(self):
        # Set day_low = open_price so opening low filter would fail for first-seal,
        # proving reseal path does not require opening low filter.
        inst = self._make_inst(open_price=3.80, day_low=3.80)
        # 09:35:00 seals with 300,000 lots * 100 * 3.84 = 115.2M >= 100M
        self._send_quote("600376.SH", 9, 35, 0, bid=3.84, bid_vol=300000, low=3.80)
        # 09:35:15 opens (duration 15s > 10s, peak 115.2M >= 100M) -> WAIT_RESEAL
        self._send_quote("600376.SH", 9, 35, 15, bid=3.82, bid_vol=500, low=3.80)
        self.assertEqual(inst["state"], QMT.STATE_WAIT_RESEAL)
        self.assertTrue(inst["reseal_ready"])

        # After 3s break, reseal triggers "回封大单"
        self._send_quote("600376.SH", 9, 35, 19, bid=3.84, bid_vol=50000, low=3.80)
        self._send_confirmed_trigger("600376.SH", 9, 35, 20, ms=100, order_id="RESEAL_1")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")

    def test_ready_zero_fill_cancel_unqualified_stays_ready_and_retries_first_seal(self):
        inst = self._make_inst()
        self._send_quote("600376.SH", 9, 35, 0, bid=3.84, bid_vol=50000, low=3.74)
        self._send_confirmed_trigger("600376.SH", 9, 35, 1, ms=100, order_id="FS_1")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "首封大单")

        # Simulate main zero-fill cancel confirmed at 09:35:02
        inst["cancel_confirmed"] = True
        inst["rearm_quote_cutoff"] = 9 * 3600 + 35 * 60 + 2

        # Next quote at 09:35:04 is still sealed -> rearm keeps READY & locks this seal
        self._send_quote("600376.SH", 9, 35, 4, bid=3.84, bid_vol=60000, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertTrue(inst["first_seal_window_passed"])
        self.assertTrue(inst["first_seal_window_triggered"])
        self.assertIsNotNone(inst["seal_started"])

        # Large order on the same seal must NOT retrigger
        self._send_confirmed_trigger("600376.SH", 9, 35, 5, ms=100, order_id="SAME_SEAL_DUP")
        self.assertEqual(len(self.submitted), 1)

        # Opens at 09:35:08 (duration 8s < 10s, unqualified) -> stays READY, unlocks
        self._send_quote("600376.SH", 9, 35, 8, bid=3.81, bid_vol=1000, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertFalse(inst["first_seal_window_passed"])
        self.assertFalse(inst["first_seal_window_triggered"])

        # Next seal at 09:36:00 triggers "首封大单" again
        self._send_quote("600376.SH", 9, 36, 0, bid=3.84, bid_vol=80000, low=3.74)
        self._send_confirmed_trigger("600376.SH", 9, 36, 1, ms=100, order_id="FS_2")
        self.assertEqual(len(self.submitted), 2)
        self.assertEqual(self.submitted[1][1], "首封大单")

    def test_ready_zero_fill_cancel_qualified_seal_promotes_to_wait_reseal_on_open(self):
        inst = self._make_inst()
        # 09:35:00 sealed with >= 100M
        self._send_quote("600376.SH", 9, 35, 0, bid=3.84, bid_vol=300000, low=3.74)
        self._send_confirmed_trigger("600376.SH", 9, 35, 1, ms=100, order_id="FS_Q1")
        self.assertEqual(len(self.submitted), 1)

        # Cancel confirmed at 09:35:02, rearmed at 09:35:04 while still sealed
        inst["cancel_confirmed"] = True
        inst["rearm_quote_cutoff"] = 9 * 3600 + 35 * 60 + 2
        self._send_quote("600376.SH", 9, 35, 4, bid=3.84, bid_vol=310000, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_READY)
        self.assertIsNotNone(inst["seal_started"])
        self.assertGreaterEqual(inst["seal_peak"], QMT.RESEAL_MIN_PEAK_AMOUNT)

        # Opens at 09:35:15 (duration 15s > 10s, peak >= 100M) -> promotes to WAIT_RESEAL!
        self._send_quote("600376.SH", 9, 35, 15, bid=3.82, bid_vol=2000, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_WAIT_RESEAL)
        self.assertTrue(inst["reseal_ready"])

    def test_auction_and_intraday_start_limit_up_go_directly_to_wait_reseal_and_unlock_on_open(self):
        # Case A: Auction already limit-up
        inst_a = self._make_inst(code="002583.SZ", name="海能达", state=QMT.STATE_WAIT_INITIAL,
                                 open_price=None, day_low=None, limit_up=10.0, last_close=9.09)
        auc_ms, auc_ts = _ts_ms(9, 25, 2, 0)
        self.clock = auc_ts + 0.2
        self.context.full_tick_map["002583.SZ"] = {
            "time": auc_ms,
            "stime": "092502",
            "upLimit": 10.0,
            "lastClose": 9.09,
            "bidPrice": [10.0],
            "bidVol": [50000],
            "lastPrice": 10.0,
        }
        QMT._initial_quote(self.context, inst_a)
        self.assertEqual(inst_a["state"], QMT.STATE_WAIT_RESEAL)
        self.assertFalse(inst_a["reseal_ready"])

        # While still limit-up, orders must NOT trigger
        self._send_quote("002583.SZ", 9, 30, 5, bid=10.0, bid_vol=50000, open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002583.SZ", 9, 30, 6, price=10.0, volume=1000000, order_id="AUC_LOCKED")
        self.assertEqual(self.submitted, [])

        # Opens after only 5s (< 10s, peak < 100M) -> directly unlocks reseal_ready=True with >20s first-reseal guard
        self._send_quote("002583.SZ", 9, 30, 10, bid=9.95, bid_vol=500, open_price=10.0, limit_up=10.0, last_close=9.09)
        self.assertEqual(inst_a["state"], QMT.STATE_WAIT_RESEAL)
        self.assertTrue(inst_a["reseal_ready"])
        self.assertTrue(inst_a["limit_up_open_first_reseal_pending"])

        # Reseals after >20s open (09:30:31 - 09:30:10 = 21s > 20s) -> triggers "回封大单"
        self._send_quote("002583.SZ", 9, 30, 31, bid=10.0, bid_vol=20000, open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002583.SZ", 9, 30, 32, price=10.0, volume=1000000, order_id="AUC_RESEAL")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")

        # Case B: Intraday start already at limit-up (with open_price == limit_up)
        inst_b = self._make_inst(code="002617.SZ", name="露笑科技", state=QMT.STATE_WAIT_INITIAL,
                                 open_price=5.70, day_low=5.70, limit_up=5.70, last_close=5.18)
        self._send_quote("002617.SZ", 9, 51, 9, bid=5.70, bid_vol=10000, open_price=5.70, limit_up=5.70, last_close=5.18)
        self.assertEqual(inst_b["state"], QMT.STATE_WAIT_RESEAL)
        self.assertFalse(inst_b["reseal_ready"])
        self.assertTrue(inst_b["limit_up_open_first_reseal_pending"])

        # Opens 4s later -> directly unlocks reseal_ready=True
        self._send_quote("002617.SZ", 9, 51, 13, bid=5.68, bid_vol=500, open_price=5.70, limit_up=5.70, last_close=5.18)
        self.assertEqual(inst_b["state"], QMT.STATE_WAIT_RESEAL)
        self.assertTrue(inst_b["reseal_ready"])

    def test_wait_reseal_zero_fill_cancel_stays_wait_reseal_and_unlocks_on_open(self):
        inst = self._make_inst(state=QMT.STATE_WAIT_RESEAL)
        inst["reseal_ready"] = True
        inst["break_started"] = _ts_ms(9, 56, 53)[1]
        inst["reseal_break_event"] = 9 * 3600 + 56 * 60 + 53

        # Reseal trigger at 09:57:12
        self._send_quote("600376.SH", 9, 57, 11, bid=3.84, bid_vol=30000, low=3.74)
        self._send_confirmed_trigger("600376.SH", 9, 57, 12, ms=100, order_id="RS_1")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")

        # Cancel confirmed at 09:57:12.5 -> rearm at 09:57:14 while still sealed
        inst["cancel_confirmed"] = True
        inst["rearm_quote_cutoff"] = 9 * 3600 + 57 * 60 + 12.5
        self._send_quote("600376.SH", 9, 57, 14, bid=3.84, bid_vol=100000, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_WAIT_RESEAL)
        self.assertFalse(inst["reseal_ready"])

        # Still sealed -> cannot retrigger
        self._send_confirmed_trigger("600376.SH", 9, 57, 15, ms=100, order_id="RS_BLOCKED")
        self.assertEqual(len(self.submitted), 1)

        # Opens at 09:58:02 -> re-activates reseal_ready=True
        self._send_quote("600376.SH", 9, 58, 2, bid=3.82, bid_vol=1946, low=3.74)
        self.assertEqual(inst["state"], QMT.STATE_WAIT_RESEAL)
        self.assertTrue(inst["reseal_ready"])

        # Reseals after 3s at 09:58:14 -> triggers second "回封大单"
        self._send_quote("600376.SH", 9, 58, 14, bid=3.84, bid_vol=12108, low=3.74)
        self._send_confirmed_trigger("600376.SH", 9, 58, 15, ms=100, order_id="RS_2")
        self.assertEqual(len(self.submitted), 2)
        self.assertEqual(self.submitted[1][1], "回封大单")

    def test_opening_low_filter_bypassed_when_open_gain_below_4pct(self):
        # Open gain +3.90% (< 4%) without pullback -> passes
        inst_low_open = self._make_inst(
            code="600100.SH", open_price=10.39, day_low=10.39, limit_up=11.00, last_close=10.00)
        self.assertTrue(QMT._opening_low_filter_met(inst_low_open))

        # End-to-end first-seal triggers immediately even when day_low == open_price
        self._send_quote("600100.SH", 9, 35, 0, bid=11.00, bid_vol=50000,
                         open_price=10.39, low=10.39, limit_up=11.00, last_close=10.00)
        self._send_confirmed_trigger("600100.SH", 9, 35, 1, ms=100, price=11.00, volume=1000000, order_id="LOW_OPEN_FS")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "首封大单")

        # Exactly +4.00% (including binary float edge 2.50 * 1.04 = 2.6000000000000001) still requires pullback
        inst_exact_4_a = self._make_inst(
            code="600101.SH", open_price=10.40, day_low=10.40, limit_up=11.00, last_close=10.00)
        self.assertFalse(QMT._opening_low_filter_met(inst_exact_4_a))
        inst_exact_4_b = self._make_inst(
            code="600102.SH", open_price=2.60, day_low=2.60, limit_up=2.75, last_close=2.50)
        self.assertFalse(QMT._opening_low_filter_met(inst_exact_4_b))

        # >= +4.00% with day_low < open * 0.985 passes
        inst_exact_4_pullback = self._make_inst(
            code="600103.SH", open_price=10.40, day_low=10.20, limit_up=11.00, last_close=10.00)
        self.assertTrue(QMT._opening_low_filter_met(inst_exact_4_pullback))

        # Missing last_close falls back conservatively to day_low < open * 0.985
        inst_no_close = self._make_inst(
            code="600104.SH", open_price=10.10, day_low=10.10, limit_up=11.00, last_close=None)
        self.assertFalse(QMT._opening_low_filter_met(inst_no_close))

    def test_limit_up_open_first_reseal_blocks_18s_seal_sneak_and_restores_3s_on_second_open(self):
        inst = self._make_inst(code="002583.SZ", name="海能达", state=QMT.STATE_WAIT_INITIAL,
                               open_price=10.0, day_low=10.0, limit_up=10.0, last_close=9.09)
        # Starts sealed at limit-up with open_price == limit_up -> 20s first-reseal guard armed
        self._send_quote("002583.SZ", 9, 30, 5, bid=10.0, bid_vol=50000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self.assertEqual(inst["state"], QMT.STATE_WAIT_RESEAL)
        self.assertTrue(inst["limit_up_open_first_reseal_pending"])

        # First open at 09:31:00
        self._send_quote("002583.SZ", 9, 31, 0, bid=9.95, bid_vol=500,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self.assertTrue(inst["reseal_ready"])

        # Reseals at 09:31:18 (18s <= 20s); order at 09:31:21 (within 4s window, 21s after open)
        # MUST be blocked because seal_start - break_event = 18s <= 20s!
        self._send_quote("002583.SZ", 9, 31, 18, bid=10.0, bid_vol=20000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002583.SZ", 9, 31, 21, ms=100, price=10.0, volume=1000000, order_id="SNEAK_21S")
        self.assertEqual(self.submitted, [])

        # Second open at 09:31:25 -> clears 20s guard and restores default 3s
        self._send_quote("002583.SZ", 9, 31, 25, bid=9.96, bid_vol=800,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self.assertFalse(inst["limit_up_open_first_reseal_pending"])

        # Reseals after only 4s (>= 3s) at 09:31:29 -> triggers "回封大单"
        self._send_quote("002583.SZ", 9, 31, 29, bid=10.0, bid_vol=25000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002583.SZ", 9, 31, 30, ms=100, price=10.0, volume=1000000, order_id="SECOND_OPEN_3S")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")
        self.assertEqual(self.submitted[0][2], "SECOND_OPEN_3S")

    def test_limit_up_open_first_reseal_pre_quote_order_requires_strictly_over_20s(self):
        inst = self._make_inst(code="002584.SZ", name="测试一字", state=QMT.STATE_WAIT_INITIAL,
                               open_price=10.0, day_low=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002584.SZ", 9, 30, 5, bid=10.0, bid_vol=50000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        # First open at 09:31:00.000
        self._send_quote("002584.SZ", 9, 31, 0, bid=9.95, bid_vol=500,
                         open_price=10.0, limit_up=10.0, last_close=9.09)

        # Pre-quote order at 19.9s -> blocked
        self._send_order("002584.SZ", 9, 31, 19, ms=900, price=10.0, volume=1000000, order_id="PRE_19_9")
        # Pre-quote order at exactly 20.000s -> blocked (strictly > 20s)
        self._send_order("002584.SZ", 9, 31, 20, ms=0, price=10.0, volume=1000000, order_id="PRE_20_0")
        self.assertEqual(self.submitted, [])

        # Pre-quote order at 20.100s (> 20s) -> triggers "回封大单"
        self._send_confirmed_trigger("002584.SZ", 9, 31, 20, ms=100, price=10.0, volume=1000000, order_id="PRE_20_1")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")
        self.assertEqual(self.submitted[0][2], "PRE_20_1")

    def test_limit_up_open_first_reseal_exact_20s_seal_blocked_and_cancel_restores_3s(self):
        # Exact 20.0s seal blocked
        inst_a = self._make_inst(code="002585.SZ", name="测试精确20", state=QMT.STATE_WAIT_INITIAL,
                                 open_price=10.0, day_low=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002585.SZ", 9, 30, 5, bid=10.0, bid_vol=50000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002585.SZ", 9, 31, 0, bid=9.95, bid_vol=500,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002585.SZ", 9, 31, 20, bid=10.0, bid_vol=20000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002585.SZ", 9, 31, 21, ms=100, price=10.0, volume=1000000, order_id="EXACT_20_SEAL")
        self.assertEqual(self.submitted, [])

        # 21s seal triggers; zero-fill cancel clears 20s guard so next open uses 3s
        inst_b = self._make_inst(code="002586.SZ", name="测试撤单恢复3s", state=QMT.STATE_WAIT_INITIAL,
                                 open_price=10.0, day_low=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002586.SZ", 9, 30, 5, bid=10.0, bid_vol=50000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002586.SZ", 9, 31, 0, bid=9.95, bid_vol=500,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002586.SZ", 9, 31, 21, bid=10.0, bid_vol=20000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002586.SZ", 9, 31, 22, ms=100, price=10.0, volume=1000000, order_id="SEAL_21S")
        self.assertEqual(len(self.submitted), 1)

        inst_b["cancel_confirmed"] = True
        inst_b["rearm_quote_cutoff"] = 9 * 3600 + 31 * 60 + 23
        self._send_quote("002586.SZ", 9, 31, 25, bid=10.0, bid_vol=30000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self.assertFalse(inst_b["limit_up_open_first_reseal_pending"])
        self._send_quote("002586.SZ", 9, 31, 30, bid=9.95, bid_vol=500,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_quote("002586.SZ", 9, 31, 34, bid=10.0, bid_vol=30000,
                         open_price=10.0, limit_up=10.0, last_close=9.09)
        self._send_confirmed_trigger("002586.SZ", 9, 31, 35, ms=100, price=10.0, volume=1000000, order_id="RETRY_4S")
        self.assertEqual(len(self.submitted), 2)
        self.assertEqual(self.submitted[1][2], "RETRY_4S")

    def test_non_limit_up_open_intraday_start_uses_3s_and_unsealed_limit_up_open_stays_ready(self):
        # Non-limit-up open (5.40 < 5.70) starting intraday at limit-up -> default 3s
        inst_a = self._make_inst(code="002618.SZ", name="平开涨停启动", state=QMT.STATE_WAIT_INITIAL,
                                 open_price=5.40, day_low=5.40, limit_up=5.70, last_close=5.18)
        self._send_quote("002618.SZ", 9, 51, 9, bid=5.70, bid_vol=10000,
                         open_price=5.40, limit_up=5.70, last_close=5.18)
        self.assertEqual(inst_a["state"], QMT.STATE_WAIT_RESEAL)
        self.assertFalse(inst_a["limit_up_open_first_reseal_pending"])
        self._send_quote("002618.SZ", 9, 51, 13, bid=5.68, bid_vol=500,
                         open_price=5.40, limit_up=5.70, last_close=5.18)
        self._send_quote("002618.SZ", 9, 51, 17, bid=5.70, bid_vol=20000,
                         open_price=5.40, limit_up=5.70, last_close=5.18)
        self._send_confirmed_trigger("002618.SZ", 9, 51, 18, ms=100, price=5.70, volume=1000000, order_id="NON_LU_OPEN_4S")
        self.assertEqual(len(self.submitted), 1)
        self.assertEqual(self.submitted[0][1], "回封大单")

        # Limit-up open (open == limit_up) but unsealed at 09:25 -> stays READY (first-seal path)
        inst_b = self._make_inst(code="002619.SZ", name="涨停开未封", state=QMT.STATE_WAIT_INITIAL,
                                 open_price=None, day_low=None, limit_up=10.0, last_close=9.09)
        auc_ms, auc_ts = _ts_ms(9, 25, 2, 0)
        self.clock = auc_ts + 0.2
        self.context.full_tick_map["002619.SZ"] = {
            "time": auc_ms,
            "stime": "092502",
            "upLimit": 10.0,
            "lastClose": 9.09,
            "open": 10.0,
            "bidPrice": [9.98],
            "bidVol": [500],
            "lastPrice": 10.0,
        }
        QMT._initial_quote(self.context, inst_b)
        self.assertEqual(inst_b["state"], QMT.STATE_READY)
        self.assertFalse(inst_b["limit_up_open_first_reseal_pending"])


if __name__ == "__main__":
    unittest.main()
