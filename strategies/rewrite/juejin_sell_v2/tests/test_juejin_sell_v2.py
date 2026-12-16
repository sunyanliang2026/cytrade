import datetime
import importlib.util
from pathlib import Path
import unittest
from unittest import mock


MODEL_PATH = Path(__file__).resolve().parents[1] / "QMT_JUEJIN_SELL_V2.py"
SPEC = importlib.util.spec_from_file_location("juejin_sell_v2_test", MODEL_PATH)
M = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(M)
DATETIME = datetime.datetime


class FakeContext(object):
    def __init__(self, details=None, ticks=None):
        self.details = details or {}
        self.ticks = ticks or {}
        self.account_calls = []
        self.subscriptions = []
        self.unsubscribed = []
        self.schedules = []
        self.canceled_schedules = []
        self.last_bar = True

    def set_account(self, account_id, account_type):
        self.account_calls.append((account_id, account_type))

    def is_last_bar(self):
        return self.last_bar

    def get_instrument_detail(self, code):
        return self.details.get(code, {})

    def get_full_tick(self, codes):
        return {c: self.ticks.get(c, {}) for c in codes}

    def subscribe_quote(self, code, **kwargs):
        sub_id = 100 + len(self.subscriptions) + 1
        self.subscriptions.append((code, kwargs.get("period"), sub_id, kwargs.get("callback")))
        return sub_id

    def unsubscribe_quote(self, sub_id):
        self.unsubscribed.append(sub_id)
        return True

    def schedule_run(self, callback, time_point, repeat_times, interval, name):
        sid = len(self.schedules) + 1
        self.schedules.append((sid, callback, time_point, repeat_times, interval, name))
        return sid

    def cancel_schedule_run(self, schedule_id):
        self.canceled_schedules.append(schedule_id)


class JuejinSellV2Tests(unittest.TestCase):
    def setUp(self):
        self.runtime = M.JuejinSellRuntime()
        self.logs = []
        self.now_mono = 1000.0
        self.wall_dt = DATETIME(2026, 12, 16, 9, 35, 0)
        self.ctx = FakeContext()
        self.runtime.context = self.ctx

        self.patches = [
            mock.patch.object(M, "_RUNTIME", self.runtime),
            mock.patch.object(M, "ENABLE_LIVE_ORDERS", False),
            mock.patch.object(M, "ACCOUNT_ID", "TEST_ACC"),
            mock.patch.object(M, "POOL_TRADE_DATE", "20261216"),
            mock.patch.object(M, "SELL_POOL", (("000001", 0, 800),)),
            mock.patch.object(M, "_monotonic", side_effect=lambda: self.now_mono),
            mock.patch.object(M, "_wall_now", side_effect=lambda: self.wall_dt),
            mock.patch.object(self.runtime, "log", side_effect=self.logs.append),
        ]
        for p in self.patches:
            p.start()
        self.addCleanup(self.cleanup)

        self.stock = self.add_stock("000001.SZ", "平安银行", exp=0, qty=800)

    def cleanup(self):
        for name in ("get_trade_detail_data", "passorder", "cancel"):
            if hasattr(M, name):
                delattr(M, name)
        for p in reversed(self.patches):
            p.stop()

    def add_stock(self, code="000001.SZ", nick="测试股", exp=0, qty=800,
                  pre_close=10.0, limit_up=11.0, limit_down=9.0, open_price=10.2):
        stock = M.StockContext(code, exp, qty)
        stock.nick = nick
        stock.pre_close = pre_close
        stock.limit_up = limit_up
        stock.limit_down = limit_down
        stock.open_price = open_price
        self.runtime.stocks[code] = stock
        return stock

    def set_time(self, h, m, s, ms=0, mono_step=1.0):
        self.wall_dt = DATETIME(2026, 12, 16, h, m, s, ms * 1000)
        self.now_mono += mono_step
        return int(round(self.wall_dt.timestamp() * 1000.0))

    def send_quote(self, h, m, s, bid, bid_vol=10000, ask=None, ask_vol=1000,
                   high=None, low=None, open_price=None, delay_ms=100,
                   code="000001.SZ", mono_step=1.0, raw_time=None):
        wall_ms = self.set_time(h, m, s, mono_step=mono_step)
        event_ms = wall_ms - delay_ms
        payload = {
            "time": str(event_ms) if raw_time is None else raw_time,
            "preClose": 10.0,
            "open": open_price if open_price is not None else 10.2,
            "bidPrice": [bid],
            "bidVol": [bid_vol],
            "askPrice": [ask if ask is not None else (bid if bid > 0 else 9.0)],
            "askVol": [ask_vol],
            "lastPrice": bid if bid > 0 else (ask if ask is not None else 9.0),
            "high": high if high is not None else (bid if bid > 0 else 10.2),
            "low": low if low is not None else (bid if bid > 0 else 9.0),
        }
        self.runtime.on_l2quote(code, payload)

    # ----------------- 1. 初始化与空池保护 -----------------
    def test_empty_pool_and_date_mismatch_abort_safely(self):
        ctx = FakeContext()
        with mock.patch.object(M, "POOL_TRADE_DATE", ""), mock.patch.object(M, "SELL_POOL", ()):
            self.runtime.on_init(ctx)
        self.assertEqual(ctx.account_calls, [])
        self.assertEqual(ctx.subscriptions, [])

        with mock.patch.object(M, "POOL_TRADE_DATE", "20261215"):
            self.runtime.on_init(ctx)
        self.assertEqual(ctx.account_calls, [])
        self.assertEqual(ctx.subscriptions, [])

    def test_init_subscribes_only_l2quote_and_skips_zero_position(self):
        ctx = FakeContext(
            details={
                "000001.SZ": {"InstrumentName": "平安银行", "PreClose": 10.0, "UpStopPrice": 11.0, "DownStopPrice": 9.0},
                "600000.SH": {"InstrumentName": "浦发银行", "PreClose": 10.0, "UpStopPrice": 11.0, "DownStopPrice": 9.0},
            }
        )
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True), mock.patch.object(
            M, "SELL_POOL", (("000001", 0, 800), ("600000", 0, 500))
        ):
            M.get_trade_detail_data = lambda *args: [
                {"stock_code": "000001.SZ", "can_use_volume": 800},
                {"stock_code": "600000.SH", "can_use_volume": 0},
            ]
            self.runtime.on_init(ctx)

        self.assertEqual([(c, p) for c, p, _, _ in ctx.subscriptions], [("000001.SZ", "l2quote")])
        self.assertEqual(len(ctx.schedules), 1)
        self.assertEqual(self.runtime.stocks["000001.SZ"].nick, "平安银行")

    # ----------------- 2. 跌停清仓（bid==0 全仓卖出） -----------------
    def test_limit_down_clear_triggers_with_zero_bid_and_sells_all_available(self):
        calls = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [
                {"stock_code": "000001.SZ", "can_use_volume": 1500}
            ]
            M.passorder = lambda *args: calls.append(args) or "LD-1"
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))

            # 封死跌停：bid=0.0, ask=9.0, ask_vol=60000手 => 5400万元 > 5000万元
            self.send_quote(10, 15, 0, bid=0.0, bid_vol=0, ask=9.0, ask_vol=60000, low=9.0)

        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][5], 9.0)    # 跌停价
        self.assertEqual(calls[0][6], 1500)   # 账户全部可卖 1500 股（不截断为目标 800）
        self.assertEqual(self.stock.flag, M.FLAG_LIMIT_DOWN_CLEAR)
        self.assertEqual(self.stock.orders[0].action, "limit_down_clear")

    # ----------------- 3. 新鲜度与乱序闸门 -----------------
    def test_freshness_gate_drops_stale_future_low_precision_and_out_of_order(self):
        self.stock.flag = M.FLAG_STRONG
        self.stock.day_high = 10.90

        # 缺失毫秒精度
        self.send_quote(10, 0, 0, bid=10.50, raw_time="100000")
        # 延迟 2500ms > 2000ms
        self.send_quote(10, 0, 5, bid=10.50, delay_ms=2500)
        # 未来 1500ms
        self.send_quote(10, 0, 10, bid=10.50, delay_ms=-1500)
        self.assertEqual(len(self.stock.orders), 0)
        self.assertEqual(self.stock.freshness_drops, 3)

        # 正常新鲜行情（不触发）推进 last_event_ms
        self.send_quote(10, 0, 20, bid=10.80, high=10.90, delay_ms=100)
        # 倒序行情（时间戳早于 10:00:20）
        self.send_quote(10, 0, 19, bid=10.50, delay_ms=100)
        self.assertEqual(len(self.stock.orders), 0)
        self.assertEqual(self.stock.freshness_drops, 4)

    # ----------------- 4. 时段隔离 & 集合竞价不污染高低点 -----------------
    def test_auction_does_not_pollute_high_low_and_silent_lunch_ignored(self):
        self.stock.open_price = 0.0
        self.stock.day_high = 0.0
        self.stock.day_low = 0.0
        self.stock.exp = 1

        # 09:18 集合竞价虚挂涨停与跌停：绝不污染 day_high/day_low/open_price
        self.send_quote(9, 18, 0, bid=11.0, high=11.0, low=9.0, open_price=11.0)
        self.assertEqual(self.stock.open_price, 0.0)
        self.assertEqual(self.stock.day_high, 0.0)
        self.assertEqual(self.stock.day_low, 0.0)
        self.assertEqual(len(self.stock.orders), 0)

        # 09:24:57 集合竞价不及预期触发跌停价卖出
        self.send_quote(9, 24, 57, bid=9.60, high=9.60, low=9.60)
        self.assertEqual(len(self.stock.orders), 1)
        self.assertEqual(self.stock.orders[0].action, "auction_under_expectation")
        self.assertEqual(self.stock.orders[0].price, 9.0)
        self.assertEqual(self.stock.flag, M.FLAG_AUCTION_UNDER_EXP)
        self.assertEqual(self.stock.day_high, 0.0)

        # 09:27 静默期 & 12:00 午休期不触发早盘规则
        self.stock.flag = M.FLAG_NORMAL
        self.send_quote(9, 27, 0, bid=9.50)
        self.send_quote(12, 0, 0, bid=9.50)
        self.assertEqual(len(self.stock.orders), 1)

    # ----------------- 5. 限价涨跌停裁剪与浮点精度 -----------------
    def test_sell_price_clamped_to_limit_down_and_rounded(self):
        self.assertEqual(M.clamp_limit_price(8.91, 9.0, 11.0), 9.0)
        self.assertEqual(M.clamp_limit_price(11.15, 9.0, 11.0), 11.0)

        # 接近跌停价触发早盘不及预期，bid*0.99 低于跌停价，必须裁剪为跌停价 9.0
        self.stock.exp = 1
        self.stock.pre_close = 10.0
        self.stock.limit_down = 9.40
        self.send_quote(9, 30, 10, bid=9.45)
        self.assertEqual(len(self.stock.orders), 1)
        self.assertEqual(self.stock.orders[0].price, 9.40)

    # ----------------- 6. 弱势反弹失败拆单 & 主单拒单不发余量单 -----------------
    def test_weak_rebound_failure_split_and_skip_remainder_on_primary_reject(self):
        calls = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [
                {"stock_code": "000001.SZ", "can_use_volume": 1500}
            ]
            M.passorder = lambda *args: calls.append(args) or ("O-%d" % len(calls))
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))

            # 先跌破 -2.85% 进入弱势并记录 day_low
            self.send_quote(9, 31, 0, bid=9.70, low=9.70)
            self.assertEqual(self.stock.flag, M.FLAG_WEAK)
            # 反弹至 +2.5%
            self.send_quote(9, 34, 0, bid=10.25, high=10.25, low=9.70)
            # 跌破 +2% 触发拆单
            self.send_quote(9, 34, 5, bid=10.18, high=10.25, low=9.70)

        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][6], 800)   # 目标量
        self.assertEqual(calls[0][5], 10.08) # 10.18 * 0.99
        self.assertEqual(calls[1][6], 700)   # 账户超额余量 1500 - 800
        self.assertEqual(calls[1][5], 10.40) # 昨收 +4%

        # 验证主单拒单时不提交余量单
        s2 = self.add_stock("000002.SZ", "万科A", exp=0, qty=800)
        calls2 = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [
                {"stock_code": "000002.SZ", "can_use_volume": 1500}
            ]
            M.passorder = lambda *args: calls2.append(args) or -1
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))
            self.send_quote(9, 35, 0, bid=9.70, low=9.70, code="000002.SZ")
            self.send_quote(9, 35, 5, bid=10.25, high=10.25, low=9.70, code="000002.SZ")
            self.send_quote(9, 35, 10, bid=10.18, high=10.25, low=9.70, code="000002.SZ")
        self.assertEqual(len(calls2), 1)
        self.assertEqual(s2.orders[0].status, M.ORDER_REJECTED)

    # ----------------- 7. flag=5 / flag=7 规则 -----------------
    def test_flag7_morning_break_6_5_is_reachable(self):
        # 最高 +7.5% 进入 flag=7，09:30:40 跌破 +6.5%（仍在高点回落 2.5% 线 +4.81% 之上）
        self.send_quote(9, 30, 20, bid=10.75, high=10.75, low=10.20)
        self.assertEqual(self.stock.flag, M.FLAG_STRONG)
        self.send_quote(9, 30, 40, bid=10.64, high=10.75, low=10.20)
        self.assertEqual(len(self.stock.orders), 1)
        self.assertEqual(self.stock.orders[0].action, "flag7_morning_take_profit")

    def test_flag5_first_minute_wait_and_break_sell(self):
        self.stock.open_price = 10.10
        self.send_quote(9, 30, 5, bid=9.80, low=9.80)
        self.assertEqual(self.stock.flag, M.FLAG_WEAK)
        self.send_quote(9, 30, 15, bid=10.66, high=10.66, low=9.80)
        self.assertEqual(self.stock.flag, M.FLAG_REBOUND)
        # 09:30:30 跌破 +5%，因早于 09:31 且开盘 < +5% 暂缓
        self.send_quote(9, 30, 30, bid=10.45, high=10.66, low=9.80)
        self.assertEqual(len(self.stock.orders), 0)
        # 09:31:05 仍低于 +5% 且高点 > +6.5% -> 触发卖出
        self.send_quote(9, 31, 5, bid=10.45, high=10.66, low=9.80)
        self.assertEqual(len(self.stock.orders), 1)
        self.assertEqual(self.stock.orders[0].action, "flag5_high_pullback")

    # ----------------- 8. 涨停开板首卖/二卖、回封清除 5 分钟计时、14:56 截止 -----------------
    def test_limit_up_reseal_resets_5min_timer_and_weak_seal_then_open_starts_timer(self):
        # 涨停确认（1.5 亿 > 1.2 亿）
        self.send_quote(9, 35, 0, bid=11.0, bid_vol=136364, high=11.0)
        self.assertEqual(self.stock.flag, M.FLAG_LIMIT_UP)
        self.now_mono += 70.0

        # 仍在涨停但封单锐减至 0.9 亿（减少 6000 万 > 2500 万）触发首卖
        self.send_quote(9, 36, 10, bid=11.0, bid_vol=81818, high=11.0)
        self.assertEqual(len(self.stock.orders), 1)
        self.assertEqual(self.stock.orders[0].action, "limit_open_first_sell")
        self.assertTrue(self.stock.limit_open_first_done)
        self.assertEqual(self.stock.flag, M.FLAG_SELL_DONE)
        self.assertIsNone(self.stock.limit_open_started_at)

        # 随后真正开板 -> 必须启动 5 分钟计时
        self.send_quote(9, 36, 20, bid=10.90, bid_vol=1000, high=11.0)
        self.assertIsNotNone(self.stock.limit_open_started_at)

        # 2 分钟后重新回封涨停 -> 必须清除 5 分钟计时！
        self.now_mono += 120.0
        self.send_quote(9, 38, 20, bid=11.0, bid_vol=50000, high=11.0)
        self.assertIsNone(self.stock.limit_open_started_at)

        # 再过 4 分钟（距首次开板已 6 分钟）瞬时漏一口 -> 绝不能误判超 5 分钟！
        self.now_mono += 240.0
        self.send_quote(9, 42, 20, bid=10.95, bid_vol=1000, high=11.0)
        self.assertEqual(self.stock.flag, M.FLAG_SELL_DONE)
        self.assertIsNotNone(self.stock.limit_open_started_at)

        # 持续开板 305 秒后未回封 -> 恢复 FLAG_NORMAL 并由价格更新进入 FLAG_STRONG
        self.now_mono += 305.0
        self.send_quote(9, 47, 25, bid=10.80, bid_vol=1000, high=11.0)
        self.assertEqual(self.stock.flag, M.FLAG_STRONG)

    def test_limit_open_sell_blocked_after_1456(self):
        self.send_quote(14, 50, 0, bid=11.0, bid_vol=136364, high=11.0)
        self.assertEqual(self.stock.flag, M.FLAG_LIMIT_UP)
        self.now_mono += 360.0
        self.send_quote(14, 56, 1, bid=10.90, bid_vol=1000, high=11.0)
        self.assertEqual(len(self.stock.orders), 0)

    # ----------------- 9. 强状态机委托与异步回调缺陷修复验证 -----------------
    def test_late_deal_callback_never_revives_canceled_order(self):
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            M.passorder = lambda *args: "ORD-53"
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))
            order = self.runtime._submit_order(self.stock, "test_act", "r", 10.0, 800, self.now_mono)

            # 部成部撤 status=53 先到
            self.runtime.on_order_callback({
                "order_id": "ORD-53", "stock_code": "000001.SZ",
                "order_remark": order.token, "order_status": 53,
                "order_volume": 800, "traded_volume": 300,
            })
            self.assertEqual(order.status, M.ORDER_CANCELED)
            self.assertFalse(self.stock.has_active_orders())

            # 迟到成交回报后到：累计成交量，绝不复活为 PARTIAL
            self.runtime.on_deal_callback({
                "order_id": "ORD-53", "stock_code": "000001.SZ",
                "traded_volume": 300, "traded_id": "D-53-1",
            })
            self.assertEqual(order.status, M.ORDER_CANCELED)
            self.assertEqual(order.traded_quantity, 300)
            self.assertFalse(self.stock.has_active_orders())

    def test_early_deal_replayed_via_real_order_callback_and_unrelated_deal_dropped(self):
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            M.passorder = lambda *args: 0  # 异步返回 0
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))
            order = self.runtime._submit_order(self.stock, "async_act", "r", 10.0, 800, self.now_mono)
            self.assertEqual(order.order_id, "")

            # 早到成交（匹配我方未来委托号）与外部单成交（不同委托号）
            self.runtime.on_deal_callback({
                "order_id": "REAL-99", "stock_code": "000001.SZ",
                "traded_volume": 300, "traded_id": "D-OUR-1",
            })
            self.runtime.on_deal_callback({
                "order_id": "EXT-77", "stock_code": "000001.SZ",
                "traded_volume": 500, "traded_id": "D-EXT-1",
            })
            self.assertEqual(order.traded_quantity, 0)

            # 真实 order_callback 到达绑定 REAL-99：只回放 REAL-99，丢弃 EXT-77
            self.runtime.on_order_callback({
                "order_id": "REAL-99", "stock_code": "000001.SZ",
                "order_remark": order.token, "order_status": 50,
                "order_volume": 800, "traded_volume": 0,
            })
            self.assertEqual(order.order_id, "REAL-99")
            self.assertEqual(order.traded_quantity, 300)
            self.assertEqual(order.status, M.ORDER_PARTIAL)

    def test_cancel_intent_before_order_id_bound_auto_sends_cancel_on_bind(self):
        pass_calls = []
        cancel_calls = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            M.passorder = lambda *args: pass_calls.append(args) or 0
            M.cancel = lambda *args: cancel_calls.append(args) or True
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))

            # 第一笔异步返回 0（尚无 order_id）
            first = self.runtime._submit_order(
                self.stock, "limit_open_first_sell", "first", 10.70, 800, self.now_mono
            )
            self.stock.limit_open_first_done = True
            self.stock.prev_bid = 10.40
            # 第二笔破 +3% 信号触发撤单，此时 first 还没有 order_id
            self.send_quote(10, 0, 0, bid=10.25)
            self.assertEqual(len(cancel_calls), 0)
            self.assertEqual(first.pending_cancel_reason, "limit_open_second_sell_cancel")
            self.assertIsNotNone(self.stock.pending_intent)

            # first 的 order_callback 到达绑定 ID -> 自动补发 cancel()！
            self.runtime.on_order_callback({
                "order_id": "FIRST-1", "stock_code": "000001.SZ",
                "order_remark": first.token, "order_status": 50,
                "order_volume": 800, "traded_volume": 0,
            })
            self.assertEqual(len(cancel_calls), 1)
            self.assertEqual(cancel_calls[0][0], "FIRST-1")
            self.assertEqual(first.status, M.ORDER_CANCEL_REQUESTED)

            # 撤单确认 -> 自动提交第二笔
            self.runtime.on_order_callback({
                "order_id": "FIRST-1", "stock_code": "000001.SZ",
                "order_remark": first.token, "order_status": 54,
                "order_volume": 800, "traded_volume": 0,
            })
            self.assertEqual(len(pass_calls), 2)
            self.assertEqual(self.stock.orders[-1].action, "limit_open_second_sell")

    def test_external_order_callback_without_token_never_binds_unbound_order(self):
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            M.passorder = lambda *args: 0
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))
            order = self.runtime._submit_order(self.stock, "our_act", "r", 10.0, 800, self.now_mono)

            # 人工单无 token、price=0、同股同量
            self.runtime.on_order_callback({
                "order_id": "MANUAL-1", "stock_code": "000001.SZ",
                "order_remark": "", "order_status": 56,
                "order_volume": 800, "traded_volume": 800, "order_price": 0,
            })
            self.assertEqual(order.order_id, "")
            self.assertEqual(order.status, M.ORDER_SUBMITTING)
            self.assertEqual(order.traded_quantity, 0)

    def test_rejected_order_immediately_drains_pending_intent(self):
        pass_calls = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            M.passorder = lambda *args: pass_calls.append(args) or ("O-%d" % len(pass_calls))
            M.cancel = lambda *args: True
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))

            first = self.runtime._submit_order(self.stock, "limit_open_first_sell", "f", 10.70, 800, self.now_mono)
            self.stock.limit_open_first_done = True
            self.stock.prev_bid = 10.40
            self.send_quote(10, 5, 0, bid=10.25)
            self.assertIsNotNone(self.stock.pending_intent)

            # 旧单收到废单 57 -> 立即触发挂起的二卖
            self.runtime.on_order_callback({
                "order_id": first.order_id, "stock_code": "000001.SZ",
                "order_remark": first.token, "order_status": 57,
                "order_volume": 800, "traded_volume": 0, "status_msg": "废单",
            })
            self.assertEqual(first.status, M.ORDER_REJECTED)
            self.assertEqual(len(pass_calls), 2)
            self.assertEqual(self.stock.orders[-1].action, "limit_open_second_sell")

    def test_cancel_failure_retries_on_timer_up_to_max_attempts(self):
        attempts = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            M.passorder = lambda *args: "ORD-RETRY"

            def flaky_cancel(*args):
                attempts.append(args)
                if len(attempts) == 1:
                    raise RuntimeError("transient cancel error")
                return True

            M.cancel = flaky_cancel
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))
            order = self.runtime._submit_order(self.stock, "act1", "r", 10.5, 800, self.now_mono)
            self.runtime._request_cancel_active_orders(self.stock, "test_cancel", self.now_mono)
            self.assertEqual(len(attempts), 1)
            self.assertEqual(order.status, M.ORDER_ACTIVE)  # 失败不卡死在 CANCEL_REQUESTED

            # 0.6s 后定时器重试成功
            self.now_mono += 0.6
            self.runtime.on_timer(self.ctx)
            self.assertEqual(len(attempts), 2)
            self.assertEqual(order.status, M.ORDER_CANCEL_REQUESTED)

    def test_delayed_limit_down_clear_revalidates_with_zero_bid_after_cache_refresh(self):
        calls = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.passorder = lambda *args: calls.append(args) or "LD-DELAYED"
            # 缓存初始失效，触发封死跌停（bid=0）时挂起
            self.send_quote(10, 20, 0, bid=0.0, bid_vol=0, ask=9.0, ask_vol=60000, low=9.0)
            self.assertEqual(len(calls), 0)
            self.assertIsNotNone(self.stock.pending_intent)

            # 1 秒后定时刷新持仓成功 -> 延迟重验允许 bid=0 并按全仓 1200 股下单
            self.now_mono += 1.0
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 1200}]
            self.runtime.on_timer(self.ctx)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][5], 9.0)
            self.assertEqual(calls[0][6], 1200)

    def test_position_zero_unsubscribes_and_stop_leaves_active_orders(self):
        cancel_calls = []
        with mock.patch.object(M, "ENABLE_LIVE_ORDERS", True):
            M.cancel = lambda *args: cancel_calls.append(args) or True
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 800}]
            self.assertTrue(self.runtime.positions.refresh(self.runtime.stocks))
            self.runtime._sync_subscriptions(self.ctx)
            self.assertIsNotNone(self.stock.l2quote_sub_id)

            # 可卖归 0 且无活动单 -> 自动退订
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 0}]
            self.runtime.on_timer(self.ctx)
            self.assertIsNone(self.stock.l2quote_sub_id)
            self.assertEqual(len(self.ctx.unsubscribed), 1)

            # 可卖恢复 -> 重新订阅
            M.get_trade_detail_data = lambda *args: [{"stock_code": "000001.SZ", "can_use_volume": 500}]
            self.runtime.on_timer(self.ctx)
            self.assertIsNotNone(self.stock.l2quote_sub_id)

            # 有活动委托时调用 stop()：退订但不撤单
            M.passorder = lambda *args: "ORD-LIVE"
            self.runtime._submit_order(self.stock, "act_live", "r", 10.5, 500, self.now_mono)
            self.runtime.on_stop(self.ctx)
            self.assertEqual(cancel_calls, [])


if __name__ == "__main__":
    unittest.main()
