import datetime as dt
import importlib.util
import pathlib
import unittest
from unittest import mock


MODULE_PATH = (
    pathlib.Path(__file__).resolve().parent.parent / "QMT_OPENING_AUCTION_WATCH.py"
)


def _load_module():
    spec = importlib.util.spec_from_file_location("qmt_opening_auction_watch", MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


QMT = _load_module()


class FakeContext:
    def __init__(self, sectors=None, details=None, full_ticks=None):
        self.sectors = dict(sectors or {})
        self.details = dict(details or {})
        self.full_ticks = dict(full_ticks or {})
        self.scheduled = []
        self.cancelled_timers = []
        self.subscriptions = {}
        self.unsubscribed = []
        self._next_sub_id = 100

    def get_stock_list_in_sector(self, sector):
        return list(self.sectors.get(sector, []))

    def get_instrument_detail(self, code):
        return dict(self.details.get(code, {}))

    def get_full_tick(self, codes):
        return {code: dict(self.full_ticks[code]) for code in codes if code in self.full_ticks}

    def subscribe_quote(self, code, period="l2quote", dividend_type="follow", result_type="dict", callback=None):
        self._next_sub_id += 1
        sub_id = self._next_sub_id
        self.subscriptions[sub_id] = {
            "code": code,
            "period": period,
            "callback": callback,
        }
        return sub_id

    def unsubscribe_quote(self, sub_id):
        self.unsubscribed.append(sub_id)
        return True

    def schedule_run(self, callback, target_dt, repeat_times=0, name=None):
        handle = f"timer:{name or len(self.scheduled)}"
        self.scheduled.append({
            "name": name,
            "target_dt": target_dt,
            "repeat_times": repeat_times,
            "callback": callback,
            "handle": handle,
        })
        return handle

    def cancel_schedule_run(self, timer_or_name):
        self.cancelled_timers.append(timer_or_name)
        return True

    def emit(self, code, period, payload):
        for item in self.subscriptions.values():
            if item["code"] == code and item["period"] == period:
                item["callback"](payload)


class OpeningAuctionWatchTests(unittest.TestCase):
    def setUp(self):
        self.logs = []
        self.orig_log = QMT._log
        self.log_patcher = mock.patch.object(
            QMT,
            "_log",
            side_effect=lambda msg: self.logs.append(str(msg)),
        )
        self.log_patcher.start()

    def tearDown(self):
        self.log_patcher.stop()

    def test_safety_boundaries_no_passorder_no_file_io_and_gbk(self):
        raw = MODULE_PATH.read_bytes()
        decoded = raw.decode("gbk")
        self.assertTrue(decoded.startswith("# coding: gbk"))
        self.assertNotIn("passorder", decoded)
        self.assertNotIn("open(", decoded)
        self.assertTrue(QMT.OBSERVE_ONLY)

    def test_static_universe_filters_board_st_suspended_and_float_mv(self):
        ctx = FakeContext(
            sectors={
                "沪深A股": [
                    "000001.SZ",  # 主板，流通市值 50 亿 -> 保留
                    "600099.SH",  # 主板，流通市值 19 亿 -> 剔除 (mv_below_min)
                    "600100.SH",  # 主板，FloatVolumn 拼写，流通市值 200 亿整 -> 保留
                    "600101.SH",  # 主板，流通市值 20 亿整 -> 保留
                    "600200.SH",  # 主板，流通市值 201 亿 -> 剔除 (mv_over_max)
                    "002001.SZ",  # ST -> 剔除
                    "000002.SZ",  # 显式停牌 -> 剔除
                    "300001.SZ",  # 创业板 -> 剔除
                    "688001.SH",  # 科创板 -> 剔除
                ]
            },
            details={
                "000001.SZ": {
                    "InstrumentName": "平安测试",
                    "PreClose": 10.0,
                    "UpStopPrice": 11.0,
                    "FloatVolume": 500_000_000,
                    "InstrumentStatus": 0,
                },
                "600099.SH": {
                    "InstrumentName": "微盘测试",
                    "PreClose": 10.0,
                    "UpStopPrice": 11.0,
                    "FloatVolume": 190_000_000,  # 19 亿
                    "InstrumentStatus": 0,
                },
                "600100.SH": {
                    "InstrumentName": "同方测试",
                    "PreClose": 20.0,
                    "UpStopPrice": 22.0,
                    "FloatVolumn": 1_000_000_000,  # 200 亿整
                    "InstrumentStatus": 0,
                },
                "600101.SH": {
                    "InstrumentName": "边界测试",
                    "PreClose": 10.0,
                    "UpStopPrice": 11.0,
                    "FloatVolume": 200_000_000,  # 20 亿整
                    "InstrumentStatus": 0,
                },
                "600200.SH": {
                    "InstrumentName": "大盘测试",
                    "PreClose": 20.1,
                    "UpStopPrice": 22.11,
                    "FloatVolume": 1_000_000_000,  # 201 亿
                },
                "002001.SZ": {
                    "InstrumentName": "*ST新测试",
                    "PreClose": 5.0,
                    "FloatVolume": 100_000_000,
                },
                "000002.SZ": {
                    "InstrumentName": "停牌测试",
                    "PreClose": 10.0,
                    "FloatVolume": 100_000_000,
                    "InstrumentStatus": 1,
                },
                "300001.SZ": {
                    "InstrumentName": "创业测试",
                    "PreClose": 10.0,
                    "FloatVolume": 100_000_000,
                },
                "688001.SH": {
                    "InstrumentName": "科创测试",
                    "PreClose": 10.0,
                    "FloatVolume": 100_000_000,
                },
            },
        )
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 15, 0)):
            QMT.init(ctx)

        self.assertEqual(sorted(QMT._STATIC_UNIVERSE.keys()), ["000001.SZ", "600100.SH", "600101.SH"])
        self.assertEqual(QMT._SCREEN_STATS["static_drop_reasons"]["mv_below_min"], 1)
        self.assertEqual(QMT._SCREEN_STATS["static_drop_reasons"]["mv_over_max"], 1)
        uni_lines = [line for line in self.logs if "[AUCTION_WATCH_UNIVERSE]" in line]
        self.assertEqual(len(uni_lines), 1)
        self.assertIn("static_in_mv=3", uni_lines[0])
        self.assertIn("mv_below_min=1", uni_lines[0])
        self.assertIn("mv_over_max=1", uni_lines[0])
        self.assertEqual(len(ctx.scheduled), 5)
        self.assertEqual(
            [item["name"] for item in ctx.scheduled],
            [
                "auction_watch_prewarm",
                "auction_watch_screen",
                "auction_watch_stage2",
                "auction_watch_summary",
                "auction_watch_cleanup",
            ],
        )
        self.assertEqual(ctx.scheduled[2]["target_dt"], dt.datetime(2026, 12, 28, 9, 24, 53))
        self.assertEqual(ctx.scheduled[3]["target_dt"], dt.datetime(2026, 12, 28, 9, 26, 0))
        self.assertEqual(ctx.scheduled[4]["target_dt"], dt.datetime(2026, 12, 28, 9, 26, 5))

    def test_screen_keeps_limit_up_with_unmatched_sell_and_excludes_locked_limit_up(self):
        details = {
            "000101.SZ": {"InstrumentName": "精确五点", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
            "000102.SZ": {"InstrumentName": "高开六点", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
            "000103.SZ": {"InstrumentName": "封死一字", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
            "000104.SZ": {"InstrumentName": "纯买一字", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
            "000105.SZ": {"InstrumentName": "涨停带卖单", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
        }
        ticks = {
            # 10.50 / 10.00 = +5.00%（不满足严格大于 5%）
            "000101.SZ": {"bidPrice": [10.50, 0], "askPrice": [10.50, 0], "bidVol": [1000, 50], "askVol": [1000, 0]},
            # +6.00% -> 入选
            "000102.SZ": {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [2000, 100], "askVol": [2000, 0]},
            # 涨停价但 askVol[1] == 0 -> 封死一字，剔除
            "000103.SZ": {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [5000, 80000], "askVol": [5000, 0]},
            # 涨停价且 askPrice[0] == 0 -> 纯买封死一字，剔除
            "000104.SZ": {"bidPrice": [11.00, 0], "askPrice": [0.0, 0], "bidVol": [90000, 0], "askVol": [0, 0]},
            # 涨停价但 askVol[1] == 350 > 0 -> 有未匹配卖单（可能开板），保留！
            "000105.SZ": {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [4000, 0], "askVol": [4000, 350]},
        }
        ctx = FakeContext(sectors={"沪深A股": list(details.keys())}, details=details, full_ticks=ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 24, 35)):
            QMT.init(ctx)

        self.assertEqual(sorted(QMT._WATCH_INSTANCES.keys()), ["000102.SZ", "000105.SZ"])
        self.assertFalse(QMT._WATCH_INSTANCES["000102.SZ"]["screen_limit_up_open_risk"])
        self.assertTrue(QMT._WATCH_INSTANCES["000105.SZ"]["screen_limit_up_open_risk"])
        # 2 只股票 * 3 个周期 = 6 个订阅
        self.assertEqual(len(ctx.subscriptions), 6)

    def test_cap_to_35_by_virtual_matched_amount(self):
        details = {}
        ticks = {}
        codes = []
        for idx in range(1, 41):
            code = f"{idx:06d}.SZ"
            codes.append(code)
            details[code] = {
                "InstrumentName": f"测试股{idx}",
                "PreClose": 10.0,
                "UpStopPrice": 11.0,
                "FloatVolume": 200_000_000,
            }
            # 序号越大，虚拟匹配量越大
            lots = idx * 100
            ticks[code] = {
                "bidPrice": [10.60, 0],
                "askPrice": [10.60, 0],
                "bidVol": [lots, 10],
                "askVol": [lots, 0],
            }
        ctx = FakeContext(sectors={"沪深A股": codes}, details=details, full_ticks=ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 24, 36)):
            QMT.init(ctx)

        self.assertEqual(len(QMT._WATCH_INSTANCES), 35)
        # 应保留 000006.SZ ~ 000040.SZ，剔除金额最小的 000001.SZ ~ 000005.SZ
        self.assertNotIn("000005.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000006.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000040.SZ", QMT._WATCH_INSTANCES)
        self.assertEqual(QMT._SCREEN_STATS["final_truncated_count"], 5)
        self.assertEqual(len(ctx.subscriptions), 105)

    def test_last3s_buyno_matching_out_of_order_multifill_and_sh_fallback(self):
        details = {
            "002583.SZ": {"InstrumentName": "海能测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 300_000_000},
            "002584.SZ": {"InstrumentName": "平价测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 300_000_000},
            "600376.SH": {"InstrumentName": "首开测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 300_000_000},
        }
        screen_ticks = {
            "002583.SZ": {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [10000, 100], "askVol": [10000, 0]},
            "002584.SZ": {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [8000, 100], "askVol": [8000, 0]},
            "600376.SH": {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [5000, 100], "askVol": [5000, 0]},
        }
        ctx = FakeContext(sectors={"沪深A股": list(details.keys())}, details=details, full_ticks=screen_ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 24, 35)):
            QMT.init(ctx)

        # ---- 002583.SZ：测试乱序到达（先成交后委托）、分笔成交聚合、严格溢价 vs 平价 vs 撤单 vs 窗口外 ----
        # 09:24:56.800 基准盘口：10.60, 匹配 10000 手 = 1060 万
        ctx.emit("002583.SZ", "l2quote", {
            "002583.SZ": {
                "time": "20261228092456800",
                "bidPrice": [10.60, 0], "askPrice": [10.60, 0],
                "bidVol": [10000, 100], "askVol": [10000, 0],
            }
        })
        # 09:24:56.900 窗口前历史补推买单 -> 应丢弃
        ctx.emit("002583.SZ", "l2order", {
            "002583.SZ": {
                "time": "20261228092456900", "entrustNo": "1001",
                "entrustDirection": "1", "price": 11.00, "volume": 200000,
            }
        })
        # 09:25:00.200 集合竞价成交先到达（模拟乱序到达，订单 2001 拆两笔成交共 200000 股 @10.80 = 216 万）
        ctx.emit("002583.SZ", "l2transaction", {
            "002583.SZ": [
                {"time": "20261228092500200", "tradeNo": "T1", "buyNo": "0002001", "sellNo": "S1", "tradeFlag": "0", "price": 10.80, "volume": 120000},
                {"time": "20261228092500200", "tradeNo": "T2", "buyNo": "2001", "sellNo": "S2", "tradeFlag": "0", "price": 10.80, "volume": 80000},
                # 撤单回报（tradeFlag=3）-> 忽略
                {"time": "20261228092500200", "tradeNo": "T3", "buyNo": "2002", "sellNo": "0", "tradeFlag": "3", "price": 10.80, "volume": 150000},
                # 0 号买单成交 -> 不得误匹配 entrustNo=0
                {"time": "20261228092500200", "tradeNo": "T4", "buyNo": "0", "sellNo": "S4", "tradeFlag": "0", "price": 10.80, "volume": 200000},
            ]
        })
        # 09:25:25 才晚到的 09:24:58.500 溢价大买单（报价 11.00 > 10.80，200000 股 = 220 万）
        ctx.emit("002583.SZ", "l2order", {
            "002583.SZ": [
                {"time": "20261228092458500", "entrustNo": "2001", "entrustDirection": "B", "price": 11.00, "volume": 200000},
                # 未成交的 150 万溢价大买单（仅撤单无成交）
                {"time": "20261228092459100", "entrustNo": "2002", "entrustDirection": "B", "price": 11.00, "volume": 150000},
                # entrustNo="0" 不应与 buyNo="0" 误匹配
                {"time": "20261228092459200", "entrustNo": "0", "entrustDirection": "B", "price": 11.00, "volume": 200000},
                # 恰好 100 万（<= 100万，不算大单）
                {"time": "20261228092459300", "entrustNo": "2003", "entrustDirection": "B", "price": 10.00, "volume": 100000},
            ]
        })
        # 09:25:01.000 撮合后盘口（最终开盘价 10.80，开盘成交额 2000 万）
        ctx.emit("002583.SZ", "l2quote", {
            "002583.SZ": {
                "time": "20261228092501000",
                "bidPrice": [10.80, 10.79], "askPrice": [10.81, 10.82],
                "bidVol": [500, 100], "askVol": [300, 200],
                "open": 10.80, "lastPrice": 10.80, "amount": 20_000_000.0,
            }
        })
        # 模拟一个晚到的不完整空额盘口不应覆盖已有 2000 万 open 盘口
        ctx.emit("002583.SZ", "l2quote", {
            "002583.SZ": {
                "time": "20261228092510000",
                "bidPrice": [10.80, 10.79], "askPrice": [10.81, 10.82],
                "bidVol": [500, 100], "askVol": [300, 200],
                "amount": 0.0,
            }
        })

        # ---- 002584.SZ：只有平价（== 10.70）大买单成交，没有严格溢价大单 ----
        ctx.emit("002584.SZ", "l2order", {
            "002584.SZ": {
                "time": "20261228092459800", "entrustNo": "3001",
                "entrustDirection": "1", "price": 10.70, "volume": 150000,  # 160.5 万
            }
        })
        ctx.emit("002584.SZ", "l2transaction", {
            "002584.SZ": {
                "time": "20261228092500500", "tradeNo": "T3001", "buyNo": "3001",
                "sellNo": "S3001", "tradeFlag": "0", "price": 10.70, "volume": 100000,  # 107 万成交
            }
        })
        ctx.emit("002584.SZ", "l2quote", {
            "002584.SZ": {
                "time": "20261228092502000",
                "bidPrice": [10.70, 10.69], "askPrice": [10.71, 10.72],
                "open": 10.70, "lastPrice": 10.70, "amount": 15_000_000.0,
            }
        })

        # ---- 600376.SH：沪市无竞价 l2order，只有 l2quote + l2transaction ----
        ctx.emit("600376.SH", "l2quote", {
            "600376.SH": {
                "time": "20261228092456500",
                "bidPrice": [10.60, 0], "askPrice": [10.60, 0],
                "bidVol": [5000, 50], "askVol": [5000, 0],  # 530 万
            }
        })
        ctx.emit("600376.SH", "l2transaction", {
            "600376.SH": {
                "time": "20261228092500300", "tradeNo": "TSH1", "buyNo": "99001",
                "sellNo": "99002", "tradeFlag": "0", "price": 10.75, "volume": 800000,
            }
        })
        ctx.emit("600376.SH", "l2quote", {
            "600376.SH": {
                "time": "20261228092502000",
                "bidPrice": [10.75, 10.74], "askPrice": [10.76, 10.77],
                "open": 10.75, "lastPrice": 10.75, "amount": 9_300_000.0,  # 3s 增量 +400 万
            }
        })

        # 09:26:00 触发汇总
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 26, 0)):
            results = QMT._finalize_and_report(ctx)

        self.assertEqual([row["code"] for row in results], ["002583.SZ", "002584.SZ", "600376.SH"])

        r0 = results[0]
        self.assertEqual(r0["l2_detail_status"], "ORDER_AND_TX_MATCHED")
        self.assertEqual(r0["candidate_tag"], "L3S_BIG_GT")
        self.assertEqual(r0["candidate_grade"], "S")
        self.assertIn("l1s_net_amount", r0)
        self.assertEqual(r0["strict_above_filled_count"], 1)  # 订单 2001 拆两笔只计 1 笔大单
        self.assertAlmostEqual(r0["strict_above_filled_amount"], 2_160_000.0, places=2)
        self.assertEqual(r0["strict_above_order_count"], 3)  # 2001, 2002, 以及无编号 200000*11
        self.assertAlmostEqual(r0["final_open_amount"], 20_000_000.0, places=2)
        self.assertAlmostEqual(r0["amount_delta_3s"], 9_400_000.0, places=2)

        r1 = results[1]
        self.assertEqual(r1["candidate_tag"], "AT_MATCH_FILLED")
        self.assertEqual(r1["strict_above_filled_count"], 0)
        self.assertEqual(r1["ge_match_filled_count"], 1)
        self.assertAlmostEqual(r1["ge_match_filled_amount"], 1_070_000.0, places=2)

        r2 = results[2]
        self.assertEqual(r2["l2_detail_status"], "TX_ONLY_NO_ORDER")
        self.assertEqual(r2["candidate_tag"], "BOOK_3S_SURGE_NO_ORDER")
        self.assertAlmostEqual(r2["amount_delta_3s"], 4_000_000.0, places=2)
        self.assertAlmostEqual(r2["price_lift_3s_pct"], 1.5, places=4)

        # 09:26:05 清理退订
        QMT._cleanup_subscriptions(ctx, reason="post_summary_auto_cleanup")
        self.assertEqual(len(ctx.unsubscribed), 9)
        self.assertEqual(len(QMT._SUBSCRIPTIONS), 0)

    def test_late_start_after_092440_does_not_subscribe_l2(self):
        ctx = FakeContext(
            sectors={"沪深A股": ["000001.SZ"]},
            details={
                "000001.SZ": {
                    "InstrumentName": "晚启动测试",
                    "PreClose": 10.0,
                    "UpStopPrice": 11.0,
                    "FloatVolume": 200_000_000,
                }
            },
        )
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 10, 5, 0)):
            QMT.init(ctx)

        self.assertEqual(len(QMT._STATIC_UNIVERSE), 1)
        self.assertEqual(len(ctx.subscriptions), 0)
        self.assertEqual(len(ctx.scheduled), 0)
        self.assertTrue(any("AUCTION_WATCH_LATE_START" in line for line in self.logs))

    def test_sector_fallback_and_full_tick_summary_fallback_and_continuous_tx_guard(self):
        details = {
            "600501.SH": {"InstrumentName": "航天测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
            "000501.SZ": {"InstrumentName": "武商测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000},
        }
        screen_ticks = {
            "600501.SH": {"bidPrice": [10.70, 0], "askPrice": [10.70, 0], "bidVol": [3000, 10], "askVol": [3000, 0]},
            "000501.SZ": {"bidPrice": [10.70, 0], "askPrice": [10.70, 0], "bidVol": [3000, 10], "askVol": [3000, 0]},
        }
        # 沪深A股 为空，回退合并 上证A股 + 深证A股
        ctx = FakeContext(
            sectors={"沪深A股": [], "上证A股": ["600501.SH"], "深证A股": ["000501.SZ"]},
            details=details,
            full_ticks=screen_ticks,
        )
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 24, 35)):
            QMT.init(ctx)

        self.assertEqual(sorted(QMT._WATCH_INSTANCES.keys()), ["000501.SZ", "600501.SH"])

        # 000501.SZ 没有收到 09:25 l2quote，只有 09:24:59 买单和 09:25:00 成交，
        # 外加一条 09:30:01 连续竞价成交（应被严格忽略）
        ctx.emit("000501.SZ", "l2order", {
            "000501.SZ": {
                "time": "20261228092459000", "entrustNo": "5001",
                "entrustDirection": "B", "price": 11.00, "volume": 120000,  # 132 万
            }
        })
        ctx.emit("000501.SZ", "l2transaction", {
            "000501.SZ": [
                {"time": "20261228092500100", "tradeNo": "A1", "buyNo": "5001", "sellNo": "S1", "tradeFlag": "0", "price": 10.75, "volume": 120000},
                {"time": "20261228093001000", "tradeNo": "A2", "buyNo": "5001", "sellNo": "S2", "tradeFlag": "0", "price": 10.80, "volume": 500000},
            ]
        })

        # 09:26:00 full_tick 兜底提供官方开盘价与开盘成交额
        ctx.full_ticks["000501.SZ"] = {
            "open": 10.75, "lastPrice": 10.75, "amount": 12_000_000.0,
            "bidPrice": [10.75, 10.74], "askPrice": [10.76, 10.77],
        }
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 26, 0)):
            results = QMT._finalize_and_report(ctx)

        by_code = {r["code"]: r for r in results}
        r_sz = by_code["000501.SZ"]
        self.assertEqual(r_sz["final_price_source"], "full_tick_open")
        self.assertAlmostEqual(r_sz["final_open_amount"], 12_000_000.0, places=2)
        # 09:30:01 的 500000 股不应被算入集合竞价成交
        self.assertAlmostEqual(r_sz["strict_above_filled_amount"], 10.75 * 120000, places=2)
        self.assertEqual(QMT._WATCH_INSTANCES["000501.SZ"]["tx_outside_window"], 1)

    def test_stop_before_summary_triggers_report_and_cleanup_and_real_log_formats_names(self):
        ctx = FakeContext(
            sectors={"沪深A股": ["002583.SZ"]},
            details={
                "002583.SZ": {
                    "InstrumentName": "海能达测试",
                    "PreClose": 10.0,
                    "UpStopPrice": 11.0,
                    "FloatVolume": 200_000_000,
                }
            },
            full_ticks={
                "002583.SZ": {
                    "bidPrice": [10.65, 0], "askPrice": [10.65, 0],
                    "bidVol": [4000, 10], "askVol": [4000, 0],
                }
            },
        )
        printed = []
        self.log_patcher.stop()
        try:
            with mock.patch("builtins.print", side_effect=lambda line: printed.append(line)), \
                 mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 28, 9, 24, 36)):
                QMT.init(ctx)
                QMT.stop(ctx)
        finally:
            self.log_patcher.start()

        self.assertTrue(QMT._SUMMARY_DONE)
        self.assertTrue(QMT._CLEANUP_DONE)
        self.assertEqual(len(ctx.unsubscribed), 3)
        self.assertTrue(any("002583.SZ(海能达测试)" in line for line in printed))
        self.assertTrue(any("[AUCTION_WATCH_SUMMARY]" in line for line in printed))
        self.assertTrue(any("[AUCTION_WATCH_RANK]" in line for line in printed))
        self.assertTrue(any("[AUCTION_WATCH_CLEANUP]" in line for line in printed))

    def test_instrument_status_positive_days_filtered_and_trade_index_dedup_and_ascii_logs(self):
        details = {
            "000301.SZ": {"InstrumentName": "正常股", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 250_000_000, "InstrumentStatus": 0},
            "000302.SZ": {"InstrumentName": "负一特殊", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000, "InstrumentStatus": -1},
            "000303.SZ": {"InstrumentName": "停牌五天", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000, "InstrumentStatus": 5},
            "000304.SZ": {"InstrumentName": "停牌十八天", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000, "InstrumentStatus": 18},
        }
        ticks = {
            "000301.SZ": {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [5000, 10], "askVol": [5000, 0]},
        }
        ctx = FakeContext(sectors={"沪深A股": list(details.keys())}, details=details, full_ticks=ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 24, 35)):
            QMT.init(ctx)

        # InstrumentStatus=5 与 18 均应在盘前静态底池被过滤，0 与 -1 保留
        self.assertEqual(sorted(QMT._STATIC_UNIVERSE.keys()), ["000301.SZ", "000302.SZ"])
        self.assertEqual(QMT._SCREEN_STATS["static_drop_reasons"]["suspended"], 2)

        # 测试光大 QMT 实测字段 tradeIndex 去重（相同 tradeIndex 重复推送只计一次）
        t_order_ms = int(dt.datetime(2026, 12, 29, 9, 24, 59, 500000).timestamp() * 1000)
        t_tx_ms = int(dt.datetime(2026, 12, 29, 9, 25, 0, 0).timestamp() * 1000)
        t_quote_ms = int(dt.datetime(2026, 12, 29, 9, 25, 1, 0).timestamp() * 1000)
        ctx.emit("000301.SZ", "l2order", {
            "000301.SZ": {
                "time": t_order_ms, "entrustNo": 88001,
                "entrustDirection": 1, "price": 10.90, "volume": 150000,
            }
        })
        dup_tx = {
            "time": t_tx_ms, "tradeIndex": 77001,
            "buyNo": 88001, "sellNo": 99001, "tradeFlag": 2,
            "price": 10.70, "volume": 150000, "amount": 1_605_000.0,
        }
        ctx.emit("000301.SZ", "l2transaction", {"000301.SZ": [dup_tx, dict(dup_tx)]})
        ctx.emit("000301.SZ", "l2quote", {
            "000301.SZ": {
                "time": t_quote_ms,
                "bidPrice": [10.70, 10.69], "askPrice": [10.71, 10.72],
                "open": 10.70, "lastPrice": 10.70, "amount": 10_000_000.0,
            }
        })
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 26, 0)):
            results = QMT._finalize_and_report(ctx)

        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["auction_tx_count"], 1)
        self.assertAlmostEqual(results[0]["strict_above_filled_amount"], 1_605_000.0, places=2)

        # 确认核心汇总日志行中数值前后不再使用汉字单位/标签（避免 QMT 日志桥吞首位数字）
        rank_lines = [line for line in self.logs if "[AUCTION_WATCH_RANK]" in line]
        cand_a_lines = [line for line in self.logs if "[AUCTION_WATCH_CANDIDATES_A]" in line]
        self.assertEqual(len(rank_lines), 1)
        self.assertEqual(len(cand_a_lines), 1)
        self.assertIn("mv=25.00yi", rank_lines[0])
        self.assertIn("l1s_big=160.5w(cnt=1)", rank_lines[0])
        self.assertIn("strict_gt_fill=160.5w(cnt=1,pct=16.1%,ord=163.5w/1)", rank_lines[0])
        self.assertIn("ord=163.5w,fill=160.5w,r=100%", rank_lines[0])
        self.assertIn("l1s_big=160.5w,l1s_mid=160.5w", cand_a_lines[0])
        for bad_token in ("万", "亿", "笔", "占", "报", "成", "抬升", "增"):
            self.assertNotIn(bad_token, rank_lines[0])
            self.assertNotIn(bad_token, cand_a_lines[0])

    def test_stage2_delayed_topup_priority_t1b_lu_watch_and_t2_cap30(self):
        details = {}
        ticks = {}
        codes = []

        # 2 只第一阶段 >+5% (T1_092435)
        for idx in range(1, 3):
            code = f"00010{idx}.SZ"
            codes.append(code)
            details[code] = {"InstrumentName": f"一梯队{idx}", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000}
            ticks[code] = {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [3000, 10], "askVol": [3000, 0]}

        # 9 只封死一字板（在 09:24:53 第二阶段应最多入选 6 只，按匹配额高优先）
        for idx in range(1, 10):
            code = f"0002{idx:02d}.SZ"
            codes.append(code)
            details[code] = {"InstrumentName": f"一字板{idx}", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000}
            ticks[code] = {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [idx * 100, 5000], "askVol": [idx * 100, 0]}

        # 30 只 +2% ~ +5%（在 09:24:53 第二阶段补满剩余名额，按匹配额降序）
        for idx in range(1, 31):
            code = f"0003{idx:02d}.SZ"
            codes.append(code)
            details[code] = {"InstrumentName": f"二梯队{idx}", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000}
            ticks[code] = {"bidPrice": [10.30, 0], "askPrice": [10.30, 0], "bidVol": [idx * 50, 10], "askVol": [idx * 50, 0]}

        ctx = FakeContext(sectors={"沪深A股": codes}, details=details, full_ticks=ticks)
        # 09:24:35 第一阶段只订阅 T1 的 2 只
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 24, 35)):
            QMT.init(ctx)
        self.assertEqual(len(QMT._WATCH_INSTANCES), 2)
        self.assertEqual(QMT._WATCH_INSTANCES["000101.SZ"]["pool_tier"], "T1_092435")

        # 09:24:35 -> 09:24:53 之间：000301.SZ 突然冲上 +6%（晋升 T1B），000201.SZ 漏出未匹配卖单（晋升 T1B）
        ctx.full_ticks["000301.SZ"] = {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [4000, 10], "askVol": [4000, 0]}
        ctx.full_ticks["000201.SZ"] = {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [2000, 0], "askVol": [2000, 500]}

        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 24, 53)):
            QMT._run_stage2_topup_and_subscribe(ctx)

        # 总数应精确补满至 35 只：T1(2) + T1B(2) + LU_WATCH(3) + T2(28) = 35
        self.assertEqual(len(QMT._WATCH_INSTANCES), 35)
        self.assertEqual(QMT._SCREEN_STATS["stage2_t1b_count"], 2)
        self.assertEqual(QMT._SCREEN_STATS["stage2_lu_watch_count"], 3)
        self.assertEqual(QMT._SCREEN_STATS["stage2_t2_count"], 28)
        self.assertEqual(QMT._WATCH_INSTANCES["000301.SZ"]["pool_tier"], "T1B_092453")
        self.assertEqual(QMT._WATCH_INSTANCES["000201.SZ"]["pool_tier"], "T1B_092453")
        # 封死一字中剩余 8 只（000202~000209），按匹配额高保留 000207~000209，剔除 000206
        self.assertNotIn("000206.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000207.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000209.SZ", QMT._WATCH_INSTANCES)
        self.assertEqual(QMT._WATCH_INSTANCES["000209.SZ"]["pool_tier"], "LU_WATCH_092453")
        # T2 剩余 29 只（000302~000330），保留最大的 28 只（000303~000330），剔除 000302
        self.assertNotIn("000302.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000303.SZ", QMT._WATCH_INSTANCES)
        self.assertEqual(QMT._WATCH_INSTANCES["000330.SZ"]["pool_tier"], "T2_092453")

    def test_lu_break_hook_still_locked_anti_split_ab_grading_and_observe_only_sell(self):
        details = {
            "002520.SZ": {"InstrumentName": "日发测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 500_000_000},  # 50 亿
            "003016.SZ": {"InstrumentName": "欣贺测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 250_000_000},  # 25 亿
            "605566.SH": {"InstrumentName": "福莱测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 320_000_000},  # 32 亿
            "000801.SZ": {"InstrumentName": "拐头一字", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 300_000_000},  # 30 亿
            "000802.SZ": {"InstrumentName": "死封一字", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 300_000_000},  # 30 亿
        }
        ticks = {
            "002520.SZ": {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [10000, 0], "askVol": [10000, 500]},  # T1 涨停有卖单
            "003016.SZ": {"bidPrice": [10.90, 0], "askPrice": [10.90, 0], "bidVol": [5000, 50], "askVol": [5000, 0]},     # T1
            "605566.SH": {"bidPrice": [10.65, 0], "askPrice": [10.65, 0], "bidVol": [2000, 20], "askVol": [2000, 0]},     # T1
            "000801.SZ": {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [8000, 2000], "askVol": [8000, 0]},   # Stage2 LU_WATCH
            "000802.SZ": {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [2000, 90000], "askVol": [2000, 0]},  # Stage2 LU_WATCH
        }
        ctx = FakeContext(sectors={"沪深A股": list(details.keys())}, details=details, full_ticks=ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 24, 35)):
            QMT.init(ctx)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 24, 53)):
            QMT._run_stage2_topup_and_subscribe(ctx)

        self.assertEqual(len(QMT._WATCH_INSTANCES), 5)

        # 1) 002520.SZ：最后 1 秒有大卖单（600w）砸盘，同时有最后 1 秒 200w 大买单硬接 + 开盘 5000w -> 卖单仅观测，仍为 A 级 + lu_hook=Y
        ctx.emit("002520.SZ", "l2order", {
            "002520.SZ": [
                {"time": "20261229092459960", "entrustNo": "B1", "entrustDirection": "B", "price": 10.80, "volume": 200000},
                {"time": "20261229092459950", "entrustNo": "S1", "entrustDirection": "S", "price": 10.00, "volume": 600000},
            ]
        })
        ctx.emit("002520.SZ", "l2transaction", {
            "002520.SZ": [
                {"time": "20261229092500100", "tradeIndex": 1, "buyNo": "B1", "sellNo": "S1", "tradeFlag": 2, "price": 10.55, "volume": 200000},
                {"time": "20261229092500100", "tradeIndex": 2, "buyNo": "B99", "sellNo": "S1", "tradeFlag": 2, "price": 10.55, "volume": 400000},
            ]
        })
        ctx.emit("002520.SZ", "l2quote", {
            "002520.SZ": {
                "time": "20261229092501000", "open": 10.55, "lastPrice": 10.55,
                "amount": 50_000_000.0, "bidPrice": [10.55], "askPrice": [10.56],
            }
        })

        # 2) 003016.SZ：防拆单测试——最后 1 秒连续 5 笔 50w 涨停价买单（单笔 <100w，合计 250w >= 200w）-> L1S_SPLIT_GT + A 级
        orders_split = []
        txs_split = []
        for k in range(1, 6):
            orders_split.append({
                "time": f"20261229092459{k}00", "entrustNo": f"SP{k}",
                "entrustDirection": "1", "price": 11.00, "volume": 50000,  # 每笔 55w
            })
            txs_split.append({
                "time": "20261229092500100", "tradeIndex": 10 + k,
                "buyNo": f"SP{k}", "sellNo": f"SS{k}", "tradeFlag": 2,
                "price": 10.95, "volume": 50000,  # 每笔实成 54.75w，5 笔共 273.75w
            })
        ctx.emit("003016.SZ", "l2order", {"003016.SZ": orders_split})
        ctx.emit("003016.SZ", "l2transaction", {"003016.SZ": txs_split})
        ctx.emit("003016.SZ", "l2quote", {
            "003016.SZ": {
                "time": "20261229092501000", "open": 10.95, "lastPrice": 10.95,
                "amount": 21_000_000.0, "bidPrice": [10.95], "askPrice": [10.96],
            }
        })

        # 3) 605566.SH：薄盘（600w，换手 0.19%）+ 回落到 +3.2% -> 虽有 150w 大单，但分级为 B
        ctx.emit("605566.SH", "l2order", {
            "605566.SH": {
                "time": "20261229092459600", "entrustNo": "FL1",
                "entrustDirection": "B", "price": 10.60, "volume": 150000,
            }
        })
        ctx.emit("605566.SH", "l2transaction", {
            "605566.SH": {
                "time": "20261229092500200", "tradeIndex": 21,
                "buyNo": "FL1", "sellNo": "FS1", "tradeFlag": 2, "price": 10.32, "volume": 150000,
            }
        })
        ctx.emit("605566.SH", "l2quote", {
            "605566.SH": {
                "time": "20261229092501000", "open": 10.32, "lastPrice": 10.32,
                "amount": 6_000_000.0, "bidPrice": [10.32], "askPrice": [10.33],
            }
        })

        # 4) 000801.SZ：一直在涨停板（LU_WATCH），09:24:58 掉到 +6.0%，09:25:00 拐头回到 +7.5% -> LU_BREAK_HOOK + A 级
        ctx.emit("000801.SZ", "l2quote", {
            "000801.SZ": {
                "time": "20261229092458500",
                "bidPrice": [10.60, 0], "askPrice": [10.60, 0],
                "bidVol": [10000, 0], "askVol": [10000, 200],
            }
        })
        ctx.emit("000801.SZ", "l2quote", {
            "000801.SZ": {
                "time": "20261229092501000", "open": 10.75, "lastPrice": 10.75,
                "amount": 25_000_000.0, "bidPrice": [10.75], "askPrice": [10.76],
            }
        })

        # 5) 000802.SZ：全程封死一字直到 09:25 仍无卖一 -> STILL_LOCKED_LU，不入 A/B 候选
        ctx.emit("000802.SZ", "l2quote", {
            "000802.SZ": {
                "time": "20261229092501000", "open": 11.00, "lastPrice": 11.00,
                "amount": 5_000_000.0, "bidPrice": [11.00], "askPrice": [0.0],
                "bidVol": [90000], "askVol": [0],
            }
        })

        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 29, 9, 26, 0)):
            results = QMT._finalize_and_report(ctx)

        by_code = {row["code"]: row for row in results}

        # 002520.SZ: A 级，卖方 633w 仅观测不影响评级，lu_hook=True
        r_rf = by_code["002520.SZ"]
        self.assertEqual(r_rf["candidate_grade"], "A")
        self.assertEqual(r_rf["candidate_tag"], "L1S_BIG_GT")
        self.assertTrue(r_rf["lu_break_hook"])
        self.assertAlmostEqual(r_rf["l1s_sell_filled_amount"], 10.55 * 600000, places=2)

        # 003016.SZ: 拆单抢筹 + 涨停价扫货，A 级
        r_xh = by_code["003016.SZ"]
        self.assertEqual(r_xh["candidate_grade"], "A")
        self.assertEqual(r_xh["candidate_tag"], "L1S_SPLIT_GT")
        self.assertEqual(r_xh["l1s_gt_filled_count"], 0)
        self.assertEqual(r_xh["l1s_mid_gt_filled_count"], 5)
        self.assertAlmostEqual(r_xh["l1s_mid_gt_filled_amount"], 10.95 * 250000, places=2)
        self.assertAlmostEqual(r_xh["l1s_lu_filled_amount"], 10.95 * 250000, places=2)
        self.assertGreater(r_xh["l1s_avg_prem_pct"], 0.4)

        # 605566.SH: 薄盘 + 回落，降为 B 级
        r_fl = by_code["605566.SH"]
        self.assertEqual(r_fl["candidate_grade"], "B")
        self.assertEqual(r_fl["candidate_tag"], "L1S_BIG_GT")

        # 000801.SZ: 封死一字最后 1 秒开板并拐头 +1.5%，A 级 LU_BREAK_HOOK
        r_hook = by_code["000801.SZ"]
        self.assertEqual(r_hook["candidate_grade"], "S")
        self.assertEqual(r_hook["candidate_tag"], "LU_BREAK_HOOK")
        self.assertTrue(r_hook["lu_break_hook"])
        self.assertAlmostEqual(r_hook["hook_pct"], 1.5, places=4)

        # 000802.SZ: 仍封死一字 -> STILL_LOCKED_LU，排在最后
        r_lock = by_code["000802.SZ"]
        self.assertTrue(r_lock["still_locked_lu"])
        self.assertEqual(r_lock["candidate_tag"], "STILL_LOCKED_LU")
        self.assertEqual(r_lock["candidate_grade"], "")
        self.assertEqual(results[-1]["code"], "000802.SZ")

    def test_v22_s_firepower_mid_fallback_obs_flags_and_sell_dom_sort(self):
        details = {
            "600241.SH": {"InstrumentName": "万恒测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 260_000_000},
            "002116.SZ": {"InstrumentName": "海诚测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 350_000_000},
            "001208.SZ": {"InstrumentName": "线缆测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 340_000_000},
            "001257.SZ": {"InstrumentName": "盛龙测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 280_000_000},
            "000890.SZ": {"InstrumentName": "法尔测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 210_000_000},
            "600665.SH": {"InstrumentName": "天地测试", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 260_000_000},
        }
        ticks = {
            "600241.SH": {"bidPrice": [10.34, 0], "askPrice": [10.34, 0], "bidVol": [5000, 0], "askVol": [5000, 0]},
            "002116.SZ": {"bidPrice": [10.90, 0], "askPrice": [10.90, 0], "bidVol": [8000, 0], "askVol": [8000, 0]},
            "001208.SZ": {"bidPrice": [10.37, 0], "askPrice": [10.37, 0], "bidVol": [2000, 0], "askVol": [2000, 0]},
            "001257.SZ": {"bidPrice": [10.21, 0], "askPrice": [10.21, 0], "bidVol": [4000, 0], "askVol": [4000, 0]},
            "000890.SZ": {"bidPrice": [10.55, 0], "askPrice": [10.55, 0], "bidVol": [3000, 0], "askVol": [3000, 0]},
            "600665.SH": {"bidPrice": [11.00, 0], "askPrice": [11.00, 0], "bidVol": [8000, 0], "askVol": [8000, 500]},
        }
        ctx = FakeContext(sectors={"沪深A股": list(details.keys())}, details=details, full_ticks=ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 31, 9, 24, 35)):
            QMT.init(ctx)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 31, 9, 24, 53)):
            QMT._run_stage2_topup_and_subscribe(ctx)

        # 1) 600241.SH：绝对火力型 S 级（open=+4.6%，lift=+1.2%，l1s_all_ratio=25% < 50%，但 l1s_big=627.6w >= 500w 且 l1s_net=627.6w >= 500w）
        ctx.emit("600241.SH", "l2quote", {"600241.SH": {"time": "20261231092457000", "bidPrice": [10.34], "askPrice": [10.34], "amount": 18_000_000.0}})
        ctx.emit("600241.SH", "l2order", {
            "600241.SH": [
                {"time": "20261231092459500", "entrustNo": "W1", "entrustDirection": "B", "price": 10.60, "volume": 300000},
                {"time": "20261231092459800", "entrustNo": "W2", "entrustDirection": "B", "price": 10.65, "volume": 300000},
            ]
        })
        ctx.emit("600241.SH", "l2transaction", {
            "600241.SH": [
                {"time": "20261231092500100", "tradeIndex": 1, "buyNo": "W1", "sellNo": "SW1", "tradeFlag": 2, "price": 10.46, "volume": 300000},
                {"time": "20261231092500100", "tradeIndex": 2, "buyNo": "W2", "sellNo": "SW2", "tradeFlag": 2, "price": 10.46, "volume": 300000},
            ]
        })
        ctx.emit("600241.SH", "l2quote", {"600241.SH": {"time": "20261231092501000", "open": 10.46, "lastPrice": 10.46, "amount": 25_000_000.0, "bidPrice": [10.46], "askPrice": [10.47]}})

        # 2) 002116.SZ：纯拆单 L1S_SPLIT_GT（无 >100w 单笔），top_orders 回退展示 ,MID
        orders_hc = []
        txs_hc = []
        for k in range(1, 6):
            orders_hc.append({"time": f"20261231092459{k}00", "entrustNo": f"HC{k}", "entrustDirection": "B", "price": 11.00, "volume": 50000})
            txs_hc.append({"time": "20261231092500100", "tradeIndex": 10 + k, "buyNo": f"HC{k}", "sellNo": f"HCS{k}", "tradeFlag": 2, "price": 10.95, "volume": 50000})
        ctx.emit("002116.SZ", "l2order", {"002116.SZ": orders_hc})
        ctx.emit("002116.SZ", "l2transaction", {"002116.SZ": txs_hc})
        ctx.emit("002116.SZ", "l2quote", {"002116.SZ": {"time": "20261231092501000", "open": 10.95, "lastPrice": 10.95, "amount": 20_000_000.0, "bidPrice": [10.95], "askPrice": [10.96]}})

        # 3) 001208.SZ：B 级 AT_MATCH_FILLED + 缩量高占比净买入（L1S_RATIO_SURGE，非 SELL_DOM）
        ctx.emit("001208.SZ", "l2quote", {"001208.SZ": {"time": "20261231092457000", "bidPrice": [10.37], "askPrice": [10.37], "amount": 1_800_000.0}})
        xl_orders = [{"time": "20261231092459500", "entrustNo": "XL_AT", "entrustDirection": "B", "price": 10.46, "volume": 100000}]
        xl_txs = [{"time": "20261231092500100", "tradeIndex": 20, "buyNo": "XL_AT", "sellNo": "XLS0", "tradeFlag": 2, "price": 10.46, "volume": 25000}]
        for k in range(1, 11):
            xl_orders.append({"time": f"20261231092459{k:02d}0", "entrustNo": f"XL_S{k}", "entrustDirection": "B", "price": 10.60, "volume": 22000})
            xl_txs.append({"time": "20261231092500100", "tradeIndex": 20 + k, "buyNo": f"XL_S{k}", "sellNo": f"XLS{k}", "tradeFlag": 2, "price": 10.46, "volume": 22000})
        ctx.emit("001208.SZ", "l2order", {"001208.SZ": xl_orders})
        ctx.emit("001208.SZ", "l2transaction", {"001208.SZ": xl_txs})
        ctx.emit("001208.SZ", "l2quote", {"001208.SZ": {"time": "20261231092501000", "open": 10.46, "lastPrice": 10.46, "amount": 4_200_000.0, "bidPrice": [10.46], "askPrice": [10.47]}})

        # 4) 001257.SZ：B 级 L3S_BIG_GT 但 SELL_DOM（l1s_net < 0 且 lift < 0），B 级内应排在 001208.SZ 之后
        ctx.emit("001257.SZ", "l2quote", {"001257.SZ": {"time": "20261231092457000", "bidPrice": [10.22], "askPrice": [10.22], "amount": 10_000_000.0}})
        ctx.emit("001257.SZ", "l2order", {
            "001257.SZ": [
                {"time": "20261231092457500", "entrustNo": "SL_B", "entrustDirection": "B", "price": 10.30, "volume": 150000},
                {"time": "20261231092459500", "entrustNo": "SL_S", "entrustDirection": "S", "price": 10.10, "volume": 200000},
            ]
        })
        ctx.emit("001257.SZ", "l2transaction", {
            "001257.SZ": [
                {"time": "20261231092500100", "tradeIndex": 31, "buyNo": "SL_B", "sellNo": "SLX1", "tradeFlag": 2, "price": 10.15, "volume": 150000},
                {"time": "20261231092500100", "tradeIndex": 32, "buyNo": "SLX2", "sellNo": "SL_S", "tradeFlag": 2, "price": 10.15, "volume": 200000},
            ]
        })
        ctx.emit("001257.SZ", "l2quote", {"001257.SZ": {"time": "20261231092501000", "open": 10.15, "lastPrice": 10.15, "amount": 16_000_000.0, "bidPrice": [10.15], "askPrice": [10.16]}})

        # 5) 000890.SZ：无 tag（NONE），不放宽进 A/S/B，但应打纯观测标签 L1S_RATIO_SURGE
        ctx.emit("000890.SZ", "l2quote", {"000890.SZ": {"time": "20261231092457000", "bidPrice": [10.55], "askPrice": [10.55], "amount": 2_000_000.0}})
        fr_orders = []
        fr_txs = []
        for k in range(1, 13):
            fr_orders.append({"time": f"20261231092459{k:02d}0", "entrustNo": f"FR{k}", "entrustDirection": "B", "price": 10.95, "volume": 23000})
            fr_txs.append({"time": "20261231092500100", "tradeIndex": 40 + k, "buyNo": f"FR{k}", "sellNo": f"FRS{k}", "tradeFlag": 2, "price": 10.86, "volume": 23000})
        ctx.emit("000890.SZ", "l2order", {"000890.SZ": fr_orders})
        ctx.emit("000890.SZ", "l2transaction", {"000890.SZ": fr_txs})
        ctx.emit("000890.SZ", "l2quote", {"000890.SZ": {"time": "20261231092501000", "open": 10.86, "lastPrice": 10.86, "amount": 5_000_000.0, "bidPrice": [10.86], "askPrice": [10.87]}})

        # 6) 600665.SH：曾封板开板高开 >= 7% 且轻抛压，不放宽进 A/S/B，打纯观测标签 LU_OPEN_HOLD
        ctx.emit("600665.SH", "l2order", {"600665.SH": {"time": "20261231092459500", "entrustNo": "TD_S", "entrustDirection": "S", "price": 10.70, "volume": 10000}})
        ctx.emit("600665.SH", "l2transaction", {"600665.SH": {"time": "20261231092500100", "tradeIndex": 51, "buyNo": "TDB", "sellNo": "TD_S", "tradeFlag": 2, "price": 10.72, "volume": 10000}})
        ctx.emit("600665.SH", "l2quote", {"600665.SH": {"time": "20261231092501000", "open": 10.72, "lastPrice": 10.72, "amount": 22_000_000.0, "bidPrice": [10.72], "askPrice": [10.73]}})

        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 31, 9, 26, 0)):
            results = QMT._finalize_and_report(ctx)

        by_code = {row["code"]: row for row in results}
        order = [row["code"] for row in results]

        self.assertEqual(by_code["600241.SH"]["candidate_grade"], "S")
        self.assertEqual(by_code["002116.SZ"]["candidate_grade"], "A")
        self.assertEqual(by_code["002116.SZ"]["candidate_tag"], "L1S_SPLIT_GT")
        self.assertEqual(by_code["002116.SZ"]["matched_large_details"], [])
        self.assertEqual(len(by_code["002116.SZ"]["top_order_details"]), 3)
        self.assertTrue(all(item.get("is_mid") for item in by_code["002116.SZ"]["top_order_details"]))

        # B 级内：无 SELL_DOM 的 001208.SZ 排在 SELL_DOM 的 001257.SZ 前面
        self.assertEqual(by_code["001208.SZ"]["candidate_grade"], "B")
        self.assertEqual(by_code["001257.SZ"]["candidate_grade"], "B")
        self.assertIn("SELL_DOM", by_code["001257.SZ"]["obs_flags"])
        self.assertLess(order.index("001208.SZ"), order.index("001257.SZ"))

        # 不放宽门槛：000890.SZ 与 600665.SH 仍无 A/S/B 分级，仅记录 obs 观测标签
        self.assertEqual(by_code["000890.SZ"]["candidate_grade"], "")
        self.assertIn("L1S_RATIO_SURGE", by_code["000890.SZ"]["obs_flags"])
        self.assertEqual(by_code["600665.SH"]["candidate_grade"], "")
        self.assertIn("LU_OPEN_HOLD", by_code["600665.SH"]["obs_flags"])

        rank_hc = [line for line in self.logs if "[AUCTION_WATCH_RANK]" in line and "002116.SZ" in line][0]
        self.assertIn(",MID", rank_hc)
        rank_fr = [line for line in self.logs if "[AUCTION_WATCH_RANK]" in line and "000890.SZ" in line][0]
        self.assertIn("obs=L1S_RATIO_SURGE", rank_fr)
        rank_td = [line for line in self.logs if "[AUCTION_WATCH_RANK]" in line and "600665.SH" in line][0]
        self.assertIn("obs=LU_OPEN_HOLD", rank_td)

    def test_v23_mv_range_sa_floor_and_2000w_liquidity(self):
        details = {
            "000901.SZ": {"InstrumentName": "小盘封顶", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 220_000_000},  # 22亿 -> 最高 B
            "000902.SZ": {"InstrumentName": "达标边界", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 250_000_000},  # 25亿 -> 可评 A
            "000903.SZ": {"InstrumentName": "不足两千", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 800_000_000},  # 80亿, open=1800w (to=0.225%) -> B
            "000904.SZ": {"InstrumentName": "足额两千", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 800_000_000},  # 80亿, open=2000w -> A
        }
        ticks = {
            code: {"bidPrice": [10.60, 0], "askPrice": [10.60, 0], "bidVol": [5000, 0], "askVol": [5000, 0]}
            for code in details
        }
        ctx = FakeContext(sectors={"沪深A股": list(details.keys())}, details=details, full_ticks=ticks)
        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 31, 9, 24, 35)):
            QMT.init(ctx)

        amounts = {
            "000901.SZ": 25_000_000.0,
            "000902.SZ": 20_000_000.0,
            "000903.SZ": 18_000_000.0,
            "000904.SZ": 20_000_000.0,
        }
        for idx, (code, open_amt) in enumerate(amounts.items(), 1):
            ctx.emit(code, "l2order", {code: {"time": "20261231092459500", "entrustNo": f"MV{idx}", "entrustDirection": "B", "price": 10.80, "volume": 150000}})
            ctx.emit(code, "l2transaction", {code: {"time": "20261231092500100", "tradeIndex": idx, "buyNo": f"MV{idx}", "sellNo": f"MS{idx}", "tradeFlag": 2, "price": 10.60, "volume": 150000}})
            ctx.emit(code, "l2quote", {code: {"time": "20261231092501000", "open": 10.60, "lastPrice": 10.60, "amount": open_amt, "bidPrice": [10.60], "askPrice": [10.61]}})

        with mock.patch.object(QMT, "_now_dt", return_value=dt.datetime(2026, 12, 31, 9, 26, 0)):
            results = QMT._finalize_and_report(ctx)

        by_code = {row["code"]: row for row in results}
        self.assertEqual(by_code["000901.SZ"]["candidate_grade"], "B")
        self.assertEqual(by_code["000902.SZ"]["candidate_grade"], "A")
        self.assertEqual(by_code["000903.SZ"]["candidate_grade"], "B")
        self.assertEqual(by_code["000904.SZ"]["candidate_grade"], "A")

        init_lines = [line for line in self.logs if "[AUCTION_WATCH_INIT]" in line]
        self.assertIn("min_mv=20.00yi max_mv=200.00yi sa_min_mv=25.00yi a_min_amt=2000.0w", init_lines[0])
        summary_lines = [line for line in self.logs if "[AUCTION_WATCH_SUMMARY]" in line]
        self.assertIn("static_in_mv=4", summary_lines[0])


if __name__ == "__main__":
    unittest.main()

