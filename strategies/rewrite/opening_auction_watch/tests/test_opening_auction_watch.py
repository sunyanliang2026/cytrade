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
                    "600100.SH",  # 主板，FloatVolumn 拼写，流通市值 100 亿整 -> 保留
                    "600200.SH",  # 主板，流通市值 101 亿 -> 剔除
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
                "600100.SH": {
                    "InstrumentName": "同方测试",
                    "PreClose": 20.0,
                    "UpStopPrice": 22.0,
                    "FloatVolumn": 500_000_000,  # 100 亿整
                    "InstrumentStatus": 0,
                },
                "600200.SH": {
                    "InstrumentName": "大盘测试",
                    "PreClose": 20.2,
                    "UpStopPrice": 22.22,
                    "FloatVolume": 500_000_000,  # 101 亿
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

        self.assertEqual(sorted(QMT._STATIC_UNIVERSE.keys()), ["000001.SZ", "600100.SH"])
        self.assertEqual(len(ctx.scheduled), 4)
        self.assertEqual(
            [item["name"] for item in ctx.scheduled],
            [
                "auction_watch_prewarm",
                "auction_watch_screen",
                "auction_watch_summary",
                "auction_watch_cleanup",
            ],
        )
        self.assertEqual(ctx.scheduled[2]["target_dt"], dt.datetime(2026, 12, 28, 9, 26, 0))
        self.assertEqual(ctx.scheduled[3]["target_dt"], dt.datetime(2026, 12, 28, 9, 26, 5))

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

    def test_cap_to_50_by_virtual_matched_amount(self):
        details = {}
        ticks = {}
        codes = []
        for idx in range(1, 61):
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

        self.assertEqual(len(QMT._WATCH_INSTANCES), 50)
        # 应保留 000011.SZ ~ 000060.SZ，剔除金额最小的 000001.SZ ~ 000010.SZ
        self.assertNotIn("000010.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000011.SZ", QMT._WATCH_INSTANCES)
        self.assertIn("000060.SZ", QMT._WATCH_INSTANCES)
        self.assertEqual(QMT._SCREEN_STATS["final_truncated_count"], 10)
        self.assertEqual(len(ctx.subscriptions), 150)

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
        self.assertEqual(r0["candidate_tag"], "STRICT_ABOVE_FILLED")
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
            "000301.SZ": {"InstrumentName": "正常股", "PreClose": 10.0, "UpStopPrice": 11.0, "FloatVolume": 200_000_000, "InstrumentStatus": 0},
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
        cand_lines = [line for line in self.logs if "[AUCTION_WATCH_CANDIDATES]" in line]
        self.assertEqual(len(rank_lines), 1)
        self.assertEqual(len(cand_lines), 1)
        self.assertIn("mv=20.00yi", rank_lines[0])
        self.assertIn("strict_gt_fill=160.5w(cnt=1,pct=16.1%,ord=163.5w/1)", rank_lines[0])
        self.assertIn("ord=163.5w,fill=160.5w,r=100%", rank_lines[0])
        self.assertIn("gt_fill=160.5w,ge_fill=160.5w", cand_lines[0])
        for bad_token in ("万", "亿", "笔", "占", "报", "成", "抬升", "增"):
            self.assertNotIn(bad_token, rank_lines[0])
            self.assertNotIn(bad_token, cand_lines[0])


if __name__ == "__main__":
    unittest.main()
