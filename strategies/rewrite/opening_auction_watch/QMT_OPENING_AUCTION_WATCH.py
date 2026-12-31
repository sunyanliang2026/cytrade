# coding: gbk
"""大QMT内置 Python 集合竞价分层筛选与最后1秒L2主力抢筹观察模型（v2）。

定位与约束：
1. 纯观察分析模型，不绑定交易账户，不调用任何下单/撤单接口。
2. 不读写任何本地指定文件，全部过程与汇总结果均通过 print 写入大QMT日志。
3. 数值指标与单位统一采用纯 ASCII（yi/w/pct/to/lift/hook），仅股票名保留中文，
   彻底避免大QMT日志桥按 GBK/UTF-8 混解吞掉数字首位。
4. 严格单线程事件循环设计（init / handlebar / stop + schedule_run），不创建线程，不使用 sleep。
5. 目标运行环境：大QMT 内置 Python 3.12（仅使用标准库）。

核心流程：
1. 盘前启动（init）：
   - 读取沪深主板股票，剔除 ST/*ST/退市 及 InstrumentStatus > 0（连续停牌天数）标的；
   - 按盘前昨收价 * 流通股本 <= 100 亿锁定静态底池，打印 5 只样本核对股本单位。
2. 09:24:15 预热扫描（仅测耗时，不订阅）。
3. 两阶段定池与 L2 订阅（总上限 30 只）：
   - 第一阶段（09:24:35，09:24:40 前完成）：
     锁定高开 > +5% 且非封死一字（保留涨停带未匹配卖单）的标的并立即订阅 L2。
   - 第二阶段延迟补池（09:24:53，临近最后 1 秒更准确）：
     对未订阅标的再扫一次，按优先级补满至 30 只：
       (1) 新冲上 > +5% 或刚漏出未匹配卖单的涨停股（T1B_092453）；
       (2) 最可能尾盘开板的封死一字板（LU_WATCH_092453，最多 6 个名额，按匹配额降序），
           用于捕捉“一直在涨停板、最后 1 秒开板回落又拐头”的形态；
       (3) +2% < 涨幅 <= +5% 按 09:24:53 虚拟匹配额降序补满（T2_092453），
           用于捕捉盘前潜伏、最后 1 秒偷袭拉升的标的。
4. 09:24:53 ~ 09:25:00 轨迹跟踪 + 09:24:59 ~ 09:25:00 最后 1 秒重点采样 + 09:25:00 ~ 09:26:00 延时消化尾窗：
   - 缓存 09:24:57 ~ 09:25:00 买单与卖单（允许回调延迟到达）；
   - 缓存 09:25:00 ~ 09:26:00 集合竞价逐笔成交（剔除撤单，按 tradeIndex 去重，
     同步按 buyNo 与 sellNo 聚合）；
   - 记录 09:24:53 ~ 09:25:00 盘口最低虚拟价 tail_min_price 以量化尾盘拐头 hook_pct。
5. 09:26:00 统一关联与 A/B 分级榜单输出：
   - 输出最后 1 秒单笔 >100w 溢价实成、防拆单 >=30w 溢价实成合计、全部溢价实成、
     涨停价扫货实成、平均溢价率、开盘额与竞价换手率、LU_BREAK_HOOK 尾盘拐头标记，
     以及纯观测字段 l1s_sell_fill（卖方压价实成，不参与筛选/排序）。
6. 09:26:05 自动退订全部 L2 订阅并清理定时器，确保 09:30 开盘后零干扰。
"""

import datetime as _dt
import math
import re
import time


# ======================== 策略配置区 ========================

MODEL_NAME = "OPENING_AUCTION_WATCH"
OBSERVE_ONLY = True

# 盘前主板底池筛选条件
SECTOR_CANDIDATES = ("沪深A股",)
FALLBACK_SECTORS = ("上证A股", "深证A股")
MAIN_BOARD_PREFIXES = ("000", "001", "002", "003", "600", "601", "603", "605")
MIN_FLOAT_MARKET_CAP = 2_000_000_000.0   # 20 亿元（底池下限）
MAX_FLOAT_MARKET_CAP = 20_000_000_000.0  # 200 亿元（底池上限）
UNIVERSE_SAMPLE_LOG_COUNT = 5

# 两阶段竞价筛选条件
TIER1_MIN_OPEN_GAIN = 0.05  # 第一梯队：严格大于 +5%
MIN_OPEN_GAIN = TIER1_MIN_OPEN_GAIN  # 兼容旧常量名
TIER2_MIN_OPEN_GAIN = 0.02  # 第二梯队补池下限：严格大于 +2%
EXCLUDE_LOCKED_LIMIT_UP = True  # 第一阶段剔除封死一字，第二阶段按小配额纳观
KEEP_LIMIT_UP_WITH_UNMATCHED_SELL = True  # 保留涨停价但仍有未匹配卖单（可能开板）
MAX_WATCH_STOCKS = 35
MAX_LOCKED_LIMIT_UP_WATCH = 3   # 第二阶段最多为封死一字预留 3 个名额抓尾盘开板拐头
FULL_TICK_BATCH_SIZE = 500
L2_SUBSCRIBE_PERIODS = ("l2quote", "l2order", "l2transaction")

# 最后 1 秒 / 3 秒大单与防拆单统计口径
LARGE_ORDER_MIN_AMOUNT = 1_000_000.0        # 单笔大单：严格大于 100 万
MID_ORDER_MIN_AMOUNT = 300_000.0            # 防拆单中大单：单笔 >= 30 万
SPLIT_ORDER_TOTAL_MIN_AMOUNT = 2_000_000.0  # 拆单/涨停扫货触发线：最后 1 秒合计实成 >= 200 万
TOP_MATCHED_ORDERS_PER_STOCK = 3

# A/B 精选分级参考线（仅用于日志分级高亮，不隐藏完整榜单）
GRADE_A_MIN_FLOAT_MARKET_CAP = 2_500_000_000.0  # S/A 级流通市值下限：>= 25 亿元
GRADE_A_MIN_OPEN_AMOUNT = 20_000_000.0  # 2000 万
GRADE_A_MIN_TURNOVER = 0.003            # 0.30% 竞价换手率
GRADE_A_MIN_FINAL_GAIN = 0.045          # 最终开盘涨幅 >= +4.5%
GRADE_S_MIN_L1S_ALL_RATIO = 0.50        # S 级：最后 1 秒溢价买入实成 >= 开盘额 50%
GRADE_S_MIN_LIFT_PCT = 1.5              # S 级：最后 3 秒抬升 >= +1.5%（且最终涨幅 >= +5%）
GRADE_S_MIN_FINAL_GAIN = 0.05
GRADE_S_MIN_L1S_BIG_AMOUNT = 5_000_000.0  # S 级绝对火力：最后 1 秒单笔大单溢价实成 >= 500 万
GRADE_S_MIN_L1S_NET_AMOUNT = 5_000_000.0  # S 级绝对火力：最后 1 秒净抢筹 >= 500 万
SNEAK_UP_MAX_SCREEN_GAIN = 0.05         # SNEAK_UP：筛选时涨幅 < +5% 而最终涨幅 >= +5%

# 纯观测标签参考线（不放宽 A/S/B 门槛，不扩大精选候选数量）
OBS_RATIO_SURGE_MIN_RATIO = 0.50        # 最后 1 秒溢价买入实成 >= 开盘额 50%
OBS_RATIO_SURGE_MIN_LIFT_PCT = 0.5      # 最后 3 秒抬升 >= +0.5%
OBS_RATIO_SURGE_MIN_OPEN_AMOUNT = 3_000_000.0  # 开盘额 >= 300 万
OBS_LU_OPEN_HOLD_MIN_GAIN = 0.07        # 曾封板尾盘开板后仍高开 >= +7%
OBS_LU_OPEN_HOLD_MAX_SELL_AMOUNT = 1_000_000.0  # 最后 1 秒主动卖压 <= 100 万
OBS_LU_OPEN_HOLD_MAX_SELL_RATIO = 0.05  # 且 <= 开盘额 5%

# 关键时间节点（本地交易日时钟）
PREWARM_SCAN_HMS = (9, 24, 15)
STAGE1_SCREEN_HMS = (9, 24, 35)
FINAL_SCREEN_HMS = STAGE1_SCREEN_HMS  # 兼容旧常量名
STAGE1_DEADLINE_HMS = (9, 24, 40)
SCREEN_DEADLINE_HMS = STAGE1_DEADLINE_HMS
STAGE2_TOPUP_HMS = (9, 24, 53)
STAGE2_DEADLINE_HMS = (9, 24, 57)

TAIL_TRACK_START_SECONDS = 9 * 3600 + 24 * 60 + 53.0    # 09:24:53.000
FINAL_WINDOW_START_SECONDS = 9 * 3600 + 24 * 60 + 57.0  # 09:24:57.000（最后 3 秒）
FINAL_1S_START_SECONDS = 9 * 3600 + 24 * 60 + 59.0      # 09:24:59.000（最后 1 秒）
FINAL_WINDOW_END_SECONDS = 9 * 3600 + 25 * 60 + 0.0     # 09:25:00.000
AUCTION_TX_START_SECONDS = 9 * 3600 + 25 * 60 + 0.0     # 09:25:00.000
AUCTION_TX_END_SECONDS = 9 * 3600 + 26 * 60 + 0.0       # 09:26:00.000
SUMMARY_HMS = (9, 26, 0)
CLEANUP_HMS = (9, 26, 5)
AUTO_UNSUBSCRIBE_AFTER_SUMMARY = True

# 精度与容错常量
GAIN_EPSILON = 1e-9
PRICE_EPSILON = 1e-6
AMOUNT_EPSILON = 1e-6
MAX_ORDER_KEY_DEDUP = 50000
MAX_TX_KEY_DEDUP = 50000


# ======================== 运行时状态（全部放在模块自有容器中） ========================

_C = None
_DAY = ""
_TIMERS = {}
_SUBSCRIPTIONS = []
_SUB_SUCCESS = 0
_SUB_FAILED = 0

_STATIC_UNIVERSE = {}   # code -> static metadata dict
_NAME_MAP = {}          # code -> Chinese stock name
_WATCH_INSTANCES = {}   # code -> per-stock runtime observation dict
_SCREEN_STATS = {}      # funnel counters & screening diagnostics

_PREWARM_DONE = False
_SCREEN_DONE = False
_STAGE2_DONE = False
_SUMMARY_DONE = False
_CLEANUP_DONE = False
_FIELD_SAMPLES_LOGGED = {"l2order": False, "l2transaction": False}

_CALLBACK_COUNTS = {"l2quote": 0, "l2order": 0, "l2transaction": 0}
_STOCK_CODE_RE = re.compile(r"\b(\d{6}\.(?:SH|SZ))\b")


# ======================== 基础时间与字段解析工具 ========================

def _now_dt():
    return _dt.datetime.now()


def _now_epoch():
    return time.time()


def _hms_to_seconds(hms):
    return hms[0] * 3600.0 + hms[1] * 60.0 + float(hms[2])


def _dt_to_seconds(stamp):
    return (
        stamp.hour * 3600.0
        + stamp.minute * 60.0
        + stamp.second
        + stamp.microsecond / 1_000_000.0
    )


def _today_target_dt(hms, base_dt=None):
    base = base_dt or _now_dt()
    return base.replace(hour=hms[0], minute=hms[1], second=hms[2], microsecond=0)


def _format_hms_ms(seconds):
    if seconds is None:
        return "n/a"
    total_ms = int(round(max(0.0, float(seconds)) * 1000.0))
    hour = (total_ms // 3600000) % 24
    minute = (total_ms % 3600000) // 60000
    second = (total_ms % 60000) // 1000
    ms = total_ms % 1000
    return "%02d:%02d:%02d.%03d" % (hour, minute, second, ms)


def _format_yi(amount):
    if amount is None:
        return "n/a"
    return "%.2fyi" % (float(amount) / 100_000_000.0)


def _format_wan(amount):
    if amount is None:
        return "n/a"
    return "%.1fw" % (float(amount) / 10_000.0)


def _safe_float(value, allow_zero=False):
    try:
        num = float(value)
        if not math.isfinite(num):
            return None
        if allow_zero:
            return num if num >= 0.0 else None
        return num if num > 0.0 else None
    except Exception:
        return None


def _field(obj, *names):
    if isinstance(obj, dict):
        for name in names:
            if name in obj and obj[name] not in (None, ""):
                return obj[name]
    else:
        for name in names:
            try:
                value = getattr(obj, name)
                if value not in (None, ""):
                    return value
            except Exception:
                pass
    return None


def _stock_code(code):
    text = str(code or "").strip().upper()
    if not text:
        return ""
    if "." in text:
        head, tail = text.split(".", 1)
        if head.isdigit() and len(head) == 6 and tail in ("SH", "SZ"):
            return "%s.%s" % (head, tail)
        return text
    if text.isdigit() and len(text) == 6:
        suffix = ".SH" if text.startswith(("5", "6", "9")) else ".SZ"
        return text + suffix
    return text


def _is_main_board(code):
    normalized = _stock_code(code)
    if len(normalized) != 9 or not normalized.endswith((".SH", ".SZ")):
        return False
    digits = normalized[:6]
    if normalized.endswith(".SH"):
        return digits.startswith(("600", "601", "603", "605"))
    return digits.startswith(("000", "001", "002", "003"))


def _is_excluded_name(name):
    text = str(name or "").strip().upper().replace(" ", "")
    if not text:
        return False
    return ("ST" in text) or ("退" in text)


def _is_explicitly_suspended(detail):
    status = _field(detail, "InstrumentStatus", "instrumentStatus", "status")
    if status is not None:
        # 光大 QMT 实测 InstrumentStatus > 0 表示连续停牌天数（0 为正常，-1 交由盘口过滤）
        try:
            status_num = float(status)
            if math.isfinite(status_num) and status_num > 0.0:
                return True
        except Exception:
            pass
        text = str(status).strip().upper()
        if text in ("SUSPENDED", "HALT", "HALTED", "PAUSE", "停牌"):
            return True
    is_suspended = _field(detail, "IsSuspended", "isSuspended", "suspended")
    if isinstance(is_suspended, bool):
        return is_suspended
    if is_suspended is not None and str(is_suspended).strip().upper() in ("1", "TRUE", "YES"):
        return True
    return False


def _normalize_order_id(value):
    if value is None:
        return ""
    text = str(value).strip()
    if not text:
        return ""
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    if text.isdigit():
        return text.lstrip("0")  # 全 0 视作无效编号，避免误匹配
    return text


def _round_half_up_2(value):
    return math.floor(float(value) * 100.0 + 0.5) / 100.0


def _stock_label(code, inst=None):
    normalized = _stock_code(code)
    name = ""
    if inst:
        name = str(inst.get("name") or "").strip()
    if not name:
        name = str(_NAME_MAP.get(normalized) or "").strip()
    if not name:
        static_item = _STATIC_UNIVERSE.get(normalized)
        if static_item:
            name = str(static_item.get("name") or "").strip()
    return "%s(%s)" % (normalized, name or "未命名")


def _log(message):
    text = str(message)

    def _add_name(match):
        code = match.group(1)
        if text[match.end():].startswith("("):
            return code
        return _stock_label(code)

    text = _STOCK_CODE_RE.sub(_add_name, text)
    line = "%s [%s] %s" % (
        _now_dt().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        MODEL_NAME,
        text,
    )
    try:
        print(line)
    except Exception:
        pass


def _event_seconds(value):
    """解析 QMT 时间字段为当日零点起的秒数（保留毫秒）。"""
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        return _dt_to_seconds(value)
    text = str(value).strip()
    if not text:
        return None
    if ":" in text:
        parts = text.split(" ")[-1].split(":")
        if len(parts) == 3:
            try:
                hour = int(parts[0])
                minute = int(parts[1])
                sec_float = float(parts[2])
                if 0 <= hour <= 23 and 0 <= minute <= 59 and 0.0 <= sec_float < 60.0:
                    return hour * 3600.0 + minute * 60.0 + sec_float
            except Exception:
                return None

    integer, dot, fraction = text.partition(".")
    digits = "".join(ch for ch in integer if ch.isdigit())
    frac_digits = "".join(ch for ch in fraction if ch.isdigit()) if dot else ""

    if len(digits) == 10:
        try:
            frac = float("0." + frac_digits) if frac_digits else 0.0
            return _dt_to_seconds(_dt.datetime.fromtimestamp(int(digits) + frac))
        except Exception:
            return None
    if len(digits) == 13:
        try:
            return _dt_to_seconds(_dt.datetime.fromtimestamp(int(digits) / 1000.0))
        except Exception:
            return None

    if len(digits) >= 14:
        hhmmss = digits[8:14]
        extra = digits[14:] + frac_digits
    elif len(digits) == 9:
        hhmmss = digits[:6]
        extra = digits[6:] + frac_digits
    elif len(digits) == 8 and digits.startswith("9"):
        hhmmss = "0" + digits[:5]
        extra = digits[5:] + frac_digits
    elif len(digits) == 5:
        hhmmss = "0" + digits
        extra = frac_digits
    elif len(digits) >= 6:
        hhmmss = digits[:6] if digits.startswith("0") else digits[-6:]
        extra = (digits[6:] if digits.startswith("0") else "") + frac_digits
    else:
        return None

    try:
        hour = int(hhmmss[:2])
        minute = int(hhmmss[2:4])
        second = int(hhmmss[4:6])
        if hour > 23 or minute > 59 or second > 59:
            return None
        ms = int((extra + "000")[:3]) if extra else 0
        return hour * 3600.0 + minute * 60.0 + second + ms / 1000.0
    except Exception:
        return None


def _event_day(value):
    if value is None:
        return ""
    if isinstance(value, _dt.datetime):
        return value.strftime("%Y%m%d")
    text = str(value).strip()
    integer = text.split(".", 1)[0]
    digits = "".join(ch for ch in integer if ch.isdigit())
    if len(digits) == 10:
        try:
            return _dt.datetime.fromtimestamp(int(digits)).strftime("%Y%m%d")
        except Exception:
            return ""
    if len(digits) == 13:
        try:
            return _dt.datetime.fromtimestamp(int(digits) / 1000.0).strftime("%Y%m%d")
        except Exception:
            return ""
    if len(digits) >= 14:
        return digits[:8]
    return ""


def _iter_payload_records(code, payload):
    """兼容单条 dict 与批量 list 两种回调结构。"""
    if payload is None:
        return []
    target = payload
    if isinstance(payload, dict) and code in payload:
        target = payload.get(code)
    if isinstance(target, list):
        return [item for item in target if isinstance(item, dict)]
    if isinstance(target, dict):
        return [target]
    return []


def _quote_level(raw, index=0):
    if isinstance(raw, (list, tuple)):
        if len(raw) > index:
            return _safe_float(raw[index], allow_zero=True)
        return None
    if index == 0:
        return _safe_float(raw, allow_zero=True)
    return None


def _is_cancel_order(source):
    direction = str(
        _field(source, "entrustDirection", "entrust_direction", "direction", "side") or ""
    ).strip().upper()
    if direction in ("3", "4", "C", "CANCEL", "CANCELLED", "CANCEL_BUY", "CANCEL_SELL", "撤单"):
        return True
    order_type = str(
        _field(source, "entrustType", "entrust_type", "orderType", "order_type") or ""
    ).strip().upper()
    if order_type in ("D", "CANCEL", "CANCELLED", "撤单"):
        return True
    return False


def _is_buy_order(source):
    if _is_cancel_order(source):
        return False
    direction = str(
        _field(source, "entrustDirection", "entrust_direction", "direction", "side") or ""
    ).strip().upper()
    return direction in ("B", "BUY", "1", "49", "买", "买入")


def _is_sell_order(source):
    if _is_cancel_order(source):
        return False
    direction = str(
        _field(source, "entrustDirection", "entrust_direction", "direction", "side") or ""
    ).strip().upper()
    return direction in ("S", "SELL", "2", "50", "卖", "卖出")


def _is_cancel_transaction(source):
    trade_flag = str(
        _field(source, "tradeFlag", "trade_flag", "flag", "execType") or ""
    ).strip().upper()
    if trade_flag in ("3", "4", "C", "CANCEL", "CANCELLED", "撤单"):
        return True
    side = str(_field(source, "side", "bsFlag") or "").strip().upper()
    if side in ("CANCEL", "CANCEL_BUY", "CANCEL_SELL", "C"):
        return True
    return False


def _order_amount(price, volume, reported_amount=None):
    amt = _safe_float(reported_amount)
    if amt:
        return amt
    p = _safe_float(price)
    v = _safe_float(volume)
    return (p * v) if (p and v) else 0.0


def _parse_auction_book(source, pre_close=None):
    """解析集合竞价盘口，返回统一结构。"""
    bid_prices = _field(source, "bidPrice", "bid_price")
    ask_prices = _field(source, "askPrice", "ask_price")
    bid_vols = _field(source, "bidVol", "bidVolume", "bid_vol")
    ask_vols = _field(source, "askVol", "askVolume", "ask_vol")

    bid1 = _quote_level(bid_prices, 0)
    if bid1 is None:
        bid1 = _safe_float(_field(source, "bid1", "bidPrice1"), allow_zero=True)
    ask1 = _quote_level(ask_prices, 0)
    if ask1 is None:
        ask1 = _safe_float(_field(source, "ask1", "askPrice1"), allow_zero=True)

    bid_vol1 = _quote_level(bid_vols, 0)
    if bid_vol1 is None:
        bid_vol1 = _safe_float(_field(source, "bidVol1", "bid1_volume"), allow_zero=True) or 0.0
    ask_vol1 = _quote_level(ask_vols, 0)
    if ask_vol1 is None:
        ask_vol1 = _safe_float(_field(source, "askVol1", "ask1_volume"), allow_zero=True) or 0.0

    bid_vol2 = _quote_level(bid_vols, 1)
    if bid_vol2 is None:
        bid_vol2 = _safe_float(_field(source, "bidVol2", "bid2_volume"), allow_zero=True) or 0.0
    ask_vol2 = _quote_level(ask_vols, 1)
    if ask_vol2 is None:
        ask_vol2 = _safe_float(_field(source, "askVol2", "ask2_volume"), allow_zero=True) or 0.0

    last_price = _safe_float(_field(source, "lastPrice", "last", "price", "close"))
    open_price = _safe_float(_field(source, "open", "openPrice"))
    raw_amount = _safe_float(_field(source, "amount", "turnover"), allow_zero=True) or 0.0
    raw_volume = _safe_float(_field(source, "volume", "pvolume"), allow_zero=True) or 0.0

    same_price_book = bool(
        bid1 and ask1 and bid1 > 0.0 and ask1 > 0.0 and abs(bid1 - ask1) <= PRICE_EPSILON
    )
    bid_only_book = bool(bid1 and bid1 > 0.0 and (not ask1 or ask1 <= 0.0))

    if same_price_book:
        virtual_price = bid1
        matched_lots = min(bid_vol1, ask_vol1)
        matched_amount = virtual_price * matched_lots * 100.0
        unmatched_buy_lots = bid_vol2
        unmatched_sell_lots = ask_vol2
        book_mode = "same_price_auction"
    elif bid_only_book:
        virtual_price = bid1
        matched_lots = 0.0
        matched_amount = 0.0
        unmatched_buy_lots = bid_vol1 + bid_vol2
        unmatched_sell_lots = 0.0
        book_mode = "bid_only_auction"
    else:
        virtual_price = open_price or last_price or (bid1 if bid1 and bid1 > 0.0 else None)
        matched_lots = 0.0
        matched_amount = raw_amount
        unmatched_buy_lots = bid_vol1
        unmatched_sell_lots = ask_vol1
        book_mode = "post_match_or_fallback"

    gain = None
    if virtual_price and pre_close and pre_close > 0.0:
        gain = virtual_price / pre_close - 1.0

    return {
        "virtual_price": virtual_price,
        "open_price": open_price,
        "last_price": last_price,
        "bid1": bid1 or 0.0,
        "ask1": ask1 or 0.0,
        "bid_vol1": bid_vol1,
        "ask_vol1": ask_vol1,
        "matched_lots": matched_lots,
        "matched_amount": matched_amount,
        "unmatched_buy_lots": unmatched_buy_lots,
        "unmatched_sell_lots": unmatched_sell_lots,
        "unmatched_buy_amount": (virtual_price * unmatched_buy_lots * 100.0) if virtual_price else 0.0,
        "unmatched_sell_amount": (virtual_price * unmatched_sell_lots * 100.0) if virtual_price else 0.0,
        "raw_amount": raw_amount,
        "raw_volume": raw_volume,
        "same_price_book": same_price_book,
        "bid_only_book": bid_only_book,
        "book_mode": book_mode,
        "gain": gain,
    }


def _classify_screen_candidate(static_item, tick_payload):
    """对单只静态底池股票进行分档分类。

    返回 (bucket, book)，bucket 取值：
      - "no_auction_price"
      - "gain_le_tier2"       (<= +2%)
      - "tier2"               (+2% < gain <= +5%)
      - "tier1"               (gain > +5% 且非封死一字，含涨停带未匹配卖单)
      - "locked_limit_up"     (涨停价且无未匹配卖单)
    """
    pre_close = static_item["pre_close"]
    limit_up = static_item["limit_up"]
    book = _parse_auction_book(tick_payload, pre_close=pre_close)
    virtual_price = book["virtual_price"]
    gain = book["gain"]

    if not virtual_price or gain is None:
        return "no_auction_price", book

    at_limit_up = bool(limit_up and virtual_price >= limit_up - PRICE_EPSILON)
    has_unmatched_sell = bool(book["unmatched_sell_lots"] > 0.0)
    book["at_limit_up"] = at_limit_up
    book["limit_up_open_risk"] = bool(at_limit_up and has_unmatched_sell)
    book["is_locked_limit_up"] = bool(at_limit_up and not has_unmatched_sell)

    if gain <= TIER2_MIN_OPEN_GAIN + GAIN_EPSILON:
        return "gain_le_tier2", book
    if gain <= TIER1_MIN_OPEN_GAIN + GAIN_EPSILON:
        return "tier2", book
    if book["is_locked_limit_up"] and EXCLUDE_LOCKED_LIMIT_UP:
        return "locked_limit_up", book
    return "tier1", book


def _evaluate_screen_candidate(static_item, tick_payload):
    """第一阶段（> +5% 且非封死一字）筛选兼容辅助函数。"""
    bucket, book = _classify_screen_candidate(static_item, tick_payload)
    if bucket == "tier1":
        return True, "selected", book
    if bucket in ("gain_le_tier2", "tier2"):
        return False, "gain_le_5pct", book
    return False, bucket, book


# ======================== 盘前静态底池构建 ========================

def _fetch_sector_codes(C):
    getter = getattr(C, "get_stock_list_in_sector", None)
    if not callable(getter):
        _log("[AUCTION_WATCH_ERROR] ContextInfo missing get_stock_list_in_sector")
        return []
    for sector in SECTOR_CANDIDATES:
        try:
            codes = list(getter(sector) or [])
            if codes:
                _log("[AUCTION_WATCH_SECTOR] sector=%s raw_count=%d" % (sector, len(codes)))
                return codes
        except Exception as exc:
            _log("[AUCTION_WATCH_SECTOR_FAIL] sector=%s error=%r" % (sector, exc))

    merged = []
    seen = set()
    for sector in FALLBACK_SECTORS:
        try:
            codes = list(getter(sector) or [])
            for raw_code in codes:
                code = _stock_code(raw_code)
                if code and code not in seen:
                    seen.add(code)
                    merged.append(code)
            _log("[AUCTION_WATCH_SECTOR_FALLBACK] sector=%s count=%d" % (sector, len(codes)))
        except Exception as exc:
            _log("[AUCTION_WATCH_SECTOR_FAIL] sector=%s error=%r" % (sector, exc))
    return merged


def _get_instrument_detail(C, code):
    getter = getattr(C, "get_instrument_detail", None) or getattr(C, "get_instrumentdetail", None)
    if not callable(getter):
        return {}
    try:
        return getter(code) or {}
    except Exception:
        return {}


def _build_static_universe(C):
    """盘前锁定：主板 + 非ST/退市/停牌 + 盘前流通市值 20~200 亿。"""
    started = time.monotonic()
    _STATIC_UNIVERSE.clear()
    _NAME_MAP.clear()

    raw_codes = _fetch_sector_codes(C)
    main_board_codes = []
    seen = set()
    for raw_code in raw_codes:
        code = _stock_code(raw_code)
        if code and code not in seen and _is_main_board(code):
            seen.add(code)
            main_board_codes.append(code)

    drop_reasons = {
        "st_or_delist": 0,
        "suspended": 0,
        "missing_pre_close": 0,
        "missing_float_vol": 0,
        "mv_below_min": 0,
        "mv_over_max": 0,
    }
    status_counts = {}
    samples = []

    for code in main_board_codes:
        detail = _get_instrument_detail(C, code)
        if not isinstance(detail, dict) or not detail:
            drop_reasons["missing_pre_close"] += 1
            continue

        name = str(_field(detail, "InstrumentName", "stockName", "name") or "").strip()
        if name:
            _NAME_MAP[code] = name

        raw_status = _field(detail, "InstrumentStatus", "instrumentStatus", "status")
        status_key = "none" if raw_status is None else str(raw_status).strip()
        status_counts[status_key] = status_counts.get(status_key, 0) + 1

        if _is_excluded_name(name):
            drop_reasons["st_or_delist"] += 1
            continue
        if _is_explicitly_suspended(detail):
            drop_reasons["suspended"] += 1
            continue

        pre_close = _safe_float(_field(detail, "PreClose", "lastClose", "preClose"))
        if not pre_close:
            drop_reasons["missing_pre_close"] += 1
            continue

        float_volume = _safe_float(
            _field(detail, "FloatVolume", "FloatVolumn", "floatVolume", "floatVolumn")
        )
        if not float_volume:
            drop_reasons["missing_float_vol"] += 1
            continue

        float_mv = float_volume * pre_close
        limit_up = _safe_float(_field(detail, "UpStopPrice", "upLimit", "limitUp"))
        if not limit_up:
            limit_up = _round_half_up_2(pre_close * 1.10)

        if len(samples) < UNIVERSE_SAMPLE_LOG_COUNT:
            samples.append(
                "%s [pre=%.2f,float_vol=%.0f,mv=%s,up=%.2f,status=%s]"
                % (
                    _stock_label(code, {"name": name}),
                    pre_close,
                    float_volume,
                    _format_yi(float_mv),
                    limit_up,
                    status_key,
                )
            )

        if float_mv < MIN_FLOAT_MARKET_CAP - AMOUNT_EPSILON:
            drop_reasons["mv_below_min"] += 1
            continue
        if float_mv > MAX_FLOAT_MARKET_CAP + AMOUNT_EPSILON:
            drop_reasons["mv_over_max"] += 1
            continue

        _STATIC_UNIVERSE[code] = {
            "code": code,
            "name": name or "未命名",
            "pre_close": pre_close,
            "limit_up": limit_up,
            "float_volume": float_volume,
            "float_mv": float_mv,
        }

    elapsed_ms = (time.monotonic() - started) * 1000.0
    _SCREEN_STATS["raw_sector_count"] = len(raw_codes)
    _SCREEN_STATS["main_board_count"] = len(main_board_codes)
    _SCREEN_STATS["static_universe_count"] = len(_STATIC_UNIVERSE)
    _SCREEN_STATS["static_drop_reasons"] = dict(drop_reasons)

    _log(
        "[AUCTION_WATCH_UNIVERSE] raw=%d main_board=%d static_in_mv=%d "
        "drops=%s status_dist=%s elapsed_ms=%.1f"
        % (
            len(raw_codes),
            len(main_board_codes),
            len(_STATIC_UNIVERSE),
            ",".join("%s=%d" % item for item in sorted(drop_reasons.items())),
            ",".join("%s=%d" % item for item in sorted(status_counts.items())),
            elapsed_ms,
        )
    )
    if samples:
        _log("[AUCTION_WATCH_FLOAT_SAMPLE] %s" % " | ".join(samples))
    return len(_STATIC_UNIVERSE)


# ======================== 竞价批量快照与两阶段定池 ========================

def _fetch_full_ticks_batched(C, codes, batch_size=FULL_TICK_BATCH_SIZE):
    getter = getattr(C, "get_full_tick", None)
    if not callable(getter):
        _log("[AUCTION_WATCH_ERROR] ContextInfo missing get_full_tick")
        return {}
    result = {}
    step = max(1, int(batch_size or 500))
    for offset in range(0, len(codes), step):
        chunk = codes[offset : offset + step]
        try:
            batch = getter(chunk) or {}
            if isinstance(batch, dict):
                for key, value in batch.items():
                    norm = _stock_code(key)
                    if norm and isinstance(value, dict):
                        result[norm] = value
        except Exception as exc:
            _log(
                "[AUCTION_WATCH_FULL_TICK_FAIL] offset=%d size=%d error=%r"
                % (offset, len(chunk), exc)
            )
    return result


def _scan_codes_bucketed(C, codes, tag="stage1"):
    started = time.monotonic()
    ticks = _fetch_full_ticks_batched(C, codes)
    tick_ms = (time.monotonic() - started) * 1000.0

    buckets = {
        "tier1": [],
        "locked_limit_up": [],
        "tier2": [],
    }
    counts = {
        "missing_tick": 0,
        "no_auction_price": 0,
        "gain_le_tier2": 0,
        "tier2": 0,
        "tier1": 0,
        "tier1_limit_up_open_risk": 0,
        "locked_limit_up": 0,
    }

    for code in codes:
        static_item = _STATIC_UNIVERSE[code]
        tick_payload = ticks.get(code)
        if not tick_payload:
            counts["missing_tick"] += 1
            continue
        bucket, book = _classify_screen_candidate(static_item, tick_payload)
        counts[bucket] = counts.get(bucket, 0) + 1
        if bucket in buckets:
            if bucket == "tier1" and book.get("limit_up_open_risk"):
                counts["tier1_limit_up_open_risk"] += 1
            buckets[bucket].append({
                "code": code,
                "static": static_item,
                "book": book,
            })

    buckets["tier1"].sort(
        key=lambda item: (
            -float(item["book"].get("matched_amount") or 0.0),
            -float(item["book"].get("gain") or 0.0),
            item["code"],
        )
    )
    # 封死一字板按已匹配额高、未匹配买单薄优先（最容易尾盘松动开板）
    buckets["locked_limit_up"].sort(
        key=lambda item: (
            -float(item["book"].get("matched_amount") or 0.0),
            float(item["book"].get("unmatched_buy_amount") or 0.0),
            item["code"],
        )
    )
    buckets["tier2"].sort(
        key=lambda item: (
            -float(item["book"].get("matched_amount") or 0.0),
            -float(item["book"].get("gain") or 0.0),
            item["code"],
        )
    )

    total_ms = (time.monotonic() - started) * 1000.0
    _log(
        "[AUCTION_WATCH_SCAN_%s] scanned=%d ticks=%d tier1=%d(risk_lu=%d) "
        "locked_lu=%d tier2=%d tick_ms=%.1f total_ms=%.1f"
        % (
            tag.upper(),
            len(codes),
            len(ticks),
            counts["tier1"],
            counts["tier1_limit_up_open_risk"],
            counts["locked_limit_up"],
            counts["tier2"],
            tick_ms,
            total_ms,
        )
    )
    return buckets, counts, total_ms


def _new_watch_instance(candidate, pool_tier="T1_092435", screen_sec=None):
    static_item = candidate["static"]
    book = candidate["book"]
    code = candidate["code"]
    at_limit_up = bool(book.get("at_limit_up"))
    initial_tail_min = (
        book["virtual_price"]
        if (screen_sec is not None and screen_sec >= TAIL_TRACK_START_SECONDS - PRICE_EPSILON)
        else None
    )
    return {
        "code": code,
        "name": static_item["name"],
        "pre_close": static_item["pre_close"],
        "limit_up": static_item["limit_up"],
        "float_volume": static_item["float_volume"],
        "float_mv": static_item["float_mv"],
        "pool_tier": pool_tier,
        "screen_price": book["virtual_price"],
        "screen_gain": book["gain"],
        "screen_matched_amount": book["matched_amount"],
        "screen_unmatched_sell_lots": book["unmatched_sell_lots"],
        "screen_unmatched_sell_amount": book["unmatched_sell_amount"],
        "screen_limit_up_open_risk": bool(book.get("limit_up_open_risk")),
        "screen_was_locked_lu": bool(book.get("is_locked_limit_up")),
        "ever_at_limit_up": at_limit_up,
        "tail_min_price": initial_tail_min,
        "tail_min_sec": screen_sec if initial_tail_min is not None else None,
        "sub_ids": [],
        "sub_periods": {},
        # 回调计数与延迟统计
        "quote_callbacks": 0,
        "order_callbacks": 0,
        "order_before_window": 0,
        "order_after_window": 0,
        "tx_callbacks": 0,
        "tx_cancel_ignored": 0,
        "tx_outside_window": 0,
        "max_order_delay_ms": None,
        "max_tx_delay_ms": None,
        # l2quote 盘口关键时间点
        "quote_pre_3s": None,      # (event_sec, book) 最新 <= 09:24:57.000
        "quote_first_in_3s": None, # (event_sec, book) 若缺 09:24:57 前盘口，取 3s 内最早
        "quote_pre_1s": None,      # (event_sec, book) 最新 <= 09:24:59.000
        "quote_end_3s": None,      # (event_sec, book) 最新同价盘口 <= 09:25:00.000
        "quote_final": None,       # (event_sec, book) 09:25:00 ~ 09:26:00 最终撮合盘口
        # 最后 3 秒买方与卖方委托（09:24:57.000 ~ 09:25:00.000）
        "last3s_buy_orders": [],
        "last3s_buy_by_no": {},
        "last3s_sell_orders": [],
        "seen_order_keys": set(),
        # 09:25 集合竞价逐笔成交（09:25:00.000 ~ 09:26:00.000）
        "auction_tx_by_buy_no": {},   # buy_no -> {"volume": float, "amount": float, "count": int}
        "auction_tx_by_sell_no": {},  # sell_no -> {"volume": float, "amount": float, "count": int}
        "seen_tx_keys": set(),
        "auction_tx_total_volume": 0.0,
        "auction_tx_total_amount": 0.0,
        "auction_tx_count": 0,
        "auction_tx_price": None,
        "sample_buy_no": "",
        "sample_entrust_no": "",
    }


def _subscribe_period(C, inst, period):
    global _SUB_SUCCESS, _SUB_FAILED
    code = inst["code"]
    if period == "l2order":
        callback = lambda data, c=code: _handle_l2order(c, data)
    elif period == "l2transaction":
        callback = lambda data, c=code: _handle_l2transaction(c, data)
    else:
        callback = lambda data, c=code: _handle_l2quote(c, data)
    try:
        sub_id = C.subscribe_quote(
            code,
            period=period,
            dividend_type="follow",
            result_type="dict",
            callback=callback,
        )
        if sub_id and sub_id > 0:
            _SUB_SUCCESS += 1
            _SUBSCRIPTIONS.append(sub_id)
            inst["sub_ids"].append(sub_id)
            inst["sub_periods"][sub_id] = period
            return sub_id
        _SUB_FAILED += 1
        _log("[AUCTION_WATCH_SUB_FAIL] code=%s period=%s ret=%r" % (code, period, sub_id))
    except Exception as exc:
        _SUB_FAILED += 1
        _log("[AUCTION_WATCH_SUB_FAIL] code=%s period=%s error=%r" % (code, period, exc))
    return None


def _run_prewarm_scan(C):
    global _PREWARM_DONE
    if _PREWARM_DONE or _SCREEN_DONE:
        return
    _PREWARM_DONE = True
    _scan_codes_bucketed(C, sorted(_STATIC_UNIVERSE.keys()), tag="prewarm")


def _run_final_screen_and_subscribe(C):
    """第一阶段定池（09:24:35）：保送 > +5% 且非封死一字标的并订阅 L2。"""
    global _SCREEN_DONE
    if _SCREEN_DONE:
        return
    _SCREEN_DONE = True
    buckets, counts, scan_ms = _scan_codes_bucketed(
        C, sorted(_STATIC_UNIVERSE.keys()), tag="stage1"
    )
    matched = buckets["tier1"]
    truncated_count = max(0, len(matched) - MAX_WATCH_STOCKS)
    cutoff_amount = 0.0
    selected = matched[:MAX_WATCH_STOCKS]
    if truncated_count > 0 and selected:
        cutoff_amount = float(selected[-1]["book"].get("matched_amount") or 0.0)

    _WATCH_INSTANCES.clear()
    now_dt = _now_dt()
    now_sec = _dt_to_seconds(now_dt)
    sub_started = time.monotonic()
    for item in selected:
        inst = _new_watch_instance(item, pool_tier="T1_092435", screen_sec=now_sec)
        _WATCH_INSTANCES[inst["code"]] = inst
        for period in L2_SUBSCRIBE_PERIODS:
            _subscribe_period(C, inst, period)
    sub_ms = (time.monotonic() - sub_started) * 1000.0

    _SCREEN_STATS["final_matched_count"] = len(matched)
    _SCREEN_STATS["stage1_selected_count"] = len(selected)
    _SCREEN_STATS["final_selected_count"] = len(selected)
    _SCREEN_STATS["final_truncated_count"] = truncated_count
    _SCREEN_STATS["final_cutoff_amount"] = cutoff_amount
    _SCREEN_STATS["stage1_counts"] = dict(counts)
    _SCREEN_STATS["final_scan_ms"] = scan_ms
    _SCREEN_STATS["final_sub_ms"] = sub_ms

    deadline_ok = now_sec <= _hms_to_seconds(STAGE1_DEADLINE_HMS)
    _log(
        "[AUCTION_WATCH_POOL_LOCKED] stage=1 matched=%d selected=%d cap=%d truncated=%d "
        "cutoff_amt=%s sub_ok=%d sub_fail=%d sub_ms=%.1f before_092440=%s"
        % (
            len(matched),
            len(selected),
            MAX_WATCH_STOCKS,
            truncated_count,
            _format_wan(cutoff_amount) if truncated_count > 0 else "none",
            _SUB_SUCCESS,
            _SUB_FAILED,
            sub_ms,
            deadline_ok,
        )
    )
    if selected:
        preview = " | ".join(
            "%s [tier=T1,gain=%.2f%%,match=%s%s]"
            % (
                _stock_label(item["code"], item["static"]),
                float(item["book"]["gain"] or 0.0) * 100.0,
                _format_wan(item["book"]["matched_amount"]),
                ",risk_lu=Y" if item["book"].get("limit_up_open_risk") else "",
            )
            for item in selected
        )
        _log("[AUCTION_WATCH_POOL_LIST] %s" % preview)


def _run_stage2_topup_and_subscribe(C):
    """第二阶段延迟补池（09:24:53）：按 T1B > 封死一字配额 > T2(+2%~+5%) 补满至 30 只。"""
    global _STAGE2_DONE
    if _STAGE2_DONE or _SUMMARY_DONE or _CLEANUP_DONE:
        return
    _STAGE2_DONE = True

    remaining_slots = max(0, MAX_WATCH_STOCKS - len(_WATCH_INSTANCES))
    if remaining_slots <= 0:
        _SCREEN_STATS["stage2_added_count"] = 0
        _log(
            "[AUCTION_WATCH_STAGE2_SKIP] reason=pool_full watched=%d cap=%d"
            % (len(_WATCH_INSTANCES), MAX_WATCH_STOCKS)
        )
        return

    unwatched_codes = sorted(
        code for code in _STATIC_UNIVERSE.keys() if code not in _WATCH_INSTANCES
    )
    if not unwatched_codes:
        _SCREEN_STATS["stage2_added_count"] = 0
        _log("[AUCTION_WATCH_STAGE2_SKIP] reason=no_unwatched_codes")
        return

    buckets, counts, scan_ms = _scan_codes_bucketed(C, unwatched_codes, tag="stage2")

    picked = []
    # 优先级 1：09:24:35 ~ 09:24:53 新晋 >+5% 或刚漏卖单开板的涨停股
    t1b_picks = buckets["tier1"][:remaining_slots]
    for item in t1b_picks:
        picked.append(("T1B_092453", item))
    remaining_slots -= len(t1b_picks)

    # 优先级 2：封死一字板小配额（最多 6 只），专抓“一直在涨停板、最后 1 秒下来又拐头”
    lu_cap = min(remaining_slots, MAX_LOCKED_LIMIT_UP_WATCH)
    lu_picks = buckets["locked_limit_up"][:lu_cap] if lu_cap > 0 else []
    for item in lu_picks:
        picked.append(("LU_WATCH_092453", item))
    remaining_slots -= len(lu_picks)

    # 优先级 3：+2% < 涨幅 <= +5% 按 09:24:53 虚拟匹配额降序补满至 30 只
    t2_picks = buckets["tier2"][:remaining_slots] if remaining_slots > 0 else []
    for item in t2_picks:
        picked.append(("T2_092453", item))
    remaining_slots -= len(t2_picks)

    now_sec = _dt_to_seconds(_now_dt())
    sub_started = time.monotonic()
    for tier_name, item in picked:
        inst = _new_watch_instance(item, pool_tier=tier_name, screen_sec=now_sec)
        _WATCH_INSTANCES[inst["code"]] = inst
        for period in L2_SUBSCRIBE_PERIODS:
            _subscribe_period(C, inst, period)
    sub_ms = (time.monotonic() - sub_started) * 1000.0

    stage2_truncated = (
        max(0, len(buckets["tier1"]) - len(t1b_picks))
        + max(0, len(buckets["locked_limit_up"]) - len(lu_picks))
        + max(0, len(buckets["tier2"]) - len(t2_picks))
    )
    _SCREEN_STATS["stage2_added_count"] = len(picked)
    _SCREEN_STATS["stage2_t1b_count"] = len(t1b_picks)
    _SCREEN_STATS["stage2_lu_watch_count"] = len(lu_picks)
    _SCREEN_STATS["stage2_t2_count"] = len(t2_picks)
    _SCREEN_STATS["stage2_truncated_count"] = stage2_truncated
    _SCREEN_STATS["stage2_scan_ms"] = scan_ms
    _SCREEN_STATS["stage2_sub_ms"] = sub_ms
    _SCREEN_STATS["final_selected_count"] = len(_WATCH_INSTANCES)

    _log(
        "[AUCTION_WATCH_STAGE2_TOPUP] added=%d(t1b=%d,lu_watch=%d,t2=%d) "
        "total_watched=%d/%d truncated=%d sub_ok=%d sub_fail=%d sub_ms=%.1f"
        % (
            len(picked),
            len(t1b_picks),
            len(lu_picks),
            len(t2_picks),
            len(_WATCH_INSTANCES),
            MAX_WATCH_STOCKS,
            stage2_truncated,
            _SUB_SUCCESS,
            _SUB_FAILED,
            sub_ms,
        )
    )
    if picked:
        preview = " | ".join(
            "%s [tier=%s,gain=%.2f%%,match=%s%s]"
            % (
                _stock_label(item["code"], item["static"]),
                tier_name,
                float(item["book"]["gain"] or 0.0) * 100.0,
                _format_wan(item["book"]["matched_amount"]),
                ",risk_lu=Y" if item["book"].get("limit_up_open_risk") else "",
            )
            for tier_name, item in picked[:20]
        )
        more_hint = " ...(+%d more)" % (len(picked) - 20) if len(picked) > 20 else ""
        _log("[AUCTION_WATCH_STAGE2_LIST] %s%s" % (preview, more_hint))


# ======================== L2 实时回调处理（轻量聚合） ========================

def _compute_delay_ms(event_sec, received_epoch):
    if event_sec is None:
        return None
    local_sec = _dt_to_seconds(_dt.datetime.fromtimestamp(received_epoch))
    return (local_sec - event_sec) * 1000.0


def _handle_l2quote(code, payload):
    if _SUMMARY_DONE or _CLEANUP_DONE:
        return
    inst = _WATCH_INSTANCES.get(code)
    if not inst:
        return
    records = _iter_payload_records(code, payload)
    if not records:
        return

    limit_up = inst["limit_up"]
    for source in records:
        _CALLBACK_COUNTS["l2quote"] += 1
        inst["quote_callbacks"] += 1
        event_raw = _field(source, "time", "stime", "timestamp")
        day = _event_day(event_raw)
        if day and _DAY and day != _DAY:
            continue
        event_sec = _event_seconds(event_raw)
        if event_sec is None:
            continue
        if event_sec > AUCTION_TX_END_SECONDS + 1.0:
            continue

        book = _parse_auction_book(source, pre_close=inst["pre_close"])
        v_price = book["virtual_price"]

        # 跟踪尾盘涨停历史与最低虚拟价（捕捉涨停回落后拐头）
        if event_sec <= FINAL_WINDOW_END_SECONDS + PRICE_EPSILON and v_price:
            if limit_up and v_price >= limit_up - PRICE_EPSILON:
                inst["ever_at_limit_up"] = True
            if event_sec >= TAIL_TRACK_START_SECONDS - PRICE_EPSILON:
                if inst["tail_min_price"] is None or v_price < inst["tail_min_price"]:
                    inst["tail_min_price"] = v_price
                    inst["tail_min_sec"] = event_sec

        if event_sec <= FINAL_WINDOW_START_SECONDS + PRICE_EPSILON:
            prev = inst["quote_pre_3s"]
            if prev is None or event_sec >= prev[0]:
                inst["quote_pre_3s"] = (event_sec, book)
        elif event_sec <= FINAL_WINDOW_END_SECONDS + PRICE_EPSILON:
            if inst["quote_first_in_3s"] is None or event_sec < inst["quote_first_in_3s"][0]:
                inst["quote_first_in_3s"] = (event_sec, book)

        if event_sec <= FINAL_1S_START_SECONDS + PRICE_EPSILON:
            prev_1s = inst["quote_pre_1s"]
            if prev_1s is None or event_sec >= prev_1s[0]:
                inst["quote_pre_1s"] = (event_sec, book)

        if event_sec <= FINAL_WINDOW_END_SECONDS + PRICE_EPSILON and book["same_price_book"]:
            prev_end = inst["quote_end_3s"]
            if prev_end is None or event_sec >= prev_end[0]:
                inst["quote_end_3s"] = (event_sec, book)

        if AUCTION_TX_START_SECONDS - PRICE_EPSILON <= event_sec <= AUCTION_TX_END_SECONDS + 1.0:
            prev_final = inst["quote_final"]
            is_better_final = (
                prev_final is None
                or (not book["same_price_book"] and prev_final[1]["same_price_book"])
                or (
                    not (book["same_price_book"] and not prev_final[1]["same_price_book"])
                    and book["raw_amount"] > prev_final[1]["raw_amount"] + AMOUNT_EPSILON
                )
                or (
                    book["same_price_book"] == prev_final[1]["same_price_book"]
                    and event_sec >= prev_final[0]
                    and book["raw_amount"] >= prev_final[1]["raw_amount"] - AMOUNT_EPSILON
                    and (bool(book["open_price"]) or not bool(prev_final[1]["open_price"]))
                )
            )
            if is_better_final:
                inst["quote_final"] = (event_sec, book)


def _handle_l2order(code, payload):
    if _SUMMARY_DONE or _CLEANUP_DONE:
        return
    inst = _WATCH_INSTANCES.get(code)
    if not inst:
        return
    records = _iter_payload_records(code, payload)
    if not records:
        return
    received_epoch = _now_epoch()

    for source in records:
        _CALLBACK_COUNTS["l2order"] += 1
        inst["order_callbacks"] += 1
        if not _FIELD_SAMPLES_LOGGED["l2order"]:
            _FIELD_SAMPLES_LOGGED["l2order"] = True
            _log(
                "[AUCTION_WATCH_FIELD_SAMPLE] period=l2order code=%s keys=%s "
                "time=%r entrustNo=%r dir=%r type=%r price=%r vol=%r"
                % (
                    code,
                    ",".join(sorted(str(k) for k in source.keys())[:16]),
                    _field(source, "time", "stime", "timestamp"),
                    _field(source, "entrustNo", "orderNo", "order_id", "entrust_no"),
                    _field(source, "entrustDirection", "entrust_direction", "direction", "side"),
                    _field(source, "entrustType", "entrust_type", "orderType"),
                    _field(source, "price"),
                    _field(source, "volume"),
                )
            )

        event_raw = _field(source, "time", "stime", "timestamp")
        day = _event_day(event_raw)
        if day and _DAY and day != _DAY:
            continue
        event_sec = _event_seconds(event_raw)
        if event_sec is None:
            continue
        if event_sec < FINAL_WINDOW_START_SECONDS - PRICE_EPSILON:
            inst["order_before_window"] += 1
            continue
        if event_sec > FINAL_WINDOW_END_SECONDS + PRICE_EPSILON:
            inst["order_after_window"] += 1
            continue

        delay_ms = _compute_delay_ms(event_sec, received_epoch)
        if delay_ms is not None:
            prev_max = inst["max_order_delay_ms"]
            if prev_max is None or delay_ms > prev_max:
                inst["max_order_delay_ms"] = delay_ms

        is_buy = _is_buy_order(source)
        is_sell = False if is_buy else _is_sell_order(source)
        if not is_buy and not is_sell:
            continue

        price = _safe_float(_field(source, "price"))
        volume = _safe_float(_field(source, "volume"))
        if not price or not volume:
            continue

        entrust_no = _normalize_order_id(
            _field(source, "entrustNo", "orderNo", "order_id", "entrust_no")
        )
        side_prefix = "B" if is_buy else "S"
        dedup_key = (
            "%s:%s" % (side_prefix, entrust_no)
            if entrust_no
            else "%s:evt:%.3f:%.4f:%.1f" % (side_prefix, event_sec, price, volume)
        )
        seen_keys = inst["seen_order_keys"]
        if dedup_key in seen_keys:
            continue
        if len(seen_keys) < MAX_ORDER_KEY_DEDUP:
            seen_keys.add(dedup_key)

        amount = _order_amount(price, volume, _field(source, "amount"))
        is_last1s = event_sec >= FINAL_1S_START_SECONDS - PRICE_EPSILON
        order_rec = {
            "entrust_no": entrust_no,
            "event_sec": event_sec,
            "price": price,
            "volume": volume,
            "amount": amount,
            "is_last1s": is_last1s,
            "is_large": amount > LARGE_ORDER_MIN_AMOUNT + AMOUNT_EPSILON,
            "is_mid_or_large": amount >= MID_ORDER_MIN_AMOUNT - AMOUNT_EPSILON,
        }
        if is_buy:
            inst["last3s_buy_orders"].append(order_rec)
            if entrust_no:
                inst["last3s_buy_by_no"][entrust_no] = order_rec
                if not inst["sample_entrust_no"]:
                    inst["sample_entrust_no"] = entrust_no
        else:
            inst["last3s_sell_orders"].append(order_rec)


def _handle_l2transaction(code, payload):
    if _SUMMARY_DONE or _CLEANUP_DONE:
        return
    inst = _WATCH_INSTANCES.get(code)
    if not inst:
        return
    records = _iter_payload_records(code, payload)
    if not records:
        return
    received_epoch = _now_epoch()

    for source in records:
        _CALLBACK_COUNTS["l2transaction"] += 1
        inst["tx_callbacks"] += 1
        if not _FIELD_SAMPLES_LOGGED["l2transaction"]:
            _FIELD_SAMPLES_LOGGED["l2transaction"] = True
            _log(
                "[AUCTION_WATCH_FIELD_SAMPLE] period=l2transaction code=%s keys=%s "
                "time=%r buyNo=%r sellNo=%r tradeFlag=%r price=%r vol=%r amt=%r"
                % (
                    code,
                    ",".join(sorted(str(k) for k in source.keys())[:16]),
                    _field(source, "time", "stime", "timestamp"),
                    _field(source, "buyNo", "buy_no", "bidOrderNo"),
                    _field(source, "sellNo", "sell_no", "askOrderNo"),
                    _field(source, "tradeFlag", "trade_flag", "flag"),
                    _field(source, "price"),
                    _field(source, "volume", "tradeVolume", "trade_volume"),
                    _field(source, "amount", "tradeAmount"),
                )
            )

        if _is_cancel_transaction(source):
            inst["tx_cancel_ignored"] += 1
            continue

        event_raw = _field(source, "time", "stime", "timestamp")
        day = _event_day(event_raw)
        if day and _DAY and day != _DAY:
            continue
        event_sec = _event_seconds(event_raw)
        if event_sec is None:
            continue
        if (
            event_sec < AUCTION_TX_START_SECONDS - PRICE_EPSILON
            or event_sec > AUCTION_TX_END_SECONDS + 1.0
        ):
            inst["tx_outside_window"] += 1
            continue

        delay_ms = _compute_delay_ms(event_sec, received_epoch)
        if delay_ms is not None:
            prev_max = inst["max_tx_delay_ms"]
            if prev_max is None or delay_ms > prev_max:
                inst["max_tx_delay_ms"] = delay_ms

        price = _safe_float(_field(source, "price"))
        volume = _safe_float(_field(source, "volume", "tradeVolume", "trade_volume"))
        if not price or not volume:
            continue

        buy_no = _normalize_order_id(_field(source, "buyNo", "buy_no", "bidOrderNo"))
        sell_no = _normalize_order_id(_field(source, "sellNo", "sell_no", "askOrderNo"))
        trade_no = _normalize_order_id(
            _field(source, "tradeIndex", "trade_index", "tradeNo", "trade_no", "seq", "bizIndex")
        )
        dedup_key = trade_no or (
            "tx:%.3f:%s:%s:%.4f:%.1f" % (event_sec, buy_no, sell_no, price, volume)
        )
        seen_tx = inst["seen_tx_keys"]
        if dedup_key in seen_tx:
            continue
        if len(seen_tx) < MAX_TX_KEY_DEDUP:
            seen_tx.add(dedup_key)

        amount = _order_amount(price, volume, _field(source, "amount", "tradeAmount"))
        inst["auction_tx_count"] += 1
        inst["auction_tx_total_volume"] += volume
        inst["auction_tx_total_amount"] += amount
        inst["auction_tx_price"] = price

        if buy_no:
            if not inst["sample_buy_no"]:
                inst["sample_buy_no"] = buy_no
            bucket = inst["auction_tx_by_buy_no"].get(buy_no)
            if bucket is None:
                inst["auction_tx_by_buy_no"][buy_no] = {
                    "volume": volume,
                    "amount": amount,
                    "count": 1,
                }
            else:
                bucket["volume"] += volume
                bucket["amount"] += amount
                bucket["count"] += 1

        if sell_no:
            s_bucket = inst["auction_tx_by_sell_no"].get(sell_no)
            if s_bucket is None:
                inst["auction_tx_by_sell_no"][sell_no] = {
                    "volume": volume,
                    "amount": amount,
                    "count": 1,
                }
            else:
                s_bucket["volume"] += volume
                s_bucket["amount"] += amount
                s_bucket["count"] += 1


# ======================== 09:26:00 统一结算与日志输出 ========================

def _compute_stock_result(inst, fallback_tick=None):
    pre_close = inst["pre_close"]
    limit_up = inst["limit_up"]
    float_mv = inst["float_mv"]
    fallback_book = (
        _parse_auction_book(fallback_tick, pre_close=pre_close)
        if fallback_tick
        else None
    )

    quote_final = inst["quote_final"][1] if inst["quote_final"] else None
    quote_end = inst["quote_end_3s"][1] if inst["quote_end_3s"] else None
    pre_3s_pair = inst["quote_pre_3s"] or inst["quote_first_in_3s"]
    quote_pre = pre_3s_pair[1] if pre_3s_pair else None

    # 1. 确认最终撮合价
    final_price = None
    final_price_source = "missing"
    if quote_final and quote_final.get("open_price"):
        final_price = quote_final["open_price"]
        final_price_source = "l2quote_open"
    elif quote_final and not quote_final.get("same_price_book") and quote_final.get("last_price"):
        final_price = quote_final["last_price"]
        final_price_source = "l2quote_last"
    elif fallback_book and fallback_book.get("open_price"):
        final_price = fallback_book["open_price"]
        final_price_source = "full_tick_open"
    elif inst["auction_tx_price"]:
        final_price = inst["auction_tx_price"]
        final_price_source = "l2transaction"
    elif fallback_book and fallback_book.get("last_price"):
        final_price = fallback_book["last_price"]
        final_price_source = "full_tick_last"
    elif quote_end and quote_end.get("virtual_price"):
        final_price = quote_end["virtual_price"]
        final_price_source = "l2quote_end3s"
    else:
        final_price = inst["screen_price"]
        final_price_source = "screen_fallback"

    # 2. 确认开盘竞价总成交额与竞价换手率
    raw_quote_amt = float(quote_final.get("raw_amount") or 0.0) if quote_final else 0.0
    raw_tick_amt = float(fallback_book.get("raw_amount") or 0.0) if fallback_book else 0.0
    final_open_amount = max(raw_quote_amt, raw_tick_amt)
    if final_open_amount <= 0.0 and inst["auction_tx_total_amount"] > 0.0:
        final_open_amount = inst["auction_tx_total_amount"]
    if final_open_amount <= 0.0 and quote_end:
        final_open_amount = float(quote_end.get("matched_amount") or 0.0)

    final_gain = (
        (final_price / pre_close - 1.0)
        if (final_price and pre_close and pre_close > 0.0)
        else 0.0
    )
    open_turnover = (final_open_amount / float_mv) if (float_mv and float_mv > 0.0) else 0.0

    # 判断 09:25 撮合后是否仍为无卖单的封死一字涨停
    post_book = quote_final if (quote_final and not quote_final.get("same_price_book")) else fallback_book
    final_at_limit_up = bool(limit_up and final_price and final_price >= limit_up - PRICE_EPSILON)
    still_locked_lu = False
    if final_at_limit_up:
        if post_book is not None:
            still_locked_lu = bool(
                post_book.get("bid1", 0.0) >= limit_up - PRICE_EPSILON
                and (post_book.get("ask1", 0.0) <= PRICE_EPSILON or post_book.get("ask_vol1", 0.0) <= 0.0)
            )
        elif inst["screen_was_locked_lu"] and not inst["screen_limit_up_open_risk"]:
            still_locked_lu = True

    # 3. l2quote 3 秒盘口增量与尾盘拐头幅度
    pre_3s_price = (
        quote_pre["virtual_price"]
        if (quote_pre and quote_pre.get("virtual_price"))
        else inst["screen_price"]
    )
    pre_3s_amount = (
        float(quote_pre.get("matched_amount") or 0.0)
        if quote_pre
        else float(inst["screen_matched_amount"] or 0.0)
    )
    price_lift_3s_pct = (
        ((final_price - pre_3s_price) / pre_close * 100.0)
        if (final_price and pre_3s_price and pre_close > 0.0)
        else 0.0
    )
    amount_delta_3s = final_open_amount - pre_3s_amount
    amount_delta_3s_ratio = (
        max(0.0, amount_delta_3s) / final_open_amount
        if final_open_amount > 0.0
        else 0.0
    )

    tail_min_price = inst["tail_min_price"]
    tail_min_gain_pct = (
        ((tail_min_price / pre_close - 1.0) * 100.0)
        if (tail_min_price and pre_close > 0.0)
        else None
    )
    hook_pct = (
        ((final_price - tail_min_price) / pre_close * 100.0)
        if (tail_min_price and final_price and pre_close > 0.0)
        else 0.0
    )

    # 4. 最后 1 秒 & 3 秒买方委托 buyNo 精准归因
    tx_by_buy_no = inst["auction_tx_by_buy_no"]
    last3s_orders = inst["last3s_buy_orders"]

    all_last3s_buy_order_amount = 0.0
    all_last3s_buy_filled_amount = 0.0
    any_buy_no_matched = False

    # 3s 大单口径
    strict_above_order_count = 0
    strict_above_order_amount = 0.0
    strict_above_filled_count = 0
    strict_above_filled_amount = 0.0

    ge_match_order_count = 0
    ge_match_order_amount = 0.0
    ge_match_filled_count = 0
    ge_match_filled_amount = 0.0

    # 1s 核心口径（单笔 >100w / 拆单 >=30w / 全部溢价 / 涨停价扫货 / 加权溢价率）
    l1s_gt_order_count = 0
    l1s_gt_order_amount = 0.0
    l1s_gt_filled_count = 0
    l1s_gt_filled_amount = 0.0

    l1s_mid_gt_filled_count = 0
    l1s_mid_gt_filled_amount = 0.0

    l1s_all_gt_filled_count = 0
    l1s_all_gt_filled_amount = 0.0
    l1s_prem_weighted_sum = 0.0

    l1s_lu_filled_count = 0
    l1s_lu_filled_amount = 0.0

    matched_large_details = []
    matched_mid_details = []

    for rec in last3s_orders:
        order_price = rec["price"]
        order_amt = rec["amount"]
        entrust_no = rec["entrust_no"]
        is_last1s = bool(rec["is_last1s"])
        all_last3s_buy_order_amount += order_amt

        tx_hit = tx_by_buy_no.get(entrust_no) if entrust_no else None
        filled_vol = tx_hit["volume"] if tx_hit else 0.0
        filled_amt = tx_hit["amount"] if tx_hit else 0.0
        if filled_amt > 0.0:
            any_buy_no_matched = True
            all_last3s_buy_filled_amount += filled_amt

        if not final_price:
            continue

        is_strict_above = order_price > final_price + PRICE_EPSILON
        is_ge_match = order_price >= final_price - PRICE_EPSILON
        is_limit_up_bid = bool(limit_up and order_price >= limit_up - PRICE_EPSILON)

        # 最后 1 秒全部溢价 / 拆单 / 涨停价扫货（不限于 100w 单笔）
        if is_last1s and filled_amt > 0.0:
            if is_limit_up_bid:
                l1s_lu_filled_count += 1
                l1s_lu_filled_amount += filled_amt
            if is_strict_above:
                l1s_all_gt_filled_count += 1
                l1s_all_gt_filled_amount += filled_amt
                l1s_prem_weighted_sum += filled_amt * (order_price / final_price - 1.0)
                if rec["is_mid_or_large"]:
                    l1s_mid_gt_filled_count += 1
                    l1s_mid_gt_filled_amount += filled_amt
                    if not rec["is_large"]:
                        mid_fill_ratio = (
                            min(1.0, filled_vol / rec["volume"])
                            if rec["volume"] > 0.0
                            else 0.0
                        )
                        matched_mid_details.append({
                            "entrust_no": entrust_no,
                            "event_sec": rec["event_sec"],
                            "price": order_price,
                            "order_amount": order_amt,
                            "filled_amount": filled_amt,
                            "fill_ratio": mid_fill_ratio,
                            "strict_above": is_strict_above,
                            "is_last1s": is_last1s,
                            "is_limit_up_bid": is_limit_up_bid,
                            "is_mid": True,
                        })

        if not rec["is_large"]:
            continue

        if is_strict_above:
            strict_above_order_count += 1
            strict_above_order_amount += order_amt
            if is_last1s:
                l1s_gt_order_count += 1
                l1s_gt_order_amount += order_amt
            if filled_amt > 0.0:
                strict_above_filled_count += 1
                strict_above_filled_amount += filled_amt
                if is_last1s:
                    l1s_gt_filled_count += 1
                    l1s_gt_filled_amount += filled_amt

        if is_ge_match:
            ge_match_order_count += 1
            ge_match_order_amount += order_amt
            if filled_amt > 0.0:
                ge_match_filled_count += 1
                ge_match_filled_amount += filled_amt
                fill_ratio = min(1.0, filled_vol / rec["volume"]) if rec["volume"] > 0.0 else 0.0
                matched_large_details.append({
                    "entrust_no": entrust_no,
                    "event_sec": rec["event_sec"],
                    "price": order_price,
                    "order_amount": order_amt,
                    "filled_amount": filled_amt,
                    "fill_ratio": fill_ratio,
                    "strict_above": is_strict_above,
                    "is_last1s": is_last1s,
                    "is_limit_up_bid": is_limit_up_bid,
                })

    matched_large_details.sort(
        key=lambda item: (
            -item["is_last1s"],
            -item["strict_above"],
            -item["filled_amount"],
            item["event_sec"],
        )
    )
    matched_mid_details.sort(
        key=lambda item: (
            -item["is_last1s"],
            -item["filled_amount"],
            item["event_sec"],
        )
    )
    top_order_details = (
        matched_large_details[:TOP_MATCHED_ORDERS_PER_STOCK]
        if matched_large_details
        else matched_mid_details[:TOP_MATCHED_ORDERS_PER_STOCK]
    )

    # 5. 纯观测：最后 1 秒主动压价卖单实成额（sellNo 匹配，不参与筛选/排序）
    tx_by_sell_no = inst["auction_tx_by_sell_no"]
    l1s_sell_filled_amount = 0.0
    l1s_sell_filled_count = 0
    if final_price:
        for s_rec in inst["last3s_sell_orders"]:
            if not s_rec["is_last1s"]:
                continue
            if s_rec["price"] > final_price + PRICE_EPSILON:
                continue
            s_hit = tx_by_sell_no.get(s_rec["entrust_no"]) if s_rec["entrust_no"] else None
            if s_hit and s_hit["amount"] > 0.0:
                l1s_sell_filled_count += 1
                l1s_sell_filled_amount += s_hit["amount"]

    # 6. L2 完整度与关键比例
    has_last3s_order = len(last3s_orders) > 0
    has_tx = inst["auction_tx_count"] > 0
    if has_last3s_order and has_tx:
        l2_detail_status = (
            "ORDER_AND_TX_MATCHED"
            if any_buy_no_matched
            else ("ORDER_QUEUED_LOCKED" if still_locked_lu else "ORDER_AND_TX_NO_MATCH")
        )
    elif has_last3s_order:
        l2_detail_status = "ORDER_ONLY_NO_TX"
    elif has_tx:
        l2_detail_status = "TX_ONLY_NO_ORDER"
    else:
        l2_detail_status = "QUOTE_ONLY"

    strict_above_filled_ratio = (
        strict_above_filled_amount / final_open_amount if final_open_amount > 0.0 else 0.0
    )
    ge_match_filled_ratio = (
        ge_match_filled_amount / final_open_amount if final_open_amount > 0.0 else 0.0
    )
    l1s_all_gt_filled_ratio = (
        l1s_all_gt_filled_amount / final_open_amount if final_open_amount > 0.0 else 0.0
    )
    l1s_avg_prem_pct = (
        (l1s_prem_weighted_sum / l1s_all_gt_filled_amount * 100.0)
        if l1s_all_gt_filled_amount > 0.0
        else 0.0
    )

    # 7. “涨停开板尾盘拐头”形态与 A/B 精选分级
    lu_broke_open = bool(
        inst["ever_at_limit_up"]
        and not still_locked_lu
        and limit_up
        and final_price
        and final_price < limit_up - PRICE_EPSILON
    )
    has_l1s_strong_buy = (
        l1s_gt_filled_amount > 0.0
        or l1s_mid_gt_filled_amount >= SPLIT_ORDER_TOTAL_MIN_AMOUNT - AMOUNT_EPSILON
        or l1s_lu_filled_amount >= SPLIT_ORDER_TOTAL_MIN_AMOUNT - AMOUNT_EPSILON
    )
    lu_break_hook = bool(lu_broke_open and (hook_pct > 1e-6 or has_l1s_strong_buy))

    liq_ok = (
        final_open_amount >= GRADE_A_MIN_OPEN_AMOUNT - AMOUNT_EPSILON
        or open_turnover >= GRADE_A_MIN_TURNOVER - GAIN_EPSILON
    )
    mv_ok_sa = float_mv >= GRADE_A_MIN_FLOAT_MARKET_CAP - AMOUNT_EPSILON
    final_gain_strong = final_gain >= GRADE_A_MIN_FINAL_GAIN - GAIN_EPSILON

    sneak_up = bool(
        not still_locked_lu
        and float(inst["screen_gain"] or 0.0) < SNEAK_UP_MAX_SCREEN_GAIN - GAIN_EPSILON
        and final_gain >= SNEAK_UP_MAX_SCREEN_GAIN - GAIN_EPSILON
    )
    l1s_net_amount = l1s_all_gt_filled_amount - l1s_sell_filled_amount
    grade_s_strong = bool(
        l1s_all_gt_filled_ratio >= GRADE_S_MIN_L1S_ALL_RATIO - GAIN_EPSILON
        or (
            price_lift_3s_pct >= GRADE_S_MIN_LIFT_PCT - 1e-6
            and final_gain >= GRADE_S_MIN_FINAL_GAIN - GAIN_EPSILON
        )
        or (
            l1s_gt_filled_amount >= GRADE_S_MIN_L1S_BIG_AMOUNT - AMOUNT_EPSILON
            and l1s_net_amount >= GRADE_S_MIN_L1S_NET_AMOUNT - AMOUNT_EPSILON
            and price_lift_3s_pct > 1e-6
        )
    )
    sell_dom = bool(
        not still_locked_lu
        and l1s_net_amount < -AMOUNT_EPSILON
        and price_lift_3s_pct < -1e-6
    )
    obs_flags = []
    if (
        not still_locked_lu
        and l1s_all_gt_filled_ratio >= OBS_RATIO_SURGE_MIN_RATIO - GAIN_EPSILON
        and l1s_net_amount > AMOUNT_EPSILON
        and price_lift_3s_pct >= OBS_RATIO_SURGE_MIN_LIFT_PCT - 1e-6
        and final_open_amount >= OBS_RATIO_SURGE_MIN_OPEN_AMOUNT - AMOUNT_EPSILON
    ):
        obs_flags.append("L1S_RATIO_SURGE")
    if (
        lu_broke_open
        and final_gain >= OBS_LU_OPEN_HOLD_MIN_GAIN - GAIN_EPSILON
        and liq_ok
        and l1s_sell_filled_amount
        <= min(
            OBS_LU_OPEN_HOLD_MAX_SELL_AMOUNT,
            final_open_amount * OBS_LU_OPEN_HOLD_MAX_SELL_RATIO,
        )
        + AMOUNT_EPSILON
    ):
        obs_flags.append("LU_OPEN_HOLD")
    if sell_dom:
        obs_flags.append("SELL_DOM")

    candidate_tag = ""
    candidate_grade = ""
    if still_locked_lu:
        candidate_tag = "STILL_LOCKED_LU"
    else:
        if l1s_gt_filled_amount > 0.0:
            candidate_tag = "L1S_BIG_GT"
        elif l1s_mid_gt_filled_amount >= SPLIT_ORDER_TOTAL_MIN_AMOUNT - AMOUNT_EPSILON:
            candidate_tag = "L1S_SPLIT_GT"
        elif l1s_lu_filled_amount >= SPLIT_ORDER_TOTAL_MIN_AMOUNT - AMOUNT_EPSILON:
            candidate_tag = "L1S_LU_SWEEP"
        elif strict_above_filled_amount > 0.0:
            candidate_tag = "L3S_BIG_GT"
        elif ge_match_filled_amount > 0.0:
            candidate_tag = "AT_MATCH_FILLED"
        elif lu_break_hook and hook_pct > 1e-6:
            candidate_tag = "LU_BREAK_HOOK"
        elif sneak_up and l1s_all_gt_filled_amount > 0.0:
            candidate_tag = "SNEAK_UP"
        elif (
            l2_detail_status in ("TX_ONLY_NO_ORDER", "QUOTE_ONLY")
            and amount_delta_3s > LARGE_ORDER_MIN_AMOUNT + AMOUNT_EPSILON
            and price_lift_3s_pct >= -1e-6
        ):
            candidate_tag = "BOOK_3S_SURGE_NO_ORDER"

        if candidate_tag:
            grade_a_eligible_tag = candidate_tag in (
                "L1S_BIG_GT",
                "L1S_SPLIT_GT",
                "L1S_LU_SWEEP",
                "L3S_BIG_GT",
                "LU_BREAK_HOOK",
                "SNEAK_UP",
            )
            if grade_a_eligible_tag and mv_ok_sa and liq_ok and final_gain_strong:
                candidate_grade = "S" if grade_s_strong else "A"
            else:
                candidate_grade = "B"

    return {
        "code": inst["code"],
        "name": inst["name"],
        "pool_tier": inst["pool_tier"],
        "float_mv": float_mv,
        "pre_close": pre_close,
        "limit_up": limit_up,
        "screen_gain_pct": float(inst["screen_gain"] or 0.0) * 100.0,
        "screen_limit_up_open_risk": inst["screen_limit_up_open_risk"],
        "screen_was_locked_lu": inst["screen_was_locked_lu"],
        "still_locked_lu": still_locked_lu,
        "final_price": final_price or 0.0,
        "final_price_source": final_price_source,
        "final_gain_pct": final_gain * 100.0,
        "final_open_amount": final_open_amount,
        "open_turnover_pct": open_turnover * 100.0,
        "price_lift_3s_pct": price_lift_3s_pct,
        "amount_delta_3s": amount_delta_3s,
        "amount_delta_3s_ratio": amount_delta_3s_ratio,
        "tail_min_gain_pct": tail_min_gain_pct,
        "hook_pct": hook_pct,
        "lu_break_hook": lu_break_hook,
        "sneak_up": sneak_up,
        "l1s_net_amount": l1s_net_amount,
        "last3s_buy_order_count": len(last3s_orders),
        "all_last3s_buy_order_amount": all_last3s_buy_order_amount,
        "all_last3s_buy_filled_amount": all_last3s_buy_filled_amount,
        # 1s 核心指标
        "l1s_gt_order_count": l1s_gt_order_count,
        "l1s_gt_order_amount": l1s_gt_order_amount,
        "l1s_gt_filled_count": l1s_gt_filled_count,
        "l1s_gt_filled_amount": l1s_gt_filled_amount,
        "l1s_mid_gt_filled_count": l1s_mid_gt_filled_count,
        "l1s_mid_gt_filled_amount": l1s_mid_gt_filled_amount,
        "l1s_all_gt_filled_count": l1s_all_gt_filled_count,
        "l1s_all_gt_filled_amount": l1s_all_gt_filled_amount,
        "l1s_all_gt_filled_ratio": l1s_all_gt_filled_ratio,
        "l1s_lu_filled_count": l1s_lu_filled_count,
        "l1s_lu_filled_amount": l1s_lu_filled_amount,
        "l1s_avg_prem_pct": l1s_avg_prem_pct,
        # 纯观测卖方指标（不参与筛选与排序）
        "l1s_sell_filled_count": l1s_sell_filled_count,
        "l1s_sell_filled_amount": l1s_sell_filled_amount,
        # 3s 兼容指标
        "strict_above_order_count": strict_above_order_count,
        "strict_above_order_amount": strict_above_order_amount,
        "strict_above_filled_count": strict_above_filled_count,
        "strict_above_filled_amount": strict_above_filled_amount,
        "strict_above_filled_ratio": strict_above_filled_ratio,
        "ge_match_order_count": ge_match_order_count,
        "ge_match_order_amount": ge_match_order_amount,
        "ge_match_filled_count": ge_match_filled_count,
        "ge_match_filled_amount": ge_match_filled_amount,
        "ge_match_filled_ratio": ge_match_filled_ratio,
        "matched_large_details": matched_large_details[:TOP_MATCHED_ORDERS_PER_STOCK],
        "top_order_details": top_order_details,
        "l2_detail_status": l2_detail_status,
        "candidate_grade": candidate_grade,
        "candidate_tag": candidate_tag,
        "sell_dom": sell_dom,
        "obs_flags": obs_flags,
        "quote_callbacks": inst["quote_callbacks"],
        "order_callbacks": inst["order_callbacks"],
        "order_before_window": inst["order_before_window"],
        "tx_callbacks": inst["tx_callbacks"],
        "auction_tx_count": inst["auction_tx_count"],
        "max_order_delay_ms": inst["max_order_delay_ms"],
        "max_tx_delay_ms": inst["max_tx_delay_ms"],
        "sample_entrust_no": inst["sample_entrust_no"],
        "sample_buy_no": inst["sample_buy_no"],
    }


def _rank_sort_key(row):
    if row["candidate_grade"] == "S":
        grade_score = 3
    elif row["candidate_grade"] == "A":
        grade_score = 2
    elif row["candidate_grade"] == "B":
        grade_score = 1
    elif row["still_locked_lu"]:
        grade_score = -1
    else:
        grade_score = 0
    return (
        -grade_score,
        1 if row.get("sell_dom") else 0,
        -row["l1s_gt_filled_amount"],
        -row["l1s_mid_gt_filled_amount"],
        -row["strict_above_filled_amount"],
        -row["l1s_lu_filled_amount"],
        -row["ge_match_filled_amount"],
        -row.get("l1s_net_amount", 0.0),
        -row["amount_delta_3s"],
        -row["final_open_amount"],
        row["code"],
    )


def _finalize_and_report(C):
    global _SUMMARY_DONE
    if _SUMMARY_DONE:
        return []
    _SUMMARY_DONE = True

    watch_codes = sorted(_WATCH_INSTANCES.keys())
    if not watch_codes:
        _log(
            "[AUCTION_WATCH_SUMMARY] watch=0 static=%d stage1=%d stage2=%d reason=empty_pool"
            % (
                _SCREEN_STATS.get("static_universe_count", 0),
                _SCREEN_STATS.get("stage1_selected_count", 0),
                _SCREEN_STATS.get("stage2_added_count", 0),
            )
        )
        return []

    fallback_ticks = _fetch_full_ticks_batched(C, watch_codes)
    results = [
        _compute_stock_result(_WATCH_INSTANCES[code], fallback_ticks.get(code))
        for code in watch_codes
    ]
    results.sort(key=_rank_sort_key)

    status_dist = {}
    no_match_samples = []
    for row in results:
        st = row["l2_detail_status"]
        status_dist[st] = status_dist.get(st, 0) + 1
        if st == "ORDER_AND_TX_NO_MATCH" and len(no_match_samples) < 3:
            no_match_samples.append(
                "%s(entrustNo=%s,buyNo=%s)"
                % (
                    _stock_label(row["code"], row),
                    row["sample_entrust_no"] or "none",
                    row["sample_buy_no"] or "none",
                )
            )

    grade_s = [row for row in results if row["candidate_grade"] == "S"]
    grade_a = [row for row in results if row["candidate_grade"] == "A"]
    grade_b = [row for row in results if row["candidate_grade"] == "B"]
    still_locked = [row for row in results if row["still_locked_lu"]]

    _log(
        "[AUCTION_WATCH_SUMMARY] raw=%d main_board=%d static_in_mv=%d "
        "stage1=%d stage2=%d watched=%d grade_s=%d grade_a=%d grade_b=%d still_locked_lu=%d "
        "callbacks=quote:%d,order:%d,tx:%d l2_status=%s"
        % (
            _SCREEN_STATS.get("raw_sector_count", 0),
            _SCREEN_STATS.get("main_board_count", 0),
            _SCREEN_STATS.get("static_universe_count", 0),
            _SCREEN_STATS.get("stage1_selected_count", 0),
            _SCREEN_STATS.get("stage2_added_count", 0),
            len(results),
            len(grade_s),
            len(grade_a),
            len(grade_b),
            len(still_locked),
            _CALLBACK_COUNTS["l2quote"],
            _CALLBACK_COUNTS["l2order"],
            _CALLBACK_COUNTS["l2transaction"],
            ",".join("%s=%d" % item for item in sorted(status_dist.items())) or "none",
        )
    )
    if no_match_samples:
        _log("[AUCTION_WATCH_BUYNO_DIAG] no_match_samples=%s" % " | ".join(no_match_samples))

    for rank, row in enumerate(results, 1):
        top_orders_text = "none"
        detail_items = row.get("top_order_details") or row["matched_large_details"]
        if detail_items:
            top_orders_text = ";".join(
                "%s@%s(px=%.2f%s,ord=%s,fill=%s,r=%.0f%%%s%s)"
                % (
                    item["entrust_no"] or "no_id",
                    _format_hms_ms(item["event_sec"]),
                    item["price"],
                    ">" if item["strict_above"] else "=",
                    _format_wan(item["order_amount"]),
                    _format_wan(item["filled_amount"]),
                    item["fill_ratio"] * 100.0,
                    ",LU" if item["is_limit_up_bid"] else "",
                    ",MID" if item.get("is_mid") else "",
                )
                for item in detail_items
            )
        obs_text = ",".join(row["obs_flags"]) if row.get("obs_flags") else "none"
        _log(
            "[AUCTION_WATCH_RANK] #%02d [%s] %s tier=%s mv=%s gain=%.2f%%->%.2f%% px=%.2f "
            "open_amt=%s to=%.2f%% l1s_big=%s(cnt=%d) l1s_mid=%s(cnt=%d) "
            "l1s_all=%s(pct=%.1f%%,prem=+%.2f%%) l1s_lu=%s(cnt=%d) "
            "strict_gt_fill=%s(cnt=%d,pct=%.1f%%,ord=%s/%d) ge_fill=%s(cnt=%d) "
            "l1s_sell=%s l1s_net=%s sneak=%s d3s=%s(pct=%.1f%%,lift=%+.2f%%) hook=%+.2f%% lu_hook=%s "
            "status=%s tag=%s obs=%s max_delay_ms=%s/%s top_orders=[%s]"
            % (
                rank,
                row["candidate_grade"] or "-",
                _stock_label(row["code"], row),
                row["pool_tier"],
                _format_yi(row["float_mv"]),
                row["screen_gain_pct"],
                row["final_gain_pct"],
                row["final_price"],
                _format_wan(row["final_open_amount"]),
                row["open_turnover_pct"],
                _format_wan(row["l1s_gt_filled_amount"]),
                row["l1s_gt_filled_count"],
                _format_wan(row["l1s_mid_gt_filled_amount"]),
                row["l1s_mid_gt_filled_count"],
                _format_wan(row["l1s_all_gt_filled_amount"]),
                row["l1s_all_gt_filled_ratio"] * 100.0,
                row["l1s_avg_prem_pct"],
                _format_wan(row["l1s_lu_filled_amount"]),
                row["l1s_lu_filled_count"],
                _format_wan(row["strict_above_filled_amount"]),
                row["strict_above_filled_count"],
                row["strict_above_filled_ratio"] * 100.0,
                _format_wan(row["strict_above_order_amount"]),
                row["strict_above_order_count"],
                _format_wan(row["ge_match_filled_amount"]),
                row["ge_match_filled_count"],
                _format_wan(row["l1s_sell_filled_amount"]),
                _format_wan(row["l1s_net_amount"]),
                "Y" if row["sneak_up"] else "N",
                _format_wan(row["amount_delta_3s"]),
                row["amount_delta_3s_ratio"] * 100.0,
                row["price_lift_3s_pct"],
                row["hook_pct"],
                "Y" if row["lu_break_hook"] else "N",
                row["l2_detail_status"],
                row["candidate_tag"] or "NONE",
                obs_text,
                "%.0f" % row["max_order_delay_ms"]
                if row["max_order_delay_ms"] is not None
                else "n/a",
                "%.0f" % row["max_tx_delay_ms"]
                if row["max_tx_delay_ms"] is not None
                else "n/a",
                top_orders_text,
            )
        )

    def _format_candidate_list(items):
        if not items:
            return "none"
        return " | ".join(
            "%s [%s,tier=%s,open=%.2f%%,amt=%s,to=%.2f%%,l1s_big=%s,l1s_mid=%s,l1s_lu=%s,hook=%+.2f%%,lu_hook=%s]"
            % (
                _stock_label(row["code"], row),
                row["candidate_tag"],
                row["pool_tier"],
                row["final_gain_pct"],
                _format_wan(row["final_open_amount"]),
                row["open_turnover_pct"],
                _format_wan(row["l1s_gt_filled_amount"]),
                _format_wan(row["l1s_mid_gt_filled_amount"]),
                _format_wan(row["l1s_lu_filled_amount"]),
                row["hook_pct"],
                "Y" if row["lu_break_hook"] else "N",
            )
            for row in items
        )

    _log(
        "[AUCTION_WATCH_CANDIDATES_S] count=%d list=%s"
        % (len(grade_s), _format_candidate_list(grade_s))
    )
    _log(
        "[AUCTION_WATCH_CANDIDATES_A] count=%d list=%s"
        % (len(grade_a), _format_candidate_list(grade_a))
    )
    _log(
        "[AUCTION_WATCH_CANDIDATES_B] count=%d list=%s"
        % (len(grade_b), _format_candidate_list(grade_b))
    )
    _log(
        "[AUCTION_WATCH_CANDIDATES] total=%d grade_s=%d grade_a=%d grade_b=%d"
        % (
            len(grade_s) + len(grade_a) + len(grade_b),
            len(grade_s),
            len(grade_a),
            len(grade_b),
        )
    )

    return results


# ======================== 定时器与资源清理 ========================

def _schedule_once(C, name, target_dt, callback):
    scheduler = getattr(C, "schedule_run", None)
    if not callable(scheduler):
        _log("[AUCTION_WATCH_TIMER_UNSUPPORTED] name=%s" % name)
        return None
    try:
        timer = scheduler(callback, target_dt, repeat_times=0, name=name)
        _TIMERS[name] = timer
        _log(
            "[AUCTION_WATCH_TIMER] name=%s target=%s"
            % (name, target_dt.strftime("%Y-%m-%d %H:%M:%S"))
        )
        return timer
    except Exception as exc:
        _log("[AUCTION_WATCH_TIMER_FAIL] name=%s error=%r" % (name, exc))
        return None


def _cancel_all_timers(C):
    canceller = getattr(C, "cancel_schedule_run", None) if C is not None else None
    for name, timer in list(_TIMERS.items()):
        if callable(canceller):
            for arg in (name, timer):
                if arg is None:
                    continue
                try:
                    canceller(arg)
                    break
                except Exception:
                    pass
    _TIMERS.clear()


def _cleanup_subscriptions(C, reason="scheduled_cleanup"):
    global _CLEANUP_DONE
    if _CLEANUP_DONE:
        return
    _CLEANUP_DONE = True

    unsub = getattr(C, "unsubscribe_quote", None) if C is not None else None
    ok_count = 0
    fail_count = 0
    for sub_id in list(_SUBSCRIPTIONS):
        if not callable(unsub):
            break
        try:
            unsub(sub_id)
            ok_count += 1
        except Exception:
            fail_count += 1
    _SUBSCRIPTIONS.clear()
    for inst in _WATCH_INSTANCES.values():
        inst["sub_ids"].clear()
        inst["sub_periods"].clear()
    _cancel_all_timers(C)
    _log(
        "[AUCTION_WATCH_CLEANUP] reason=%s unsub_ok=%d unsub_fail=%d"
        % (reason, ok_count, fail_count)
    )


# ======================== 大QMT 原生模型入口 ========================

def init(C):
    global _C, _DAY, _SUB_SUCCESS, _SUB_FAILED
    global _PREWARM_DONE, _SCREEN_DONE, _STAGE2_DONE, _SUMMARY_DONE, _CLEANUP_DONE

    _C = C
    now = _now_dt()
    _DAY = now.strftime("%Y%m%d")

    _TIMERS.clear()
    _SUBSCRIPTIONS.clear()
    _SUB_SUCCESS = 0
    _SUB_FAILED = 0
    _WATCH_INSTANCES.clear()
    _SCREEN_STATS.clear()
    _PREWARM_DONE = False
    _SCREEN_DONE = False
    _STAGE2_DONE = False
    _SUMMARY_DONE = False
    _CLEANUP_DONE = False
    _FIELD_SAMPLES_LOGGED["l2order"] = False
    _FIELD_SAMPLES_LOGGED["l2transaction"] = False
    _CALLBACK_COUNTS.update({"l2quote": 0, "l2order": 0, "l2transaction": 0})

    _log(
        "[AUCTION_WATCH_INIT] day=%s observe_only=%s min_mv=%s max_mv=%s sa_min_mv=%s "
        "a_min_amt=%s a_min_to=%.2f%% t1_gain=>%.1f%% "
        "t2_gain=>%.1f%% lu_watch_cap=%d cap=%d big=>%s mid=>=%s split=>=%s "
        "stage1=%02d:%02d:%02d stage2=%02d:%02d:%02d summary=%02d:%02d:%02d "
        "cleanup=%02d:%02d:%02d log_only=True"
        % (
            _DAY,
            OBSERVE_ONLY,
            _format_yi(MIN_FLOAT_MARKET_CAP),
            _format_yi(MAX_FLOAT_MARKET_CAP),
            _format_yi(GRADE_A_MIN_FLOAT_MARKET_CAP),
            _format_wan(GRADE_A_MIN_OPEN_AMOUNT),
            GRADE_A_MIN_TURNOVER * 100.0,
            TIER1_MIN_OPEN_GAIN * 100.0,
            TIER2_MIN_OPEN_GAIN * 100.0,
            MAX_LOCKED_LIMIT_UP_WATCH,
            MAX_WATCH_STOCKS,
            _format_wan(LARGE_ORDER_MIN_AMOUNT),
            _format_wan(MID_ORDER_MIN_AMOUNT),
            _format_wan(SPLIT_ORDER_TOTAL_MIN_AMOUNT),
            STAGE1_SCREEN_HMS[0],
            STAGE1_SCREEN_HMS[1],
            STAGE1_SCREEN_HMS[2],
            STAGE2_TOPUP_HMS[0],
            STAGE2_TOPUP_HMS[1],
            STAGE2_TOPUP_HMS[2],
            SUMMARY_HMS[0],
            SUMMARY_HMS[1],
            SUMMARY_HMS[2],
            CLEANUP_HMS[0],
            CLEANUP_HMS[1],
            CLEANUP_HMS[2],
        )
    )

    _build_static_universe(C)

    prewarm_dt = _today_target_dt(PREWARM_SCAN_HMS, now)
    stage1_dt = _today_target_dt(STAGE1_SCREEN_HMS, now)
    stage2_dt = _today_target_dt(STAGE2_TOPUP_HMS, now)
    stage2_deadline_dt = _today_target_dt(STAGE2_DEADLINE_HMS, now)
    summary_dt = _today_target_dt(SUMMARY_HMS, now)
    cleanup_dt = _today_target_dt(CLEANUP_HMS, now)

    if now > stage2_deadline_dt:
        _log(
            "[AUCTION_WATCH_LATE_START] now=%s after=09:24:57 skip_l2_subscribe=True"
            % now.strftime("%H:%M:%S")
        )
        return

    if now < prewarm_dt:
        _schedule_once(C, "auction_watch_prewarm", prewarm_dt, _run_prewarm_scan)

    if now < stage1_dt:
        _schedule_once(
            C, "auction_watch_screen", stage1_dt, _run_final_screen_and_subscribe
        )
    else:
        _run_final_screen_and_subscribe(C)

    if now < stage2_dt:
        _schedule_once(
            C, "auction_watch_stage2", stage2_dt, _run_stage2_topup_and_subscribe
        )
    else:
        _run_stage2_topup_and_subscribe(C)

    if now < summary_dt:
        _schedule_once(C, "auction_watch_summary", summary_dt, _finalize_and_report)
    else:
        _finalize_and_report(C)

    if AUTO_UNSUBSCRIBE_AFTER_SUMMARY:
        if now < cleanup_dt:
            _schedule_once(
                C,
                "auction_watch_cleanup",
                cleanup_dt,
                lambda ContextInfo: _cleanup_subscriptions(
                    ContextInfo, reason="post_summary_auto_cleanup"
                ),
            )
        else:
            _cleanup_subscriptions(C, reason="immediate_cleanup")


def handlebar(C):
    # 全流程由 schedule_run 与 subscribe_quote 回调驱动，避免历史 K 线遍历触发任何行为
    return


def stop(C):
    if (_SCREEN_DONE or _STAGE2_DONE) and not _SUMMARY_DONE:
        try:
            _finalize_and_report(C)
        except Exception as exc:
            _log("[AUCTION_WATCH_STOP_SUMMARY_FAIL] error=%r" % (exc,))
    _cleanup_subscriptions(C, reason="model_stop")
