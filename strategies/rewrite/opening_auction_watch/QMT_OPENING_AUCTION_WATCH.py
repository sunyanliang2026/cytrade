# coding: gbk
"""大QMT内置 Python 集合竞价高开筛选与尾盘3秒L2抢筹观察模型。

定位与约束：
1. 纯观察分析模型，不绑定交易账户，不调用任何下单/撤单接口。
2. 不读写任何本地指定文件，全部过程与汇总结果均通过 print 写入大QMT日志。
3. 严格单线程事件循环设计（init / handlebar / stop + schedule_run），不创建线程，不使用 sleep。
4. 目标运行环境：大QMT 内置 Python 3.12（仅使用标准库）。

核心流程：
1. 盘前启动（init）：
   - 读取沪深主板股票，剔除 ST/*ST/退市/显式停牌标的；
   - 按盘前昨收价 * 流通股本 <= 100 亿锁定静态底池，并打印样本供核对股本单位。
2. 09:24:15 预热扫描（可选诊断，不订阅）：
   - 对静态底池执行一次 get_full_tick，打印耗时和当前 >5% 候选数。
3. 09:24:35 最终筛选定池（确保 09:24:40 前完成）：
   - 取 09:24:35 最新竞价虚拟撮合价，保留高开严格大于 5% 的标的；
   - 剔除封死一字涨停（涨停价且无未匹配卖单 askVol[1] <= 0）；
   - 保留涨停价但仍有未匹配卖单（askVol[1] > 0，有开板可能）的标的；
   - 若超过 50 只，按 09:24:35 竞价虚拟匹配成交额降序截断前 50 只；
   - 立即对入选小池订阅 l2quote / l2order / l2transaction。
4. 09:24:57.000 ~ 09:25:00.000 最后 3 秒采样 + 09:25:00 ~ 09:26:00 延时消化尾窗：
   - 缓存事件时间落在 09:24:57.000 ~ 09:25:00.000 的买方委托（允许回调晚到）；
   - 缓存事件时间落在 09:25:00.000 ~ 09:26:00.000 的开盘集合竞价逐笔成交（剔除撤单）；
   - 记录 09:24:57 前后与 09:25 撮合后的 l2quote 盘口，兼顾沪市可能缺少竞价期 l2order 的情况。
5. 09:26:00 统一汇总输出：
   - 以 09:25 撮合结果确认最终撮合价与开盘成交额（缺失时用一次 get_full_tick 兜底）；
   - 通过 l2transaction.buyNo 与最后 3 秒买方委托号精准关联，统计 >100万 买单的
     严格溢价已成交（报价 > 最终撮合价）与有效大单已成交（报价 >= 最终撮合价）；
   - 输出 [AUCTION_WATCH_SUMMARY] / [AUCTION_WATCH_RANK] / [AUCTION_WATCH_CANDIDATES]。
6. 09:26:05 自动退订全部 L2 订阅并清理定时器，避免 09:30 开盘后影响同机实盘策略。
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
MAX_FLOAT_MARKET_CAP = 10_000_000_000.0  # 100 亿元
UNIVERSE_SAMPLE_LOG_COUNT = 5

# 09:24:35 竞价动态筛选条件（在 09:24:40 前完成）
MIN_OPEN_GAIN = 0.05  # 严格大于 +5%
EXCLUDE_LOCKED_LIMIT_UP = True  # 剔除无未匹配卖单的封死一字涨停
KEEP_LIMIT_UP_WITH_UNMATCHED_SELL = True  # 保留涨停价但仍有未匹配卖单（可能开板）
MAX_WATCH_STOCKS = 50
FULL_TICK_BATCH_SIZE = 500
L2_SUBSCRIBE_PERIODS = ("l2quote", "l2order", "l2transaction")

# 最后 3 秒大单主动买入统计口径
LARGE_ORDER_MIN_AMOUNT = 1_000_000.0  # 严格大于 100 万元
TOP_MATCHED_ORDERS_PER_STOCK = 3

# 关键时间节点（本地交易日时钟）
PREWARM_SCAN_HMS = (9, 24, 15)
FINAL_SCREEN_HMS = (9, 24, 35)
SCREEN_DEADLINE_HMS = (9, 24, 40)
FINAL_WINDOW_START_SECONDS = 9 * 3600 + 24 * 60 + 57.0  # 09:24:57.000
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
        # 光大 QMT 实测 InstrumentStatus > 0 表示连续停牌天数（0 为正常，-1 为特殊状态交由盘口过滤）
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
        stripped = text.lstrip("0")
        return stripped  # 全 0 视作无效委托号，避免误匹配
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
        return (
            value.hour * 3600.0
            + value.minute * 60.0
            + value.second
            + value.microsecond / 1_000_000.0
        )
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
            stamp = _dt.datetime.fromtimestamp(int(digits) + frac)
            return (
                stamp.hour * 3600.0
                + stamp.minute * 60.0
                + stamp.second
                + stamp.microsecond / 1_000_000.0
            )
        except Exception:
            return None
    if len(digits) == 13:
        try:
            stamp = _dt.datetime.fromtimestamp(int(digits) / 1000.0)
            return (
                stamp.hour * 3600.0
                + stamp.minute * 60.0
                + stamp.second
                + stamp.microsecond / 1_000_000.0
            )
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
    """解析集合竞价盘口，返回统一结构。

    集合竞价同价盘口约定（A 股手数单位 = 100 股）：
      bidPrice[0] == askPrice[0] > 0:
        virtual_price = bidPrice[0]
        matched_vol_lots = min(bidVol[0], askVol[0])
        unmatched_buy_lots = bidVol[1]
        unmatched_sell_lots = askVol[1]
    一字涨停卖盘为 0 时：
      bidPrice[0] > 0, askPrice[0] == 0:
        virtual_price = bidPrice[0], matched_vol_lots = 0, unmatched_sell_lots = 0
    """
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


def _evaluate_screen_candidate(static_item, tick_payload):
    """评估单只静态底池股票在 09:24:35 是否入选小池。"""
    pre_close = static_item["pre_close"]
    limit_up = static_item["limit_up"]
    book = _parse_auction_book(tick_payload, pre_close=pre_close)
    virtual_price = book["virtual_price"]
    gain = book["gain"]

    if not virtual_price or gain is None:
        return False, "no_auction_price", book
    if gain <= MIN_OPEN_GAIN + GAIN_EPSILON:
        return False, "gain_le_5pct", book

    at_limit_up = bool(limit_up and virtual_price >= limit_up - PRICE_EPSILON)
    has_unmatched_sell = bool(book["unmatched_sell_lots"] > 0.0)
    if at_limit_up and EXCLUDE_LOCKED_LIMIT_UP:
        if not (KEEP_LIMIT_UP_WITH_UNMATCHED_SELL and has_unmatched_sell):
            return False, "locked_limit_up", book

    book["at_limit_up"] = at_limit_up
    book["limit_up_open_risk"] = bool(at_limit_up and has_unmatched_sell)
    return True, "selected", book


# ======================== 盘前静态底池构建 ========================

def _fetch_sector_codes(C):
    getter = getattr(C, "get_stock_list_in_sector", None)
    if not callable(getter):
        _log("[AUCTION_WATCH_ERROR] ContextInfo 缺少 get_stock_list_in_sector 接口")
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
    """盘前锁定：主板 + 非ST/退市/停牌 + 盘前流通市值 <= 100 亿。"""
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
        "mv_over_100yi": 0,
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

        if float_mv > MAX_FLOAT_MARKET_CAP + AMOUNT_EPSILON:
            drop_reasons["mv_over_100yi"] += 1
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
        "[AUCTION_WATCH_UNIVERSE] raw=%d main_board=%d static_le_100yi=%d "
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


# ======================== 竞价批量快照与定池 ========================

def _fetch_full_ticks_batched(C, codes, batch_size=FULL_TICK_BATCH_SIZE):
    getter = getattr(C, "get_full_tick", None)
    if not callable(getter):
        _log("[AUCTION_WATCH_ERROR] ContextInfo 缺少 get_full_tick 接口")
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


def _scan_static_universe(C, tag="final"):
    codes = sorted(_STATIC_UNIVERSE.keys())
    started = time.monotonic()
    ticks = _fetch_full_ticks_batched(C, codes)
    tick_ms = (time.monotonic() - started) * 1000.0

    matched = []
    reasons = {
        "missing_tick": 0,
        "no_auction_price": 0,
        "gain_le_5pct": 0,
        "locked_limit_up": 0,
        "selected": 0,
        "selected_limit_up_open_risk": 0,
    }

    for code in codes:
        static_item = _STATIC_UNIVERSE[code]
        tick_payload = ticks.get(code)
        if not tick_payload:
            reasons["missing_tick"] += 1
            continue
        ok, reason, book = _evaluate_screen_candidate(static_item, tick_payload)
        if not ok:
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        reasons["selected"] += 1
        if book.get("limit_up_open_risk"):
            reasons["selected_limit_up_open_risk"] += 1
        matched.append({
            "code": code,
            "static": static_item,
            "book": book,
        })

    matched.sort(
        key=lambda item: (
            -float(item["book"].get("matched_amount") or 0.0),
            -float(item["book"].get("gain") or 0.0),
            item["code"],
        )
    )
    total_ms = (time.monotonic() - started) * 1000.0
    _log(
        "[AUCTION_WATCH_SCAN_%s] universe=%d ticks=%d matched=%d "
        "(limit_up_open_risk=%d) locked_limit_up_dropped=%d "
        "tick_ms=%.1f total_ms=%.1f"
        % (
            tag.upper(),
            len(codes),
            len(ticks),
            len(matched),
            reasons["selected_limit_up_open_risk"],
            reasons["locked_limit_up"],
            tick_ms,
            total_ms,
        )
    )
    return matched, reasons, total_ms


def _new_watch_instance(candidate):
    static_item = candidate["static"]
    book = candidate["book"]
    code = candidate["code"]
    return {
        "code": code,
        "name": static_item["name"],
        "pre_close": static_item["pre_close"],
        "limit_up": static_item["limit_up"],
        "float_volume": static_item["float_volume"],
        "float_mv": static_item["float_mv"],
        "screen_price": book["virtual_price"],
        "screen_gain": book["gain"],
        "screen_matched_amount": book["matched_amount"],
        "screen_unmatched_sell_lots": book["unmatched_sell_lots"],
        "screen_unmatched_sell_amount": book["unmatched_sell_amount"],
        "screen_limit_up_open_risk": bool(book.get("limit_up_open_risk")),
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
        "quote_first_in_3s": None, # (event_sec, book) 若缺少 09:24:57 前盘口，用 3s 内最早盘口兜底
        "quote_end_3s": None,      # (event_sec, book) 最新同价盘口 <= 09:25:00.000
        "quote_final": None,       # (event_sec, book) 09:25:00 ~ 09:26:00 最终撮合盘口
        # 最后 3 秒买方委托（09:24:57.000 ~ 09:25:00.000）
        "last3s_buy_orders": [],
        "last3s_buy_by_no": {},
        "seen_order_keys": set(),
        # 09:25 集合竞价逐笔成交（09:25:00.000 ~ 09:26:00.000）
        "auction_tx_by_buy_no": {},   # buy_no -> {"volume": float, "amount": float, "count": int}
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
    _scan_static_universe(C, tag="prewarm")


def _run_final_screen_and_subscribe(C):
    global _SCREEN_DONE
    if _SCREEN_DONE:
        return
    _SCREEN_DONE = True
    matched, reasons, scan_ms = _scan_static_universe(C, tag="final")

    truncated_count = max(0, len(matched) - MAX_WATCH_STOCKS)
    cutoff_amount = 0.0
    selected = matched[:MAX_WATCH_STOCKS]
    if truncated_count > 0 and selected:
        cutoff_amount = float(selected[-1]["book"].get("matched_amount") or 0.0)

    _WATCH_INSTANCES.clear()
    sub_started = time.monotonic()
    for item in selected:
        inst = _new_watch_instance(item)
        _WATCH_INSTANCES[inst["code"]] = inst
        for period in L2_SUBSCRIBE_PERIODS:
            _subscribe_period(C, inst, period)
    sub_ms = (time.monotonic() - sub_started) * 1000.0

    _SCREEN_STATS["final_matched_count"] = len(matched)
    _SCREEN_STATS["final_selected_count"] = len(selected)
    _SCREEN_STATS["final_truncated_count"] = truncated_count
    _SCREEN_STATS["final_cutoff_amount"] = cutoff_amount
    _SCREEN_STATS["final_reasons"] = dict(reasons)
    _SCREEN_STATS["final_scan_ms"] = scan_ms
    _SCREEN_STATS["final_sub_ms"] = sub_ms

    now_dt = _now_dt()
    now_sec = (
        now_dt.hour * 3600.0
        + now_dt.minute * 60.0
        + now_dt.second
        + now_dt.microsecond / 1_000_000.0
    )
    deadline_ok = now_sec <= _hms_to_seconds(SCREEN_DEADLINE_HMS)
    _log(
        "[AUCTION_WATCH_POOL_LOCKED] matched=%d selected=%d cap=%d truncated=%d "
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
            "%s [gain=%.2f%%,match=%s%s]"
            % (
                _stock_label(item["code"], item["static"]),
                float(item["book"]["gain"] or 0.0) * 100.0,
                _format_wan(item["book"]["matched_amount"]),
                ",risk_lu=Y" if item["book"].get("limit_up_open_risk") else "",
            )
            for item in selected
        )
        _log("[AUCTION_WATCH_POOL_LIST] %s" % preview)


# ======================== L2 实时回调处理（轻量聚合） ========================

def _compute_delay_ms(event_sec, received_epoch):
    if event_sec is None:
        return None
    stamp = _dt.datetime.fromtimestamp(received_epoch)
    local_sec = (
        stamp.hour * 3600.0
        + stamp.minute * 60.0
        + stamp.second
        + stamp.microsecond / 1_000_000.0
    )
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
        if event_sec <= FINAL_WINDOW_START_SECONDS + PRICE_EPSILON:
            prev = inst["quote_pre_3s"]
            if prev is None or event_sec >= prev[0]:
                inst["quote_pre_3s"] = (event_sec, book)
        elif event_sec <= FINAL_WINDOW_END_SECONDS + PRICE_EPSILON:
            if inst["quote_first_in_3s"] is None or event_sec < inst["quote_first_in_3s"][0]:
                inst["quote_first_in_3s"] = (event_sec, book)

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

        if not _is_buy_order(source):
            continue

        price = _safe_float(_field(source, "price"))
        volume = _safe_float(_field(source, "volume"))
        if not price or not volume:
            continue

        entrust_no = _normalize_order_id(
            _field(source, "entrustNo", "orderNo", "order_id", "entrust_no")
        )
        dedup_key = entrust_no or (
            "evt:%.3f:%.4f:%.1f" % (event_sec, price, volume)
        )
        seen_keys = inst["seen_order_keys"]
        if dedup_key in seen_keys:
            continue
        if len(seen_keys) < MAX_ORDER_KEY_DEDUP:
            seen_keys.add(dedup_key)

        amount = _order_amount(price, volume, _field(source, "amount"))
        order_rec = {
            "entrust_no": entrust_no,
            "event_sec": event_sec,
            "price": price,
            "volume": volume,
            "amount": amount,
            "is_large": amount > LARGE_ORDER_MIN_AMOUNT + AMOUNT_EPSILON,
        }
        inst["last3s_buy_orders"].append(order_rec)
        if entrust_no:
            inst["last3s_buy_by_no"][entrust_no] = order_rec
            if not inst["sample_entrust_no"]:
                inst["sample_entrust_no"] = entrust_no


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


# ======================== 09:26:00 统一结算与日志输出 ========================

def _compute_stock_result(inst, fallback_tick=None):
    pre_close = inst["pre_close"]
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
        final_price_source = "screen_092435"

    # 2. 确认开盘竞价总成交额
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

    # 3. l2quote 最后 3 秒盘口增量（沪深通用）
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

    # 4. 最后 3 秒买方委托与 09:25 集合竞价成交 buyNo 精准归因
    tx_by_buy_no = inst["auction_tx_by_buy_no"]
    last3s_orders = inst["last3s_buy_orders"]

    all_last3s_buy_order_amount = 0.0
    all_last3s_buy_filled_amount = 0.0
    any_buy_no_matched = False

    strict_above_order_count = 0
    strict_above_order_amount = 0.0
    strict_above_filled_count = 0
    strict_above_filled_amount = 0.0

    ge_match_order_count = 0
    ge_match_order_amount = 0.0
    ge_match_filled_count = 0
    ge_match_filled_amount = 0.0

    matched_large_details = []

    for rec in last3s_orders:
        order_price = rec["price"]
        order_amt = rec["amount"]
        entrust_no = rec["entrust_no"]
        all_last3s_buy_order_amount += order_amt

        tx_hit = tx_by_buy_no.get(entrust_no) if entrust_no else None
        filled_vol = tx_hit["volume"] if tx_hit else 0.0
        filled_amt = tx_hit["amount"] if tx_hit else 0.0
        if filled_amt > 0.0:
            any_buy_no_matched = True
            all_last3s_buy_filled_amount += filled_amt

        if not rec["is_large"] or not final_price:
            continue

        is_strict_above = order_price > final_price + PRICE_EPSILON
        is_ge_match = order_price >= final_price - PRICE_EPSILON

        if is_strict_above:
            strict_above_order_count += 1
            strict_above_order_amount += order_amt
            if filled_amt > 0.0:
                strict_above_filled_count += 1
                strict_above_filled_amount += filled_amt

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
                })

    matched_large_details.sort(
        key=lambda item: (-item["strict_above"], -item["filled_amount"], item["event_sec"])
    )

    has_last3s_order = len(last3s_orders) > 0
    has_tx = inst["auction_tx_count"] > 0
    if has_last3s_order and has_tx:
        l2_detail_status = (
            "ORDER_AND_TX_MATCHED" if any_buy_no_matched else "ORDER_AND_TX_NO_MATCH"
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

    # 精选候选标记：区分“确认溢价大单成交 / 平价大单成交 / 缺委托时的盘口强增量提示”
    candidate_tag = ""
    if strict_above_filled_amount > 0.0:
        candidate_tag = "STRICT_ABOVE_FILLED"
    elif ge_match_filled_amount > 0.0:
        candidate_tag = "AT_MATCH_FILLED"
    elif (
        l2_detail_status in ("TX_ONLY_NO_ORDER", "QUOTE_ONLY")
        and amount_delta_3s > LARGE_ORDER_MIN_AMOUNT + AMOUNT_EPSILON
        and price_lift_3s_pct >= -1e-6
    ):
        candidate_tag = "BOOK_3S_SURGE_NO_ORDER"

    return {
        "code": inst["code"],
        "name": inst["name"],
        "float_mv": inst["float_mv"],
        "pre_close": pre_close,
        "limit_up": inst["limit_up"],
        "screen_gain_pct": float(inst["screen_gain"] or 0.0) * 100.0,
        "screen_limit_up_open_risk": inst["screen_limit_up_open_risk"],
        "final_price": final_price or 0.0,
        "final_price_source": final_price_source,
        "final_gain_pct": final_gain * 100.0,
        "final_open_amount": final_open_amount,
        "price_lift_3s_pct": price_lift_3s_pct,
        "amount_delta_3s": amount_delta_3s,
        "amount_delta_3s_ratio": amount_delta_3s_ratio,
        "last3s_buy_order_count": len(last3s_orders),
        "all_last3s_buy_order_amount": all_last3s_buy_order_amount,
        "all_last3s_buy_filled_amount": all_last3s_buy_filled_amount,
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
        "l2_detail_status": l2_detail_status,
        "candidate_tag": candidate_tag,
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


def _finalize_and_report(C):
    global _SUMMARY_DONE
    if _SUMMARY_DONE:
        return []
    _SUMMARY_DONE = True

    watch_codes = sorted(_WATCH_INSTANCES.keys())
    if not watch_codes:
        _log(
            "[AUCTION_WATCH_SUMMARY] watch=0 static=%d matched=%d reason=empty_pool"
            % (
                _SCREEN_STATS.get("static_universe_count", 0),
                _SCREEN_STATS.get("final_matched_count", 0),
            )
        )
        return []

    # 09:26:00 做一次小池 full_tick 兜底，确保每只股票都能拿到权威开盘价与开盘成交额
    fallback_ticks = _fetch_full_ticks_batched(C, watch_codes)
    results = [
        _compute_stock_result(_WATCH_INSTANCES[code], fallback_ticks.get(code))
        for code in watch_codes
    ]

    results.sort(
        key=lambda r: (
            -r["strict_above_filled_amount"],
            -r["ge_match_filled_amount"],
            -r["strict_above_order_amount"],
            -r["amount_delta_3s"],
            -r["final_open_amount"],
            r["code"],
        )
    )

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

    candidates = [row for row in results if row["candidate_tag"]]

    _log(
        "[AUCTION_WATCH_SUMMARY] raw=%d main_board=%d static_le_100yi=%d "
        "screen_matched=%d watched=%d truncated=%d candidates=%d "
        "callbacks=quote:%d,order:%d,tx:%d l2_status=%s"
        % (
            _SCREEN_STATS.get("raw_sector_count", 0),
            _SCREEN_STATS.get("main_board_count", 0),
            _SCREEN_STATS.get("static_universe_count", 0),
            _SCREEN_STATS.get("final_matched_count", 0),
            len(results),
            _SCREEN_STATS.get("final_truncated_count", 0),
            len(candidates),
            _CALLBACK_COUNTS["l2quote"],
            _CALLBACK_COUNTS["l2order"],
            _CALLBACK_COUNTS["l2transaction"],
            ",".join("%s=%d" % item for item in sorted(status_dist.items())) or "none",
        )
    )
    if no_match_samples:
        _log(
            "[AUCTION_WATCH_BUYNO_DIAG] no_match_samples=%s"
            % " | ".join(no_match_samples)
        )

    for rank, row in enumerate(results, 1):
        top_orders_text = "none"
        if row["matched_large_details"]:
            top_orders_text = ";".join(
                "%s@%s(px=%.2f%s,ord=%s,fill=%s,r=%.0f%%)"
                % (
                    item["entrust_no"] or "no_id",
                    _format_hms_ms(item["event_sec"]),
                    item["price"],
                    ">" if item["strict_above"] else "=",
                    _format_wan(item["order_amount"]),
                    _format_wan(item["filled_amount"]),
                    item["fill_ratio"] * 100.0,
                )
                for item in row["matched_large_details"]
            )
        _log(
            "[AUCTION_WATCH_RANK] #%02d %s mv=%s gain=%.2f%%->%.2f%% px=%.2f "
            "open_amt=%s strict_gt_fill=%s(cnt=%d,pct=%.1f%%,ord=%s/%d) "
            "ge_fill=%s(cnt=%d,pct=%.1f%%) delta3s=%s(pct=%.1f%%,lift=%+.2f%%) "
            "status=%s tag=%s risk_lu=%s max_delay_ms=%s/%s top_orders=[%s]"
            % (
                rank,
                _stock_label(row["code"], row),
                _format_yi(row["float_mv"]),
                row["screen_gain_pct"],
                row["final_gain_pct"],
                row["final_price"],
                _format_wan(row["final_open_amount"]),
                _format_wan(row["strict_above_filled_amount"]),
                row["strict_above_filled_count"],
                row["strict_above_filled_ratio"] * 100.0,
                _format_wan(row["strict_above_order_amount"]),
                row["strict_above_order_count"],
                _format_wan(row["ge_match_filled_amount"]),
                row["ge_match_filled_count"],
                row["ge_match_filled_ratio"] * 100.0,
                _format_wan(row["amount_delta_3s"]),
                row["amount_delta_3s_ratio"] * 100.0,
                row["price_lift_3s_pct"],
                row["l2_detail_status"],
                row["candidate_tag"] or "NONE",
                "Y" if row["screen_limit_up_open_risk"] else "N",
                "%.0f" % row["max_order_delay_ms"]
                if row["max_order_delay_ms"] is not None
                else "n/a",
                "%.0f" % row["max_tx_delay_ms"]
                if row["max_tx_delay_ms"] is not None
                else "n/a",
                top_orders_text,
            )
        )

    if candidates:
        summary_items = [
            "%s [%s,open=%.2f%%,lift=%+.2f%%,gt_fill=%s,ge_fill=%s,d3s=%s]"
            % (
                _stock_label(row["code"], row),
                row["candidate_tag"],
                row["final_gain_pct"],
                row["price_lift_3s_pct"],
                _format_wan(row["strict_above_filled_amount"]),
                _format_wan(row["ge_match_filled_amount"]),
                _format_wan(row["amount_delta_3s"]),
            )
            for row in candidates
        ]
        _log(
            "[AUCTION_WATCH_CANDIDATES] count=%d list=%s"
            % (len(candidates), " | ".join(summary_items))
        )
    else:
        _log("[AUCTION_WATCH_CANDIDATES] count=0 list=none")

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
    global _PREWARM_DONE, _SCREEN_DONE, _SUMMARY_DONE, _CLEANUP_DONE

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
    _SUMMARY_DONE = False
    _CLEANUP_DONE = False
    _FIELD_SAMPLES_LOGGED["l2order"] = False
    _FIELD_SAMPLES_LOGGED["l2transaction"] = False
    _CALLBACK_COUNTS.update({"l2quote": 0, "l2order": 0, "l2transaction": 0})

    _log(
        "[AUCTION_WATCH_INIT] day=%s observe_only=%s max_mv=%s min_gain=>%.1f%% "
        "keep_lu_unmatched_sell=%s cap=%d large_order=>%s summary=%02d:%02d:%02d "
        "cleanup=%02d:%02d:%02d log_only=True"
        % (
            _DAY,
            OBSERVE_ONLY,
            _format_yi(MAX_FLOAT_MARKET_CAP),
            MIN_OPEN_GAIN * 100.0,
            KEEP_LIMIT_UP_WITH_UNMATCHED_SELL,
            MAX_WATCH_STOCKS,
            _format_wan(LARGE_ORDER_MIN_AMOUNT),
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
    screen_dt = _today_target_dt(FINAL_SCREEN_HMS, now)
    deadline_dt = _today_target_dt(SCREEN_DEADLINE_HMS, now)
    summary_dt = _today_target_dt(SUMMARY_HMS, now)
    cleanup_dt = _today_target_dt(CLEANUP_HMS, now)

    if now > deadline_dt:
        _log(
            "[AUCTION_WATCH_LATE_START] now=%s 已晚于 09:24:40 定池截止时间，"
            "本次仅完成盘前静态底池自检，不订阅盘中 L2 行情"
            % now.strftime("%H:%M:%S")
        )
        return

    if now < prewarm_dt:
        _schedule_once(C, "auction_watch_prewarm", prewarm_dt, _run_prewarm_scan)

    if now < screen_dt:
        _schedule_once(
            C, "auction_watch_screen", screen_dt, _run_final_screen_and_subscribe
        )
    else:
        # 09:24:35 ~ 09:24:40 之间启动：立即执行定池并订阅
        _run_final_screen_and_subscribe(C)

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
    if _SCREEN_DONE and not _SUMMARY_DONE:
        try:
            _finalize_and_report(C)
        except Exception as exc:
            _log("[AUCTION_WATCH_STOP_SUMMARY_FAIL] error=%r" % (exc,))
    _cleanup_subscriptions(C, reason="model_stop")
