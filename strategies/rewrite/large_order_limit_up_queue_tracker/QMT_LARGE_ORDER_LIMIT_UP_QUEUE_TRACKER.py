# coding: gbk
"""大QMT内置 Python 大单打板模型。

只使用 QMT 模型上下文、subscribe_quote、行情函数和内置交易函数。
ENABLE_LIVE_ORDERS 默认为 True，使用配置的 QMT 资金账号运行。
"""

from collections import deque
import datetime as _dt
import math
import re
import time


# ------------------------- operator configuration -------------------------
ENABLE_LIVE_ORDERS = True
ACCOUNT_ID = "32011276"
ACCOUNT_TYPE = "stock"
STRATEGY_NAME = "large_order_limit_up_queue_tracker"
ORDER_TYPE_BUY = 1101
PRICE_TYPE_LIMIT = 11

POOL_TRADE_DATE = "20261225"

POOL_ITEMS = (
    ("002645", 18000.0),
    ("600392", 18000.0),
    ("600058", 18000.0),
    ("600868", 18000.0),
    ("002882", 18000.0),
    ("603906", 18000.0),
    ("600120", 18000.0),
    ("002101", 18000.0),
)

LARGE_ORDER_MIN_VOLUME_SHARES = 900000
LARGE_ORDER_MIN_AMOUNT = 5000000.0
LARGE_ORDER_CONFIRM_MIN_AMOUNT = 1500000.0
LARGE_ORDER_CONFIRM_WINDOW_SECONDS = 1.0
RESEAL_MIN_SEAL_SECONDS = 10.0
RESEAL_MIN_PEAK_AMOUNT = 100000000.0
RESEAL_BREAK_SECONDS = 3.0
LIMIT_UP_OPEN_FIRST_RESEAL_BREAK_SECONDS = 20.0
FIRST_SEAL_TRIGGER_WINDOW_SECONDS = 4.0
FIRST_SEAL_LOW_FILTER_MIN_OPEN_GAIN = 0.04
RESEAL_TRIGGER_WINDOW_SECONDS = 4.0
QUEUE_FOLLOW_VERIFY_ORDER_MIN_AMOUNT = 1000000.0
QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT = 10000000.0
QUEUE_FOLLOW_VERIFY_CANCEL_REASON = "queue_amount_below_threshold"
ORDER_LOOKUP_RETRY_INTERVAL_SECONDS = 0.1
ORDER_LOOKUP_MAX_ATTEMPTS = 10
CANCEL_RETRY_INTERVAL_SECONDS = 0.1
CANCEL_MAX_ATTEMPTS = 3

PERIODS = ("l2quote", "l2order", "l2transaction")
DEBUG_SUMMARY_INTERVAL_SECONDS = 600
EXTERNAL_CANCEL_WAIT_LOG_INTERVAL_SECONDS = 60.0
DEBUG_LATENCY_WARN_THRESHOLD_MS = 2000.0
DEBUG_L2ORDER_LATENCY_WARN_THRESHOLD_MS = 1200.0
DEBUG_LATENCY_WARN_INTERVAL_SECONDS = 10.0
MAX_SIGNAL_QUOTE_DELAY_MS = 2000.0
TRACKING_STOP_RETURN_RATIO = -0.03
FRESHNESS_MAX_DELAY_MS = {
    "l2quote": 2000.0,
    "l2order": 1500.0,
    "l2transaction": 1500.0,
}
FRESHNESS_FUTURE_TOLERANCE_MS = 1000.0
SEEN_ORDER_KEY_MAX_COUNT = 1000
L2ORDER_PREWARM_SECONDS = 9 * 60 * 60 + 29 * 60 + 50
L2ORDER_SUBSCRIBE_SECONDS = L2ORDER_PREWARM_SECONDS
L2ORDER_FRESHNESS_CHECK_SECONDS = 9 * 60 * 60 + 30 * 60 + 15
L2ORDER_FIRST_RESUBSCRIBE_SECONDS = 9 * 60 * 60 + 30 * 60 + 20
L2ORDER_STRATEGY_ENABLE_SECONDS = 9 * 60 * 60 + 30 * 60 + 30
L2ORDER_SUBSCRIBE_GAIN = 0.07
L2TRANSACTION_SUBSCRIBE_GAIN = 0.06
L2ORDER_SUBSCRIBE_RETRY_SECONDS = 1.0
L2ORDER_SUBSCRIBE_MAX_ATTEMPTS = 3
L2ORDER_SUBSCRIBE_BATCH = 5
L2ORDER_SUBSCRIBE_BATCH_DELAY_SECONDS = 1.0
L2ORDER_DRAIN_WINDOW_SECONDS = 5.0
L2ORDER_DRAIN_LOG_INTERVAL_SECONDS = 1.0
L2ORDER_RESUBSCRIBE_MAX_ATTEMPTS = 2
QUEUE_CAPTURE_FALLBACK_SECONDS = 1.0
QUEUE_CANCEL_RATIO_THRESHOLD = 0.70
QUEUE_CANCEL_RATIO_CANCEL_REASON = (
    "queue_cancel_ratio_exceeded_%dpct" %
    int(round(QUEUE_CANCEL_RATIO_THRESHOLD * 100.0))
)
QUEUE_CANCEL_RATIO_2MIN_WINDOW_SECONDS = 120.0
QUEUE_CANCEL_RATIO_2MIN_THRESHOLD = 0.45
QUEUE_CANCEL_RATIO_2MIN_CANCEL_REASON = (
    "queue_cancel_ratio_2min_%dpct" %
    int(round(QUEUE_CANCEL_RATIO_2MIN_THRESHOLD * 100.0))
)
QUEUE_SENTINEL_VOLUME_SHARES = 100
QUEUE_SENTINEL_PRICE_OFFSET = 0.01
QUEUE_SENTINEL_LOOKUP_RETRY_SECONDS = 0.1
QUEUE_SENTINEL_LOOKUP_MAX_ATTEMPTS = 10
QUEUE_SENTINEL_CANCEL_MAX_ATTEMPTS = 3
QUEUE_SENTINEL_CANCEL_RETRY_SECONDS = 0.2
L2_PERIODS = set(PERIODS)
VALIDATED_SUBMIT_REASONS = frozenset(("首封大单", "回封大单"))
STATE_WAIT_INITIAL = "WAIT_INITIAL_QUOTE"
STATE_READY = "READY"
STATE_WAIT_RESEAL = "WAIT_RESEAL"
STATE_DONE = "DONE"
STATE_SKIPPED = "SKIPPED_NEGATIVE_RETURN"

class _NoopLock(object):
    """QMT native model callbacks are serialized; never wait in the model thread."""
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False


_LOCK = _NoopLock()
_C = None
_INSTANCES = {}
_SUBSCRIPTIONS = []
_SUB_SUCCESS = 0
_SUB_FAILED = 0
_DAY = ""
_LAST_SUMMARY = 0.0
_COUNTERS = {"orders": 0, "deals": 0, "cancels": 0, "l2": 0}
_PERIOD_COUNTS = {}
_CALLBACK_COUNTS = {}
_FIRST_CALLBACKS = {}
_LAST_EVENT_TIMES = {}
_LATENCY_STATS = {}
_LATENCY_LAST_WARN = {}
_LAST_RECEIVED_AT = {}
_GAP_STATS = {}
_LATEST_EVENT_EPOCH = {}
_STARTUP_EVENT_WATERMARK = {}
_FRESHNESS_DROPS = {}
_FRESHNESS_LAST_LOG = {}
_ENTRY_DROPS = {}
_AUCTION_RETRY_TIMER = None
_L2ORDER_SUBSCRIBE_TIMER = None
_L2ORDER_ENABLE_TIMER = None
_L2ORDER_STRATEGY_ENABLED = False
_L2ORDER_FRESHNESS_ENABLED = False
_SESSION_CLOSE_TIMER = None
_SESSION_STRATEGY_STOPPED = False


def _now():
    return time.monotonic()


def _wall_seconds_since_midnight(timestamp=None):
    stamp = _dt.datetime.fromtimestamp(time.time() if timestamp is None else timestamp)
    return (stamp.hour * 3600.0 + stamp.minute * 60.0 +
            stamp.second + stamp.microsecond / 1000000.0)


def _safe_float(value):
    try:
        value = float(value)
        return value if value == value and value > 0 else None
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
    code = str(code or "").strip().upper()
    if "." in code:
        return code
    if code.isdigit() and len(code) == 6:
        return code + (".SH" if code.startswith(("5", "6", "9")) else ".SZ")
    return code


def _event_time(value=None):
    """Return HHMMSS from QMT time/stime values; never use it for elapsed time."""
    if value is None:
        return ""
    text = str(value).strip()
    if "." in text:
        integer = text.split(".", 1)[0]
        if integer.isdigit() and len(integer) >= 14:
            return integer[8:14]
        if integer.isdigit() and len(integer) <= 6:
            return integer.zfill(6)
    if text.isdigit():
        if len(text) >= 14 and len(text) <= 18:
            return text[8:14]
        if len(text) == 13:
            try:
                return _dt.datetime.fromtimestamp(int(text) / 1000.0).strftime("%H%M%S")
            except Exception:
                return ""
        if 7 <= len(text) <= 9:
            if text.startswith("0"):
                return text[:6]
            return text.zfill(9)[:6]
        if len(text) >= 8:
            return text[:6]
        if len(text) <= 6:
            return text.zfill(6)
    return text.replace(":", "")[-6:]


def _event_seconds(value=None):
    """Return seconds since midnight, retaining milliseconds when available."""
    if value is None:
        return None
    text = str(value).strip()
    integer, dot, fraction = text.partition(".")
    digits = "".join(ch for ch in integer if ch.isdigit())
    fraction = "".join(ch for ch in fraction if ch.isdigit()) if dot else ""
    if len(digits) == 10:
        try:
            fractional = float("0." + fraction) if fraction else 0.0
            stamp = _dt.datetime.fromtimestamp(int(digits) + fractional)
            return (stamp.hour * 3600.0 + stamp.minute * 60.0 + stamp.second +
                    stamp.microsecond / 1000000.0)
        except Exception:
            return None
    if len(digits) == 13:
        try:
            stamp = _dt.datetime.fromtimestamp(int(digits) / 1000.0)
            return (stamp.hour * 3600.0 + stamp.minute * 60.0 + stamp.second +
                    stamp.microsecond / 1000000.0)
        except Exception:
            return None
    if len(digits) >= 14:
        hhmmss = digits[8:14]
        extra = digits[14:] + fraction
    elif len(digits) >= 9:
        hhmmss = digits[:6]
        extra = digits[6:] + fraction
    elif len(digits) >= 6:
        hhmmss = digits[-6:]
        extra = fraction
    else:
        return None
    try:
        hour, minute, second = int(hhmmss[:2]), int(hhmmss[2:4]), int(hhmmss[4:6])
        if hour > 23 or minute > 59 or second > 59:
            return None
        milliseconds = int((extra + "000")[:3]) if extra else 0
        return hour * 3600.0 + minute * 60.0 + second + milliseconds / 1000.0
    except Exception:
        return None


def _market_data_day(source):
    for field in ("TradingDay", "tradingDay", "m_strTradingDay", "tradeDate",
                  "dataTime", "time", "stime", "timetag", "timestamp"):
        raw = _field(source, field)
        if isinstance(raw, _dt.datetime):
            return raw.strftime("%Y%m%d")
        text = str(raw or "").strip()
        integer = text.split(".", 1)[0]
        digits = "".join(ch for ch in integer if ch.isdigit())
        if len(digits) == 8:
            return digits
        if len(digits) == 10:
            try:
                return _dt.datetime.fromtimestamp(int(digits)).strftime("%Y%m%d")
            except Exception:
                continue
        if len(digits) == 13:
            try:
                return _dt.datetime.fromtimestamp(int(digits) / 1000.0).strftime("%Y%m%d")
            except Exception:
                continue
        if 14 <= len(digits) <= 18:
            return digits[:8]
    return ""


def _event_has_milliseconds(value=None):
    if value is None:
        return False
    if isinstance(value, _dt.datetime):
        return True
    text = str(value).strip()
    integer, dot, fraction = text.partition(".")
    digits = "".join(ch for ch in integer if ch.isdigit())
    if dot and any(ch.isdigit() for ch in fraction):
        return True
    if len(digits) == 13 or len(digits) >= 15:
        return True
    return False


def _event_has_absolute_milliseconds(value=None):
    """Return whether the value has enough date/time precision for a gate."""
    if not _event_has_milliseconds(value):
        return False
    if isinstance(value, _dt.datetime):
        return True
    text = str(value).strip()
    integer, dot, fraction = text.partition(".")
    digits = "".join(ch for ch in integer if ch.isdigit())
    if len(digits) == 13:
        return True
    if len(digits) == 10:
        return bool(dot and any(ch.isdigit() for ch in fraction))
    # Full YYYYMMDD timestamps need at least one subsecond digit. A bare
    # HHMMSS.mmm value remains useful for session routing, but has no date.
    return len(digits) >= 14


def _event_epoch_seconds(value=None, reference_at=None):
    """Convert an absolute QMT event value to local epoch seconds."""
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        try:
            return value.timestamp()
        except Exception:
            return None
    text = str(value).strip()
    integer, dot, fraction = text.partition(".")
    digits = "".join(ch for ch in integer if ch.isdigit())
    fraction = "".join(ch for ch in fraction if ch.isdigit()) if dot else ""
    try:
        if len(digits) == 13:
            fractional_ms = float("0." + fraction) if fraction else 0.0
            return (float(int(digits)) + fractional_ms) / 1000.0
        if len(digits) == 10:
            fractional = float("0." + fraction) if fraction else 0.0
            return float(int(digits)) + fractional
        if len(digits) >= 14:
            stamp = _dt.datetime.strptime(digits[:14], "%Y%m%d%H%M%S")
            extra = digits[14:] + fraction
            micros = int((extra + "000000")[:6]) if extra else 0
            return stamp.timestamp() + micros / 1000000.0
        if len(digits) < 6:
            return None
        hhmmss = digits[:6]
        hour, minute, second = (int(hhmmss[:2]), int(hhmmss[2:4]),
                                int(hhmmss[4:6]))
        if hour > 23 or minute > 59 or second > 59:
            return None
        extra = digits[6:] + fraction
        micros = int((extra + "000000")[:6]) if extra else 0
        reference = _dt.datetime.fromtimestamp(
            time.time() if reference_at is None else reference_at)
        stamp = _dt.datetime.combine(
            reference.date(), _dt.time(hour, minute, second, micros))
        return stamp.timestamp()
    except Exception:
        return None


def _record_freshness_drop(code, period, reason, event_raw, delay_ms):
    stats = _FRESHNESS_DROPS.setdefault(period, {
        "count": 0, "last_reason": "", "last_delay_ms": None,
    })
    stats["count"] += 1
    stats["last_reason"] = reason
    stats["last_delay_ms"] = delay_ms
    key = (period, code)
    now = _now()
    if now - _FRESHNESS_LAST_LOG.get(key, 0.0) < DEBUG_LATENCY_WARN_INTERVAL_SECONDS:
        return
    _FRESHNESS_LAST_LOG[key] = now
    _log("[FRESHNESS_DROP] period=%s code=%s reason=%s delay_ms=%s event_time=%s" % (
        period, code, reason,
        "%.0f" % delay_ms if delay_ms is not None else "n/a",
        _format_event_timestamp(event_raw) or str(event_raw or "")))


def _record_entry_drop(period, reason):
    """Count cheap callback rejects without retaining their payloads."""
    stats = _ENTRY_DROPS.setdefault(period, {"count": 0, "reasons": {}})
    stats["count"] += 1
    reasons = stats["reasons"]
    reasons[reason] = reasons.get(reason, 0) + 1


def _freshness_gate(code, period, payload, received_at, record_latest=True):
    """Reject event times that cannot safely drive live strategy decisions."""
    event_raw = _field(payload, "time", "stime", "timestamp")
    event_text = "" if event_raw is None else str(event_raw).strip()
    if not event_text:
        _record_freshness_drop(code, period, "missing_event_time", event_raw, None)
        return False, event_raw, None
    digits = "".join(ch for ch in event_text if ch.isdigit())
    if not digits or not any(ch != "0" for ch in digits):
        _record_freshness_drop(code, period, "invalid_event_time", event_raw, None)
        return False, event_raw, None
    # Session-only or second-resolution timestamps can be logged, but cannot
    # establish event freshness closely enough to drive strategy state.
    if not _event_has_absolute_milliseconds(event_raw):
        if _event_seconds(event_raw) is None:
            _record_freshness_drop(code, period, "invalid_event_time", event_raw, None)
            return False, event_raw, None
        _record_freshness_drop(code, period, "unverifiable_event_time", event_raw, None)
        return False, event_raw, None
    event_epoch = _event_epoch_seconds(event_raw, received_at)
    if event_epoch is None:
        _record_freshness_drop(code, period, "invalid_event_time", event_raw, None)
        return False, event_raw, None
    delay_ms = (received_at - event_epoch) * 1000.0
    if delay_ms < -FRESHNESS_FUTURE_TOLERANCE_MS:
        _record_freshness_drop(code, period, "future_event", event_raw, delay_ms)
        return False, event_raw, delay_ms
    max_delay_ms = FRESHNESS_MAX_DELAY_MS.get(period)
    if max_delay_ms is not None and delay_ms > max_delay_ms:
        _record_freshness_drop(code, period, "stale_event", event_raw, delay_ms)
        return False, event_raw, delay_ms
    watermark = _STARTUP_EVENT_WATERMARK.get((period, code))
    if (watermark is not None and
            event_epoch < watermark - (max_delay_ms or 0.0) / 1000.0):
        _record_freshness_drop(code, period, "startup_replay", event_raw, delay_ms)
        return False, event_raw, delay_ms
    previous = _LATEST_EVENT_EPOCH.get((period, code))
    if previous is not None and event_epoch < previous - 0.001:
        _record_freshness_drop(code, period, "out_of_order", event_raw, delay_ms)
        return False, event_raw, delay_ms
    if record_latest:
        _record_latest_event(code, period, event_epoch)
    return True, event_raw, delay_ms


def _record_latest_event(code, period, event_epoch):
    key = (period, code)
    previous = _LATEST_EVENT_EPOCH.get(key)
    _LATEST_EVENT_EPOCH[key] = max(previous or event_epoch, event_epoch)


def _record_accepted_event(code, period, event_raw, received_at):
    if not _event_has_absolute_milliseconds(event_raw):
        return
    event_epoch = _event_epoch_seconds(event_raw, received_at)
    if event_epoch is not None:
        _record_latest_event(code, period, event_epoch)


def _format_local_timestamp(timestamp):
    return _dt.datetime.fromtimestamp(timestamp).strftime("%H:%M:%S.%f")[:-3]


def _format_event_timestamp(value=None):
    """Format a QMT event timestamp as HH:MM:SS.mmm for diagnostics."""
    seconds = _event_seconds(value)
    if seconds is None:
        return ""
    whole_seconds = int(seconds)
    milliseconds = int(round((seconds - whole_seconds) * 1000.0))
    if milliseconds >= 1000:
        whole_seconds += 1
        milliseconds = 0
    whole_seconds %= 24 * 60 * 60
    hour, remainder = divmod(whole_seconds, 60 * 60)
    minute, second = divmod(remainder, 60)
    return "%02d:%02d:%02d.%03d" % (hour, minute, second, milliseconds)


def _latency_ms(event_value, received_at):
    if not _event_has_absolute_milliseconds(event_value):
        return None
    event_seconds = _event_epoch_seconds(event_value)
    if event_seconds is None:
        return None
    delay_ms = (received_at - event_seconds) * 1000.0
    # A negative value means the two clocks are not directly comparable. Do not
    # turn clock skew into a false low-latency result or a warning.
    return delay_ms if delay_ms >= 0 else None


def _latency_warn_threshold(period):
    if period in ("l2order", "l2transaction"):
        return DEBUG_L2ORDER_LATENCY_WARN_THRESHOLD_MS
    return DEBUG_LATENCY_WARN_THRESHOLD_MS


def _in_continuous(event_time):
    return "093000" <= event_time < "145700"


def _in_auction(event_time):
    return "091500" <= event_time < "093000"


_STOCK_CODE_RE = re.compile(
    r"(?<![A-Za-z0-9_])(\d{6}\.(?:SH|SZ))(?![A-Za-z0-9_])", re.IGNORECASE)


def _stock_label(code, inst=None):
    normalized_code = _stock_code(code)
    if inst is None:
        inst = _INSTANCES.get(normalized_code, {})
    stock_name = str(inst.get("name") or "未命名").strip() or "未命名"
    return "%s(%s)" % (normalized_code, stock_name)


def _log(message):
    message = str(message)
    def add_stock_name(match):
        code = match.group(1)
        if message[match.end():].startswith("("):
            return code
        return _stock_label(code)

    message = _STOCK_CODE_RE.sub(add_stock_name, message)
    line = "%s %s" % (_dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3], message)
    try:
        print(line)
    except Exception:
        pass


def _record_l2_ingress(code, period, payload, received_at=None):
    received_at = time.time() if received_at is None else received_at
    received_time = _format_local_timestamp(received_at)
    event_value = _field(payload, "stime", "time")
    latency_value = _field(payload, "time", "stime")
    event_time = _event_time(event_value)
    latency_ms = _latency_ms(latency_value, received_at)
    _COUNTERS["l2"] += 1
    _PERIOD_COUNTS[period] = _PERIOD_COUNTS.get(period, 0) + 1
    _LAST_EVENT_TIMES[period] = event_time or ""
    stats = _LATENCY_STATS.setdefault(period, {
        "samples": 0, "valid": 0, "over_threshold": 0,
        "sum_ms": 0.0, "max_ms": None, "last_ms": None,
    })
    stats["samples"] += 1
    gap_key = (period, code)
    previous_received_at = _LAST_RECEIVED_AT.get(gap_key)
    if previous_received_at is not None:
        gap_ms = max(0.0, (received_at - previous_received_at) * 1000.0)
        gap_stats = _GAP_STATS.setdefault(period, {"count": 0, "sum_ms": 0.0, "max_ms": 0.0})
        gap_stats["count"] += 1
        gap_stats["sum_ms"] += gap_ms
        gap_stats["max_ms"] = max(gap_stats["max_ms"], gap_ms)
    _LAST_RECEIVED_AT[gap_key] = received_at
    if latency_ms is not None:
        stats["valid"] += 1
        stats["sum_ms"] += latency_ms
        stats["last_ms"] = latency_ms
        stats["max_ms"] = latency_ms if stats["max_ms"] is None else max(stats["max_ms"], latency_ms)
        warn_threshold_ms = _latency_warn_threshold(period)
        if latency_ms > warn_threshold_ms:
            stats["over_threshold"] += 1
            now = _now()
            if now - _LATENCY_LAST_WARN.get(period, 0.0) >= DEBUG_LATENCY_WARN_INTERVAL_SECONDS:
                _LATENCY_LAST_WARN[period] = now
                _log("[延时警告] period=%s code=%s delay=%.0fms threshold=%.0fms "
                     "event_time=%s received_time=%s" %
                     (period, code, latency_ms, warn_threshold_ms,
                      event_time or "", received_time))
    if period not in _FIRST_CALLBACKS:
        _FIRST_CALLBACKS[period] = {
            "code": code, "event_time": event_time, "received_at": received_at,
            "received_time": received_time,
            "latency_ms": latency_ms,
        }
        _log("[回调首条] period=%s code=%s event_time=%s received_time=%s" %
             (period, code, event_time or "", received_time))
    return received_at


def _cache_l2order_quote(inst, source, event_raw, received_at):
    """Keep a separate price watermark before the business quote filter."""
    if (inst.get("subscriptions_stopped") or
            inst["state"] in (STATE_DONE, STATE_SKIPPED) or
            "l2order" in inst.get("sub_periods", {}).values() or
            not _event_has_absolute_milliseconds(event_raw)):
        return
    epoch = _event_epoch_seconds(event_raw, received_at)
    previous = inst.get("l2order_candidate")
    if epoch is None or (previous and epoch < previous[0]):
        return
    if not _in_continuous(_dt.datetime.fromtimestamp(epoch).strftime("%H%M%S")):
        return
    last = _safe_float(_field(source, "lastPrice", "last", "price", "close"))
    previous_close = (_safe_float(inst.get("last_close")) or
                      _safe_float(_field(source, "lastClose", "preClose", "pre_close")))
    # A newer incomplete price invalidates the previous candidate; never carry
    # an old above-threshold price across a newer quote with unknown prices.
    inst["l2order_candidate"] = (epoch, last, previous_close)


def _try_subscribe_l2order(C, inst, received_at=None, force=False):
    """Prewarm the order stream, or request it after a fresh >7% quote."""
    if (C is None or inst.get("subscriptions_stopped") or
            inst["state"] in (STATE_DONE, STATE_SKIPPED) or
            "l2order" in inst.get("sub_periods", {}).values()):
        return False
    received_at = time.time() if received_at is None else received_at
    now = _dt.datetime.fromtimestamp(received_at)
    seconds = now.hour * 3600 + now.minute * 60 + now.second
    session_time = now.strftime("%H%M%S")
    if (not force and (seconds < L2ORDER_SUBSCRIBE_SECONDS or
            not _in_continuous(session_time) or "113000" <= session_time < "130000")):
        return False
    candidate = (received_at, 0.0, 0.0) if force else inst.get("l2order_candidate")
    if not candidate:
        return False
    epoch, last, previous_close = candidate
    delay_ms = (received_at - epoch) * 1000.0
    if (not force and (delay_ms < -FRESHNESS_FUTURE_TOLERANCE_MS or
            delay_ms > FRESHNESS_MAX_DELAY_MS["l2quote"] or
            not last or not previous_close or
            not math.isfinite(last) or not math.isfinite(previous_close) or
            last - previous_close * (1.0 + L2ORDER_SUBSCRIBE_GAIN) <= 1e-8)):
        return False
    attempts = inst.get("l2order_sub_attempts", 0)
    requested_at = inst.get("l2order_requested_at")
    if (attempts >= L2ORDER_SUBSCRIBE_MAX_ATTEMPTS or
            (requested_at is not None and
             received_at - requested_at < L2ORDER_SUBSCRIBE_RETRY_SECONDS)):
        return False
    inst["l2order_sub_attempts"] = attempts + 1
    inst["l2order_requested_at"] = received_at
    inst["l2order_drain_until"] = received_at + L2ORDER_DRAIN_WINDOW_SECONDS
    inst["l2order_stale_since"] = None
    inst["l2order_stale_first_delay_ms"] = None
    inst["l2order_stream_ready"] = False
    started = _now()
    if "l2order" not in inst.get("sub_periods", {}).values():
        _subscribe(C, inst["code"], "l2order")
    registered = "l2order" in inst.get("sub_periods", {}).values()
    _log("[L2ORDER_REQUEST] code=%s reason=%s gain=%.2f%% "
         "event_time=%s quote_delay_ms=%.0f attempt=%d/%d "
         "registered=%s transaction_registered=%s call_ms=%.1f" % (
             inst["code"], "prewarm" if force else "gain_gt_7pct",
             ((last / previous_close - 1.0) * 100.0
              if last and previous_close else 0.0),
             _format_local_timestamp(epoch), delay_ms, attempts + 1,
             L2ORDER_SUBSCRIBE_MAX_ATTEMPTS, registered,
             "l2transaction" in inst.get("sub_periods", {}).values(),
             (_now() - started) * 1000.0))
    return True


def _resubscribe_l2order(C, inst, received_at, event_raw, trigger="stale_event"):
    """Reset one stale order stream without stopping the stock strategy."""
    attempts = inst.get("l2order_resubscribe_attempts", 0)
    if (attempts >= L2ORDER_RESUBSCRIBE_MAX_ATTEMPTS or C is None or
            inst.get("subscriptions_stopped") or
            inst.get("state") in (STATE_DONE, STATE_SKIPPED) or
            inst.get("queue_capture_active")):
        return False
    old_ids = [sub_id for sub_id in list(inst.get("sub_ids", []))
               if inst.get("sub_periods", {}).get(sub_id) == "l2order"]
    removed_ids = set()
    for sub_id in old_ids:
        try:
            result = C.unsubscribe_quote(sub_id)
            _SUBSCRIPTIONS[:] = [active_id for active_id in _SUBSCRIPTIONS
                                 if active_id != sub_id]
            inst.get("sub_periods", {}).pop(sub_id, None)
            removed_ids.add(sub_id)
            _log("[L2ORDER_RESUBSCRIBE_UNSUBSCRIBE] code=%s sub_id=%s result=%r" %
                 (inst["code"], sub_id, result))
        except Exception as exc:
            _log("[L2ORDER_RESUBSCRIBE_UNSUBSCRIBE_FAIL] code=%s sub_id=%s error=%r" %
                 (inst["code"], sub_id, exc))
            if removed_ids:
                inst["sub_ids"][:] = [sid for sid in inst.get("sub_ids", [])
                                      if sid not in removed_ids]
            return False
    inst["sub_ids"][:] = [sub_id for sub_id in inst.get("sub_ids", [])
                           if sub_id not in removed_ids
                           and inst.get("sub_periods", {}).get(sub_id) != "l2order"]
    inst["l2order_resubscribe_attempts"] = attempts + 1
    inst["l2order_requested_at"] = received_at
    inst["l2order_raw_first_callback_at"] = None
    inst["l2order_first_callback_at"] = None
    inst["l2order_stream_ready"] = False
    inst["l2order_recovery_fresh_generation"] = None
    inst["l2order_stale_since"] = None
    inst["l2order_stale_first_delay_ms"] = None
    inst["l2order_drain_until"] = received_at + L2ORDER_DRAIN_WINDOW_SECONDS
    sub_id = _subscribe(C, inst["code"], "l2order")
    _log("[L2ORDER_RESUBSCRIBE] stock=%s attempt=%d/%d trigger=%s event_time=%s "
         "registered=%s drain_until=%s" % (
             _stock_label(inst["code"], inst), attempts + 1,
             L2ORDER_RESUBSCRIBE_MAX_ATTEMPTS, trigger,
             _format_event_timestamp(event_raw) or str(event_raw or ""),
             bool(sub_id), _format_local_timestamp(inst["l2order_drain_until"])))
    return bool(sub_id)


def _subscribe_l2transaction_after_order(C, inst, passorder_returned_at,
                                         passorder_result=None):
    """Subscribe to transaction callbacks immediately after passorder returns."""
    if (C is None or inst.get("subscriptions_stopped") or
            not str(inst.get("code") or "").upper().endswith(".SZ") or
            inst["state"] in (STATE_DONE, STATE_SKIPPED) or
            "l2transaction" in inst.get("sub_periods", {}).values()):
        return False
    requested_at = time.time()
    inst["l2transaction_requested_at"] = requested_at
    inst["l2transaction_first_callback_at"] = None
    call_started = _now()
    sub_id = _subscribe(C, inst["code"], "l2transaction")
    call_finished = _now()
    subscribe_gap_ms = (call_started - passorder_returned_at) * 1000.0
    subscribe_call_ms = (call_finished - call_started) * 1000.0
    inst["l2transaction_passorder_to_subscribe_ms"] = subscribe_gap_ms
    inst["l2transaction_subscribe_call_ms"] = subscribe_call_ms
    if not sub_id:
        inst["l2transaction_requested_at"] = None
        inst["l2transaction_subscribed_at"] = None
        _log("[L2TRANSACTION_SUBSCRIBE_AFTER_PASSORDER_FAIL] code=%s "
             "passorder_result=%r passorder_to_subscribe_ms=%.1f call_ms=%.1f" % (
                 inst["code"], passorder_result, subscribe_gap_ms, subscribe_call_ms))
        return False
    inst["l2transaction_subscribed_at"] = requested_at
    _log("[L2TRANSACTION_SUBSCRIBE_AFTER_PASSORDER] code=%s "
         "passorder_result=%r order_id=%s sub_id=%s "
         "passorder_to_subscribe_ms=%.1f call_ms=%.1f registered=true" % (
             inst["code"], passorder_result,
             inst.get("our_order_id") or "pending", sub_id,
             subscribe_gap_ms, subscribe_call_ms))
    return True


def _try_subscribe_l2transaction_pretrigger(C, inst, last, previous_close):
    """Pre-subscribe Shenzhen transaction stream once gain exceeds 6%.

    The callback remains in drain-only mode until an l2order trigger arms
    external cancel monitoring.
    """
    if (C is None or not str(inst.get("code") or "").upper().endswith(".SZ") or
            inst.get("subscriptions_stopped") or
            inst["state"] in (STATE_DONE, STATE_SKIPPED) or
            "l2transaction" in inst.get("sub_periods", {}).values() or
            inst.get("l2transaction_monitor_active")):
        return False
    if not last or not previous_close or last <= previous_close * (1.0 + L2TRANSACTION_SUBSCRIBE_GAIN):
        return False
    started = _now()
    requested_at = time.time()
    inst["l2transaction_requested_at"] = requested_at
    inst["l2transaction_first_callback_at"] = None
    sub_id = _subscribe(C, inst["code"], "l2transaction")
    if sub_id:
        inst["l2transaction_subscribed_at"] = requested_at
        _log("[L2TRANSACTION_PRE_SUBSCRIBE] code=%s gain=%.2f%% sub_id=%s call_ms=%.1f" % (
            inst["code"], (last / previous_close - 1.0) * 100.0, sub_id,
            (_now() - started) * 1000.0))
        return True
    return False


def _subscribe_l2order_now(C, pending=None, prewarm=False):
    """Subscribe candidate order streams in bounded batches."""
    global _L2ORDER_SUBSCRIBE_TIMER
    _L2ORDER_SUBSCRIBE_TIMER = None
    codes = list(_INSTANCES) if pending is None else pending
    requested = 0
    for index, code in enumerate(codes):
        inst = _INSTANCES.get(code)
        if inst and not prewarm:
            now = time.time()
            inst["l2order_candidate"] = (now, 1.1, 1.0)
        if inst and _try_subscribe_l2order(C, inst, force=prewarm):
            requested += 1
        if requested >= L2ORDER_SUBSCRIBE_BATCH and index + 1 < len(codes):
            remaining = codes[index + 1:]
            try:
                _L2ORDER_SUBSCRIBE_TIMER = C.schedule_run(
                    lambda ContextInfo, rest=remaining: _subscribe_l2order_now(ContextInfo, rest, prewarm),
                    _dt.datetime.now() + _dt.timedelta(seconds=L2ORDER_SUBSCRIBE_BATCH_DELAY_SECONDS),
                    repeat_times=0, name="qmt_l2order_subscribe")
            except Exception as exc:
                _log("[SUBSCRIBE] l2order batch timer failed %r; wait for fresh quotes" % (exc,))
            return


def _enable_l2order_strategy(C):
    global _L2ORDER_ENABLE_TIMER, _L2ORDER_STRATEGY_ENABLED
    global _L2ORDER_FRESHNESS_ENABLED
    _L2ORDER_ENABLE_TIMER = None
    _L2ORDER_FRESHNESS_ENABLED = False
    _L2ORDER_STRATEGY_ENABLED = True
    enabled_at = time.time()
    for inst in _INSTANCES.values():
        if "l2order" in inst.get("sub_periods", {}).values():
            inst["l2order_freshness_started_at"] = enabled_at
            inst["l2order_drain_until"] = enabled_at + L2ORDER_DRAIN_WINDOW_SECONDS
            inst["l2order_stale_since"] = None
            inst["l2order_stale_first_delay_ms"] = None
            inst["l2order_stream_ready"] = False
    _log("[L2ORDER_STRATEGY_ENABLED] time=%s" %
         _dt.datetime.now().strftime("%H:%M:%S.%f")[:-3])


def _schedule_l2order_opening_stage(C, target, stage):
    global _L2ORDER_ENABLE_TIMER
    try:
        _L2ORDER_ENABLE_TIMER = C.schedule_run(
            lambda ContextInfo, s=stage: _l2order_opening_stage(ContextInfo, s),
            target, repeat_times=0, name="qmt_l2order_opening_stage")
    except Exception as exc:
        _log("[L2ORDER_OPENING_TIMER_FAIL] stage=%s target=%s error=%r" %
             (stage, target.strftime("%H:%M:%S"), exc))


def _start_l2order_freshness_check():
    global _L2ORDER_FRESHNESS_ENABLED
    _L2ORDER_FRESHNESS_ENABLED = True
    started_at = time.time()
    subscribed = 0
    for inst in _INSTANCES.values():
        if "l2order" in inst.get("sub_periods", {}).values():
            inst["l2order_freshness_started_at"] = started_at
            inst["l2order_recovery_fresh_generation"] = None
            inst["l2order_stale_since"] = None
            inst["l2order_stale_first_delay_ms"] = None
            inst["l2order_stream_ready"] = False
            subscribed += 1
    _log("[L2ORDER_FRESHNESS_CHECK_ENABLED] time=%s subscribed=%d "
         "strategy_enabled=%s" % (
             _dt.datetime.now().strftime("%H:%M:%S.%f")[:-3], subscribed,
             _L2ORDER_STRATEGY_ENABLED))


def _run_l2order_resubscribe_stage(C, target_seconds):
    if C is None or _SESSION_STRATEGY_STOPPED:
        return
    target_time = "%02d:%02d:%02d" % (
        target_seconds // 3600, target_seconds % 3600 // 60, target_seconds % 60)
    received_at = time.time()
    checked = 0
    recovered = 0
    requested = 0
    failed = 0
    for inst in _INSTANCES.values():
        if (inst.get("subscriptions_stopped") or
                inst["state"] in (STATE_DONE, STATE_SKIPPED) or
                inst.get("queue_capture_active") or
                inst.get("l2order_sub_attempts", 0) <= 0):
            continue
        checked += 1
        generation = inst.get("l2order_subscription_generation", 0)
        if inst.get("l2order_recovery_fresh_generation") == generation:
            recovered += 1
            _log("[L2ORDER_RESUBSCRIBE_SKIP] stock=%s target=%s "
                 "reason=fresh_event subscription=%s" % (
                     _stock_label(inst["code"], inst), target_time, generation))
            continue
        trigger = "opening_%s" % target_time
        if _resubscribe_l2order(C, inst, received_at, None, trigger=trigger):
            requested += 1
        else:
            failed += 1
    _log("[L2ORDER_RESUBSCRIBE_STAGE] target=%s checked=%d fresh=%d "
         "requested=%d failed=%d" % (
             target_time, checked, recovered, requested, failed))


def _l2order_opening_stage(C, stage):
    global _L2ORDER_ENABLE_TIMER
    _L2ORDER_ENABLE_TIMER = None
    if _SESSION_STRATEGY_STOPPED:
        return
    now = _dt.datetime.now()
    first_retry_target = now.replace(hour=9, minute=30, second=20, microsecond=0)
    enable_target = now.replace(hour=9, minute=30, second=30, microsecond=0)
    if stage == "freshness_start":
        _start_l2order_freshness_check()
        _schedule_l2order_opening_stage(C, first_retry_target, "retry_1")
    elif stage == "retry_1":
        _run_l2order_resubscribe_stage(C, L2ORDER_FIRST_RESUBSCRIBE_SECONDS)
        _schedule_l2order_opening_stage(C, enable_target, "retry_2")
    elif stage == "retry_2":
        _run_l2order_resubscribe_stage(C, L2ORDER_STRATEGY_ENABLE_SECONDS)
        _enable_l2order_strategy(C)


def _schedule_l2order_subscriptions(C):
    """Prewarm order streams, check freshness before open, then enable at 09:30:30."""
    global _L2ORDER_SUBSCRIBE_TIMER, _L2ORDER_ENABLE_TIMER
    global _L2ORDER_STRATEGY_ENABLED, _L2ORDER_FRESHNESS_ENABLED
    now = _dt.datetime.now()
    now_seconds = now.hour * 3600 + now.minute * 60 + now.second
    close_seconds = 14 * 60 * 60 + 57 * 60
    target = now.replace(hour=9, minute=29, second=50, microsecond=0)
    freshness_target = now.replace(hour=9, minute=30, second=15, microsecond=0)
    first_retry_target = now.replace(hour=9, minute=30, second=20, microsecond=0)
    enable_target = now.replace(hour=9, minute=30, second=30, microsecond=0)
    if now_seconds >= close_seconds:
        target += _dt.timedelta(days=1)
        freshness_target += _dt.timedelta(days=1)
        first_retry_target += _dt.timedelta(days=1)
        enable_target += _dt.timedelta(days=1)
    try:
        if now_seconds >= L2ORDER_STRATEGY_ENABLE_SECONDS:
            _subscribe_l2order_now(C, prewarm=True)
            _L2ORDER_FRESHNESS_ENABLED = False
            _enable_l2order_strategy(C)
        elif now_seconds >= L2ORDER_PREWARM_SECONDS:
            _subscribe_l2order_now(C, prewarm=True)
        else:
            _L2ORDER_SUBSCRIBE_TIMER = C.schedule_run(
                lambda ContextInfo: _subscribe_l2order_now(ContextInfo, prewarm=True), target,
                repeat_times=0, name="qmt_l2order_prewarm")
        if now_seconds < L2ORDER_FRESHNESS_CHECK_SECONDS:
            _schedule_l2order_opening_stage(C, freshness_target, "freshness_start")
        elif now_seconds < L2ORDER_FIRST_RESUBSCRIBE_SECONDS:
            _start_l2order_freshness_check()
            _schedule_l2order_opening_stage(C, first_retry_target, "retry_1")
        elif now_seconds < L2ORDER_STRATEGY_ENABLE_SECONDS:
            _start_l2order_freshness_check()
            _run_l2order_resubscribe_stage(C, L2ORDER_FIRST_RESUBSCRIBE_SECONDS)
            _schedule_l2order_opening_stage(C, enable_target, "retry_2")
        _log("[SUBSCRIBE] l2order policy=prewarm:%s freshness:%s "
             "resubscribe:%s/%s enable:%s batch=%d delay=%.1fs" %
             (target.strftime("%Y-%m-%d %H:%M:%S"),
              freshness_target.strftime("%Y-%m-%d %H:%M:%S"),
              first_retry_target.strftime("%H:%M:%S"), enable_target.strftime("%H:%M:%S"),
              enable_target.strftime("%Y-%m-%d %H:%M:%S"), L2ORDER_SUBSCRIBE_BATCH,
              L2ORDER_SUBSCRIBE_BATCH_DELAY_SECONDS))
    except Exception as exc:
        _log("[SUBSCRIBE] l2order opening timer failed %r" % (exc,))


def _stop_strategy_for_close(C):
    """Stop market-data strategy processing when continuous trading ends."""
    global _SESSION_CLOSE_TIMER, _SESSION_STRATEGY_STOPPED
    global _L2ORDER_STRATEGY_ENABLED, _L2ORDER_FRESHNESS_ENABLED
    if _SESSION_STRATEGY_STOPPED:
        return
    _SESSION_STRATEGY_STOPPED = True
    _SESSION_CLOSE_TIMER = None
    _L2ORDER_STRATEGY_ENABLED = False
    _L2ORDER_FRESHNESS_ENABLED = False
    for inst in _INSTANCES.values():
        _queue_capture_finish(inst, "session_close", None, C)
        _stop_queue_cancel_windows(inst, "session_close", C)
        for sub_id in list(inst.get("sub_ids", [])):
            period = inst.get("sub_periods", {}).get(sub_id)
            if period not in ("l2quote", "l2order", "l2transaction"):
                continue
            try:
                result = C.unsubscribe_quote(sub_id) if C is not None else False
                _log("[SESSION_CLOSE_UNSUBSCRIBE] code=%s period=%s sub_id=%s result=%r" %
                     (_stock_label(inst["code"], inst), period, sub_id, result))
            except Exception as exc:
                _log("[SESSION_CLOSE_UNSUBSCRIBE_FAIL] code=%s period=%s sub_id=%s error=%r" %
                     (_stock_label(inst["code"], inst), period, sub_id, exc))
            _SUBSCRIPTIONS[:] = [active_id for active_id in _SUBSCRIPTIONS
                                 if active_id != sub_id]
            inst.get("sub_periods", {}).pop(sub_id, None)
        inst["sub_ids"][:] = [sub_id for sub_id in inst.get("sub_ids", [])
                               if sub_id in inst.get("sub_periods", {})]
    _log("[STRATEGY_STOP] time=%s reason=continuous_session_end boundary=14:57:00" %
         _dt.datetime.now().strftime("%H:%M:%S.%f")[:-3])


def _schedule_strategy_close(C):
    global _SESSION_CLOSE_TIMER
    now = _dt.datetime.now()
    close_target = now.replace(hour=14, minute=57, second=0, microsecond=0)
    if now >= close_target:
        _stop_strategy_for_close(C)
        return
    try:
        _SESSION_CLOSE_TIMER = C.schedule_run(
            lambda ContextInfo: _stop_strategy_for_close(ContextInfo),
            close_target, repeat_times=0, name="qmt_strategy_close")
    except Exception as exc:
        _log("[STRATEGY_STOP_TIMER_FAIL] error=%r" % (exc,))

def _auction_retry_timer(ContextInfo):
    global _AUCTION_RETRY_TIMER
    now = _dt.datetime.now().strftime("%H%M%S")
    if now > "092505":
        try:
            _C.cancel_schedule_run("qmt_auction_retry")
        except Exception:
            pass
        _AUCTION_RETRY_TIMER = None
        return
    if now < "092500":
        return
    pending = [inst for inst in _INSTANCES.values() if inst["state"] == STATE_WAIT_INITIAL]
    if pending:
        _initial_quote_batch(_C, pending)


def _schedule_auction_retry():
    global _AUCTION_RETRY_TIMER
    if _C is None:
        return
    try:
        _AUCTION_RETRY_TIMER = _C.schedule_run(
            _auction_retry_timer, _dt.datetime.now() + _dt.timedelta(seconds=1),
            repeat_times=-1, interval=_dt.timedelta(seconds=1), name="qmt_auction_retry")
    except Exception as exc:
        _log("[竞价] 重试定时器创建失败 %r" % (exc,))


def _load_pool(day=None):
    trade_date = str(day or _dt.datetime.now().strftime("%Y%m%d"))
    if trade_date != POOL_TRADE_DATE:
        _log("[股票池] 日期不匹配，当前日期=%s 配置日期=%s，股票池为空" %
             (trade_date, POOL_TRADE_DATE))
        return []
    result = []
    for raw_code, raw_amount in POOL_ITEMS:
        code = _stock_code(raw_code)
        amount = _safe_float(raw_amount)
        if code and amount:
            result.append({"code": code, "plan_amount": amount})
    _log("[股票池] date=%s count=%d" % (trade_date, len(result)))
    return result


def _new_instance(code, amount):
    return {
        "code": code, "name": "未命名", "plan_amount": amount, "state": STATE_WAIT_INITIAL,
        "limit_up": None, "limit_down": None, "last_close": None,
        "open_price": None, "day_low": None,
        "last_event_time": "", "last_l2quote": {}, "auction_checked": False,
        "seal_started": None, "seal_peak": 0.0,
        "first_seal_window_start_seconds": None,
        "first_seal_window_source": "",
        "first_seal_window_passed": False,
        "first_seal_window_triggered": False,
        "first_seal_reset_event": None,
        "break_started": None, "reseal_ready": False,
        "reseal_window_start_seconds": None,
        "reseal_window_source": "",
        "reseal_window_passed": False,
        "limit_up_open_first_reseal_pending": False,
        "pending_trigger": None,
        "rearm_quote_cutoff": None, "reseal_break_event": None,
        "seen_order_ids": set(), "seen_order_queue": deque(),
        "seen_cancel_event_keys": set(), "seen_cancel_event_queue": deque(),
        "validation_started": None, "validation_active": False,
        "validation_order_id": None, "cancel_started": None,
        "validation_qualified_order_count": 0,
        "validation_qualified_amount": 0.0,
        "cancel_confirmed": False, "cancel_failed": False, "cancel_due": False,
        "cancel_due_reason": "", "cancel_request_timer": None,
        "cancel_requested": False, "cancel_attempts": 0,
        "external_cancel_event_keys": set(),
        "external_cancel_monitor_enabled": False,
        "external_cancel_wait_count": 0, "external_cancel_wait_last_log": 0.0,
        "trigger_order_id": None, "trigger_order_key": None,
        "trigger_order_price": None, "trigger_order_volume": 0,
        "trigger_order_amount": 0.0, "trigger_order_direction": "",
        "trigger_order_event_raw": None, "trigger_order_event_time": "",
        "pending_external_cancels": {},
        "queue_capture_active": False, "queue_capture_started_at": None,
        "queue_capture_trigger_seconds": None, "queue_capture_cutoff_seconds": None,
        "queue_capture_trigger_event": "", "queue_capture_reason": "",
        "queue_main_submit_completed": False,
        "queue_main_submit_accepted": False,
        "queue_capture_orders": [], "queue_capture_order_keys": set(),
        "queue_tracked_orders": {}, "queue_capture_complete": False,
        "queue_capture_boundary_complete": False,
        "queue_capture_total_volume": 0.0,
        "queue_cancel_ratio_triggered": False,
        "queue_cancel_window_generation": 0,
        "queue_cancel_window_active": None,
        "queue_cancel_windows": [],
        "queue_cancel_window_triggered": False,
        "queue_pending_cancel_logs": [],
        "sentinel_token": None, "sentinel_submit_at": None,
        "sentinel_submit_pending": False, "sentinel_submit_result": None,
        "sentinel_order_id": None, "sentinel_order_status": "",
        "sentinel_price": None,
        "sentinel_traded_qty": 0,
        "sentinel_cancel_due": False, "sentinel_cancel_requested": False,
        "sentinel_cancel_confirmed": False, "sentinel_cancel_attempts": 0,
        "sentinel_cancel_timer": None, "sentinel_timeout_timer": None,
        "sentinel_lookup_timer": None,
        "sentinel_lookup_attempts": 0, "sentinel_seen_deal_ids": set(),
        "our_order_id": None,
        "our_order_qty": 0, "our_traded_qty": 0, "our_order_status": "",
        "order_reported_traded_qty": 0, "deal_traded_qty": 0,
        "seen_deal_ids": set(), "pending_deal_infos": [],
        "previous_order_ids": set(), "validation_passed": False,
        "submission_pending": False, "submit_token": None, "submit_reason": None,
        "order_lookup_timer": None, "order_lookup_attempts": 0,
        "order_lookup_error_logged": False, "pending_order_info": None,
        "sub_ids": [], "sub_periods": {}, "subscriptions_stopped": False,
        "l2order_candidate": None, "l2order_sub_attempts": 0,
        "l2order_requested_at": None, "l2order_first_callback_at": None,
        "l2order_raw_first_callback_at": None, "l2order_drain_until": None,
        "l2order_stale_since": None, "l2order_stale_first_delay_ms": None,
        "l2order_stream_ready": False, "l2order_resubscribe_attempts": 0,
        "l2order_recovery_fresh_generation": None,
        "l2order_subscription_generation": 0,
        "l2order_subscription_metrics": {},
        "l2order_freshness_started_at": None,
        "l2transaction_requested_at": None, "l2transaction_first_callback_at": None,
        "l2transaction_monitor_active": False,
        "l2transaction_subscribed_at": None,
        "l2transaction_passorder_to_subscribe_ms": None,
        "l2transaction_subscribe_call_ms": None,
        "stale_negative_warned": False,
        "last_signal_period": "", "last_signal_event_raw": None,
        "last_signal_received_at": None,
        "last_latency_ms": None, "last_log_reason": "",
    }


def _unwrap(code, data):
    if isinstance(data, dict) and code in data:
        return data.get(code) or {}
    return data if isinstance(data, dict) else {}


def _owned_payload(code, data):
    """Detach the top-level callback fields without recursive deepcopy."""
    value = _unwrap(code, data)
    if not isinstance(value, dict):
        return {}
    detached = {}
    for key, item in value.items():
        if isinstance(item, list):
            detached[key] = list(item)
        elif isinstance(item, tuple):
            detached[key] = tuple(item)
        elif isinstance(item, dict):
            detached[key] = dict(item)
        else:
            detached[key] = item
    return detached


def _limit_from(data, tick=None):
    sources = [data or {}, tick or {}]
    for source in sources:
        value = _field(source, "upLimit", "up_limit", "upperLimit", "limitUp", "涨停价", "UpStopPrice")
        value = _safe_float(value)
        if value:
            return value
    return None


def _limit_down_from(data, tick=None):
    sources = [data or {}, tick or {}]
    for source in sources:
        value = _field(source, "DownStopPrice", "downStopPrice", "downLimit",
                        "down_limit", "lowerLimit", "lower_limit", "limitDown",
                        "downLimitPrice", "limit_down", "跌停价")
        value = _safe_float(value)
        if value:
            return value
    return None


def _current_day_limit_down(source):
    if not _DAY or _market_data_day(source) != _DAY:
        return None
    return _limit_down_from(source)


def _quote_values(inst, data, track_day=True):
    tick = data or {}
    raw_bid = _field(tick, "bidPrice", "bid", "bid1", "bidPrice1")
    raw_vol = _field(tick, "bidVol", "bidVolume", "bid1_volume", "bidVolume1")
    bid = _safe_float(raw_bid[0] if isinstance(raw_bid, (list, tuple)) else raw_bid)
    bid_vol = _safe_float(raw_vol[0] if isinstance(raw_vol, (list, tuple)) else raw_vol)
    ask = _safe_float(_field(tick, "askPrice", "ask", "ask1", "askPrice1"))
    last = _safe_float(_field(tick, "lastPrice", "last", "price", "close"))
    low = _safe_float(_field(tick, "low", "lowest", "lowPrice"))
    opening = _safe_float(_field(tick, "open", "openPrice"))
    if opening and not inst["open_price"]:
        inst["open_price"] = opening
    if track_day:
        if low:
            inst["day_low"] = low if inst["day_low"] is None else min(inst["day_low"], low)
        if last:
            inst["day_low"] = last if inst["day_low"] is None else min(inst["day_low"], last)
    return bid, bid_vol, ask, last, low


def _seal_book_status(bid, limit_up, raw_bid_vol):
    if not limit_up or not bid:
        return None
    if abs(bid - limit_up) >= 1e-8:
        return False
    if isinstance(raw_bid_vol, (list, tuple)):
        raw_bid_vol = raw_bid_vol[0] if raw_bid_vol else None
    if _safe_float(raw_bid_vol) is not None:
        return True
    if raw_bid_vol in (0, "0", "0.0"):
        return False
    return None


def _amount(price, volume):
    price = _safe_float(price)
    volume = _safe_float(volume)
    return (price * volume * 100.0) if price and volume else 0.0


def _order_amount(price, volume, reported_amount=None):
    reported_amount = _safe_float(reported_amount)
    if reported_amount:
        return reported_amount
    price = _safe_float(price)
    volume = _safe_float(volume)
    return price * volume if price and volume else 0.0


def _is_large_order_trigger(volume, amount):
    volume = _safe_float(volume) or 0.0
    amount = _safe_float(amount) or 0.0
    return volume > LARGE_ORDER_MIN_VOLUME_SHARES or amount > LARGE_ORDER_MIN_AMOUNT


def _is_large_order_confirm(amount):
    amount = _safe_float(amount) or 0.0
    return amount > LARGE_ORDER_CONFIRM_MIN_AMOUNT


def _clear_pending_trigger(inst, reason="", log=True):
    pending = inst.get("pending_trigger")
    if pending is None:
        return False
    inst["pending_trigger"] = None
    if log:
        _log("[TRIGGER_PENDING_CLEARED] code=%s path=%s first_order=%s reason=%s" % (
            _stock_label(inst["code"], inst),
            pending.get("reason") or "",
            pending.get("first_order_id") or "无编号",
            reason or "unspecified"))
    return True


def _pending_trigger_add_order(pending, event_key, order_id, volume, amount,
                               event_raw, event_seconds):
    order_id = str(order_id or "")
    key = order_id or str(event_key or "")
    if not key or key in pending["order_keys"]:
        return None
    rec = {
        "key": key,
        "event_key": event_key,
        "order_id": order_id,
        "volume": max(0.0, _safe_float(volume) or 0.0),
        "amount": max(0.0, _safe_float(amount) or 0.0),
        "event_raw": event_raw,
        "event_seconds": event_seconds,
        "cancel_volume": 0.0,
    }
    pending["order_keys"].add(key)
    pending["orders"].append(rec)
    if order_id:
        pending["orders_by_id"][order_id] = rec
    return rec


def _pending_trigger_start(inst, reason, event_key, order_info):
    event_raw = order_info.get("event_raw")
    first_seconds = _event_seconds(event_raw)
    if first_seconds is None:
        return None
    order_id = str(order_info.get("order_id") or "")
    volume = _safe_float(order_info.get("volume")) or 0.0
    amount = _safe_float(order_info.get("amount")) or 0.0
    pending = {
        "reason": reason,
        "first_order_key": event_key,
        "first_order_id": order_id,
        "first_order": dict(order_info),
        "first_event_seconds": first_seconds,
        "deadline_seconds": first_seconds + LARGE_ORDER_CONFIRM_WINDOW_SECONDS,
        "orders": [],
        "order_keys": set(),
        "orders_by_id": {},
        "cancels": [],
        "cancel_keys": set(),
    }
    _pending_trigger_add_order(
        pending, event_key, order_id, volume, amount, event_raw, first_seconds)
    inst["pending_trigger"] = pending
    _log("[TRIGGER_PENDING_CONFIRM] code=%s path=%s first_order=%s qty=%d "
         "amount=%.2f event_time=%s deadline_event_seconds=%.3f "
         "confirm_min_amount=%.0f window_s=%.1f" % (
             _stock_label(inst["code"], inst), reason,
             order_id or "无编号", int(volume), amount,
             _format_event_timestamp(event_raw) or str(event_raw or ""),
             pending["deadline_seconds"],
             LARGE_ORDER_CONFIRM_MIN_AMOUNT,
             LARGE_ORDER_CONFIRM_WINDOW_SECONDS))
    return pending


def _pending_trigger_record_cancel(inst, order_id, cancel_volume, source,
                                   event_raw, received_at=None):
    pending = inst.get("pending_trigger")
    if not pending:
        return False
    order_id = str(order_id or "")
    rec = pending["orders_by_id"].get(order_id)
    if not rec:
        return False
    cancel_volume = _safe_float(cancel_volume) or 0.0
    cancel_key = "%s:%s:%s" % (order_id, event_raw or "", cancel_volume)
    if cancel_key in pending["cancel_keys"]:
        return False
    pending["cancel_keys"].add(cancel_key)
    pending["cancels"].append({
        "order_id": order_id,
        "cancel_volume": cancel_volume,
        "source": source,
        "event_raw": event_raw,
        "received_at": received_at,
    })
    rec["cancel_volume"] += cancel_volume
    if (pending.get("first_order_id") and
            order_id == pending["first_order_id"] and
            rec["volume"] > 0 and
            rec["cancel_volume"] >= rec["volume"] - 1e-8):
        _clear_pending_trigger(inst, "first_order_cancelled")
    return True


def _pending_trigger_l2order_ingress(inst, source, event_raw, received_at):
    pending = inst.get("pending_trigger")
    if not pending:
        return
    order_id = str(_field(source, "entrustNo", "orderNo", "order_id") or "")
    direction = str(_field(source, "entrustDirection", "direction", "side") or "").upper()
    price = _safe_float(_field(source, "price"))
    volume = _safe_float(_field(source, "volume")) or 0.0
    if _is_cancel_direction(direction):
        if order_id:
            _pending_trigger_record_cancel(
                inst, order_id, volume, "l2order", event_raw, received_at=received_at)
        return
    event_seconds = _event_seconds(event_raw)
    if event_seconds is None:
        return
    if (event_seconds < pending["first_event_seconds"] or
            event_seconds > pending["deadline_seconds"] + 1e-6):
        return
    if (not _is_buy_direction(direction) or not price or not volume or
            not inst.get("limit_up") or abs(price - inst["limit_up"]) >= 1e-8):
        return
    amount = _order_amount(price, volume, _field(source, "amount"))
    event_key = order_id or "event:%s:%s:%s:%s" % (
        event_raw or "", price, volume, direction)
    _pending_trigger_add_order(
        pending, event_key, order_id, volume, amount, event_raw, event_seconds)


def _opening_low_filter_met(inst):
    opening = _safe_float(inst.get("open_price"))
    if not opening:
        return False
    last_close = _safe_float(inst.get("last_close"))
    if last_close and last_close > 0:
        if opening < last_close * (1.0 + FIRST_SEAL_LOW_FILTER_MIN_OPEN_GAIN) - 1e-9:
            return True
    day_low = _safe_float(inst.get("day_low"))
    return bool(day_low is not None and day_low < opening * 0.985)


def _enter_wait_reseal_wait_open(inst, reason, limit_up_open_first_reseal=False):
    inst["break_started"] = None
    inst["reseal_ready"] = False
    inst["reseal_break_event"] = None
    inst["reseal_window_start_seconds"] = None
    inst["reseal_window_source"] = ""
    inst["reseal_window_passed"] = True
    inst["limit_up_open_first_reseal_pending"] = bool(limit_up_open_first_reseal)
    if limit_up_open_first_reseal:
        reason = "%s(首次回封需开板>%.0fs)" % (
            reason, LIMIT_UP_OPEN_FIRST_RESEAL_BREAK_SECONDS)
    if inst.get("state") != STATE_WAIT_RESEAL:
        _set_state(inst, STATE_WAIT_RESEAL, reason)
    else:
        _log("[状态] %s 保持 %s reason=%s" % (
            _stock_label(inst["code"], inst), STATE_WAIT_RESEAL, reason))


def _activate_reseal_on_open(inst, event_raw, reason="确认开板解锁回封"):
    inst["break_started"] = _now()
    inst["reseal_ready"] = True
    inst["reseal_break_event"] = _event_seconds(event_raw)
    inst["reseal_window_start_seconds"] = None
    inst["reseal_window_source"] = ""
    inst["reseal_window_passed"] = False
    min_break = (">%.1f" % LIMIT_UP_OPEN_FIRST_RESEAL_BREAK_SECONDS
                 if inst.get("limit_up_open_first_reseal_pending")
                 else "%.1f" % RESEAL_BREAK_SECONDS)
    _log("[RESEAL_READY_ON_OPEN] stock=%s event_time=%s action=wait_next_reseal "
         "reseal_ready=true min_break_s=%s reason=%s" % (
             _stock_label(inst["code"], inst),
             _format_event_timestamp(event_raw) or str(event_raw or ""),
             min_break, reason))


def _reseal_break_duration_met(inst, order_event_raw):
    if inst.get("break_started") is None:
        return False
    order_event_seconds = _event_seconds(order_event_raw)
    break_event = inst.get("reseal_break_event")
    if break_event is not None and (
            order_event_seconds is None or order_event_seconds <= break_event):
        return False
    if inst.get("limit_up_open_first_reseal_pending"):
        if break_event is None:
            return (_now() - inst["break_started"] >
                    LIMIT_UP_OPEN_FIRST_RESEAL_BREAK_SECONDS + 1e-6)
        seal_start = inst.get("reseal_window_start_seconds")
        anchor_seconds = seal_start if seal_start is not None else order_event_seconds
        if anchor_seconds is None:
            return False
        return (anchor_seconds - break_event >
                LIMIT_UP_OPEN_FIRST_RESEAL_BREAK_SECONDS + 1e-6)
    return _now() - inst["break_started"] >= RESEAL_BREAK_SECONDS


def _reset_first_seal_window_on_open(inst, event_raw):
    event_seconds = _event_seconds(event_raw)
    had_window = (
        inst.get("first_seal_window_start_seconds") is not None or
        inst.get("first_seal_window_passed") or
        inst.get("first_seal_window_triggered")
    )
    if event_seconds is not None:
        inst["first_seal_reset_event"] = event_seconds
    inst["first_seal_window_start_seconds"] = None
    inst["first_seal_window_source"] = ""
    inst["first_seal_window_passed"] = False
    inst["first_seal_window_triggered"] = False
    if had_window:
        _log("[FIRST_SEAL_WINDOW_RESET_ON_OPEN] stock=%s event_time=%s "
             "action=wait_next_first_seal" % (
                 _stock_label(inst["code"], inst),
                 _format_event_timestamp(event_raw) or str(event_raw or "")))


def _first_seal_window_update(inst, event_raw, source, sealed_signal=False):
    """Track the first confirmed limit-up quote and its event-time window."""
    quote_sealed = source == "l2quote" and sealed_signal
    state = inst.get("state")
    if state != STATE_READY:
        return False
    if inst.get("first_seal_window_triggered"):
        return False

    event_seconds = _event_seconds(event_raw)
    if event_seconds is None:
        return False
    reset_event = inst.get("first_seal_reset_event")
    if reset_event is not None and event_seconds <= reset_event:
        return False

    start_seconds = inst.get("first_seal_window_start_seconds")
    if start_seconds is None:
        if inst.get("first_seal_window_passed") or not quote_sealed:
            return False
        start_seconds = event_seconds
        inst["first_seal_window_start_seconds"] = start_seconds
        inst["first_seal_window_source"] = source
        _log("[FIRST_SEAL_WINDOW_START] stock=%s source=%s event_time=%s "
             "deadline_event_seconds=%.3f" % (
                 _stock_label(inst["code"], inst), source,
                 _format_event_timestamp(event_raw) or str(event_raw or ""),
                 start_seconds + FIRST_SEAL_TRIGGER_WINDOW_SECONDS))
    elif (quote_sealed and not inst.get("first_seal_window_passed") and
          event_seconds < start_seconds):
        start_seconds = event_seconds
        inst["first_seal_window_start_seconds"] = start_seconds
        inst["first_seal_window_source"] = source
        _log("[FIRST_SEAL_WINDOW_ANCHOR_UPDATE] stock=%s source=%s event_time=%s "
             "deadline_event_seconds=%.3f" % (
                 _stock_label(inst["code"], inst), source,
                 _format_event_timestamp(event_raw) or str(event_raw or ""),
                 start_seconds + FIRST_SEAL_TRIGGER_WINDOW_SECONDS))

    deadline_seconds = start_seconds + FIRST_SEAL_TRIGGER_WINDOW_SECONDS
    if event_seconds > deadline_seconds:
        if not inst.get("first_seal_window_passed"):
            inst["first_seal_window_passed"] = True
            _clear_pending_trigger(inst, "first_seal_window_passed")
            _log("[FIRST_SEAL_WINDOW_PASSED] stock=%s source=%s event_time=%s "
                 "deadline_event_seconds=%.3f action=wait_confirmed_open "
                 "in_window_l2order_callbacks_still_eligible=true" % (
                     _stock_label(inst["code"], inst), source,
                     _format_event_timestamp(event_raw) or str(event_raw or ""),
                     deadline_seconds))
        return False
    return event_seconds >= start_seconds


def _reseal_window_update(inst, event_raw, source, sealed_signal=False,
                         open_signal=False, open_transition=False):
    """Track the quote-confirmed reseal window and check incoming order times."""
    if inst.get("state") != STATE_WAIT_RESEAL or not inst.get("reseal_ready"):
        return False

    event_seconds = _event_seconds(event_raw)
    if event_seconds is None:
        return False

    start_seconds = inst.get("reseal_window_start_seconds")
    if open_signal:
        _clear_pending_trigger(inst, "reseal_board_opened")
        if start_seconds is not None and (event_seconds > start_seconds or open_transition):
            cleared_first_reseal_20s = False
            if open_transition:
                inst["break_started"] = _now()
                inst["reseal_break_event"] = event_seconds
                if inst.get("limit_up_open_first_reseal_pending"):
                    inst["limit_up_open_first_reseal_pending"] = False
                    cleared_first_reseal_20s = True
            inst["reseal_window_start_seconds"] = None
            inst["reseal_window_source"] = ""
            inst["reseal_window_passed"] = False
            suffix = " first_reseal_20s_cleared=true" if cleared_first_reseal_20s else ""
            _log("[RESEAL_WINDOW_RESET_ON_OPEN] stock=%s event_time=%s "
                 "open_transition=%s action=wait_next_reseal "
                 "reseal_ready=true%s" % (
                     _stock_label(inst["code"], inst),
                     _format_event_timestamp(event_raw) or str(event_raw or ""),
                     str(bool(open_transition)).lower(), suffix))
        return False

    quote_sealed = source == "l2quote" and sealed_signal
    if inst.get("reseal_window_passed") or (source != "l2order" and not quote_sealed):
        return False

    break_event = inst.get("reseal_break_event")
    if break_event is not None and event_seconds <= break_event:
        return False

    if start_seconds is None:
        if inst.get("break_started") is None:
            return False
        if not quote_sealed:
            # A qualified order can trigger before quote confirmation without starting the window.
            return source == "l2order"
        start_seconds = event_seconds
        inst["reseal_window_start_seconds"] = start_seconds
        inst["reseal_window_source"] = source
        _log("[RESEAL_WINDOW_START] stock=%s source=%s event_time=%s "
             "deadline_event_seconds=%.3f" % (
                 _stock_label(inst["code"], inst), source,
                 _format_event_timestamp(event_raw) or str(event_raw or ""),
                 start_seconds + RESEAL_TRIGGER_WINDOW_SECONDS))
    elif quote_sealed and event_seconds < start_seconds:
        start_seconds = event_seconds
        inst["reseal_window_start_seconds"] = start_seconds
        inst["reseal_window_source"] = source
        _log("[RESEAL_WINDOW_ANCHOR_UPDATE] stock=%s source=%s event_time=%s "
             "deadline_event_seconds=%.3f" % (
                 _stock_label(inst["code"], inst), source,
                 _format_event_timestamp(event_raw) or str(event_raw or ""),
                 start_seconds + RESEAL_TRIGGER_WINDOW_SECONDS))

    deadline_seconds = start_seconds + RESEAL_TRIGGER_WINDOW_SECONDS
    if event_seconds > deadline_seconds:
        if not inst.get("reseal_window_passed"):
            inst["reseal_window_passed"] = True
            _clear_pending_trigger(inst, "reseal_window_passed")
            _log("[RESEAL_WINDOW_PASSED] stock=%s source=%s event_time=%s "
                 "deadline_event_seconds=%.3f action=wait_confirmed_open" % (
                     _stock_label(inst["code"], inst),
                     inst.get("reseal_window_source") or source,
                     _format_event_timestamp(event_raw) or str(event_raw or ""),
                     deadline_seconds))
        return False
    return event_seconds >= start_seconds


def _limit_price(inst, quote=None):
    if inst["limit_up"]:
        return inst["limit_up"]
    value = _limit_from(quote or {}, inst.get("last_l2quote"))
    if value:
        inst["limit_up"] = value
    return value


def _set_state(inst, state, reason=""):
    previous_state = inst.get("state", "UNKNOWN")
    if previous_state != state:
        _clear_pending_trigger(inst, "state_changed:%s->%s" % (previous_state, state))
        inst["state"] = state
        inst["last_log_reason"] = reason
        _log("[状态] %s %s -> %s reason=%s" % (
            _stock_label(inst["code"], inst), previous_state, state,
            reason or "unspecified"))
        if state == STATE_DONE and not inst.get("queue_tracked_orders"):
            _unsubscribe_l2transaction(inst, reason)

def _unsubscribe_instance(inst):
    if inst.get("subscriptions_stopped"):
        return 0, 0
    inst["subscriptions_stopped"] = True
    inst["l2order_drain_until"] = None
    unsubscribed = 0
    failed = 0
    remaining = []
    for sub_id in list(inst.get("sub_ids", [])):
        period = inst.get("sub_periods", {}).get(sub_id, "unknown")
        if _C is None:
            failed += 1
            remaining.append(sub_id)
            _log("[UNSUBSCRIBE_FAIL] code=%s period=%s sub_id=%s reason=context_unavailable" %
                 (inst["code"], period, sub_id))
            continue
        try:
            result = _C.unsubscribe_quote(sub_id)
        except Exception as exc:
            failed += 1
            remaining.append(sub_id)
            _log("[UNSUBSCRIBE_FAIL] code=%s period=%s sub_id=%s error=%r" %
                 (inst["code"], period, sub_id, exc))
            continue
        unsubscribed += 1
        _SUBSCRIPTIONS[:] = [active_id for active_id in _SUBSCRIPTIONS
                             if active_id != sub_id]
        inst.get("sub_periods", {}).pop(sub_id, None)
        _log("[UNSUBSCRIBE] code=%s period=%s sub_id=%s result=%r" %
             (inst["code"], period, sub_id, result))
    inst["sub_ids"][:] = remaining
    return unsubscribed, failed


def _unsubscribe_l2transaction(inst, reason="terminal"):
    """Stop the transaction stream once the strategy order is terminal."""
    if _C is None:
        return 0, 0
    unsubscribed = 0
    failed = 0
    remaining = []
    for sub_id in list(inst.get("sub_ids", [])):
        if inst.get("sub_periods", {}).get(sub_id) != "l2transaction":
            remaining.append(sub_id)
            continue
        try:
            result = _C.unsubscribe_quote(sub_id)
        except Exception as exc:
            failed += 1
            remaining.append(sub_id)
            _log("[L2TRANSACTION_UNSUBSCRIBE_FAIL] code=%s sub_id=%s reason=%s error=%r" %
                 (inst["code"], sub_id, reason or "terminal", exc))
            continue
        unsubscribed += 1
        _SUBSCRIPTIONS[:] = [active_id for active_id in _SUBSCRIPTIONS
                             if active_id != sub_id]
        inst.get("sub_periods", {}).pop(sub_id, None)
        active_ms = "n/a"
        subscribed_at = inst.get("l2transaction_subscribed_at")
        if subscribed_at:
            active_ms = "%.1f" % ((time.time() - subscribed_at) * 1000.0)
        _log("[L2TRANSACTION_UNSUBSCRIBE] code=%s sub_id=%s reason=%s result=%r active_ms=%s" %
             (inst["code"], sub_id, reason or "terminal", result, active_ms))
    inst["sub_ids"][:] = remaining
    return unsubscribed, failed


def _skip_negative_latest(inst, last, source, event_time=None, received_at=None):
    last = _safe_float(last)
    previous_close = _safe_float(inst.get("last_close"))
    if (inst["state"] in (STATE_DONE, STATE_SKIPPED) or
            inst.get("subscriptions_stopped") or not last or not previous_close or
            last >= previous_close * (1.0 + TRACKING_STOP_RETURN_RATIO)):
        return False
    latency_ms = (_latency_ms(event_time, received_at)
                  if event_time is not None and received_at is not None else None)
    if latency_ms is not None and latency_ms > MAX_SIGNAL_QUOTE_DELAY_MS:
        if not inst.get("stale_negative_warned"):
            inst["stale_negative_warned"] = True
            _log("[NEGATIVE_RETURN_IGNORED_STALE] code=%s source=%s last=%.4f "
                 "prev_close=%.4f latency_ms=%.0f threshold_ms=%.0f" %
                 (inst["code"], source, last, previous_close, latency_ms,
                  MAX_SIGNAL_QUOTE_DELAY_MS))
        return False
    change_pct = (last / previous_close - 1.0) * 100.0
    _cancel_order_lookup(inst)
    _set_state(inst, STATE_SKIPPED, "latest quote return below %.2f%%" % (TRACKING_STOP_RETURN_RATIO * 100.0))
    unsubscribed, failed = _unsubscribe_instance(inst)
    _log("[NEGATIVE_RETURN_EXIT] code=%s source=%s last=%.4f prev_close=%.4f "
         "change_pct=%.4f unsubscribed=%d failed=%d active_subscriptions=%d "
         "existing_order_left_untouched=%s" %
         (inst["code"], source, last, previous_close, change_pct,
          unsubscribed, failed, len(_SUBSCRIPTIONS),
          inst.get("our_order_id") or ("pending" if inst.get("submission_pending") else "none")))
    return True


def _cancel_order_lookup(inst):
    key = inst.get("order_lookup_timer")
    if key is not None and _C is not None:
        try:
            _C.cancel_schedule_run(key)
        except Exception:
            pass
    inst["order_lookup_timer"] = None


def _cancel_request_timer(inst):
    key = inst.get("cancel_request_timer")
    if key is not None and _C is not None:
        try:
            _C.cancel_schedule_run(key)
        except Exception:
            pass
    inst["cancel_request_timer"] = None


def _schedule_cancel_due(inst, delay=0.0):
    if (_C is None or inst.get("cancel_request_timer") is not None or
            not inst.get("cancel_due") or
            inst["state"] in (STATE_DONE, STATE_SKIPPED)):
        return False
    try:
        code = inst["code"]
        token = inst.get("submit_token")
        inst["cancel_request_timer"] = _C.schedule_run(
            lambda ContextInfo, c=code, t=token: _cancel_due_timer(ContextInfo, c, t),
            _dt.datetime.now() + _dt.timedelta(seconds=max(0.0, delay)),
            repeat_times=0, name="qmt_cancel_due_%s" % code)
        return True
    except Exception as exc:
        _log("[CANCEL_TIMER_FAILED] code=%s error=%r" % (
            _stock_label(inst["code"], inst), exc))
        return False


def _cancel_due_timer(ContextInfo, code, token):
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (not inst or inst.get("submit_token") != token or
                not inst.get("cancel_due") or
                inst["state"] in (STATE_DONE, STATE_SKIPPED)):
            return
        inst["cancel_request_timer"] = None
        _request_cancel(inst, inst.get("cancel_due_reason") or "cancel_due", ContextInfo)


def _start_validation(inst):
    if (inst.get("submit_reason") not in VALIDATED_SUBMIT_REASONS or
            inst["state"] in (STATE_DONE, STATE_SKIPPED)):
        return
    inst["validation_started"] = _now()
    inst["validation_active"] = True
    inst["validation_order_id"] = inst.get("our_order_id")
    inst["validation_qualified_order_count"] = 0
    inst["validation_qualified_amount"] = 0.0
    inst["cancel_started"] = None
    inst["cancel_confirmed"] = False
    inst["cancel_failed"] = False
    inst["cancel_due"] = False
    inst["cancel_due_reason"] = ""
    inst["validation_passed"] = False
    _log("[FOLLOW_VERIFY_START] code=%s token=%s source=queue_capture "
         "order_amount_gt=%.0f total_amount_gt=%.0f awaiting_boundary=true" % (
             _stock_label(inst["code"], inst), inst.get("submit_token"),
             QUEUE_FOLLOW_VERIFY_ORDER_MIN_AMOUNT,
             QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT))


def _stop_validation(inst, reason):
    inst["validation_active"] = False
    inst["cancel_due"] = False
    inst["cancel_due_reason"] = ""
    _log("[FOLLOW_VERIFY_STOP] code=%s token=%s reason=%s" % (
        _stock_label(inst["code"], inst), inst.get("submit_token") or "", reason))


def _bind_order_id(inst, order_id):
    order_id = str(order_id or "")
    if not order_id or order_id in ("-1", "0") or order_id in inst["previous_order_ids"]:
        return False
    if order_id == str(inst.get("our_order_id") or ""):
        return True
    old_order_id = inst.get("our_order_id")
    if old_order_id:
        inst["previous_order_ids"].add(str(old_order_id))
    inst["our_order_id"] = order_id
    inst["submission_pending"] = False
    _cancel_order_lookup(inst)
    inst["our_order_status"] = "submitted"
    _COUNTERS["orders"] += 1
    _log("[下单] %s %s 委托=%s" % (inst["code"], inst.get("submit_reason", ""), order_id))
    if inst.get("submit_reason") in VALIDATED_SUBMIT_REASONS:
        inst["validation_order_id"] = order_id
    pending = inst.pop("pending_order_info", None)
    if pending:
        _apply_order_update(inst, pending)
    for deal in inst.pop("pending_deal_infos", []):
        _apply_deal_update(inst, deal)
    if inst.get("cancel_due") and inst["state"] not in (STATE_DONE, STATE_SKIPPED):
        _request_cancel(inst, inst.get("cancel_due_reason") or "cancel_due")
    return True


def _schedule_order_lookup(inst, delay=None):
    if (_C is None or not inst.get("submission_pending") or
            inst.get("order_lookup_timer") is not None or
            inst.get("order_lookup_attempts", 0) >= ORDER_LOOKUP_MAX_ATTEMPTS):
        return
    try:
        code = inst["code"]
        token = inst["submit_token"]
        delay = ORDER_LOOKUP_RETRY_INTERVAL_SECONDS if delay is None else max(0.0, delay)
        inst["order_lookup_timer"] = _C.schedule_run(
            lambda ContextInfo, c=code, t=token: _resolve_order_id(ContextInfo, c, t),
            _dt.datetime.now() + _dt.timedelta(seconds=delay),
            repeat_times=0, name="qmt_order_lookup_%s" % code)
    except Exception as exc:
        _log("[下单] %s 委托号查询定时器失败 %r" % (inst["code"], exc))


def _resolve_order_id(ContextInfo, code=None, token=None):
    # Keep the old two-argument form usable by offline tests and callers.
    if token is None:
        token = code
        code = ContextInfo
        ContextInfo = None
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (not inst or inst["state"] in (STATE_DONE, STATE_SKIPPED) or
                inst.get("submit_token") != token or not inst.get("submission_pending")):
            return
        inst["order_lookup_timer"] = None
        if inst["order_lookup_attempts"] >= ORDER_LOOKUP_MAX_ATTEMPTS:
            return
        inst["order_lookup_attempts"] += 1
        records = _query_order_records(inst)
        matches = []
        if records is not None:
            for record in records:
                item = _order_fields(record)
                if item["id"] and _pending_order_matches(inst, item):
                    matches.append((item["id"], item))
        unique = {}
        for order_id, item in matches:
            unique[order_id] = item
        if len(unique) == 1:
            order_id, item = next(iter(unique.items()))
            if _bind_order_id(inst, order_id):
                _apply_order_update(inst, item)
                _log("[ORDER_ID_RESOLVED] code=%s token=%s order_id=%s source=order_query "
                     "attempt=%d" % (code, token, order_id, inst["order_lookup_attempts"]))
                if inst.get("cancel_due") and inst["state"] not in (STATE_DONE, STATE_SKIPPED):
                    _request_cancel(inst, inst.get("cancel_due_reason") or "cancel_due", ContextInfo)
                return
        elif len(unique) > 1:
            _log("[ORDER_ID_AMBIGUOUS] code=%s token=%s ids=%s attempt=%d" % (
                code, token, ",".join(sorted(unique)), inst["order_lookup_attempts"]))
        if inst["order_lookup_attempts"] < ORDER_LOOKUP_MAX_ATTEMPTS:
            _schedule_order_lookup(inst)
        else:
            _log("[ORDER_ID_UNRESOLVED] code=%s token=%s attempts=%d cancel_due=%s" % (
                code, token, inst["order_lookup_attempts"], inst.get("cancel_due", False)))


def _order_fields(obj):
    code = str(_field(obj, "m_strInstrumentID", "stockCode", "stock_code") or "").strip().upper()
    exchange = str(_field(obj, "m_strExchangeID", "exchangeID", "exchange_id") or "").strip().upper()
    if code and "." not in code and exchange:
        exchange = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}.get(exchange, exchange)
        code = "%s.%s" % (code, exchange)
    return {
        "id": str(_field(obj, "m_strOrderSysID", "order_sysid", "m_strOrderID", "m_nOrderID", "orderID", "order_id", "orderId") or ""),
        "code": code,
        "deal_id": str(_field(obj, "m_strTradeID", "m_strDealID", "tradeID", "dealID", "tradedID", "traded_id") or ""),
        "user_order_id": str(_field(obj, "m_strRemark", "m_strOrderRemark", "m_strUserOrderID", "m_strUserOrderId", "userOrderId", "user_order_id", "order_remark", "remark") or ""),
        "strategy_name": str(_field(obj, "m_strStrategyName", "strategyName", "strategy_name", "strategy") or ""),
        "status": _field(obj, "m_nOrderStatus", "m_strOrderStatus", "order_status", "status"),
        "total": _safe_float(_field(obj, "m_nVolumeTotalOriginal", "m_nVolumeTotal", "orderVolume", "order_volume", "totalVolume")) or 0,
        "traded": _safe_float(_field(obj, "m_nVolumeTraded", "tradedVolume", "traded_volume", "volumeTraded")) or 0,
        "deal_volume": _safe_float(_field(obj, "m_nVolume", "m_nTradeVolume", "deal_volume", "traded_volume", "m_nVolumeTraded", "tradedVolume", "volume")) or 0,
        "price": _safe_float(_field(obj, "m_dPrice", "price", "order_price", "traded_price")) or 0,
    }


def _same_stock_code(left, right):
    left = str(left or "").upper()
    right = str(right or "").upper()
    if left == right:
        return True
    return bool(left and right and "." not in left and left == right.split(".", 1)[0])


def _pending_order_matches(inst, item):
    if not inst.get("submission_pending"):
        return False
    if item.get("id") and item["id"] in inst.get("previous_order_ids", set()):
        return False
    token = item.get("user_order_id") or ""
    expected_token = str(inst.get("submit_token") or "")
    if item.get("code") and not _same_stock_code(item.get("code"), inst.get("code")):
        return False
    if token and token == expected_token:
        return True
    strategy_name = str(item.get("strategy_name") or "")
    return bool(expected_token and expected_token in strategy_name)


def _query_order_records(inst):
    getter = globals().get("get_trade_detail_data")
    if not callable(getter):
        if not inst.get("order_lookup_error_logged"):
            inst["order_lookup_error_logged"] = True
            _log("[ORDER_QUERY_UNAVAILABLE] code=%s reason=api_missing" % inst["code"])
        return None
    try:
        data = getter(ACCOUNT_ID, ACCOUNT_TYPE, "order")
    except Exception as exc:
        if not inst.get("order_lookup_error_logged"):
            inst["order_lookup_error_logged"] = True
            _log("[ORDER_QUERY_FAILED] code=%s error=%r" % (inst["code"], exc))
        return None
    if data is None:
        return None
    return list(data) if isinstance(data, (list, tuple)) else [data]


def _set_trigger_order(inst, trigger_order_key, trigger_order=None):
    if not trigger_order_key or not trigger_order:
        return
    order_id = str(trigger_order.get("order_id") or "")
    if not order_id or order_id in ("-1", "0"):
        return
    inst["trigger_order_key"] = trigger_order_key
    inst["trigger_order_id"], inst["external_cancel_monitor_enabled"] = order_id, True
    # Arm transaction matching only after passorder returns and the stream is ready.
    inst["l2transaction_monitor_active"] = False
    inst["trigger_order_price"] = _safe_float(trigger_order.get("price"))
    inst["trigger_order_volume"] = _safe_float(trigger_order.get("volume")) or 0
    inst["trigger_order_amount"] = _safe_float(trigger_order.get("amount")) or 0.0
    inst["trigger_order_direction"] = str(trigger_order.get("direction") or "").upper()
    inst["trigger_order_event_raw"] = trigger_order.get("event_raw")
    inst["trigger_order_event_time"] = str(trigger_order.get("event_time") or "")
    pending = inst.get("pending_external_cancels", {}).pop(order_id, [])
    for record in pending:
        _process_external_cancel(inst, record)


def _queue_capture_add_order(inst, event_key, order_id, volume, amount,
                             event_raw, event_seconds):
    order_id = str(order_id or "")
    key = order_id or str(event_key or "")
    if not key or key in inst["queue_capture_order_keys"]:
        return None
    record = {
        "key": key, "order_id": order_id, "volume": volume,
        "amount": max(0.0, _safe_float(amount) or 0.0),
        "event_raw": event_raw, "event_seconds": event_seconds,
        "index": len(inst["queue_capture_orders"]) + 1,
        "cancel_volume": 0.0, "cancel_event_keys": set(),
        "window_cancel_volume": 0.0,
    }
    inst["queue_capture_order_keys"].add(key)
    inst["queue_capture_orders"].append(record)
    if order_id:
        inst["queue_tracked_orders"][order_id] = record
    window = inst.get("queue_cancel_window_active")
    if window is not None:
        window["orders"].append(record)
        if order_id:
            window["orders_by_id"][order_id] = record
    return record


def _queue_log_cancel(inst, record, cancel_volume, source, event_raw):
    status = "fully_cancelled" if record["cancel_volume"] >= record["volume"] else "partial"
    _log("[QUEUE_ORDER_CANCEL] code=%s index=%d order_qty=%s cancel_qty=%s "
         "cancel_total=%s status=%s source=%s event_time=%s" % (
             _stock_label(inst["code"], inst), record["index"],
             int(record["volume"]), int(cancel_volume),
             int(record["cancel_volume"]), status, source,
              _format_event_timestamp(event_raw) or str(event_raw or "")))


def _queue_cancel_window_totals(window):
    total_volume = sum(
        max(0.0, _safe_float(record.get("volume")) or 0.0)
        for record in window.get("orders", []))
    cancelled_volume = sum(
        min(max(0.0, _safe_float(record.get("volume")) or 0.0),
            max(0.0, _safe_float(record.get("window_cancel_volume")) or 0.0))
        for record in window.get("orders", []))
    return cancelled_volume, total_volume


def _queue_cancel_window_summary(inst, window, reason):
    if window.get("summary_logged"):
        return False
    cancelled_volume, total_volume = _queue_cancel_window_totals(window)
    ratio = 100.0 * cancelled_volume / total_volume if total_volume > 0 else 0.0
    reached = total_volume > 0 and cancelled_volume >= (
        total_volume * QUEUE_CANCEL_RATIO_2MIN_THRESHOLD)
    _log("[QUEUE_CANCEL_RATIO_2MIN_SUMMARY] code=%s reason=%s trigger_event=%s "
         "deadline=%s elapsed_seconds=%.1f cancelled_shares=%d total_shares=%d "
         "ratio=%.2f%% threshold=%.0f%% reached=%s capture_complete=%s "
         "main_submit_accepted=%s tracking_stopped=%s" % (
             _stock_label(inst["code"], inst), reason,
             _format_event_timestamp(window.get("trigger_event")) or
             str(window.get("trigger_event") or ""),
             _format_local_timestamp(window.get("deadline_epoch")),
             max(0.0, time.time() - (window.get("trigger_epoch") or time.time())),
             int(cancelled_volume), int(total_volume), ratio,
             QUEUE_CANCEL_RATIO_2MIN_THRESHOLD * 100.0,
             "true" if reached else "false",
             "true" if window.get("boundary_complete") else "false",
             "true" if window.get("main_submit_accepted") else "false",
             window.get("tracking_stopped_reason") or "no"))
    window["summary_logged"] = True
    window["summary_ratio"] = ratio
    return True


def _queue_cancel_window_check(inst, window=None, ContextInfo=None):
    window = window or inst.get("queue_cancel_window_active")
    if (not window or not window.get("boundary_complete") or
            not window.get("main_submit_accepted") or
            window.get("threshold_triggered")):
        return False
    cancelled_volume, total_volume = _queue_cancel_window_totals(window)
    if (total_volume <= 0 or
            cancelled_volume < total_volume * QUEUE_CANCEL_RATIO_2MIN_THRESHOLD):
        return False
    window["threshold_triggered"] = True
    active_round = (
        inst.get("queue_cancel_window_active") is window and
        inst.get("submit_token") == window.get("submit_token"))
    can_cancel = (
        active_round and
        inst.get("state") not in (STATE_DONE, STATE_SKIPPED) and
        not inst.get("cancel_confirmed"))
    if active_round:
        inst["queue_cancel_window_triggered"] = True
    cancel_pending = bool(inst.get("cancel_requested") or inst.get("cancel_due"))
    if can_cancel and cancel_pending:
        action = "cancel_already_pending"
    elif can_cancel:
        action = "cancel_our_order"
    else:
        action = "none_round_inactive_or_terminal"
    _log("[QUEUE_CANCEL_RATIO_2MIN_TRIGGER] code=%s trigger_event=%s "
         "cancelled_shares=%d total_shares=%d ratio=%.2f%% threshold=%.0f%% "
         "operator=ge action=%s" % (
             _stock_label(inst["code"], inst),
             _format_event_timestamp(window.get("trigger_event")) or
             str(window.get("trigger_event") or ""),
             int(cancelled_volume), int(total_volume),
             100.0 * cancelled_volume / total_volume,
             QUEUE_CANCEL_RATIO_2MIN_THRESHOLD * 100.0, action))
    if can_cancel:
        _request_cancel(inst, QUEUE_CANCEL_RATIO_2MIN_CANCEL_REASON, ContextInfo)
    return can_cancel


def _queue_cancel_window_deadline(ContextInfo, code, generation):
    with _LOCK:
        inst = _INSTANCES.get(code)
        if not inst:
            return
        window = None
        for candidate in inst.get("queue_cancel_windows", []):
            if candidate.get("generation") == generation:
                window = candidate
                break
        if not window or window.get("summary_logged"):
            return
        window["timer"] = None
        _queue_cancel_window_check(inst, window, ContextInfo)
        _queue_cancel_window_summary(inst, window, "deadline")


def _queue_schedule_cancel_window(inst, window):
    if _C is None or not callable(getattr(_C, "schedule_run", None)):
        _log("[QUEUE_CANCEL_RATIO_2MIN_TIMER_FAIL] code=%s reason=schedule_unavailable" % (
            _stock_label(inst["code"], inst)))
        return False
    try:
        code = inst["code"]
        generation = window["generation"]
        due_at = _dt.datetime.fromtimestamp(window["deadline_epoch"])
        window["timer"] = _C.schedule_run(
            lambda ContextInfo, c=code, g=generation:
                _queue_cancel_window_deadline(ContextInfo, c, g),
            due_at, repeat_times=0,
            name="qmt_queue_cancel_2min_%s_%d" % (code, generation))
        _log("[QUEUE_CANCEL_RATIO_2MIN_TIMER] code=%s trigger_event=%s deadline=%s "
             "delay_seconds=%.1f scheduled=true" % (
                 _stock_label(inst["code"], inst),
                 _format_event_timestamp(window.get("trigger_event")) or
                 str(window.get("trigger_event") or ""),
                 _format_local_timestamp(window.get("deadline_epoch")),
                 max(0.0, window["deadline_epoch"] - time.time())))
        return True
    except Exception as exc:
        _log("[QUEUE_CANCEL_RATIO_2MIN_TIMER_FAIL] code=%s error=%r" % (
            _stock_label(inst["code"], inst), exc))
        return False


def _stop_queue_cancel_windows(inst, reason, ContextInfo=None):
    for window in inst.get("queue_cancel_windows", []):
        timer = window.get("timer")
        if timer is not None and ContextInfo is not None:
            try:
                ContextInfo.cancel_schedule_run(timer)
            except Exception:
                pass
        window["timer"] = None
        if not window.get("summary_logged"):
            _queue_cancel_window_summary(inst, window, reason)


def _queue_cancel_ratio_check(inst, ContextInfo=None):
    if (not inst.get("queue_capture_boundary_complete") or
            not inst.get("queue_main_submit_completed") or
            not inst.get("queue_main_submit_accepted") or
            inst.get("queue_cancel_ratio_triggered") or
            inst.get("state") in (STATE_DONE, STATE_SKIPPED)):
        return False
    total_volume = _safe_float(inst.get("queue_capture_total_volume")) or 0.0
    if total_volume <= 0:
        return False
    cancelled_volume = 0.0
    for record in inst.get("queue_capture_orders", []):
        order_volume = max(0.0, _safe_float(record.get("volume")) or 0.0)
        order_cancelled = max(0.0, _safe_float(record.get("cancel_volume")) or 0.0)
        cancelled_volume += min(order_volume, order_cancelled)
    if cancelled_volume <= total_volume * QUEUE_CANCEL_RATIO_THRESHOLD:
        return False
    inst["queue_cancel_ratio_triggered"] = True
    _log("[QUEUE_CANCEL_RATIO_TRIGGER] code=%s cancelled_shares=%d total_shares=%d "
         "ratio=%.2f%% threshold=%.0f%% operator=gt action=cancel_our_order" % (
             _stock_label(inst["code"], inst), int(cancelled_volume),
             int(total_volume), 100.0 * cancelled_volume / total_volume,
             QUEUE_CANCEL_RATIO_THRESHOLD * 100.0))
    _request_cancel(inst, QUEUE_CANCEL_RATIO_CANCEL_REASON, ContextInfo)
    return True


def _queue_track_cancel(inst, order_id, cancel_volume, source, event_raw,
                        ContextInfo=None, received_at=None):
    order_id = str(order_id or "")
    record = inst.get("queue_tracked_orders", {}).get(order_id)
    if not record:
        return False
    cancel_volume = _safe_float(cancel_volume) or 0.0
    event_key = "%s:%s:%s" % (order_id, event_raw or "", cancel_volume)
    if event_key in record["cancel_event_keys"]:
        return False
    record["cancel_event_keys"].add(event_key)
    record["cancel_volume"] += cancel_volume
    window = inst.get("queue_cancel_window_active")
    window_record = (window.get("orders_by_id", {}).get(order_id)
                     if window is not None else None)
    event_epoch = _event_epoch_seconds(
        event_raw, time.time() if received_at is None else received_at)
    if (window_record is record and event_epoch is not None and
            window["trigger_epoch"] <= event_epoch <= window["deadline_epoch"]):
        order_volume = max(0.0, _safe_float(record.get("volume")) or 0.0)
        previous_window_cancel = max(
            0.0, _safe_float(record.get("window_cancel_volume")) or 0.0)
        record["window_cancel_volume"] = min(
            order_volume, previous_window_cancel + cancel_volume)
        _queue_cancel_window_check(inst, window, ContextInfo)
        if window.get("summary_logged"):
            cancelled_volume, total_volume = _queue_cancel_window_totals(window)
            ratio = (100.0 * cancelled_volume / total_volume
                     if total_volume > 0 else 0.0)
            _log("[QUEUE_CANCEL_RATIO_2MIN_UPDATE] code=%s event_time=%s "
                 "cancelled_shares=%d total_shares=%d ratio=%.2f%% "
                 "threshold_reached=%s late_callback=true" % (
                     _stock_label(inst["code"], inst),
                     _format_event_timestamp(event_raw) or str(event_raw or ""),
                     int(cancelled_volume), int(total_volume), ratio,
                     "true" if window.get("threshold_triggered") else "false"))
    if inst.get("queue_capture_active"):
        inst["queue_pending_cancel_logs"].append(
            (record, cancel_volume, source, event_raw))
    else:
        _queue_log_cancel(inst, record, cancel_volume, source, event_raw)
        _queue_cancel_ratio_check(inst, ContextInfo)
        _queue_cancel_window_check(
            inst, inst.get("queue_cancel_window_active"), ContextInfo)
    return True


def _queue_capture_finish(inst, reason, event_raw=None, ContextInfo=None):
    if not inst.get("queue_capture_active"):
        return False
    inst["queue_capture_active"] = False
    inst["queue_capture_complete"] = True
    inst["queue_capture_reason"] = reason
    inst["queue_capture_boundary_complete"] = reason in (
        "sentinel", "one_second_fallback")
    inst["queue_capture_total_volume"] = sum(
        max(0.0, _safe_float(item.get("volume")) or 0.0)
        for item in inst["queue_capture_orders"])
    window = inst.get("queue_cancel_window_active")
    if window is not None:
        window["boundary_complete"] = inst["queue_capture_boundary_complete"]
        window["capture_reason"] = reason
    quantities = ",".join(str(int(item["volume"]))
                          for item in inst["queue_capture_orders"])
    _log("[QUEUE_CAPTURE_COMPLETE] code=%s boundary=%s trigger_event=%s "
         "boundary_event=%s count=%d total_shares=%d quantities=%s" % (
             _stock_label(inst["code"], inst), reason,
             _format_event_timestamp(inst.get("queue_capture_trigger_event")) or
             str(inst.get("queue_capture_trigger_event") or ""),
             _format_event_timestamp(event_raw) or str(event_raw or ""),
             len(inst["queue_capture_orders"]),
             int(inst["queue_capture_total_volume"]), quantities or "none"))
    for record, cancel_volume, source, cancel_event_raw in inst.pop(
            "queue_pending_cancel_logs", []):
        _queue_log_cancel(inst, record, cancel_volume, source, cancel_event_raw)
    inst["queue_pending_cancel_logs"] = []
    _check_validation(inst, ContextInfo)
    _queue_cancel_ratio_check(inst, ContextInfo)
    _queue_cancel_window_check(
        inst, inst.get("queue_cancel_window_active"), ContextInfo)
    if ((inst.get("sentinel_submit_pending") or inst.get("sentinel_order_id")) and
            not inst.get("sentinel_cancel_confirmed")):
        _cancel_sentinel_timeout(inst)
        inst["sentinel_cancel_due"] = True
        if inst.get("queue_main_submit_completed"):
            _request_sentinel_cancel(inst, ContextInfo)
    return True


def _queue_capture_start(inst, trigger_order_key, trigger_order):
    if not trigger_order or inst.get("queue_capture_active") or inst.get("queue_capture_complete"):
        return False
    trigger_price = _safe_float(trigger_order.get("price"))
    trigger_limit_up = _safe_float(inst.get("limit_up"))
    if (not trigger_price or not trigger_limit_up or
            abs(trigger_price - trigger_limit_up) >= 1e-8 or
            not _is_buy_direction(trigger_order.get("direction"))):
        return False
    event_raw = trigger_order.get("event_raw")
    trigger_seconds = _event_seconds(event_raw)
    now = _dt.datetime.now()
    now_epoch = time.time()
    if trigger_seconds is None:
        trigger_seconds = now.hour * 3600 + now.minute * 60 + now.second + now.microsecond / 1000000.0
    confirm_epoch = _event_epoch_seconds(event_raw, now_epoch)
    if confirm_epoch is None:
        confirm_epoch = now_epoch
    first_order_event_raw = trigger_order.get("first_order_event_raw")
    window_start_epoch = (_event_epoch_seconds(first_order_event_raw, now_epoch)
                          if first_order_event_raw is not None else confirm_epoch)
    if window_start_epoch is None or window_start_epoch > confirm_epoch:
        window_start_epoch = confirm_epoch
    inst["queue_capture_active"] = True
    inst["queue_capture_started_at"] = time.time()
    inst["queue_capture_trigger_seconds"] = trigger_seconds
    inst["queue_capture_cutoff_seconds"] = trigger_seconds + QUEUE_CAPTURE_FALLBACK_SECONDS
    inst["queue_capture_trigger_event"] = event_raw or ""
    inst["queue_capture_reason"] = ""
    inst["queue_main_submit_completed"] = False
    inst["queue_main_submit_accepted"] = False
    inst["queue_capture_orders"] = []
    inst["queue_capture_order_keys"] = set()
    inst["queue_tracked_orders"] = {}
    inst["queue_pending_cancel_logs"] = []
    inst["queue_capture_complete"] = False
    inst["queue_capture_boundary_complete"] = False
    inst["queue_capture_total_volume"] = 0.0
    inst["queue_cancel_ratio_triggered"] = False
    inst["queue_cancel_window_generation"] += 1
    window = {
        "generation": inst["queue_cancel_window_generation"],
        "trigger_epoch": window_start_epoch,
        "deadline_epoch": confirm_epoch + QUEUE_CANCEL_RATIO_2MIN_WINDOW_SECONDS,
        "trigger_event": event_raw or "",
        "submit_token": inst.get("submit_token"),
        "orders": [], "orders_by_id": {},
        "boundary_complete": False, "main_submit_accepted": False,
        "threshold_triggered": False, "summary_logged": False,
        "summary_ratio": None, "tracking_stopped_reason": "",
        "capture_reason": "", "timer": None,
    }
    inst["queue_cancel_window_active"] = window
    inst.setdefault("queue_cancel_windows", []).append(window)
    inst["queue_cancel_window_triggered"] = False
    _queue_schedule_cancel_window(inst, window)
    inst["sentinel_token"] = None
    inst["sentinel_submit_at"] = None
    inst["sentinel_submit_pending"] = False
    inst["sentinel_submit_result"] = None
    inst["sentinel_order_id"] = None
    inst["sentinel_order_status"] = ""
    inst["sentinel_price"] = None
    inst["sentinel_traded_qty"] = 0
    inst["sentinel_cancel_due"] = False
    inst["sentinel_cancel_requested"] = False
    inst["sentinel_cancel_confirmed"] = False
    inst["sentinel_cancel_deferred_logged"] = False
    inst["sentinel_cancel_attempts"] = 0
    inst["sentinel_seen_deal_ids"] = set()
    pre_orders = trigger_order.get("pre_captured_orders") or []
    for rec in pre_orders:
        _queue_capture_add_order(
            inst, rec.get("event_key"), rec.get("order_id"),
            _safe_float(rec.get("volume")) or 0.0,
            _safe_float(rec.get("amount")) or 0.0,
            rec.get("event_raw"), rec.get("event_seconds"))
    _queue_capture_add_order(
        inst, trigger_order_key, trigger_order.get("order_id"),
        _safe_float(trigger_order.get("volume")) or 0.0,
        _order_amount(trigger_price, trigger_order.get("volume"),
                      trigger_order.get("amount")),
        event_raw, trigger_seconds)
    pre_cancels = trigger_order.get("pre_captured_cancels") or []
    for cancel_rec in pre_cancels:
        _queue_track_cancel(
            inst, cancel_rec.get("order_id"), cancel_rec.get("cancel_volume"),
            cancel_rec.get("source") or "l2order", cancel_rec.get("event_raw"),
            received_at=cancel_rec.get("received_at"))
    _log("[QUEUE_CAPTURE_START] code=%s trigger_event=%s fallback_seconds=%.1f" % (
             _stock_label(inst["code"], inst),
             _format_event_timestamp(event_raw) or str(event_raw or ""),
             QUEUE_CAPTURE_FALLBACK_SECONDS))
    return True


def _queue_l2order_ingress(inst, source, event_raw, received_at, ContextInfo=None):
    if inst.get("pending_trigger") is not None:
        _pending_trigger_l2order_ingress(inst, source, event_raw, received_at)
    if not inst.get("queue_capture_active") and not inst.get("queue_tracked_orders"):
        return
    event_seconds = _event_seconds(event_raw)
    order_id = str(_field(source, "entrustNo", "orderNo", "order_id") or "")
    direction = str(_field(source, "entrustDirection", "direction", "side") or "").upper()
    price = _safe_float(_field(source, "price"))
    volume = _safe_float(_field(source, "volume")) or 0.0
    amount = _order_amount(price, volume, _field(source, "amount"))
    is_cancel = _is_cancel_direction(direction)

    if inst.get("queue_capture_active"):
        trigger_seconds = inst.get("queue_capture_trigger_seconds")
        cutoff_seconds = inst.get("queue_capture_cutoff_seconds")
        after_trigger = (event_seconds is not None and trigger_seconds is not None and
                         event_seconds >= trigger_seconds)
        sentinel_after_submit = bool(
            inst.get("sentinel_submit_at") is not None and
            received_at >= inst["sentinel_submit_at"] and
            (event_seconds is None or after_trigger))
        is_sentinel = bool(
            sentinel_after_submit and
            _is_buy_direction(direction) and
            abs((price or 0.0) - (_safe_float(inst.get("sentinel_price")) or 0.0)) < 1e-8 and
            abs(volume - QUEUE_SENTINEL_VOLUME_SHARES) < 1e-8 and
            _safe_float(inst.get("sentinel_price")))
        if is_sentinel:
            _queue_capture_finish(inst, "sentinel", event_raw, ContextInfo)
        elif (event_seconds is not None and cutoff_seconds is not None and
              event_seconds > cutoff_seconds):
            _queue_capture_finish(inst, "one_second_fallback", event_raw, ContextInfo)
        elif (after_trigger and not is_cancel and
              _is_buy_direction(direction) and price and volume and
              inst.get("limit_up") and
              abs(price - inst["limit_up"]) < 1e-8):
            event_key = order_id or "event:%s:%s:%s" % (event_raw or "", price, volume)
            _queue_capture_add_order(
                inst, event_key, order_id, volume, amount, event_raw, event_seconds)

    if is_cancel and order_id:
        _queue_track_cancel(
            inst, order_id, volume, "l2order", event_raw, ContextInfo,
            received_at=received_at)


def _cancel_sentinel_lookup(inst):
    key = inst.get("sentinel_lookup_timer")
    if key is not None and _C is not None:
        try:
            _C.cancel_schedule_run(key)
        except Exception:
            pass
    inst["sentinel_lookup_timer"] = None


def _cancel_sentinel_cancel_timer(inst):
    key = inst.get("sentinel_cancel_timer")
    if key is not None and _C is not None:
        try:
            _C.cancel_schedule_run(key)
        except Exception:
            pass
    inst["sentinel_cancel_timer"] = None


def _cancel_sentinel_timeout(inst):
    key = inst.get("sentinel_timeout_timer")
    if key is not None and _C is not None:
        try:
            _C.cancel_schedule_run(key)
        except Exception:
            pass
    inst["sentinel_timeout_timer"] = None


def _schedule_sentinel_lookup(inst, delay=None):
    if (_C is None or not inst.get("sentinel_submit_pending") or
            inst.get("sentinel_order_id") or
            inst.get("sentinel_lookup_timer") is not None or
            inst.get("sentinel_lookup_attempts", 0) >= QUEUE_SENTINEL_LOOKUP_MAX_ATTEMPTS):
        return False
    try:
        code = inst["code"]
        token = inst.get("sentinel_token")
        wait = QUEUE_SENTINEL_LOOKUP_RETRY_SECONDS if delay is None else max(0.0, delay)
        inst["sentinel_lookup_timer"] = _C.schedule_run(
            lambda ContextInfo, c=code, t=token: _resolve_sentinel_order_id(ContextInfo, c, t),
            _dt.datetime.now() + _dt.timedelta(seconds=wait),
            repeat_times=0, name="queue_sentinel_lookup_%s" % code)
        return True
    except Exception as exc:
        _log("[QUEUE_SENTINEL_LOOKUP_TIMER_FAILED] code=%s error=%r" % (
            _stock_label(inst["code"], inst), exc))
        return False


def _schedule_sentinel_cancel(inst, delay=None):
    if (_C is None or not inst.get("sentinel_cancel_due") or
            inst.get("sentinel_cancel_confirmed") or
            inst.get("sentinel_cancel_timer") is not None):
        return False
    try:
        code = inst["code"]
        token = inst.get("sentinel_token")
        wait = QUEUE_SENTINEL_CANCEL_RETRY_SECONDS if delay is None else max(0.0, delay)
        inst["sentinel_cancel_timer"] = _C.schedule_run(
            lambda ContextInfo, c=code, t=token: _sentinel_cancel_retry(ContextInfo, c, t),
            _dt.datetime.now() + _dt.timedelta(seconds=wait),
            repeat_times=0, name="queue_sentinel_cancel_%s" % code)
        return True
    except Exception as exc:
        _log("[QUEUE_SENTINEL_CANCEL_TIMER_FAILED] code=%s error=%r" % (
            _stock_label(inst["code"], inst), exc))
        return False


def _schedule_sentinel_timeout(inst):
    if (_C is None or not (inst.get("sentinel_submit_pending") or
                           inst.get("sentinel_order_id")) or
            inst.get("sentinel_timeout_timer") is not None):
        return False
    try:
        code = inst["code"]
        token = inst.get("sentinel_token")
        due_at = _dt.datetime.now() + _dt.timedelta(
            seconds=QUEUE_CAPTURE_FALLBACK_SECONDS)
        inst["sentinel_timeout_timer"] = _C.schedule_run(
            lambda ContextInfo, c=code, t=token: _sentinel_timeout(ContextInfo, c, t),
            due_at, repeat_times=0, name="queue_sentinel_timeout_%s" % code)
        return True
    except Exception as exc:
        _log("[QUEUE_SENTINEL_TIMEOUT_TIMER_FAILED] code=%s error=%r" % (
            _stock_label(inst["code"], inst), exc))
        return False


def _sentinel_timeout(ContextInfo, code, token):
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (not inst or inst.get("sentinel_token") != token or
                inst.get("sentinel_cancel_confirmed")):
            return
        inst["sentinel_timeout_timer"] = None
        inst["sentinel_cancel_due"] = True
        _log("[QUEUE_SENTINEL_TIMEOUT] code=%s token=%s elapsed_seconds=%.1f" % (
            _stock_label(inst["code"], inst), token,
            QUEUE_CAPTURE_FALLBACK_SECONDS))
        _request_sentinel_cancel(inst, ContextInfo)


def _request_sentinel_cancel(inst, ContextInfo=None):
    if not inst.get("sentinel_cancel_due") or inst.get("sentinel_cancel_confirmed"):
        return False
    if not inst.get("queue_main_submit_completed"):
        if not inst.get("sentinel_cancel_deferred_logged"):
            inst["sentinel_cancel_deferred_logged"] = True
            _log("[QUEUE_SENTINEL_CANCEL_DEFERRED] code=%s reason=main_submit_pending" % (
                _stock_label(inst["code"], inst)))
        return False
    order_id = str(inst.get("sentinel_order_id") or "")
    if not order_id:
        _schedule_sentinel_lookup(inst)
        return False
    if inst.get("sentinel_cancel_requested"):
        return False
    if inst.get("sentinel_cancel_attempts", 0) >= QUEUE_SENTINEL_CANCEL_MAX_ATTEMPTS:
        _log("[QUEUE_SENTINEL_CANCEL_EXHAUSTED] code=%s order_id=%s attempts=%d" % (
            _stock_label(inst["code"], inst), order_id,
            inst.get("sentinel_cancel_attempts", 0)))
        return False
    context = ContextInfo if ContextInfo is not None else _C
    if not ENABLE_LIVE_ORDERS:
        inst["sentinel_cancel_confirmed"] = True
        _log("[QUEUE_SENTINEL_CANCEL] code=%s order_id=%s mode=paper" % (
            _stock_label(inst["code"], inst), order_id))
        return True
    try:
        inst["sentinel_cancel_attempts"] += 1
        inst["sentinel_cancel_requested"] = True
        _COUNTERS["cancels"] += 1
        result = cancel(order_id, ACCOUNT_ID, ACCOUNT_TYPE, context)
        _log("[QUEUE_SENTINEL_CANCEL_REQUESTED] code=%s order_id=%s attempt=%d/%d return=%r" % (
            _stock_label(inst["code"], inst), order_id,
            inst["sentinel_cancel_attempts"], QUEUE_SENTINEL_CANCEL_MAX_ATTEMPTS,
            result))
        if result is False:
            inst["sentinel_cancel_requested"] = False
        _schedule_sentinel_cancel(inst)
        return result is not False
    except Exception as exc:
        inst["sentinel_cancel_requested"] = False
        _log("[QUEUE_SENTINEL_CANCEL_FAILED] code=%s order_id=%s attempt=%d error=%r" % (
            _stock_label(inst["code"], inst), order_id,
            inst.get("sentinel_cancel_attempts", 0), exc))
        _schedule_sentinel_cancel(inst)
        return False


def _sentinel_cancel_retry(ContextInfo, code, token):
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (not inst or inst.get("sentinel_token") != token or
                not inst.get("sentinel_cancel_due") or
                inst.get("sentinel_cancel_confirmed")):
            return
        inst["sentinel_cancel_timer"] = None
        inst["sentinel_cancel_requested"] = False
        _request_sentinel_cancel(inst, ContextInfo)


def _sentinel_order_matches(inst, item):
    token = str(inst.get("sentinel_token") or "")
    if not token:
        return False
    user_order_id = str(item.get("user_order_id") or "")
    strategy_name = str(item.get("strategy_name") or "")
    return user_order_id == token or token in strategy_name


def _sentinel_order_update(inst, item):
    order_id = str(item.get("id") or inst.get("sentinel_order_id") or "")
    if order_id:
        inst["sentinel_order_id"] = order_id
    inst["sentinel_order_status"] = item.get("status")
    inst["sentinel_traded_qty"] = max(
        inst.get("sentinel_traded_qty", 0), item.get("traded", 0))
    status = str(item.get("status") or "").lower()
    if (inst["sentinel_traded_qty"] >= QUEUE_SENTINEL_VOLUME_SHARES or
            status == "56"):
        inst["sentinel_cancel_due"] = False
        inst["sentinel_cancel_requested"] = False
        inst["sentinel_cancel_confirmed"] = True
        _cancel_sentinel_timeout(inst)
        _cancel_sentinel_cancel_timer(inst)
        _log("[QUEUE_SENTINEL_FILLED] code=%s order_id=%s traded=%s" % (
            _stock_label(inst["code"], inst), order_id,
            inst["sentinel_traded_qty"]))
    elif status in ("5", "6", "53", "54", "canceled", "cancelled", "撤单"):
        inst["sentinel_cancel_due"] = False
        inst["sentinel_cancel_requested"] = False
        inst["sentinel_cancel_confirmed"] = True
        _cancel_sentinel_timeout(inst)
        _cancel_sentinel_cancel_timer(inst)
        _log("[QUEUE_SENTINEL_CANCEL_CONFIRMED] code=%s order_id=%s status=%s traded=%s" % (
            _stock_label(inst["code"], inst), order_id, status,
            inst["sentinel_traded_qty"]))
    elif status in ("57", "rejected", "废单"):
        inst["sentinel_cancel_due"] = False
        inst["sentinel_cancel_requested"] = False
        inst["sentinel_cancel_confirmed"] = True
        _cancel_sentinel_timeout(inst)
        _cancel_sentinel_cancel_timer(inst)
        _log("[QUEUE_SENTINEL_REJECTED] code=%s order_id=%s status=%s" % (
            _stock_label(inst["code"], inst), order_id, status))
    elif inst.get("sentinel_cancel_due") and not inst.get("sentinel_cancel_requested"):
        _request_sentinel_cancel(inst)


def _bind_sentinel_order(inst, item, ContextInfo=None):
    order_id = str(item.get("id") or "")
    if not order_id or order_id in ("-1", "0"):
        return False
    if not inst.get("sentinel_order_id"):
        _COUNTERS["orders"] += 1
    inst["sentinel_order_id"] = order_id
    inst["sentinel_submit_pending"] = False
    _cancel_sentinel_lookup(inst)
    _sentinel_order_update(inst, item)
    _log("[QUEUE_SENTINEL_ASSOCIATED] code=%s order_id=%s token=%s status=%s total=%s traded=%s price=%s" % (
        _stock_label(inst["code"], inst), order_id, inst.get("sentinel_token"),
        item.get("status"), item.get("total"), item.get("traded"), item.get("price")))
    if inst.get("sentinel_cancel_due") and not inst.get("sentinel_cancel_confirmed"):
        _request_sentinel_cancel(inst, ContextInfo)
    return True


def _resolve_sentinel_order_id(ContextInfo, code, token):
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (not inst or inst.get("sentinel_token") != token or
                not inst.get("sentinel_submit_pending") or
                inst.get("sentinel_order_id")):
            return
        inst["sentinel_lookup_timer"] = None
        if inst["sentinel_lookup_attempts"] >= QUEUE_SENTINEL_LOOKUP_MAX_ATTEMPTS:
            _log("[QUEUE_SENTINEL_ORDER_UNRESOLVED] code=%s token=%s attempts=%d cancel_due=%s" % (
                _stock_label(inst["code"], inst), token,
                inst["sentinel_lookup_attempts"], inst.get("sentinel_cancel_due")))
            return
        inst["sentinel_lookup_attempts"] += 1
        records = _query_order_records(inst)
        if records is not None:
            for record in records:
                item = _order_fields(record)
                if _sentinel_order_matches(inst, item) and item.get("id"):
                    _bind_sentinel_order(inst, item, ContextInfo)
                    return
        _schedule_sentinel_lookup(inst)


def _associate_sentinel_order_callback(ContextInfo, item):
    for inst in _INSTANCES.values():
        order_id = str(item.get("id") or "")
        if (order_id and order_id == str(inst.get("sentinel_order_id") or "")) or _sentinel_order_matches(inst, item):
            if order_id and order_id != str(inst.get("sentinel_order_id") or ""):
                _bind_sentinel_order(inst, item, ContextInfo)
            else:
                _sentinel_order_update(inst, item)
            _log("[QUEUE_SENTINEL_ORDER_CALLBACK] code=%s order_id=%s token=%s status=%s total=%s traded=%s price=%s" % (
                _stock_label(inst["code"], inst), item.get("id"),
                item.get("user_order_id"), item.get("status"), item.get("total"),
                item.get("traded"), item.get("price")))
            return True
    return False


def _associate_sentinel_deal_callback(item):
    for inst in _INSTANCES.values():
        order_id = str(item.get("id") or "")
        if not ((order_id and order_id == str(inst.get("sentinel_order_id") or "")) or
                _sentinel_order_matches(inst, item)):
            continue
        deal_id = str(item.get("deal_id") or "")
        if deal_id and deal_id in inst["sentinel_seen_deal_ids"]:
            return True
        if deal_id:
            inst["sentinel_seen_deal_ids"].add(deal_id)
            _COUNTERS["deals"] += 1
        volume = _safe_float(item.get("deal_volume")) or 0.0
        if volume > 0:
            inst["sentinel_traded_qty"] += volume
            if inst["sentinel_traded_qty"] >= QUEUE_SENTINEL_VOLUME_SHARES:
                inst["sentinel_cancel_due"] = False
                inst["sentinel_cancel_requested"] = False
                inst["sentinel_cancel_confirmed"] = True
                _cancel_sentinel_timeout(inst)
                _cancel_sentinel_cancel_timer(inst)
            _log("[QUEUE_SENTINEL_DEAL] code=%s order_id=%s deal_id=%s volume=%s cum_volume=%s" % (
                _stock_label(inst["code"], inst), order_id, deal_id,
                volume, inst["sentinel_traded_qty"]))
            if (inst.get("sentinel_cancel_due") and
                    inst["sentinel_traded_qty"] < QUEUE_SENTINEL_VOLUME_SHARES):
                _request_sentinel_cancel(inst)
        return True
    return False


def _queue_sentinel_price(inst):
    limit_down = _safe_float(inst.get("limit_down"))
    if not limit_down:
        return None, "current_day_limit_down_unavailable"
    offset = _safe_float(QUEUE_SENTINEL_PRICE_OFFSET)
    if offset is None or offset < 0:
        return None, "invalid_price_offset"
    if abs(offset * 100.0 - round(offset * 100.0)) >= 1e-7:
        return None, "offset_not_cent_aligned"
    price = round(limit_down + offset, 2)
    limit_up = _safe_float(inst.get("limit_up"))
    if (price < limit_down - 1e-8 or
            (limit_up and price > limit_up + 1e-8)):
        return None, "offset_price_outside_daily_range"
    return price, ""


def _submit_queue_sentinel(inst):
    price, skip_reason = _queue_sentinel_price(inst)
    if price is None:
        _log("[QUEUE_SENTINEL_SKIPPED] code=%s offset=%r reason=%s" % (
            _stock_label(inst["code"], inst), QUEUE_SENTINEL_PRICE_OFFSET,
            skip_reason))
        return False
    limit_down = _safe_float(inst.get("limit_down"))
    inst["sentinel_price"] = price
    token = "%s_QUEUE_SENTINEL_%s" % (inst["code"], int(time.time() * 1000))
    inst["sentinel_token"] = token
    inst["sentinel_submit_at"] = time.time()
    inst["sentinel_submit_pending"] = True
    inst["sentinel_lookup_attempts"] = 0
    try:
        started = _now()
        result = passorder(23, ORDER_TYPE_BUY, ACCOUNT_ID, inst["code"], PRICE_TYPE_LIMIT,
                           price, QUEUE_SENTINEL_VOLUME_SHARES, STRATEGY_NAME,
                           2, token, _C)
        elapsed_ms = (_now() - started) * 1000.0
        inst["sentinel_submit_result"] = result
        if result is False or str(result) == "-1":
            inst["sentinel_submit_pending"] = False
            _log("[QUEUE_SENTINEL_SUBMIT_FAILED] code=%s token=%s limit_down=%.3f offset=%.3f price=%.3f qty=%d result=%r call_ms=%.1f" % (
                _stock_label(inst["code"], inst), token, limit_down,
                QUEUE_SENTINEL_PRICE_OFFSET, price,
                QUEUE_SENTINEL_VOLUME_SHARES, result, elapsed_ms))
            return False
        _log("[QUEUE_SENTINEL_SUBMITTED] code=%s token=%s limit_down=%.3f offset=%.3f price=%.3f qty=%d result=%r call_ms=%.1f" % (
            _stock_label(inst["code"], inst), token, limit_down,
            QUEUE_SENTINEL_PRICE_OFFSET, price,
            QUEUE_SENTINEL_VOLUME_SHARES, result, elapsed_ms))
        _schedule_sentinel_lookup(inst)
        _schedule_sentinel_timeout(inst)
        return True
    except Exception as exc:
        inst["sentinel_submit_pending"] = False
        _log("[QUEUE_SENTINEL_SUBMIT_FAILED] code=%s token=%s offset=%.3f price=%.3f error=%r" % (
            _stock_label(inst["code"], inst), token, QUEUE_SENTINEL_PRICE_OFFSET,
            price, exc))
        return False


def _submit(inst, reason, trigger_order_key=None, trigger_order=None):
    if (reason not in VALIDATED_SUBMIT_REASONS or not trigger_order or
            inst["state"] in (STATE_DONE, STATE_SKIPPED) or
            inst.get("submission_pending") or inst.get("our_order_id")):
        return False
    if not ACCOUNT_ID:
        _log("[下单判断] %s 未配置 ACCOUNT_ID，跳过真实下单" % inst["code"])
        _set_state(inst, STATE_DONE, "缺少资金账号")
        return False
    price = inst.get("limit_up")
    qty = int(inst["plan_amount"] / price / 100) * 100 if price else 0
    if qty < 100:
        _log("[下单判断] %s 计划金额不足一手" % inst["code"])
        _set_state(inst, STATE_DONE, "计划金额不足")
        return False
    if not ENABLE_LIVE_ORDERS:
        _log("[下单判断] %s 触发%s，ENABLE_LIVE_ORDERS=False" % (inst["code"], reason))
        _set_state(inst, STATE_DONE, "纸面模式")
        return False
    queue_capture_started = False
    try:
        inst["submission_pending"] = True
        inst["submit_token"] = "%s_%s" % (inst["code"], int(time.time() * 1000))
        inst["submit_reason"] = reason
        inst["order_lookup_attempts"] = 0
        inst["our_order_qty"] = qty
        inst["our_traded_qty"] = 0
        inst["order_reported_traded_qty"] = 0
        inst["deal_traded_qty"] = 0
        inst["seen_deal_ids"].clear()
        inst["pending_deal_infos"] = []
        _cancel_request_timer(inst)
        inst["cancel_started"] = None
        inst["cancel_confirmed"] = False
        inst["cancel_failed"] = False
        inst["cancel_due"] = False
        inst["cancel_due_reason"] = ""
        inst["cancel_requested"] = False
        inst["cancel_attempts"] = 0
        inst["external_cancel_monitor_enabled"] = False
        inst["l2transaction_monitor_active"] = False
        inst["external_cancel_event_keys"].clear()
        inst["trigger_order_key"] = None
        inst["trigger_order_id"] = None
        inst["trigger_order_price"] = None
        inst["trigger_order_volume"] = 0
        inst["trigger_order_amount"] = 0.0
        inst["trigger_order_direction"] = ""
        inst["trigger_order_event_raw"] = None
        inst["trigger_order_event_time"] = ""
        inst["pending_external_cancels"].clear()
        inst["external_cancel_wait_count"] = 0
        inst["external_cancel_wait_last_log"] = 0.0
        trigger_event_raw = (trigger_order.get("event_raw")
                             if trigger_order else None)
        inst["trigger_order_event_raw"] = trigger_event_raw
        signal_received_at = inst.get("last_signal_received_at")
        signal_event_raw = inst.get("last_signal_event_raw")
        signal_age_ms = (_latency_ms(signal_event_raw, time.time())
                         if signal_event_raw is not None else None)
        receive_to_submit_ms = (
            max(0.0, (time.time() - signal_received_at) * 1000.0)
            if signal_received_at is not None else None)
        if reason in VALIDATED_SUBMIT_REASONS:
            _start_validation(inst)
        watch_order = (trigger_order.get("lead_order") if trigger_order else None) or trigger_order
        watch_key = (trigger_order.get("lead_order_key") if trigger_order else None) or trigger_order_key
        _set_trigger_order(inst, watch_key, watch_order)
        if trigger_order:
            queue_capture_started = _queue_capture_start(
                inst, trigger_order_key, trigger_order)
        if reason in VALIDATED_SUBMIT_REASONS and not queue_capture_started:
            inst["validation_active"] = False
            inst["cancel_due"] = True
            inst["cancel_due_reason"] = QUEUE_FOLLOW_VERIFY_CANCEL_REASON
            _log("[FOLLOW_VERIFY_FAIL] code=%s reason=collection_unavailable "
                 "threshold=%.0f; cancel required" % (
                     _stock_label(inst["code"], inst),
                     QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT))
        passorder_started = _now()
        try:
            order_result = passorder(23, ORDER_TYPE_BUY, ACCOUNT_ID, inst["code"], PRICE_TYPE_LIMIT,
                                     price, qty, STRATEGY_NAME, 2, inst["submit_token"], _C)
        except Exception:
            inst["queue_main_submit_completed"] = True
            inst["queue_main_submit_accepted"] = False
            _queue_capture_finish(inst, "main_submit_exception")
            if reason in VALIDATED_SUBMIT_REASONS:
                _stop_validation(inst, "passorder_exception")
            raise
        passorder_returned_at = _now()
        passorder_ms = (passorder_returned_at - passorder_started) * 1000.0
        if trigger_order:
            inst["queue_main_submit_completed"] = True
            main_order_rejected = (
                order_result is False or str(order_result) == "-1")
            inst["queue_main_submit_accepted"] = not main_order_rejected
            window = inst.get("queue_cancel_window_active")
            if window is not None:
                window["main_submit_accepted"] = not main_order_rejected
            if queue_capture_started:
                _log("[QUEUE_MAIN_PASSORDER_RETURNED] code=%s result=%r "
                     "passorder_ms=%.1f accepted=%s" % (
                         _stock_label(inst["code"], inst), order_result,
                         passorder_ms, "false" if main_order_rejected else "true"))
                if not main_order_rejected:
                    _check_validation(inst, _C)
                    _queue_cancel_ratio_check(inst)
                    _queue_cancel_window_check(inst, window, _C)
                    if inst.get("queue_capture_active"):
                        _submit_queue_sentinel(inst)
                    else:
                        _log("[QUEUE_SENTINEL_SKIPPED] code=%s "
                             "reason=capture_already_complete" % (
                                 _stock_label(inst["code"], inst)))
            if inst.get("sentinel_cancel_due"):
                _request_sentinel_cancel(inst)
        if order_result is False or str(order_result) == "-1":
            inst["submission_pending"] = False
            inst["queue_main_submit_accepted"] = False
            if reason in VALIDATED_SUBMIT_REASONS:
                _stop_validation(inst, "submit_rejected")
            _log("[下单失败] %s 接口返回=%r" % (inst["code"], order_result))
            _set_state(inst, STATE_DONE, "下单接口拒绝")
            _queue_capture_finish(inst, "main_submit_rejected")
            return False
        if str(inst.get("code") or "").upper().endswith(".SZ"):
            was_pre_subscribed = (
                "l2transaction" in inst.get("sub_periods", {}).values())
            transaction_registered = was_pre_subscribed
            if not transaction_registered:
                transaction_registered = _subscribe_l2transaction_after_order(
                    _C, inst, passorder_returned_at, order_result)
            if transaction_registered:
                inst["l2transaction_monitor_active"] = True
                _log("[L2TRANSACTION_MONITOR_ARMED] code=%s trigger_order=%s "
                     "pre_subscribed=%s" % (
                         inst["code"], inst.get("trigger_order_id") or "pending",
                         "true" if was_pre_subscribed else "false"))
        if isinstance(order_result, (str, int)) and not isinstance(order_result, bool) and str(order_result).strip() not in ("", "0", "-1"):
            _bind_order_id(inst, order_result)
        if (inst.get("cancel_due") and
                inst.get("cancel_due_reason") == QUEUE_FOLLOW_VERIFY_CANCEL_REASON):
            _request_cancel(inst, QUEUE_FOLLOW_VERIFY_CANCEL_REASON, _C)
        if inst["submission_pending"]:
            _schedule_order_lookup(inst)
        _log("[下单提交] %s %s 价格=%.3f 数量=%d 返回=%r "
             "signal_period=%s signal_age_ms=%s receive_to_submit_ms=%s passorder_ms=%.1f "
             "order_id=%s" % (
                 inst["code"], reason, price, qty, order_result,
                 inst.get("last_signal_period") or "unknown",
                 "%.0f" % signal_age_ms if signal_age_ms is not None else "n/a",
                 "%.1f" % receive_to_submit_ms if receive_to_submit_ms is not None else "n/a",
                 passorder_ms,
                 inst.get("our_order_id") or "pending"))
        return True
    except Exception as exc:
        inst["submission_pending"] = False
        _log("[下单失败] %s %r" % (inst["code"], exc))
        _set_state(inst, STATE_DONE, "下单异常")
        return False


def _our_cancel_order_id(inst):
    return str(inst.get("our_order_id") or inst.get("validation_order_id") or "")


def _cancel_attempt_failed(inst, reason, error):
    inst["cancel_requested"] = False
    inst["cancel_failed"] = True
    inst["cancel_due"] = True
    inst["cancel_due_reason"] = reason
    _log("[CANCEL_FAILED] code=%s order_id=%s attempt=%d/%d error=%r" % (
        _stock_label(inst["code"], inst), _our_cancel_order_id(inst), inst.get("cancel_attempts", 0),
        CANCEL_MAX_ATTEMPTS, error))
    if inst.get("cancel_attempts", 0) < CANCEL_MAX_ATTEMPTS:
        _schedule_cancel_due(inst, CANCEL_RETRY_INTERVAL_SECONDS)


def _confirm_cancel(inst, status=None):
    inst["cancel_requested"] = False
    inst["cancel_due"] = False
    inst["cancel_failed"] = False
    inst["cancel_confirmed"] = True
    inst["validation_active"] = False
    _cancel_request_timer(inst)
    _log("[CANCEL_CONFIRMED] code=%s order_id=%s status=%s traded=%s/%s" % (
        _stock_label(inst["code"], inst), _our_cancel_order_id(inst), status,
        inst.get("our_traded_qty", 0), inst.get("our_order_qty", 0)))
    if inst.get("our_traded_qty", 0) > 0 or status == "53":
        _set_state(inst, STATE_DONE, "主单撤单后结束")
    elif (inst.get("cancel_due_reason") in (
              QUEUE_FOLLOW_VERIFY_CANCEL_REASON,
              QUEUE_CANCEL_RATIO_2MIN_CANCEL_REASON)
            or inst.get("queue_cancel_ratio_triggered")
            or inst.get("queue_cancel_window_triggered")):
        if inst.get("rearm_quote_cutoff") is None:
            inst["rearm_quote_cutoff"] = _wall_seconds_since_midnight()
    else:
        _set_state(inst, STATE_DONE, "主单撤单后结束")


def _rearm_after_cancel(inst, quote_event_raw):
    cutoff = inst.get("rearm_quote_cutoff")
    if cutoff is None or inst["state"] in (STATE_DONE, STATE_SKIPPED):
        return True
    if inst.get("our_traded_qty", 0) > 0:
        _set_state(inst, STATE_DONE, "部分成交后余量撤单")
        return False
    event_seconds = _event_seconds(quote_event_raw)
    if event_seconds is None or event_seconds <= cutoff:
        return False
    sentinel_result = inst.get("sentinel_submit_result")
    sentinel_rejected = sentinel_result is False or str(sentinel_result) == "-1"
    if (inst.get("sentinel_token") and not sentinel_rejected and
            not inst.get("sentinel_cancel_confirmed")):
        return False
    old_order_id = _our_cancel_order_id(inst)
    if old_order_id:
        inst["previous_order_ids"].add(old_order_id)
    _cancel_order_lookup(inst)
    _cancel_sentinel_lookup(inst)
    _cancel_sentinel_timeout(inst)
    _cancel_sentinel_cancel_timer(inst)
    window = inst.get("queue_cancel_window_active")
    if window is not None:
        window["tracking_stopped_reason"] = "main_zero_fill_cancel_rearmed"
    inst.update(
        our_order_id=None, our_order_qty=0, our_order_status="",
        validation_order_id=None, submit_token=None, submit_reason="",
        submission_pending=False, validation_started=None,
        validation_active=False, validation_passed=False,
        validation_qualified_order_count=0, validation_qualified_amount=0.0,
        cancel_started=None, cancel_confirmed=False, cancel_due_reason="",
        pending_order_info=None, pending_deal_infos=[],
        external_cancel_monitor_enabled=False, l2transaction_monitor_active=False,
        trigger_order_id=None, trigger_order_key=None,
        queue_capture_active=False, queue_capture_complete=False,
        queue_capture_boundary_complete=False, queue_cancel_ratio_triggered=False,
        queue_cancel_window_active=None, queue_cancel_window_triggered=False,
        queue_capture_total_volume=0.0, queue_capture_orders=[],
        queue_capture_order_keys=set(), queue_tracked_orders={},
        queue_pending_cancel_logs=[], sentinel_token=None, sentinel_order_id=None,
        pending_trigger=None, rearm_quote_cutoff=None, last_l2quote={})
    if inst["state"] == STATE_READY:
        # Keep seal_started / seal_peak so opening determines whether this seal qualified.
        inst["first_seal_window_passed"] = True
        inst["first_seal_window_triggered"] = True
        _log("[状态] %s 保持 %s reason=主单零成交撤单，等待开板结算封板资格" % (
            _stock_label(inst["code"], inst), STATE_READY))
    else:
        inst["seal_started"] = None
        inst["seal_peak"] = 0.0
        _enter_wait_reseal_wait_open(inst, "主单零成交撤单，等待开板后重新回封")
    return True


def _request_cancel(inst, reason="validation_failed", ContextInfo=None):
    if inst["state"] in (STATE_DONE, STATE_SKIPPED):
        return False
    if inst.get("cancel_due") and not inst.get("cancel_requested"):
        reason = inst.get("cancel_due_reason") or reason
    if inst.get("our_order_qty", 0) > 0 and inst.get("our_traded_qty", 0) >= inst["our_order_qty"]:
        inst["cancel_due"] = False
        inst["cancel_requested"] = False
        _cancel_request_timer(inst)
        _set_state(inst, STATE_DONE, "订单全部成交，跳过撤单")
        return False
    if inst.get("cancel_confirmed"):
        inst["cancel_due"] = False
        _log("[CANCEL_SKIPPED] code=%s order_id=%s reason=%s already_cancelled=true" % (
            _stock_label(inst["code"], inst), _our_cancel_order_id(inst) or "unknown", reason))
        return False
    if inst.get("cancel_requested"):
        return False
    order_id = _our_cancel_order_id(inst)
    if not order_id:
        inst["cancel_due"] = True
        inst["cancel_due_reason"] = reason
        _log("[CANCEL_WAIT_ORDER_ID] code=%s token=%s reason=%s "
             "collection_orders=%d qualifying_orders=%d qualifying_amount=%.2f "
             "threshold=%.2f attempts=%d" % (
                 _stock_label(inst["code"], inst), inst.get("submit_token"), reason,
                 len(inst.get("queue_capture_orders", [])),
                 inst.get("validation_qualified_order_count", 0),
                 inst.get("validation_qualified_amount", 0.0),
                 QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT,
                 inst.get("order_lookup_attempts", 0)))
        _schedule_order_lookup(inst)
        return False
    if inst.get("cancel_attempts", 0) >= CANCEL_MAX_ATTEMPTS:
        inst["cancel_due"] = True
        inst["cancel_due_reason"] = reason
        _log("[CANCEL_RETRY_EXHAUSTED] code=%s order_id=%s reason=%s" % (
            _stock_label(inst["code"], inst), order_id, reason))
        return False
    if ContextInfo is None:
        # A real QMT timer/callback always supplies ContextInfo.  The global
        # context is only a compatibility fallback for offline fake contexts
        # that cannot schedule a callback.
        if _C is not None and callable(getattr(_C, "schedule_run", None)):
            inst["cancel_due"] = True
            inst["cancel_due_reason"] = reason
            _schedule_cancel_due(inst, 0.0)
            return False
        ContextInfo = _C
    if ContextInfo is None:
        inst["cancel_due"] = True
        inst["cancel_due_reason"] = reason
        return False
    _cancel_request_timer(inst)
    inst["cancel_due"] = False
    inst["cancel_due_reason"] = reason
    if inst.get("cancel_started") is None:
        inst["cancel_started"] = _now()
    inst["cancel_attempts"] += 1
    inst["cancel_requested"] = True
    _COUNTERS["cancels"] += 1
    if not ENABLE_LIVE_ORDERS:
        _confirm_cancel(inst, "paper")
        return True
    try:
        result = cancel(order_id, ACCOUNT_ID, ACCOUNT_TYPE, ContextInfo)
        if result is False or str(result) == "-1":
            _cancel_attempt_failed(inst, reason, result)
            return False
        _log("[CANCEL_REQUESTED] code=%s order_id=%s reason=%s attempt=%d/%d return=%r context=%s" % (
            _stock_label(inst["code"], inst), order_id, reason, inst["cancel_attempts"],
            CANCEL_MAX_ATTEMPTS, result, type(ContextInfo).__name__))
        return True
    except Exception as exc:
        _cancel_attempt_failed(inst, reason, exc)
        return False


def _check_validation(inst, ContextInfo=None):
    if inst["state"] in (STATE_DONE, STATE_SKIPPED):
        return
    if (inst.get("validation_active") and
            inst.get("queue_capture_complete") and
            inst.get("queue_capture_boundary_complete") and
            inst.get("queue_main_submit_accepted")):
        qualifying_amounts = [
            max(0.0, _safe_float(record.get("amount")) or 0.0)
            for record in inst.get("queue_capture_orders", [])
            if (_safe_float(record.get("amount")) or 0.0) >
            QUEUE_FOLLOW_VERIFY_ORDER_MIN_AMOUNT
        ]
        qualifying_amount = sum(qualifying_amounts)
        qualifying_count = len(qualifying_amounts)
        passed = qualifying_amount > QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT
        inst["validation_active"] = False
        inst["validation_passed"] = passed
        inst["validation_qualified_order_count"] = qualifying_count
        inst["validation_qualified_amount"] = qualifying_amount
        if passed:
            _log("[FOLLOW_VERIFY_PASS] code=%s order_id=%s collection_orders=%d "
                 "qualifying_orders=%d qualifying_amount=%.2f threshold=%.2f "
                 "operator=gt; order remains active" % (
                     _stock_label(inst["code"], inst),
                     inst.get("validation_order_id") or inst.get("our_order_id") or "pending",
                     len(inst.get("queue_capture_orders", [])), qualifying_count,
                     qualifying_amount, QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT))
        else:
            _log("[FOLLOW_VERIFY_FAIL] code=%s order_id=%s reason=%s "
                 "collection_orders=%d qualifying_orders=%d qualifying_amount=%.2f "
                 "threshold=%.2f operator=gt; cancel required" % (
                     _stock_label(inst["code"], inst),
                     inst.get("validation_order_id") or inst.get("our_order_id") or "pending",
                     QUEUE_FOLLOW_VERIFY_CANCEL_REASON,
                     len(inst.get("queue_capture_orders", [])), qualifying_count,
                     qualifying_amount, QUEUE_FOLLOW_VERIFY_MIN_TOTAL_AMOUNT))
            _request_cancel(inst, QUEUE_FOLLOW_VERIFY_CANCEL_REASON, ContextInfo)
    if ((inst.get("queue_cancel_ratio_triggered") or
         inst.get("queue_cancel_window_triggered")) and
            not inst.get("cancel_confirmed") and
            not inst.get("cancel_requested")):
        _request_cancel(
            inst, inst.get("cancel_due_reason") or
            QUEUE_CANCEL_RATIO_CANCEL_REASON, ContextInfo)
    if (inst.get("cancel_started") and not inst["cancel_confirmed"] and
            inst.get("cancel_attempts", 0) >= CANCEL_MAX_ATTEMPTS and
            not inst.get("cancel_requested")):
        _log("[CANCEL_PENDING] code=%s order_id=%s retries_exhausted=true" % (
            _stock_label(inst["code"], inst), _our_cancel_order_id(inst)))
        return


def _quote_scalar(value):
    if isinstance(value, (list, tuple)):
        value = value[0] if value else None
    return _safe_float(value)


def _is_cancel_direction(value):
    return str(value or "").strip().upper() in ("3", "C", "CANCEL", "CANCELLED")


def _is_buy_direction(value):
    return str(value or "").strip().upper() in ("B", "BUY", "1", "买", "买入")


def _external_cancel_watch_active(inst):
    """Only inspect external cancel events while our order can be affected."""
    if inst.get("submission_pending") and inst.get("external_cancel_monitor_enabled"):
        return True
    return bool(inst.get("external_cancel_monitor_enabled") and
        inst.get("our_order_id") and
        inst.get("state") not in (STATE_DONE, STATE_SKIPPED)
    )


def _remember_cancel_event_key(inst, event_key):
    if not event_key:
        return
    keys = inst.setdefault("seen_cancel_event_keys", set())
    queue = inst.setdefault("seen_cancel_event_queue", deque())
    keys.add(event_key)
    queue.append(event_key)
    while len(queue) > SEEN_ORDER_KEY_MAX_COUNT:
        keys.discard(queue.popleft())


def _external_cancel_matches(inst, record):
    trigger_id = str(inst.get("trigger_order_id") or "")
    order_id = str(record.get("order_id") or "")
    if not trigger_id or order_id != trigger_id:
        return False
    if inst.get("trigger_order_direction") and not _is_buy_direction(
            inst.get("trigger_order_direction")):
        return False
    trigger_price = _safe_float(inst.get("trigger_order_price"))
    cancel_price = _safe_float(record.get("price"))
    return not (trigger_price and cancel_price and
                abs(trigger_price - cancel_price) >= 1e-8)


def _remember_pending_external_cancel(inst, record):
    order_id = str(record.get("order_id") or "")
    if not order_id:
        return
    pending = inst.setdefault("pending_external_cancels", {})
    records = pending.setdefault(order_id, [])
    records.append(record)
    total = sum(len(items) for items in pending.values())
    while total > 64:
        first_key = next(iter(pending))
        items = pending[first_key]
        items.pop(0)
        total -= 1
        if not items:
            pending.pop(first_key, None)


def _process_external_cancel(inst, record):
    order_id = str(record.get("order_id") or "")
    if not order_id or not inst.get("external_cancel_monitor_enabled"):
        return False
    if not inst.get("trigger_order_id"):
        _remember_pending_external_cancel(inst, record)
        wait_count = int(inst.get("external_cancel_wait_count", 0) or 0) + 1
        inst["external_cancel_wait_count"] = wait_count
        now = _now()
        last_log = float(inst.get("external_cancel_wait_last_log", 0.0) or 0.0)
        if (wait_count == 1 or
                now - last_log >= EXTERNAL_CANCEL_WAIT_LOG_INTERVAL_SECONDS):
            inst["external_cancel_wait_last_log"] = now
            _log("[EXTERNAL_CANCEL_WAIT_TRIGGER] code=%s pending_ids=%d count=%d "
                 "last_order_id=%s source=%s" % (
                     inst["code"], len(inst.get("pending_external_cancels", {})),
                     wait_count, order_id, record.get("source") or "unknown"))
        return False
    if not _external_cancel_matches(inst, record):
        _log("[EXTERNAL_CANCEL_IGNORED] code=%s order_id=%s trigger=%s price=%s source=%s" % (
            inst["code"], order_id, inst.get("trigger_order_id"),
            record.get("price"), record.get("source") or "unknown"))
        return False
    event_key = str(record.get("event_key") or "")
    if event_key and event_key in inst.setdefault("external_cancel_event_keys", set()):
        return False
    if event_key:
        inst["external_cancel_event_keys"].add(event_key)
    _log("[QUEUE_TRIGGER_CANCEL_OBSERVED] code=%s trigger_order=%s volume=%s "
         "source=%s event=%s cancel_rule=collection_ratio" % (
        inst["code"], order_id, record.get("volume") or 0,
        record.get("source") or "unknown", record.get("event_raw") or ""))
    return True


def _quote_entry_gate(inst, source):
    """Return (accepted, event_time, reason) before copying a quote payload."""
    event_time = _event_time(_field(source, "stime", "time", "timestamp"))
    if not event_time or not _in_continuous(event_time):
        return False, event_time, "outside_continuous"
    if inst["state"] in (STATE_DONE, STATE_SKIPPED):
        return False, event_time, "terminal_state"

    last = _safe_float(_field(source, "lastPrice", "last", "price", "close"))
    opening = _safe_float(_field(source, "open", "openPrice"))
    low = _safe_float(_field(source, "low", "lowest", "lowPrice"))
    previous_close = (_safe_float(inst.get("last_close")) or
                      _safe_float(_field(source, "lastClose", "preClose", "pre_close")))
    # A valid negative return can trigger the existing unsubscribe path even
    # when the snapshot is missing a bid or upper-limit field.
    if last and previous_close and last < previous_close:
        return True, event_time, "negative_return"

    limit_up = (_safe_float(inst.get("limit_up")) or
                _limit_from(source, inst.get("last_l2quote")))
    bid = _quote_scalar(_field(source, "bidPrice", "bid", "bid1", "bidPrice1"))
    if limit_up and bid:
        raw_bid_vol = _field(source, "bidVol", "bidVolume", "bid1_volume", "bidVolume1")
        bid_at_limit = _seal_book_status(bid, limit_up, raw_bid_vol)
        previous_quote = inst.get("last_l2quote", {})
        previous = previous_quote.get("bid_at_limit")
        current_bid_vol = _quote_scalar(raw_bid_vol)
        previous_bid_vol = _safe_float(previous_quote.get("bidVol"))
        queue_growth = bool(
            bid_at_limit and current_bid_vol and
            (previous_bid_vol is None or current_bid_vol > previous_bid_vol))
        if bid_at_limit is not None and (
                previous != bid_at_limit or queue_growth or
                inst["state"] == STATE_WAIT_INITIAL):
            reason = ("limit_up_queue_growth" if queue_growth else
                      "limit_up_book" if bid_at_limit else "seal_transition")
            return True, event_time, reason
        if (bid_at_limit is False and inst["state"] == STATE_WAIT_RESEAL and
                not inst.get("reseal_ready")):
            return True, event_time, "wait_reseal_open"
        if (bid_at_limit is False and inst["state"] == STATE_READY and
                (inst.get("seal_started") is not None or
                 inst.get("first_seal_window_start_seconds") is not None or
                 inst.get("first_seal_window_passed") or
                 inst.get("first_seal_window_triggered"))):
            return True, event_time, "first_seal_open"
        # An order-only reseal attempt can start while the last quote is open.
        # Accept the first later open quote so it can close that attempt.
        reseal_start = inst.get("reseal_window_start_seconds")
        if (bid_at_limit is False and previous is False and
                inst["state"] == STATE_WAIT_RESEAL and
                reseal_start is not None and
                (_event_seconds(_field(source, "time", "stime", "timestamp")) or 0) > reseal_start):
            return True, event_time, "reseal_window_open"
    day_low = _safe_float(inst.get("day_low"))
    if ((opening and not inst.get("open_price")) or
            (low and (day_low is None or low < day_low)) or
            (last and (day_low is None or last < day_low)) or
            (previous_close and not inst.get("last_close"))):
        return True, event_time, "seed_price_state"
    if not limit_up:
        return False, event_time, "missing_limit_up"
    if not bid:
        return False, event_time, "missing_bid"
    return False, event_time, "unchanged_quote"


def _l2order_entry_gate(inst, source, event_raw):
    """Return (accepted, event_time, reason, event_key) for useful orders."""
    event_time = _event_time(_field(source, "stime", "time", "timestamp"))
    if not event_time or not _in_continuous(event_time):
        return False, event_time, "outside_continuous", None
    if inst["state"] in (STATE_DONE, STATE_SKIPPED):
        return False, event_time, "terminal_state", None

    volume = _safe_float(_field(source, "volume"))
    direction = str(_field(source, "entrustDirection", "direction", "side") or "").upper()
    order_id = str(_field(source, "entrustNo", "orderNo", "order_id") or "")
    if _is_cancel_direction(direction):
        if not order_id:
            return False, event_time, "cancel_missing_order_id", None
        if not _external_cancel_watch_active(inst):
            return False, event_time, "cancel_not_needed", None
        trigger_order_id = str(inst.get("trigger_order_id") or "")
        if trigger_order_id and order_id != trigger_order_id:
            return False, event_time, "cancel_not_trigger", None
        cancel_volume = volume or 0.0
        event_key = "cancel:%s:%s:%s" % (order_id, event_raw or event_time, cancel_volume)
        if event_key in inst.setdefault("seen_cancel_event_keys", set()):
            return False, event_time, "duplicate", event_key
        return True, event_time, "cancel", event_key
    price = _safe_float(_field(source, "price"))
    if not price:
        return False, event_time, "invalid_price", None
    if not volume:
        return False, event_time, "invalid_volume", None
    if not _is_buy_direction(direction):
        return False, event_time, "not_buy", None

    limit_up = _safe_float(inst.get("limit_up"))
    if not limit_up:
        return False, event_time, "missing_limit_up", None
    if abs(price - limit_up) >= 1e-8:
        return False, event_time, "off_limit_up", None

    event_key = order_id or "event:%s:%s:%s:%s" % (
        event_raw or event_time, price, volume, direction)
    if event_key in inst["seen_order_ids"]:
        return False, event_time, "duplicate", event_key
    return True, event_time, "limit_up_buy", event_key


def _snapshot_entry_gate(inst, source):
    event_time = _event_time(_field(source, "stime", "time", "timestamp"))
    if event_time and "092500" <= event_time <= "092505":
        limit_up = (_safe_float(inst.get("limit_up")) or
                    _limit_from(source, inst.get("last_l2quote")))
        bid = _quote_scalar(_field(source, "bidPrice", "bid", "bid1", "bidPrice1"))
        if limit_up and bid:
            return True, event_time, "auction_book"
        return False, event_time, "missing_auction_book"
    if event_time and _in_continuous(event_time):
        snapshot_price = (_safe_float(_field(source, "open", "openPrice")) or
                          _safe_float(_field(source, "low", "lowest", "lowPrice")) or
                          _safe_float(_field(source, "lastPrice", "last", "price", "close")))
        if snapshot_price:
            return True, event_time, "snapshot_price_state"
    return _quote_entry_gate(inst, source)


def _handle_quote(code, period, payload):
    # Reject delayed callbacks before taking the strategy lock or copying data.
    received_at = time.time()
    inst = _INSTANCES.get(code)
    if (_SESSION_STRATEGY_STOPPED or not inst or
            inst.get("subscriptions_stopped") or inst["state"] == STATE_SKIPPED):
        return
    _CALLBACK_COUNTS[period] = _CALLBACK_COUNTS.get(period, 0) + 1
    source = _unwrap(code, payload)
    fresh, event_raw, _ = _freshness_gate(
        code, period, source, received_at, record_latest=False)
    if not fresh:
        return
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (_SESSION_STRATEGY_STOPPED or not inst or
            inst.get("subscriptions_stopped") or inst["state"] == STATE_SKIPPED):
            return
        if period == "l2quote":
            if not _rearm_after_cancel(inst, event_raw):
                return
            _cache_l2order_quote(inst, source, event_raw, received_at)
            _try_subscribe_l2order(_C, inst, received_at)
        accepted, event_time, drop_reason = _quote_entry_gate(inst, source)
        if not accepted:
            _record_entry_drop(period, drop_reason)
            return
        _record_accepted_event(code, period, event_raw, received_at)
        data = _owned_payload(code, payload)
        is_l2quote = period == "l2quote"
        if event_time:
            inst["last_event_time"] = event_time
        received_at = _record_l2_ingress(code, period, data, received_at)
        if is_l2quote:
            inst["last_signal_period"] = period
            inst["last_signal_event_raw"] = event_raw
            inst["last_signal_received_at"] = received_at
            inst["last_latency_ms"] = _latency_ms(inst["last_signal_event_raw"], received_at)
        limit_up = _limit_price(inst, data)
        inst["limit_down"] = inst.get("limit_down") or _current_day_limit_down(data)
        is_continuous = bool(event_time and _in_continuous(event_time))
        bid, bid_vol, ask, last, low = _quote_values(inst, data, track_day=is_continuous)
        if inst["last_close"] is None:
            inst["last_close"] = _safe_float(_field(data, "lastClose", "preClose", "pre_close"))
        if is_l2quote and is_continuous:
            _try_subscribe_l2transaction_pretrigger(
                _C, inst, last, inst.get("last_close"))
        if not is_continuous:
            if is_l2quote:
                _check_validation(inst)
            return
        if (is_l2quote and
                _skip_negative_latest(inst, last, "l2quote",
                                      _field(data, "time", "stime", "timestamp"),
                                      received_at)):
            return
        if not is_l2quote:
            return
        raw_bid_vol = _field(data, "bidVol", "bidVolume", "bid1_volume", "bidVolume1")
        bid_at_limit = _seal_book_status(bid, limit_up, raw_bid_vol)
        if bid_at_limit is None:
            return
        previous_bid_at_limit = inst.get("last_l2quote", {}).get("bid_at_limit")
        seal_amount = _amount(bid, bid_vol)
        if is_l2quote:
            # Keep only the latest scalar quote state needed by the strategy.
            inst["last_l2quote"] = {
                "time": _field(data, "time"),
                "stime": _field(data, "stime"),
                "upLimit": limit_up,
                "bidPrice": bid,
                "bidVol": bid_vol,
                "lastPrice": last,
                "open": inst.get("open_price"),
                "low": low,
            }
        inst["last_l2quote"]["bid_at_limit"] = bid_at_limit
        if previous_bid_at_limit != bid_at_limit:
            previous_book_state = ("涨停封板" if previous_bid_at_limit is True else
                                  "开板" if previous_bid_at_limit is False else "待确认")
            current_book_state = ("涨停封板" if bid_at_limit else "开板")
            _log("[盘口状态] %s %s -> %s bid=%.3f bid_vol=%.0f "
                 "limit_up=%.3f event=%s" % (
                     _stock_label(inst["code"], inst), previous_book_state,
                     current_book_state, bid or 0.0, bid_vol or 0.0,
                     limit_up or 0.0, event_raw or event_time))
        if inst["state"] == STATE_WAIT_INITIAL:
            if bid_at_limit:
                limit_up_open = bool(
                    inst.get("open_price") and limit_up and
                    abs(inst["open_price"] - limit_up) < 1e-8)
                _enter_wait_reseal_wait_open(
                    inst, "盘中启动时已在涨停价，等待开板后回封",
                    limit_up_open_first_reseal=limit_up_open)
            else:
                _set_state(inst, STATE_READY, "收到连续竞价有效行情")
        if inst["state"] == STATE_READY:
            if bid_at_limit:
                if inst["seal_started"] is None:
                    inst["seal_started"] = _now()
                inst["seal_peak"] = max(inst["seal_peak"], seal_amount)
                _first_seal_window_update(
                    inst, event_raw, "l2quote", sealed_signal=True)
            else:
                had_seal_or_window = (
                    inst["seal_started"] is not None or
                    inst.get("first_seal_window_start_seconds") is not None or
                    inst.get("first_seal_window_passed") or
                    inst.get("first_seal_window_triggered")
                )
                qualified_seal = (
                    inst["seal_started"] is not None and
                    _now() - inst["seal_started"] > RESEAL_MIN_SEAL_SECONDS and
                    inst["seal_peak"] >= RESEAL_MIN_PEAK_AMOUNT
                )
                _clear_pending_trigger(inst, "board_opened")
                inst["seal_started"] = None
                inst["seal_peak"] = 0.0
                if qualified_seal:
                    inst["break_started"] = _now()
                    inst["reseal_ready"] = True
                    inst["reseal_break_event"] = _event_seconds(event_raw)
                    inst["reseal_window_start_seconds"] = None
                    inst["reseal_window_source"] = ""
                    inst["reseal_window_passed"] = False
                    _set_state(inst, STATE_WAIT_RESEAL, "合格封板开板")
                elif had_seal_or_window:
                    _reset_first_seal_window_on_open(inst, event_raw)
            return
        if inst["state"] == STATE_WAIT_RESEAL:
            if not inst.get("reseal_ready"):
                if bid_at_limit is False:
                    _activate_reseal_on_open(inst, event_raw)
            else:
                _reseal_window_update(
                    inst, event_raw, "l2quote",
                    sealed_signal=bid_at_limit is True,
                    open_signal=bid_at_limit is False,
                    open_transition=(previous_bid_at_limit is True and
                                     bid_at_limit is False))
        _check_validation(inst)


def _handle_l2order(code, payload, subscription_generation=None):
    # Reject delayed callbacks before taking the strategy lock or copying data.
    global _L2ORDER_STRATEGY_ENABLED
    received_at = time.time()
    inst = _INSTANCES.get(code)
    if (_SESSION_STRATEGY_STOPPED or not inst or
            inst.get("subscriptions_stopped") or inst["state"] == STATE_SKIPPED):
        return
    _CALLBACK_COUNTS["l2order"] = _CALLBACK_COUNTS.get("l2order", 0) + 1
    source = _unwrap(code, payload)
    event_raw = _field(source, "time", "stime", "timestamp")
    if subscription_generation is None:
        subscription_generation = inst.get("l2order_subscription_generation", 0)
    current_subscription = (
        subscription_generation == inst.get("l2order_subscription_generation", 0))
    metrics_by_generation = inst.setdefault("l2order_subscription_metrics", {})
    subscription_metrics = metrics_by_generation.get(subscription_generation)
    if subscription_metrics is None:
        subscription_metrics = {
            "requested_at": inst.get("l2order_requested_at") or received_at,
            "sub_id": None,
            "resubscribe_attempt": inst.get("l2order_resubscribe_attempts", 0),
            "raw_first_at": None,
            "fresh_first_at": None,
            "stale_count": 0,
            "stale_logged_count": 0,
            "stale_since_last_log": 0,
            "drain_last_log_at": None,
            "drain_log_count": 0,
        }
        metrics_by_generation[subscription_generation] = subscription_metrics
    if subscription_metrics.get("raw_first_at") is None:
        subscription_metrics["raw_first_at"] = received_at
        if inst.get("l2order_raw_first_callback_at") is None:
            inst["l2order_raw_first_callback_at"] = received_at
        raw_delay = _latency_ms(event_raw, received_at)
        requested_at = subscription_metrics.get("requested_at") or received_at
        _log("[L2ORDER_RAW_FIRST_CALLBACK] code=%s subscription=%s sub_id=%s "
             "resubscribe=%d request_to_callback_ms=%.0f event_time=%s event_delay_ms=%s" %
             (code, subscription_generation,
              subscription_metrics.get("sub_id") or "pending",
              subscription_metrics.get("resubscribe_attempt", 0),
              (received_at - requested_at) * 1000.0,
              _format_event_timestamp(event_raw) or str(event_raw or ""),
             "%.0f" % raw_delay if raw_delay is not None else "n/a"))
    _queue_l2order_ingress(inst, source, event_raw, received_at, _C)
    # Before the freshness window, consume prewarm callbacks without strategy work.
    if (not _L2ORDER_STRATEGY_ENABLED and
            not _L2ORDER_FRESHNESS_ENABLED):
        return
    fresh, event_raw, freshness_delay_ms = _freshness_gate(
        code, "l2order", source, received_at, record_latest=False)
    if not fresh:
        subscription_metrics["stale_count"] += 1
        subscription_metrics["stale_since_last_log"] += 1
        if not _L2ORDER_STRATEGY_ENABLED:
            return
        if current_subscription:
            if inst.get("l2order_stale_since") is None:
                inst["l2order_stale_since"] = received_at
                inst["l2order_stale_first_delay_ms"] = freshness_delay_ms
            if (not inst.get("l2order_stream_ready") and
                    inst.get("state") not in (STATE_DONE, STATE_SKIPPED) and
                    not inst.get("queue_capture_active")):
                if inst.get("l2order_resubscribe_attempts", 0) >= L2ORDER_RESUBSCRIBE_MAX_ATTEMPTS:
                    inst["l2order_drain_until"] = None
                else:
                    drain_until = inst.get("l2order_drain_until")
                    if drain_until is None:
                        inst["l2order_drain_until"] = (
                            received_at + L2ORDER_DRAIN_WINDOW_SECONDS)
                    elif received_at >= drain_until:
                        if not _resubscribe_l2order(_C, inst, received_at, event_raw):
                            inst["l2order_drain_until"] = None
        last_drain_log_at = subscription_metrics.get("drain_last_log_at")
        if (last_drain_log_at is None or
                received_at - last_drain_log_at >= L2ORDER_DRAIN_LOG_INTERVAL_SECONDS):
            batch_count = subscription_metrics["stale_since_last_log"]
            subscription_metrics["stale_since_last_log"] = 0
            subscription_metrics["stale_logged_count"] += batch_count
            subscription_metrics["drain_log_count"] += 1
            subscription_metrics["drain_last_log_at"] = received_at
            stale_since = inst.get("l2order_stale_since") if current_subscription else None
            elapsed_s = (max(0.0, received_at - stale_since)
                         if stale_since is not None else 0.0)
            first_delay_ms = (inst.get("l2order_stale_first_delay_ms")
                              if current_subscription else None)
            drain_until = inst.get("l2order_drain_until") if current_subscription else None
            mode = "drain_only" if inst.get("l2order_stream_ready") else "initial_drain"
            _log("[L2ORDER_DRAIN] code=%s subscription=%s sub_id=%s mode=%s "
                 "stale_total=%d batch=%d suppressed=%d elapsed_s=%.1f "
                 "first_delay_ms=%s delay_ms=%s event_time=%s retry_until=%s" %
                 (code, subscription_generation,
                  subscription_metrics.get("sub_id") or "pending", mode,
                  subscription_metrics["stale_count"], batch_count,
                  max(0, batch_count - 1), elapsed_s,
                  "%.0f" % first_delay_ms if first_delay_ms is not None else "n/a",
                  "%.0f" % freshness_delay_ms if freshness_delay_ms is not None else "n/a",
                  _format_event_timestamp(event_raw) or str(event_raw or ""),
                  _format_local_timestamp(drain_until) if drain_until else "none"))
        return
    first_fresh_callback = subscription_metrics.get("fresh_first_at") is None
    if first_fresh_callback:
        subscription_metrics["fresh_first_at"] = received_at
        requested_at = subscription_metrics.get("requested_at") or received_at
        _log("[L2ORDER_FIRST_CALLBACK] code=%s subscription=%s sub_id=%s "
             "resubscribe=%d request_to_callback_ms=%.0f event_time=%s "
             "event_delay_ms=%s freshness=passed" % (
                 code, subscription_generation,
                 subscription_metrics.get("sub_id") or "pending",
                 subscription_metrics.get("resubscribe_attempt", 0),
                 (received_at - requested_at) * 1000.0,
                 _format_event_timestamp(event_raw) or str(event_raw or ""),
                 "%.0f" % freshness_delay_ms if freshness_delay_ms is not None else "n/a"))
    if not _L2ORDER_STRATEGY_ENABLED:
        if current_subscription:
            inst["l2order_recovery_fresh_generation"] = subscription_generation
            inst["l2order_stale_since"] = None
            inst["l2order_stale_first_delay_ms"] = None
            inst["l2order_drain_until"] = None
        if current_subscription and not inst.get("l2order_stream_ready"):
            inst["l2order_stream_ready"] = True
            _log("[L2ORDER_FRESHNESS_READY] stock=%s subscription=%s "
                 "event_time=%s event_delay_ms=%s" % (
                     _stock_label(code, inst), subscription_generation,
                     _format_event_timestamp(event_raw) or str(event_raw or ""),
                     "%.0f" % (freshness_delay_ms
                                if freshness_delay_ms is not None else 0.0)))
        return
    if current_subscription:
        stale_since = inst.get("l2order_stale_since")
        first_delay_ms = inst.get("l2order_stale_first_delay_ms")
        was_ready = bool(inst.get("l2order_stream_ready"))
        inst["l2order_stale_since"] = None
        inst["l2order_stale_first_delay_ms"] = None
        inst["l2order_drain_until"] = None
        if was_ready and stale_since is not None:
            _log("[L2ORDER_DRAIN_RECOVERED] code=%s subscription=%s sub_id=%s "
                 "elapsed_s=%.2f first_delay_ms=%s delay_ms=%s event_time=%s" % (
                     code, subscription_generation,
                     subscription_metrics.get("sub_id") or "pending",
                     max(0.0, received_at - stale_since),
                     "%.0f" % first_delay_ms if first_delay_ms is not None else "n/a",
                     "%.0f" % freshness_delay_ms if freshness_delay_ms is not None else "n/a",
                     _format_event_timestamp(event_raw) or str(event_raw or "")))
        if not was_ready:
            inst["l2order_stream_ready"] = True
            _log("[L2ORDER_STREAM_READY] code=%s subscription=%s sub_id=%s" %
                 (code, subscription_generation,
                  subscription_metrics.get("sub_id") or "pending"))
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (_SESSION_STRATEGY_STOPPED or not inst or
            inst.get("subscriptions_stopped") or inst["state"] == STATE_SKIPPED):
            return
        if inst["state"] == STATE_READY:
            _first_seal_window_update(inst, event_raw, "l2order")
        requested_at = inst.get("l2order_requested_at")
        if requested_at is not None and inst.get("l2order_first_callback_at") is None:
            inst["l2order_first_callback_at"] = received_at
        accepted, event_time, drop_reason, event_key = _l2order_entry_gate(
            inst, source, event_raw)
        if not accepted:
            _record_entry_drop("l2order", drop_reason)
            return
        _record_accepted_event(code, "l2order", event_raw, received_at)
        data = _owned_payload(code, payload)
        received_at = _record_l2_ingress(code, "l2order", data, received_at)
        inst["last_signal_period"] = "l2order"
        inst["last_signal_event_raw"] = event_raw
        inst["last_signal_received_at"] = received_at
        inst["last_latency_ms"] = _latency_ms(event_raw, received_at)
        if event_time:
            inst["last_event_time"] = event_time
        if inst["state"] in (STATE_DONE, STATE_SKIPPED):
            return
        price = _safe_float(_field(data, "price"))
        volume = _safe_float(_field(data, "volume"))
        direction = str(_field(data, "entrustDirection", "direction", "side") or "").upper()
        order_id = str(_field(data, "entrustNo", "orderNo", "order_id") or "")
        if drop_reason == "cancel":
            _remember_cancel_event_key(inst, event_key)
            _process_external_cancel(inst, {
                "event_key": event_key,
                "event_raw": event_raw,
                "event_time": event_time,
                "order_id": order_id,
                "price": price,
                "volume": volume or 0,
                "source": "l2order",
            })
            return
        inst["seen_order_ids"].add(event_key)
        seen_queue = inst.setdefault("seen_order_queue", deque())
        seen_queue.append(event_key)
        while len(seen_queue) > SEEN_ORDER_KEY_MAX_COUNT:
            inst["seen_order_ids"].discard(seen_queue.popleft())
        amount = _order_amount(price, volume, _field(data, "amount"))

        # Collection and cancel tracking run at ingress; these events cannot retrigger this order.
        if inst.get("validation_started") is not None and inst.get("submit_reason") in VALIDATED_SUBMIT_REASONS:
            return
        if inst.get("submission_pending") or inst.get("validation_passed") or inst.get("cancel_due"):
            return

        first_seal_window_allowed = False
        if inst["state"] == STATE_READY:
            first_seal_window_allowed = _first_seal_window_update(
                inst, event_raw, "l2order")
        # A qualified large order can trigger before the quote confirms the seal.
        order_event_seconds = _event_seconds(event_raw)
        first_seal_reset_event = inst.get("first_seal_reset_event")
        first_seal_before_quote = (
            inst["state"] == STATE_READY
            and inst.get("first_seal_window_start_seconds") is None
            and not inst.get("first_seal_window_passed")
            and not inst.get("first_seal_window_triggered")
            and order_event_seconds is not None
            and (first_seal_reset_event is None or
                 order_event_seconds > first_seal_reset_event)
        )
        reseal_window_allowed = False
        if inst["state"] == STATE_WAIT_RESEAL:
            reseal_window_allowed = _reseal_window_update(
                inst, event_raw, "l2order")

        first_seal_eligible = bool(
            (first_seal_window_allowed or first_seal_before_quote)
            and _opening_low_filter_met(inst)
        )
        reseal_eligible = bool(
            reseal_window_allowed
            and inst["state"] == STATE_WAIT_RESEAL
            and inst.get("reseal_ready")
            and _reseal_break_duration_met(inst, event_raw)
        )
        candidate_reason = ("首封大单" if first_seal_eligible else
                            "回封大单" if reseal_eligible else None)

        trigger_reason = None
        submit_order_info = None
        pending = inst.get("pending_trigger")
        if pending is not None:
            if candidate_reason != pending.get("reason"):
                _clear_pending_trigger(inst, "window_or_state_ineligible")
                pending = None
            elif (order_event_seconds is None or
                  order_event_seconds > pending["deadline_seconds"] + 1e-6):
                _clear_pending_trigger(inst, "confirm_window_expired")
                pending = None
            elif (order_event_seconds >= pending["first_event_seconds"] and
                  event_key != pending["first_order_key"] and
                  _is_large_order_confirm(amount)):
                _pending_trigger_add_order(
                    pending, event_key, order_id, volume, amount,
                    event_raw, order_event_seconds)
                pre_orders = list(pending["orders"])
                pre_cancels = list(pending["cancels"])
                lead_order = dict(pending["first_order"])
                lead_key = pending["first_order_key"]
                gap_ms = max(0.0, (order_event_seconds - pending["first_event_seconds"]) * 1000.0)
                inst["pending_trigger"] = None
                trigger_reason = candidate_reason
                submit_order_info = {
                    "order_id": order_id, "price": price, "volume": volume,
                    "amount": amount, "direction": direction,
                    "event_time": event_time, "event_raw": event_raw,
                    "lead_order": lead_order, "lead_order_key": lead_key,
                    "first_order_event_raw": lead_order.get("event_raw"),
                    "pre_captured_orders": pre_orders,
                    "pre_captured_cancels": pre_cancels,
                }
                _log("[TRIGGER_CONFIRMED] code=%s path=%s first_order=%s "
                     "confirm_order=%s confirm_amount=%.2f gap_ms=%.0f "
                     "pre_orders=%d pre_cancels=%d" % (
                         _stock_label(inst["code"], inst), trigger_reason,
                         lead_order.get("order_id") or "无编号",
                         order_id or "无编号", amount, gap_ms,
                         len(pre_orders), len(pre_cancels)))

        if trigger_reason and submit_order_info:
            if _submit(inst, trigger_reason, event_key, submit_order_info):
                if trigger_reason == "首封大单":
                    inst["first_seal_window_triggered"] = True
                _log("[大单触发] %s 路径=%s 委托=%s 数量=%d股(%.2f手) 金额=%.2f" % (
                    inst["code"], trigger_reason, order_id or "无编号", int(volume),
                    volume / 100.0, amount))
            return

        if (inst.get("pending_trigger") is None and candidate_reason is not None and
                _is_large_order_trigger(volume, amount)):
            _pending_trigger_start(inst, candidate_reason, event_key, {
                "order_id": order_id, "price": price, "volume": volume,
                "amount": amount, "direction": direction,
                "event_time": event_time, "event_raw": event_raw,
            })
            return

def _record_l2transaction_first_callback(inst, code, source, received_at):
    requested_at = inst.get("l2transaction_requested_at")
    if requested_at is not None and inst.get("l2transaction_first_callback_at") is None:
        inst["l2transaction_first_callback_at"] = received_at
        callback_delay_ms = (received_at - requested_at) * 1000.0
        event_delay_ms = _latency_ms(
            _field(source, "time", "stime", "timestamp"), received_at)
        _log("[L2TRANSACTION_FIRST_CALLBACK] code=%s subscribe_to_callback_ms=%.1f "
             "event_delay_ms=%s" % (
                 code, callback_delay_ms,
                 "%.1f" % event_delay_ms if event_delay_ms is not None else "n/a"))


def _handle_l2transaction(code, payload):
    # Reject delayed callbacks before taking the strategy lock or copying data.
    received_at = time.time()
    inst = _INSTANCES.get(code)
    if (_SESSION_STRATEGY_STOPPED or not inst or inst.get("subscriptions_stopped") or
            inst["state"] == STATE_SKIPPED or
            (inst["state"] == STATE_DONE and not inst.get("queue_tracked_orders"))):
        return
    _CALLBACK_COUNTS["l2transaction"] = _CALLBACK_COUNTS.get("l2transaction", 0) + 1
    pending = inst.get("pending_trigger")
    if not inst.get("l2transaction_monitor_active") and not pending:
        return
    source = _unwrap(code, payload)
    trade_flag = _field(source, "tradeFlag", "trade_flag", "flag")
    order_id = str(_field(source, "buyNo", "buy_no") or "")
    if str(trade_flag or "").strip() != "3":
        return
    if not order_id:
        return
    event_raw = _field(source, "time", "stime", "timestamp")
    event_time = _event_time(_field(source, "stime", "time", "timestamp"))
    matched_queue_cancel = False
    if pending and order_id in pending.get("orders_by_id", {}):
        cancel_volume = _safe_float(
            _field(source, "volume", "tradeVolume", "trade_volume")) or 0
        _pending_trigger_record_cancel(
            inst, order_id, cancel_volume, "l2transaction", event_raw,
            received_at=received_at)
        matched_queue_cancel = True
    if not inst.get("l2transaction_monitor_active"):
        if matched_queue_cancel:
            _record_l2transaction_first_callback(inst, code, source, received_at)
            _record_l2_ingress(code, "l2transaction", source, received_at)
        return
    if order_id in inst.get("queue_tracked_orders", {}):
        cancel_volume = _safe_float(
            _field(source, "volume", "tradeVolume", "trade_volume")) or 0
        _queue_track_cancel(
            inst, order_id, cancel_volume, "l2transaction", event_raw,
            received_at=received_at)
        matched_queue_cancel = True
    trigger_order_id = str(inst.get("trigger_order_id") or "")
    if not trigger_order_id or order_id != trigger_order_id:
        if matched_queue_cancel:
            _record_l2transaction_first_callback(inst, code, source, received_at)
            _record_l2_ingress(code, "l2transaction", source, received_at)
        return
    with _LOCK:
        inst = _INSTANCES.get(code)
        if (_SESSION_STRATEGY_STOPPED or not inst or inst.get("subscriptions_stopped") or
                inst["state"] == STATE_SKIPPED or
                (inst["state"] == STATE_DONE and not inst.get("queue_tracked_orders"))):
            return
        _record_l2transaction_first_callback(inst, code, source, received_at)
        if not _external_cancel_watch_active(inst):
            if matched_queue_cancel:
                _record_l2_ingress(code, "l2transaction", source, received_at)
            else:
                _record_entry_drop("l2transaction", "cancel_not_needed")
            return
        volume = _safe_float(_field(source, "volume", "tradeVolume", "trade_volume")) or 0
        price = _safe_float(_field(source, "price"))
        event_key = "cancel:%s:%s:%s" % (order_id, event_raw or event_time, volume)
        if event_key in inst.setdefault("seen_cancel_event_keys", set()):
            _record_entry_drop("l2transaction", "duplicate")
            return
        _remember_cancel_event_key(inst, event_key)
        _record_accepted_event(code, "l2transaction", event_raw, received_at)
        data = _owned_payload(code, payload)
        received_at = _record_l2_ingress(code, "l2transaction", data, received_at)
        _process_external_cancel(inst, {
            "event_key": event_key,
            "event_raw": event_raw,
            "event_time": event_time,
            "order_id": order_id,
            "price": price,
            "volume": volume,
            "source": "l2transaction",
        })


def _subscribe(C, code, period):
    global _SUB_SUCCESS, _SUB_FAILED
    inst = _INSTANCES.get(code)
    if (_SESSION_STRATEGY_STOPPED or not inst or
            inst.get("subscriptions_stopped") or inst["state"] == STATE_SKIPPED):
        return
    subscription_generation = None
    subscription_metrics = None
    if period == "l2order":
        subscription_generation = inst.get("l2order_subscription_generation", 0) + 1
        inst["l2order_subscription_generation"] = subscription_generation
        subscription_metrics = {
            "requested_at": inst.get("l2order_requested_at") or time.time(),
            "sub_id": None,
            "resubscribe_attempt": inst.get("l2order_resubscribe_attempts", 0),
            "raw_first_at": None,
            "fresh_first_at": None,
            "stale_count": 0,
            "stale_logged_count": 0,
            "stale_since_last_log": 0,
            "drain_last_log_at": None,
            "drain_log_count": 0,
        }
        inst.setdefault("l2order_subscription_metrics", {})[
            subscription_generation] = subscription_metrics
        callback = lambda data, c=code, g=subscription_generation: _handle_l2order(c, data, g)
    elif period == "l2transaction":
        callback = lambda data, c=code: _handle_l2transaction(c, data)
    else:
        callback = lambda data, c=code, p=period: _handle_quote(c, p, data)
    try:
        sub_id = C.subscribe_quote(code, period=period, dividend_type="follow", result_type="dict", callback=callback)
        if sub_id and sub_id > 0:
            _SUB_SUCCESS += 1
            _SUBSCRIPTIONS.append(sub_id)
            inst["sub_ids"].append(sub_id)
            inst["sub_periods"][sub_id] = period
            if subscription_metrics is not None:
                subscription_metrics["sub_id"] = sub_id
            _log("[订阅] code=%s period=%s sub_id=%s" % (code, period, sub_id))
            return sub_id
        else:
            _SUB_FAILED += 1
            _log("[订阅失败] %s %s 返回=%r" % (code, period, sub_id))
    except Exception as exc:
        _SUB_FAILED += 1
        _log("[订阅失败] %s %s %r" % (code, period, exc))
        return None


def _initial_quote(C, inst, full_ticks=None):
    try:
        if (not inst["limit_up"] or not inst.get("limit_down") or
                not inst["last_close"] or inst["name"] == "未命名"):
            try:
                detail = C.get_instrument_detail(inst["code"])
                inst["limit_up"] = inst["limit_up"] or _safe_float(_field(detail, "UpStopPrice", "upLimit", "limitUp"))
                detail_limit_down = _limit_down_from(detail)
                if _market_data_day(detail) == _DAY:
                    inst["limit_down"] = inst.get("limit_down") or detail_limit_down
                elif detail_limit_down:
                    _log("[QUEUE_LIMIT_DOWN_DETAIL_IGNORED] code=%s expected_day=%s observed_day=%s" % (
                        _stock_label(inst["code"], inst), _DAY,
                        _market_data_day(detail) or "unknown"))
                inst["last_close"] = inst["last_close"] or _safe_float(_field(detail, "PreClose", "lastClose", "preClose"))
                inst["name"] = str(_field(detail, "InstrumentName", "stockName") or "未命名")
            except Exception:
                pass
        full = full_ticks if full_ticks is not None else C.get_full_tick([inst["code"]])
        data = _unwrap(inst["code"], full)
        snapshot_received_at = time.time()
        fresh, snapshot_event_raw, snapshot_delay_ms = _freshness_gate(
            inst["code"], "l2quote", data, snapshot_received_at,
            record_latest=False)
        if not fresh:
            _log("[初始快照未通过新鲜度校验] code=%s session_time=%s event_time=%s delay_ms=%s，等待带绝对时间的有效 l2quote" % (
                inst["code"], _event_time(_field(data, "stime", "time")) or "n/a",
                _format_event_timestamp(snapshot_event_raw) or
                str(snapshot_event_raw or ""),
                "%.0f" % snapshot_delay_ms if snapshot_delay_ms is not None else "n/a"))
            return
        _cache_l2order_quote(inst, data, snapshot_event_raw, snapshot_received_at)
        inst["limit_down"] = inst.get("limit_down") or _current_day_limit_down(data)
        accepted, _snapshot_time, drop_reason = _snapshot_entry_gate(inst, data)
        if not accepted:
            _record_entry_drop("l2quote", "snapshot_%s" % drop_reason)
            return
        _record_accepted_event(
            inst["code"], "l2quote", snapshot_event_raw, snapshot_received_at)
        inst["last_l2quote"] = {
            "time": _field(data, "time"),
            "stime": _field(data, "stime"),
            "upLimit": _limit_from(data),
            "bidPrice": _field(data, "bidPrice", "bid1"),
            "bidVol": _field(data, "bidVol", "bidVolume", "bid1_volume"),
            "lastPrice": _field(data, "lastPrice", "last", "price"),
            "open": _field(data, "open", "openPrice"),
            "low": _field(data, "low", "lowest", "lowPrice"),
        }
        inst["limit_up"] = inst["limit_up"] or _limit_from(data)
        inst["last_close"] = inst["last_close"] or _safe_float(_field(data, "lastClose", "preClose", "pre_close"))
        inst["open_price"] = _safe_float(_field(data, "open", "openPrice"))
        # Do not carry auction or prior-session values into the continuous-session low.
        inst["day_low"] = None
        stime = _event_time(_field(data, "stime", "time"))
        if stime and _in_continuous(stime):
            # Seed the cached intraday low before the first l2order can trigger.
            _, _, _, last, _ = _quote_values(inst, data, track_day=True)
            if _skip_negative_latest(inst, last, "initial_snapshot",
                                     _field(data, "time", "stime", "timestamp"), time.time()):
                return
        raw_bid = _field(data, "bidPrice", "bid1")
        bid = _safe_float(raw_bid[0] if isinstance(raw_bid, (list, tuple)) else raw_bid)
        if stime and "092500" <= stime <= "092505" and inst["limit_up"] and bid:
            if abs(bid - inst["limit_up"]) < 1e-8:
                _enter_wait_reseal_wait_open(
                    inst, "竞价已封板，等待开板后回封",
                    limit_up_open_first_reseal=True)
            else:
                _set_state(inst, STATE_READY, "竞价未封板")
        else:
            _log("[竞价] %s 快照时间或字段无效，等待连续竞价" % inst["code"])
    except Exception as exc:
        _log("[竞价] %s 快照失败 %r" % (inst["code"], exc))


def _initial_quote_batch(C, instances):
    codes = [inst["code"] for inst in instances]
    try:
        full_ticks = C.get_full_tick(codes) if codes else {}
    except Exception as exc:
        full_ticks = {}
        _log("[竞价] 批量快照失败 %r，继续等待订阅行情" % (exc,))
    for inst in instances:
        _initial_quote(C, inst, full_ticks)


def _summary():
    by_state = {}
    for inst in _INSTANCES.values():
        display_state = inst["state"]
        if inst.get("our_order_id") and display_state not in (STATE_DONE, STATE_SKIPPED):
            display_state = "已下单，等待成交"
        bid_at_limit = inst.get("last_l2quote", {}).get("bid_at_limit")
        book_state = ("涨停封板" if bid_at_limit is True else
                      "未封板" if bid_at_limit is False else "待确认")
        sub_state = ""
        if display_state == STATE_READY and (
                inst.get("first_seal_window_passed") or
                inst.get("first_seal_window_triggered")):
            sub_state = "，待开板重置"
        elif display_state == STATE_WAIT_RESEAL and (
                not inst.get("reseal_ready") or
                inst.get("reseal_window_passed")):
            sub_state = "，待开板"
        label = "%s（盘口：%s%s）" % (
            _stock_label(inst["code"], inst), book_state, sub_state)
        by_state.setdefault(display_state, []).append(label)
    period_counts = ",".join("%s:%d" % (period, _PERIOD_COUNTS.get(period, 0)) for period in PERIODS)
    first_callbacks = ",".join(sorted(_FIRST_CALLBACKS)) or "无"
    last_events = ",".join("%s:%s" % (period, _LAST_EVENT_TIMES.get(period, "")) for period in PERIODS)
    freshness_drops = ",".join(
        "%s:%d" % (period, _FRESHNESS_DROPS.get(period, {}).get("count", 0))
        for period in PERIODS)
    latency_parts = []
    for period in PERIODS:
        stats = _LATENCY_STATS.get(period, {})
        samples = stats.get("samples", 0)
        valid = stats.get("valid", 0)
        average = stats.get("sum_ms", 0.0) / valid if valid else None
        maximum = stats.get("max_ms")
        latest = stats.get("last_ms")
        threshold_seconds = _latency_warn_threshold(period) / 1000.0
        latency_parts.append("%s:%d/%d,>%.0fs=%d,avg=%s,max=%s,last=%s" %
                             (period, valid, samples, threshold_seconds,
                              stats.get("over_threshold", 0),
                              "%.0fms" % average if average is not None else "n/a",
                              "%.0fms" % maximum if maximum is not None else "n/a",
                              "%.0fms" % latest if latest is not None else "n/a"))
        gaps = _GAP_STATS.get(period, {})
        gap_count = gaps.get("count", 0)
        gap_average = gaps.get("sum_ms", 0.0) / gap_count if gap_count else None
        latency_parts[-1] += ",gap=%s/%s,codes=%d" % (
            "%.0fms" % gap_average if gap_average is not None else "n/a",
            "%.0fms" % gaps.get("max_ms") if gap_count else "n/a",
            len([key for key in _LAST_RECEIVED_AT if key[0] == period]))
    _log("[汇总][概览] 监控=%d 下单=%d 成交=%d 撤单=%d L2=%d 订阅=%d成功/%d失败" %
         (len(_INSTANCES), _COUNTERS["orders"], _COUNTERS["deals"], _COUNTERS["cancels"],
          _COUNTERS["l2"], _SUB_SUCCESS, _SUB_FAILED))
    _log("[汇总][回调] %s 首条=%d/%d[%s]" %
         (period_counts, len(_FIRST_CALLBACKS), len(PERIODS), first_callbacks))
    for latency_part in latency_parts:
        _log("[汇总][延迟] %s" % latency_part)
    _log("[汇总][新鲜度丢弃] %s" % freshness_drops)
    for period in PERIODS:
        drop_stats = _ENTRY_DROPS.get(period, {})
        reasons = ",".join("%s=%d" % item for item in sorted(
            drop_stats.get("reasons", {}).items())) or "none"
        _log("[汇总][入口丢弃] %s:%d[%s]" % (
            period, drop_stats.get("count", 0), reasons))
    _log("[汇总][最近事件] %s" % last_events)
    for display_state in sorted(by_state):
        _log("[汇总][状态] %s: %s" % (
            display_state, ",".join(by_state[display_state])))

    registered = sum(1 for inst in _INSTANCES.values()
                     if "l2order" in inst.get("sub_periods", {}).values())
    first_callback = sum(1 for inst in _INSTANCES.values()
                         if inst.get("l2order_first_callback_at") is not None)
    registered_transaction = sum(1 for inst in _INSTANCES.values()
                                 if "l2transaction" in inst.get("sub_periods", {}).values())
    _log("[L2ORDER_COVERAGE] pool=%d registered=%d transaction_registered=%d "
         "first_callback=%d stream_ready=%d resubscribe=%d enabled=%s "
         "ingress_quote=%d ingress_order=%d ingress_transaction=%d" % (
             len(_INSTANCES), registered, registered_transaction, first_callback,
             sum(1 for inst in _INSTANCES.values()
                 if inst.get("l2order_stream_ready")),
             sum(inst.get("l2order_resubscribe_attempts", 0)
                 for inst in _INSTANCES.values()),
             _L2ORDER_STRATEGY_ENABLED,
             _CALLBACK_COUNTS.get("l2quote", 0), _CALLBACK_COUNTS.get("l2order", 0),
             _CALLBACK_COUNTS.get("l2transaction", 0)))
    summary_now = time.time()
    for inst in sorted(_INSTANCES.values(), key=lambda item: item["code"]):
        metrics_by_generation = inst.get("l2order_subscription_metrics", {})
        generation = inst.get("l2order_subscription_generation", 0)
        metrics = metrics_by_generation.get(generation, {})
        requested_at = metrics.get("requested_at")
        raw_first_at = metrics.get("raw_first_at")
        fresh_first_at = metrics.get("fresh_first_at")
        active_sub_ids = [sub_id for sub_id in inst.get("sub_ids", [])
                          if inst.get("sub_periods", {}).get(sub_id) == "l2order"]
        l2order_stopped = bool(
            inst.get("subscriptions_stopped") or
            inst.get("state") == STATE_SKIPPED or
            not active_sub_ids)
        if requested_at is None:
            raw_elapsed = "n/a"
            fresh_elapsed = "n/a"
        else:
            raw_elapsed = ("%.0fms" % ((raw_first_at - requested_at) * 1000.0)
                           if raw_first_at is not None else
                           ("stopped" if l2order_stopped else
                            "waiting:%.0fms" % ((summary_now - requested_at) * 1000.0)))
            fresh_elapsed = ("%.0fms" % ((fresh_first_at - requested_at) * 1000.0)
                             if fresh_first_at is not None else
                             ("stopped" if l2order_stopped else
                              "waiting:%.0fms" % ((summary_now - requested_at) * 1000.0)))
        sub_id = metrics.get("sub_id") or (active_sub_ids[-1] if active_sub_ids else "none")
        stale_total = sum(item.get("stale_count", 0)
                          for item in metrics_by_generation.values())
        drain_logs = sum(item.get("drain_log_count", 0)
                         for item in metrics_by_generation.values())
        drain_until = None if l2order_stopped else inst.get("l2order_drain_until")
        _log("[L2ORDER_STOCK] code=%s subscription=%s sub_id=%s registered=%s "
             "resubscribe=%d raw_first=%s fresh_first=%s stale_total=%d "
             "stale_suppressed=%d drain_logs=%d stream_ready=%s drain_until=%s" % (
                 _stock_label(inst["code"], inst), generation or "none", sub_id,
                 bool(active_sub_ids), inst.get("l2order_resubscribe_attempts", 0),
                 raw_elapsed, fresh_elapsed, stale_total,
                 max(0, stale_total - drain_logs), drain_logs,
                 bool(inst.get("l2order_stream_ready")),
                 _format_local_timestamp(drain_until) if drain_until else "none"))


def init(C):
    global _C, _DAY, _LAST_SUMMARY, _AUCTION_RETRY_TIMER
    global _L2ORDER_SUBSCRIBE_TIMER, _L2ORDER_ENABLE_TIMER
    global _L2ORDER_STRATEGY_ENABLED, _L2ORDER_FRESHNESS_ENABLED
    global _SUB_SUCCESS, _SUB_FAILED
    global _SESSION_CLOSE_TIMER, _SESSION_STRATEGY_STOPPED
    with _LOCK:
        _C = C
        if ACCOUNT_ID:
            try:
                C.set_account(ACCOUNT_ID, ACCOUNT_TYPE)
            except Exception as exc:
                _log("[初始化] 交易账户注册失败 %r" % (exc,))
        _DAY = _dt.datetime.now().strftime("%Y%m%d")
        _log("[运行] log=console_only raw_capture=disabled")
        _log("[运行] ENABLE_LIVE_ORDERS=%s PERIODS=%s" %
             (ENABLE_LIVE_ORDERS, ",".join(PERIODS)))
        _log("[运行] latency_warning_thresholds=l2quote:%.0fms,l2order:%.0fms,l2transaction:%.0fms "
             "warn_interval=%ss" %
             (DEBUG_LATENCY_WARN_THRESHOLD_MS,
              DEBUG_L2ORDER_LATENCY_WARN_THRESHOLD_MS,
              DEBUG_L2ORDER_LATENCY_WARN_THRESHOLD_MS,
              DEBUG_LATENCY_WARN_INTERVAL_SECONDS))
        _COUNTERS.update({"orders": 0, "deals": 0, "cancels": 0, "l2": 0})
        _PERIOD_COUNTS.clear()
        _CALLBACK_COUNTS.clear()
        _FIRST_CALLBACKS.clear()
        _LAST_EVENT_TIMES.clear()
        _LATENCY_STATS.clear()
        _LATENCY_LAST_WARN.clear()
        _LAST_RECEIVED_AT.clear()
        _GAP_STATS.clear()
        _LATEST_EVENT_EPOCH.clear()
        _STARTUP_EVENT_WATERMARK.clear()
        _FRESHNESS_DROPS.clear()
        _FRESHNESS_LAST_LOG.clear()
        _ENTRY_DROPS.clear()
        _AUCTION_RETRY_TIMER = None
        _L2ORDER_SUBSCRIBE_TIMER = None
        _L2ORDER_ENABLE_TIMER = None
        _L2ORDER_STRATEGY_ENABLED = False
        _L2ORDER_FRESHNESS_ENABLED = False
        _SESSION_CLOSE_TIMER = None
        _SESSION_STRATEGY_STOPPED = False
        _SUB_SUCCESS = 0
        _SUB_FAILED = 0
        _INSTANCES.clear()
        _SUBSCRIPTIONS[:] = []
        for item in _load_pool(_DAY):
            _INSTANCES[item["code"]] = _new_instance(item["code"], item["plan_amount"])
        startup_received_at = time.time()
        for inst in _INSTANCES.values():
            for period in PERIODS:
                _STARTUP_EVENT_WATERMARK[(period, inst["code"])] = startup_received_at
        _initial_quote_batch(C, list(_INSTANCES.values()))
        _log("[股票池] stocks=%s" % ",".join(
            _stock_label(inst["code"], inst) for inst in _INSTANCES.values()))
        for inst in _INSTANCES.values():
            _subscribe(C, inst["code"], "l2quote")
        _log("[运行] l2order_policy=prewarm:09:29:50,freshness_check:09:30:15,"
             "resubscribe:09:30:20/09:30:30,strategy_enable:09:30:30,"
             "candidate_pool,retain_after_opening; "
             "retry_interval=%.1fs,max_attempts=%d" % (
                 L2ORDER_SUBSCRIBE_RETRY_SECONDS, L2ORDER_SUBSCRIBE_MAX_ATTEMPTS))
        _log("[运行] first_seal_trigger_window=%.1fs "
             "anchor=earliest_fresh_l2quote_or_l2order" %
             FIRST_SEAL_TRIGGER_WINDOW_SECONDS)
        _log("[运行] reseal_trigger_window=%.1fs "
             "anchor=earliest_fresh_l2quote_or_l2order "
             "reset=confirmed_open reuse_reseal_ready=true" %
             RESEAL_TRIGGER_WINDOW_SECONDS)
        _schedule_l2order_subscriptions(C)
        _schedule_strategy_close(C)
        expected_subscriptions = sum(
            sum(1 for period in PERIODS if period in inst.get("sub_periods", {}).values())
            for inst in _INSTANCES.values()
            if not inst.get("subscriptions_stopped"))
        pending_l2order = sum(
             1 for inst in _INSTANCES.values()
            if (not inst.get("subscriptions_stopped") and
                ("l2order" not in inst.get("sub_periods", {}).values() or
                 "l2transaction" not in inst.get("sub_periods", {}).values())))
        skipped_count = sum(1 for inst in _INSTANCES.values()
                            if inst["state"] == STATE_SKIPPED)
        _log("[运行] subscriptions=%d success=%d failed=%d expected=%d "
             "watching_l2order_candidates=%d skipped=%d" %
             (len(_SUBSCRIPTIONS), _SUB_SUCCESS, _SUB_FAILED,
              expected_subscriptions, pending_l2order, skipped_count))
        _schedule_auction_retry()
        _LAST_SUMMARY = _now()
        _log("[运行] 原生模型启动完成，股票池=%d，调试汇总间隔=%ss" %
             (len(_INSTANCES), DEBUG_SUMMARY_INTERVAL_SECONDS))


def handlebar(C):
    global _LAST_SUMMARY
    if not _SESSION_STRATEGY_STOPPED and _wall_seconds_since_midnight() >= 14 * 60 * 60 + 57 * 60:
        _stop_strategy_for_close(C)
        return
    is_last_bar = getattr(C, "is_last_bar", None)
    if callable(is_last_bar) and not is_last_bar():
        return
    with _LOCK:
        for inst in _INSTANCES.values():
            _check_validation(inst, C)
        if _now() - _LAST_SUMMARY >= DEBUG_SUMMARY_INTERVAL_SECONDS:
            _summary()
            _LAST_SUMMARY = _now()


def _apply_order_update(inst, item):
    inst["our_order_status"] = item["status"]
    inst["order_reported_traded_qty"] = max(
        inst.get("order_reported_traded_qty", 0), item["traded"])
    inst["our_traded_qty"] = max(
        inst.get("deal_traded_qty", 0), inst["order_reported_traded_qty"])
    status = str(item["status"]).lower()
    if inst["our_traded_qty"] >= inst["our_order_qty"] > 0 or status == "56":
        _cancel_request_timer(inst)
        inst["cancel_due"] = False
        inst["cancel_requested"] = False
        _set_state(inst, STATE_DONE, "订单全部成交")
    elif status in ("5", "6", "53", "54", "canceled", "cancelled", "撤单"):
        if _our_cancel_order_id(inst) == item["id"]:
            _confirm_cancel(inst, status)
            if item["traded"] == 0:
                _log("[撤单] %s 已完全撤单" % inst["code"])
        else:
            _set_state(inst, STATE_DONE, "订单结束")
    elif status in ("57", "rejected", "废单"):
        _cancel_request_timer(inst)
        inst["cancel_requested"] = False
        _set_state(inst, STATE_DONE, "订单废单")


def _log_deal_queue_cancel_ratio(inst, item):
    threshold = QUEUE_CANCEL_RATIO_THRESHOLD * 100.0
    records = inst.get("queue_capture_orders", [])
    if not inst.get("queue_capture_boundary_complete"):
        summary = "队列采集未完成，撤单比例待确认"
    elif not records or not inst.get("queue_capture_total_volume"):
        summary = "队列无有效委托，撤单比例不适用"
    else:
        total = inst["queue_capture_total_volume"]
        cancelled = sum(min(record["volume"], max(0.0, record["cancel_volume"]))
                        for record in records)
        cancelled_count = sum(1 for record in records if record["cancel_volume"] > 0)
        summary = "撤单=%d/%d笔，撤单股数=%d/%d股，按股数=%.2f%%" % (
            cancelled_count, len(records), int(cancelled), int(total),
            100.0 * cancelled / total)
    _log("[成交时队列撤单] %s 主单=%s 成交编号=%s %s，撤单阈值=>%.0f%%" % (
        _stock_label(inst["code"], inst), item.get("id") or inst.get("our_order_id") or "",
        item.get("deal_id") or "", summary, threshold))


def _apply_deal_update(inst, item):
    deal_id = item.get("deal_id") or ""
    if deal_id and deal_id in inst["seen_deal_ids"]:
        return
    volume = item.get("deal_volume") or 0
    if volume <= 0:
        _log("[DEAL_CALLBACK_INVALID] id=%s code=%s deal_id=%s volume=%s" % (
            item.get("id", ""), item.get("code", ""), deal_id, volume))
        return
    if deal_id:
        inst["seen_deal_ids"].add(deal_id)
    inst["deal_traded_qty"] = inst.get("deal_traded_qty", 0) + volume
    inst["our_traded_qty"] = max(
        inst["deal_traded_qty"], inst.get("order_reported_traded_qty", 0))
    _COUNTERS["deals"] += 1
    if inst["our_traded_qty"] >= inst["our_order_qty"] > 0:
        _cancel_request_timer(inst)
        inst["cancel_due"] = False
        inst["cancel_requested"] = False
        _set_state(inst, STATE_DONE, "订单全部成交")
    _log("[DEAL_CALLBACK] id=%s code=%s deal_id=%s volume=%s cum_volume=%s price=%s" % (
        item.get("id", ""), item.get("code", ""), deal_id, volume,
        inst["our_traded_qty"], item.get("price", 0)))
    _log_deal_queue_cancel_ratio(inst, item)


def _is_ignored_exited_order_callback(inst, item):
    if inst.get("state") != STATE_SKIPPED:
        return False
    order_id = str(item.get("id") or "")
    for field in ("our_order_id", "validation_order_id"):
        owned_id = str(inst.get(field) or "")
        if order_id and owned_id and order_id == owned_id:
            return True
    token = str(inst.get("submit_token") or "")
    return bool(token and str(item.get("user_order_id") or "") == token)


def order_callback(ContextInfo, orderInfo):
    with _LOCK:
        item = _order_fields(orderInfo)
        if _associate_sentinel_order_callback(ContextInfo, item):
            return
        if any(_is_ignored_exited_order_callback(inst, item)
               for inst in _INSTANCES.values()):
            return
        for inst in _INSTANCES.values():
            if item["id"] and item["id"] == str(inst.get("our_order_id")):
                _apply_order_update(inst, item)
                if inst.get("cancel_due") and inst["state"] not in (STATE_DONE, STATE_SKIPPED):
                    _request_cancel(inst, inst.get("cancel_due_reason") or "cancel_due", ContextInfo)
                if inst.get("cancel_confirmed"):
                    _check_validation(inst, ContextInfo)
                _log("[ORDER_CALLBACK] id=%s code=%s token=%s status=%s total=%s traded=%s price=%s" % (
                    item["id"], item["code"], item["user_order_id"], item["status"],
                    item["total"], item["traded"], item["price"]))
                return
        candidates = [inst for inst in _INSTANCES.values()
                      if inst["state"] != STATE_SKIPPED and _pending_order_matches(inst, item)]
        if len(candidates) == 1:
            inst = candidates[0]
            if item["id"] and _bind_order_id(inst, item["id"]):
                _apply_order_update(inst, item)
                if inst.get("cancel_due") and inst["state"] not in (STATE_DONE, STATE_SKIPPED):
                    _request_cancel(inst, inst.get("cancel_due_reason") or "validation_failed", ContextInfo)
                if inst.get("cancel_confirmed"):
                    _check_validation(inst, ContextInfo)
                event = "ORDER_CALLBACK_ASSOCIATED"
            else:
                inst["pending_order_info"] = item
                event = "ORDER_CALLBACK_PENDING"
            _log("[%s] id=%s code=%s token=%s status=%s total=%s traded=%s price=%s" % (
                event,
                item["id"], item["code"], item["user_order_id"], item["status"],
                item["total"], item["traded"], item["price"]))
            return
        _log("[ORDER_CALLBACK_UNMATCHED] id=%s code=%s token=%s status=%s total=%s traded=%s price=%s" % (
            item["id"], item["code"], item["user_order_id"], item["status"],
            item["total"], item["traded"], item["price"]))


def deal_callback(ContextInfo, dealInfo):
    with _LOCK:
        item = _order_fields(dealInfo)
        if _associate_sentinel_deal_callback(item):
            return
        if any(_is_ignored_exited_order_callback(inst, item)
               for inst in _INSTANCES.values()):
            return
        for inst in _INSTANCES.values():
            if item["id"] and item["id"] == str(inst.get("our_order_id")):
                _apply_deal_update(inst, item)
                if inst.get("cancel_due") and inst["state"] not in (STATE_DONE, STATE_SKIPPED):
                    _request_cancel(inst, inst.get("cancel_due_reason") or "cancel_due", ContextInfo)
                return
        candidates = [inst for inst in _INSTANCES.values()
                      if inst["state"] != STATE_SKIPPED and _pending_order_matches(inst, item)]
        if len(candidates) == 1:
            inst = candidates[0]
            inst["pending_deal_infos"].append(item)
            if item["id"]:
                _bind_order_id(inst, item["id"])
                if inst.get("cancel_due") and inst["state"] not in (STATE_DONE, STATE_SKIPPED):
                    _request_cancel(inst, inst.get("cancel_due_reason") or "validation_failed", ContextInfo)
            event = "DEAL_CALLBACK_ASSOCIATED" if item["id"] else "DEAL_CALLBACK_PENDING"
            _log("[%s] id=%s code=%s token=%s deal_id=%s volume=%s" % (
                event,
                item["id"], item["code"], item["user_order_id"],
                item["deal_id"], item["deal_volume"]))
            return
        _log("[DEAL_CALLBACK_UNMATCHED] id=%s code=%s token=%s deal_id=%s volume=%s" % (
            item["id"], item["code"], item["user_order_id"],
            item["deal_id"], item["deal_volume"]))


def stop(C):
    with _LOCK:
        global _AUCTION_RETRY_TIMER, _L2ORDER_SUBSCRIBE_TIMER, _L2ORDER_ENABLE_TIMER
        global _SESSION_CLOSE_TIMER, _SESSION_STRATEGY_STOPPED
        global _L2ORDER_FRESHNESS_ENABLED, _L2ORDER_STRATEGY_ENABLED
        _SESSION_STRATEGY_STOPPED = True
        _L2ORDER_FRESHNESS_ENABLED = False
        _L2ORDER_STRATEGY_ENABLED = False
        if _SESSION_CLOSE_TIMER is not None:
            try:
                C.cancel_schedule_run("qmt_strategy_close")
            except Exception:
                pass
            _SESSION_CLOSE_TIMER = None
        if _AUCTION_RETRY_TIMER is not None:
            try:
                C.cancel_schedule_run("qmt_auction_retry")
            except Exception:
                pass
            _AUCTION_RETRY_TIMER = None
        if _L2ORDER_SUBSCRIBE_TIMER is not None:
            try:
                C.cancel_schedule_run(_L2ORDER_SUBSCRIBE_TIMER)
            except Exception:
                pass
            _L2ORDER_SUBSCRIBE_TIMER = None
        if _L2ORDER_ENABLE_TIMER is not None:
            try:
                C.cancel_schedule_run(_L2ORDER_ENABLE_TIMER)
            except Exception:
                pass
            _L2ORDER_ENABLE_TIMER = None
        for inst in _INSTANCES.values():
            _queue_capture_finish(inst, "model_stop", None, C)
            _stop_queue_cancel_windows(inst, "model_stop", C)
            _cancel_order_lookup(inst)
            _cancel_request_timer(inst)
        for sub_id in list(_SUBSCRIPTIONS):
            try:
                C.unsubscribe_quote(sub_id)
            except Exception:
                pass
        _summary()
