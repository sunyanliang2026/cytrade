# coding: gbk
"""Native QMT model: sell after a prior rise above a configurable threshold."""

import datetime as _dt
import time
import uuid


# ------------------------- operator configuration -------------------------
ENABLE_LIVE_ORDERS = True
ACCOUNT_ID = "32011276"
ACCOUNT_TYPE = "stock"
STRATEGY_NAME = "sell_below_x_percent"
SELL_THRESHOLD_PERCENT = 9.0
PERCENT_COMPARE_EPSILON = 1e-8

OP_TYPE_SELL = 24
ORDER_TYPE_LIMIT = 1101
PRICE_TYPE_LIMIT = 11
QUICK_TRADE = 2

# Rows are (symbol, target_sell_quantity). Fill these for the trading day.
POOL_TRADE_DATE = "20261210"
SELL_POOL = (
    ("000521", 4600),
    ("002456", 3300),
    ("002338", 300 ),
    ("600255", 6700),
    ("002331", 2400),
    ("603169", 3100),
)
MAX_L2QUOTE_DELAY_MS = 2000
POSITION_CACHE_MAX_AGE_SECONDS = 6.0
POSITION_REFRESH_INTERVAL_SECONDS = 2.0
PENDING_SIGNAL_MAX_AGE_SECONDS = 5.0
SUMMARY_INTERVAL_SECONDS = 300.0


ORDER_SUBMITTING = "SUBMITTING"
ORDER_ACTIVE = "ACTIVE"
ORDER_PARTIAL = "PARTIAL"
ORDER_CANCELED = "CANCELED"
ORDER_FILLED = "FILLED"
ORDER_REJECTED = "REJECTED"
ORDER_UNKNOWN = "UNKNOWN"
ORDER_SIMULATED = "SIMULATED"


_C = None
_INSTANCES = {}
_SUBSCRIPTIONS = []
_POSITION_CACHE = {"updated_at": 0.0, "available": {}}
_POSITION_REFRESH_TIMER = None
_SUB_SUCCESS = 0
_SUB_FAILED = 0
_LAST_SUMMARY = 0.0


def _now():
    return time.monotonic()


def _safe_float(value):
    try:
        number = float(value)
        if number == number and number > 0 and number < float("inf"):
            return number
    except (TypeError, ValueError, OverflowError):
        pass
    return 0.0


def _field(source, *names):
    if isinstance(source, dict):
        for name in names:
            if name in source and source.get(name) not in (None, ""):
                return source.get(name)
    else:
        for name in names:
            try:
                value = getattr(source, name)
            except Exception:
                continue
            if value not in (None, ""):
                return value
    return None


def _first_value(value):
    if isinstance(value, (list, tuple)):
        return value[0] if value else None
    return value


def _level_value(value, index):
    if value is None or isinstance(value, (str, bytes, dict)):
        return value if index == 0 else None
    try:
        return value[index]
    except Exception:
        return value if index == 0 else None


def _stock_code(value):
    text = str(value or "").strip().upper()
    if "." in text:
        left, right = text.split(".", 1)
        if len(left) == 6 and left.isdigit():
            digits = left
        elif len(right) == 6 and right.isdigit():
            digits = right
        else:
            digits = "".join(ch for ch in text if ch.isdigit())
    else:
        digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) != 6:
        return ""
    if digits.startswith(("5", "6", "9")):
        market = "SH"
    elif digits.startswith(("8", "4", "92")):
        market = "BJ"
    else:
        market = "SZ"
    return digits + "." + market


def _log(message):
    line = "%s %s" % (
        _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3], str(message)
    )
    try:
        print(line)
    except Exception:
        pass


def _label(inst):
    return "%s(%s)" % (inst["code"], inst.get("nick") or "unknown")


def _event_epoch_ms(value):
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        try:
            return int(value.timestamp() * 1000)
        except Exception:
            return None
    text = str(value).strip()
    whole, dot, fractional = text.partition(".")
    digits = "".join(ch for ch in whole if ch.isdigit())
    fractional = "".join(ch for ch in fractional if ch.isdigit()) if dot else ""
    try:
        if len(digits) == 13:
            return int(digits)
        if len(digits) == 10 and fractional:
            millis = int((fractional + "000")[:3])
            return int(digits) * 1000 + millis
        if (len(digits) >= 15 or (len(digits) == 14 and fractional)) and digits[:2] == "20":
            stamp = _dt.datetime.strptime(digits[:14], "%Y%m%d%H%M%S")
            extra = digits[14:] + fractional
            if not extra:
                return None
            millis = int((extra + "000")[:3])
            return int(stamp.timestamp() * 1000) + millis
    except (ValueError, OSError, OverflowError):
        return None
    return None


def _event_info(data):
    raw = _field(data, "time", "stime", "timestamp")
    event_ms = _event_epoch_ms(raw)
    if event_ms is None:
        return None, str(raw or "")
    now_ms = int(_dt.datetime.now().timestamp() * 1000)
    return now_ms - event_ms, str(raw)


def _quote_payload(code, payload):
    if isinstance(payload, dict) and code in payload:
        payload = payload.get(code)
    return payload if isinstance(payload, dict) else {}


def _quote_values(data):
    bid_prices = _field(data, "bidPrice", "bidPrices", "bid_price", "bid_prices")
    bid1 = _safe_float(_level_value(bid_prices, 0))
    if bid1 <= 0:
        bid1 = _safe_float(_level_value(
            _field(data, "bid", "bid1", "bidPrice1", "bid1Price", "bid_price1"), 0
        ))
    bid5 = _safe_float(_level_value(
        _field(data, "bid5", "bidPrice5", "bid5Price", "bid_price5", "bid_price_5"), 0
    ))
    if bid5 <= 0:
        bid5 = _safe_float(_level_value(bid_prices, 4))
    return {
        "bid": bid1,
        "bid5": bid5,
        "pre_close": _safe_float(_first_value(_field(
            data, "lastClose", "preClose", "pre_close", "PreClose", "LastClose"
        ))),
    }


def _new_instance(code, quantity):
    return {
        "code": code,
        "nick": code,
        "sell_quantity": quantity,
        "pre_close": 0.0,
        "armed": False,
        "pending_signal": None,
        "last_quote": {},
        "last_event_time": "",
        "last_quote_at": 0.0,
        "last_event_ms": 0,
        "freshness_drops": 0,
        "last_freshness_log_at": 0.0,
        "subscriptions": {},
        "subscription_tokens": {},
        "orders": [],
        "seen_deal_ids": set(),
    }


def _position_records():
    getter = globals().get("get_trade_detail_data")
    if not callable(getter):
        _log("[POSITION_QUERY_FAILED] reason=api_unavailable")
        return None
    try:
        records = getter(ACCOUNT_ID, ACCOUNT_TYPE, "POSITION")
    except Exception as exc:
        _log("[POSITION_QUERY_FAILED] error=%r" % (exc,))
        return None
    if records is None:
        _log("[POSITION_QUERY_FAILED] reason=empty_result")
        return None
    if isinstance(records, dict):
        return list(records.values())
    if isinstance(records, (list, tuple)):
        return list(records)
    return [records]


def _refresh_positions():
    if not ENABLE_LIVE_ORDERS:
        return True
    records = _position_records()
    if records is None:
        _POSITION_CACHE["updated_at"] = 0.0
        return False
    available = dict((code, 0) for code in _INSTANCES)
    for record in records:
        code = _stock_code(_field(
            record, "m_strInstrumentID", "m_strOrderCode", "stockCode", "stock_code", "code"
        ))
        if code not in _INSTANCES:
            continue
        volume = _field(
            record, "m_nCanUseVolume", "can_use_volume", "canUseVolume",
            "available_quantity", "m_nVolumeAvailable", "m_nAvailable"
        )
        if volume is None:
            _POSITION_CACHE["updated_at"] = 0.0
            _log("[POSITION_QUERY_FAILED] code=%s reason=available_volume_missing" % code)
            return False
        try:
            available[code] = max(0, int(float(volume)))
        except (TypeError, ValueError, OverflowError):
            _POSITION_CACHE["updated_at"] = 0.0
            _log("[POSITION_QUERY_FAILED] code=%s reason=available_volume_invalid" % code)
            return False
    changed = available != _POSITION_CACHE["available"]
    _POSITION_CACHE["available"] = available
    _POSITION_CACHE["updated_at"] = _now()
    if changed:
        _log("[POSITION_CACHE] available=%s" % available)
    for inst in _INSTANCES.values():
        _drain_pending_signal(inst)
    return True


def _position_cache_valid():
    return bool(_POSITION_CACHE["updated_at"]) and (
        _now() - _POSITION_CACHE["updated_at"] <= POSITION_CACHE_MAX_AGE_SECONDS
    )


def _remaining_target(inst):
    traded = sum(int(order.get("traded_quantity", 0)) for order in inst["orders"])
    return max(0, int(inst["sell_quantity"]) - traded)


def _available_for_sell(inst):
    if not ENABLE_LIVE_ORDERS:
        return _remaining_target(inst)
    if not _position_cache_valid():
        return None
    return min(
        _remaining_target(inst),
        max(0, int(_POSITION_CACHE["available"].get(inst["code"], 0))),
    )


def _order_active(order):
    return order.get("status") in (
        ORDER_SUBMITTING, ORDER_ACTIVE, ORDER_PARTIAL, ORDER_UNKNOWN
    )


def _has_active_order(inst):
    return any(_order_active(order) for order in inst["orders"])


def _order_record(inst, quantity, price, token):
    return {
        "code": inst["code"],
        "action": "threshold_break",
        "quantity": int(quantity),
        "price": float(price),
        "traded_quantity": 0,
        "order_reported_traded_quantity": 0,
        "deal_traded_quantity": 0,
        "token": token,
        "order_id": "",
        "status": ORDER_SUBMITTING,
        "status_raw": "",
        "pending_deal_infos": [],
    }


def _submit_sell(inst, limit_price, reason, trigger_event_time=""):
    if _has_active_order(inst):
        _log("[SELL_SKIP] %s reason=active_order" % _label(inst))
        return False
    quantity = _available_for_sell(inst)
    if quantity is None:
        return None
    if quantity <= 0:
        _log("[SELL_SKIP] %s reason=no_sellable_quantity target_remaining=%d" % (
            _label(inst), _remaining_target(inst)
        ))
        return False
    price = round(float(limit_price) + 1e-8, 2)
    if price <= 0:
        _log("[SELL_SKIP] %s reason=invalid_trigger_bid5" % _label(inst))
        return False
    token = "SBX_%s_%s" % (inst["code"].replace(".", ""), uuid.uuid4().hex[:10])
    order = _order_record(inst, quantity, price, token)
    order["trigger_event_time"] = trigger_event_time
    inst["orders"].append(order)
    if not ENABLE_LIVE_ORDERS:
        order["status"] = ORDER_SIMULATED
        _log("[SELL_DRY_RUN] %s qty=%d price=%.3f trigger_event_time=%s reason=%s" % (
            _label(inst), quantity, price, trigger_event_time, reason
        ))
        return True
    sender = globals().get("passorder")
    if not ACCOUNT_ID or not callable(sender):
        order["status"] = ORDER_UNKNOWN
        _log("[SELL_UNKNOWN] %s reason=account_or_passorder_unavailable" % _label(inst))
        return False
    try:
        result = sender(
            OP_TYPE_SELL, ORDER_TYPE_LIMIT, ACCOUNT_ID, inst["code"],
            PRICE_TYPE_LIMIT, price, quantity, STRATEGY_NAME,
            QUICK_TRADE, token, _C
        )
    except Exception as exc:
        order["status"] = ORDER_UNKNOWN
        _log("[SELL_UNKNOWN] %s token=%s error=%r" % (_label(inst), token, exc))
        return False
    if result is False or (isinstance(result, (int, float)) and result < 0) or str(result) == "-1":
        order["status"] = ORDER_REJECTED
        _log("[SELL_REJECTED] %s token=%s return=%r" % (_label(inst), token, result))
        return False
    if result is not None and result is not True and str(result) not in ("", "0"):
        _bind_order_id(inst, order, result)
    _log("[SELL_SUBMIT] %s qty=%d price=%.3f trigger_event_time=%s token=%s reason=%s return=%r" % (
        _label(inst), quantity, price, trigger_event_time, token, reason, result
    ))
    return True


def _current_gain(inst):
    bid = inst.get("last_quote", {}).get("bid", 0.0)
    if bid <= 0 or inst.get("pre_close", 0.0) <= 0:
        return None
    return (bid / inst["pre_close"] - 1.0) * 100.0


def _fire_signal(inst, reason):
    inst["armed"] = False
    quote = inst.get("last_quote", {})
    trigger_bid5 = _safe_float(quote.get("bid5", 0.0))
    if trigger_bid5 <= 0:
        inst["pending_signal"] = None
        _log("[SELL_TRIGGER_SKIP] %s reason=invalid_trigger_bid5 bid1=%.3f event_time=%s" % (
            _label(inst), quote.get("bid", 0.0), inst.get("last_event_time", "")
        ))
        return
    inst["pending_signal"] = {
        "created_at": _now(),
        "reason": reason,
        "trigger_bid5": trigger_bid5,
        "trigger_event_time": inst.get("last_event_time", ""),
    }
    gain = _current_gain(inst)
    _log("[SELL_TRIGGER] %s gain=%.3f%% threshold=%.3f%% bid1=%.3f bid5=%.3f event_time=%s reason=%s" % (
        _label(inst), gain if gain is not None else 0.0, SELL_THRESHOLD_PERCENT,
        quote.get("bid", 0.0), trigger_bid5, inst.get("last_event_time", ""), reason
    ))
    _drain_pending_signal(inst)


def _drain_pending_signal(inst):
    pending = inst.get("pending_signal")
    if not pending:
        return
    age = _now() - pending["created_at"]
    if age > PENDING_SIGNAL_MAX_AGE_SECONDS:
        inst["pending_signal"] = None
        _log("[SELL_SIGNAL_EXPIRED] %s reason=position_cache_timeout" % _label(inst))
        return
    quote_age = _now() - inst.get("last_quote_at", 0.0)
    gain = _current_gain(inst)
    if quote_age > PENDING_SIGNAL_MAX_AGE_SECONDS or gain is None:
        inst["pending_signal"] = None
        _log("[SELL_SIGNAL_EXPIRED] %s reason=quote_stale_or_invalid" % _label(inst))
        return
    if gain > SELL_THRESHOLD_PERCENT + PERCENT_COMPARE_EPSILON:
        inst["pending_signal"] = None
        inst["armed"] = True
        _log("[SELL_SIGNAL_RESET] %s reason=rose_above_threshold_while_waiting" % _label(inst))
        return
    if gain >= SELL_THRESHOLD_PERCENT - PERCENT_COMPARE_EPSILON:
        return
    quantity = _available_for_sell(inst)
    if quantity is None:
        return
    inst["pending_signal"] = None
    _submit_sell(
        inst, pending["trigger_bid5"], pending["reason"], pending["trigger_event_time"]
    )


def _process_signal(inst):
    if inst["pre_close"] <= 0:
        return
    gain = _current_gain(inst)
    if gain is None:
        return
    if inst.get("pending_signal"):
        if gain > SELL_THRESHOLD_PERCENT + PERCENT_COMPARE_EPSILON:
            inst["pending_signal"] = None
            inst["armed"] = True
            _log("[SELL_SIGNAL_RESET] %s reason=rose_above_threshold_while_waiting" % _label(inst))
        else:
            _drain_pending_signal(inst)
        return
    if _has_active_order(inst) or _remaining_target(inst) <= 0:
        return
    if gain > SELL_THRESHOLD_PERCENT + PERCENT_COMPARE_EPSILON:
        if not inst["armed"]:
            inst["armed"] = True
            _log("[SELL_THRESHOLD_ARMED] %s gain=%.3f%% threshold=%.3f%% bid1=%.3f" % (
                _label(inst), gain, SELL_THRESHOLD_PERCENT, inst["last_quote"]["bid"]
            ))
        return
    if gain < SELL_THRESHOLD_PERCENT - PERCENT_COMPARE_EPSILON and inst["armed"]:
        _fire_signal(inst, "bid_below_threshold_after_prior_rise")


def _handle_quote(code, payload, subscription_token):
    inst = _INSTANCES.get(code)
    if inst is None or inst.get("subscription_tokens", {}).get("l2quote") is not subscription_token:
        return
    data = _quote_payload(code, payload)
    delay_ms, raw_event_time = _event_info(data)
    if delay_ms is None or delay_ms < 0 or delay_ms > MAX_L2QUOTE_DELAY_MS:
        inst["freshness_drops"] += 1
        now = _now()
        if now - inst["last_freshness_log_at"] >= 5.0:
            inst["last_freshness_log_at"] = now
            reason = "missing_event_time" if delay_ms is None else "stale_or_future_event"
            _log("[FRESHNESS_DROP] %s period=l2quote reason=%s delay_ms=%s event_time=%s drops=%d" % (
                _label(inst), reason, delay_ms, raw_event_time, inst["freshness_drops"]
            ))
        return
    event_ms = int(_dt.datetime.now().timestamp() * 1000) - delay_ms
    if inst.get("last_event_ms", 0) and event_ms < inst["last_event_ms"]:
        inst["freshness_drops"] += 1
        return
    values = _quote_values(data)
    if values["pre_close"] > 0:
        inst["pre_close"] = values["pre_close"]
    if values["bid"] <= 0 or inst["pre_close"] <= 0:
        return
    inst["last_quote"] = values
    inst["last_quote_at"] = _now()
    inst["last_event_ms"] = event_ms
    inst["last_event_time"] = raw_event_time
    _process_signal(inst)


def _subscribe(C, inst):
    global _SUB_SUCCESS, _SUB_FAILED
    if "l2quote" in inst["subscriptions"]:
        return
    token = object()
    inst["subscription_tokens"]["l2quote"] = token
    callback = lambda data, c=inst["code"], t=token: _handle_quote(c, data, t)
    try:
        sub_id = C.subscribe_quote(
            inst["code"], period="l2quote", dividend_type="follow",
            result_type="dict", callback=callback
        )
        if sub_id and sub_id > 0:
            inst["subscriptions"]["l2quote"] = sub_id
            _SUBSCRIPTIONS.append(sub_id)
            _SUB_SUCCESS += 1
            _log("[SUBSCRIBE] %s period=l2quote id=%s" % (_label(inst), sub_id))
        else:
            inst["subscription_tokens"].pop("l2quote", None)
            _SUB_FAILED += 1
            _log("[SUBSCRIBE_FAILED] %s period=l2quote return=%r" % (_label(inst), sub_id))
    except Exception as exc:
        inst["subscription_tokens"].pop("l2quote", None)
        _SUB_FAILED += 1
        _log("[SUBSCRIBE_FAILED] %s period=l2quote error=%r" % (_label(inst), exc))


def _load_instrument_detail(C, inst):
    getter = getattr(C, "get_instrument_detail", None)
    if not callable(getter):
        return
    try:
        detail = getter(inst["code"])
    except Exception as exc:
        _log("[INSTRUMENT_DETAIL_FAILED] %s error=%r" % (_label(inst), exc))
        return
    name = _field(detail, "InstrumentName", "instrument_name", "name")
    if name:
        inst["nick"] = str(name).strip() or inst["code"]
    pre_close = _safe_float(_field(detail, "PreClose", "lastClose", "preClose", "pre_close"))
    if pre_close > 0:
        inst["pre_close"] = pre_close


def _plan_rows():
    today = _dt.datetime.now().strftime("%Y%m%d")
    if POOL_TRADE_DATE != today:
        raise ValueError("pool_date_mismatch configured=%s current=%s" % (POOL_TRADE_DATE, today))
    if not SELL_POOL:
        raise ValueError("sell_pool_empty; configure (symbol, target_sell_quantity) rows")
    plans = []
    seen = set()
    for row_no, row in enumerate(SELL_POOL, 1):
        if not isinstance(row, (list, tuple)) or len(row) != 2:
            raise ValueError("invalid_sell_pool_row=%d" % row_no)
        code = _stock_code(row[0])
        try:
            quantity = int(float(row[1]))
        except (TypeError, ValueError, OverflowError):
            quantity = 0
        if not code or quantity <= 0 or code in seen:
            raise ValueError("invalid_or_duplicate_sell_pool_row=%d code=%s" % (row_no, code))
        seen.add(code)
        plans.append((code, quantity))
    return plans


def _position_refresh_timer(ContextInfo):
    _refresh_positions()


def _schedule_position_refresh(C):
    global _POSITION_REFRESH_TIMER
    if not ENABLE_LIVE_ORDERS:
        return
    scheduler = getattr(C, "schedule_run", None)
    if not callable(scheduler):
        _log("[POSITION_REFRESH_FAILED] reason=schedule_run_unavailable")
        return
    try:
        _POSITION_REFRESH_TIMER = scheduler(
            _position_refresh_timer,
            _dt.datetime.now() + _dt.timedelta(seconds=POSITION_REFRESH_INTERVAL_SECONDS),
            repeat_times=-1,
            interval=_dt.timedelta(seconds=POSITION_REFRESH_INTERVAL_SECONDS),
            name="sell_below_x_percent_position_refresh",
        )
        _log("[POSITION_REFRESH_SCHEDULED] interval=%.1fs id=%s" % (
            POSITION_REFRESH_INTERVAL_SECONDS, _POSITION_REFRESH_TIMER
        ))
    except Exception as exc:
        _log("[POSITION_REFRESH_FAILED] error=%r" % (exc,))


def _summary():
    _log("[SUMMARY][overview] date=%s threshold=%.3f%% stocks=%d subscriptions=%d subscribe_ok=%d subscribe_failed=%d live=%s freshness_drop=%d" % (
        POOL_TRADE_DATE, SELL_THRESHOLD_PERCENT, len(_INSTANCES), len(_SUBSCRIPTIONS),
        _SUB_SUCCESS, _SUB_FAILED, ENABLE_LIVE_ORDERS,
        sum(inst["freshness_drops"] for inst in _INSTANCES.values())
    ))
    for inst in sorted(_INSTANCES.values(), key=lambda item: item["code"]):
        gain = _current_gain(inst)
        available = _POSITION_CACHE["available"].get(inst["code"], 0) if _position_cache_valid() else "-"
        _log("[SUMMARY][stock] %s state=%s gain=%s%% bid1=%.3f bid5=%.3f pre_close=%.3f target=%d traded=%d available=%s event_time=%s" % (
            _label(inst),
            "PENDING" if inst.get("pending_signal") else ("ARMED" if inst["armed"] else "WAIT_RISE"),
            "-" if gain is None else "%.3f" % gain,
            inst.get("last_quote", {}).get("bid", 0.0),
            inst.get("last_quote", {}).get("bid5", 0.0), inst["pre_close"],
            inst["sell_quantity"],
            sum(order.get("traded_quantity", 0) for order in inst["orders"]),
            available, inst.get("last_event_time", "-"),
        ))
        for order in inst["orders"]:
            _log("[SUMMARY][order] %s id=%s status=%s qty=%d traded=%d price=%.3f" % (
                _label(inst), order.get("order_id") or "-", order.get("status"),
                order.get("quantity", 0), order.get("traded_quantity", 0), order.get("price", 0.0)
            ))


def init(ContextInfo):
    global _C, _SUB_SUCCESS, _SUB_FAILED, _LAST_SUMMARY
    _C = ContextInfo
    _SUBSCRIPTIONS[:] = []
    _INSTANCES.clear()
    _POSITION_CACHE["updated_at"] = 0.0
    _POSITION_CACHE["available"] = {}
    _SUB_SUCCESS = 0
    _SUB_FAILED = 0
    try:
        plans = _plan_rows()
    except Exception as exc:
        _log("[ABORT] reason=invalid_plan error=%r" % (exc,))
        return
    if ENABLE_LIVE_ORDERS and ACCOUNT_ID:
        setter = getattr(ContextInfo, "set_account", None)
        if callable(setter):
            setter(ACCOUNT_ID, ACCOUNT_TYPE)
    for code, quantity in plans:
        inst = _new_instance(code, quantity)
        _INSTANCES[code] = inst
        _load_instrument_detail(ContextInfo, inst)
        _log("[STOCK_POOL] %s target_sell_quantity=%d" % (_label(inst), quantity))
    _refresh_positions()
    for inst in _INSTANCES.values():
        _subscribe(ContextInfo, inst)
    _schedule_position_refresh(ContextInfo)
    _LAST_SUMMARY = _now()
    _log("[INIT] date=%s threshold=%.3f%% live=%s account_configured=%s stocks=%d max_l2quote_delay_ms=%d" % (
        POOL_TRADE_DATE, SELL_THRESHOLD_PERCENT, ENABLE_LIVE_ORDERS,
        bool(ACCOUNT_ID), len(_INSTANCES), MAX_L2QUOTE_DELAY_MS
    ))


def handlebar(ContextInfo):
    global _LAST_SUMMARY
    is_last_bar = getattr(ContextInfo, "is_last_bar", None)
    if callable(is_last_bar) and not is_last_bar():
        return
    _refresh_positions()
    if _now() - _LAST_SUMMARY >= SUMMARY_INTERVAL_SECONDS:
        _summary()
        _LAST_SUMMARY = _now()


def _callback_identity(info):
    token = str(_field(
        info, "m_strRemark", "m_strUserOrderID", "m_strUserOrderId", "userOrderId",
        "user_order_id", "order_remark", "orderRemark", "remark"
    ) or "").strip()
    order_id = str(_field(
        info, "m_strOrderID", "m_nOrderID", "m_strOrderSysID", "orderID", "order_id", "orderId"
    ) or "").strip()
    return token, order_id


def _order_fields(info):
    token, order_id = _callback_identity(info)
    code = str(_field(info, "m_strInstrumentID", "stockCode", "stock_code", "code") or "").strip().upper()
    exchange = str(_field(info, "m_strExchangeID", "exchangeID", "exchange_id") or "").strip().upper()
    if code and "." not in code and exchange:
        exchange = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}.get(exchange, exchange)
        code = "%s.%s" % (code, exchange)
    return {
        "token": token,
        "order_id": order_id,
        "code": _stock_code(code),
        "deal_id": str(_field(info, "m_strTradeID", "m_strDealID", "tradeID", "dealID", "tradedID", "traded_id") or "").strip(),
        "status": _field(info, "m_nOrderStatus", "m_strOrderStatus", "status", "order_status"),
        "message": _field(info, "m_strStatusMsg", "m_strErrorMsg", "status_msg", "error_msg", "message"),
        "quantity": int(_safe_float(_field(info, "m_nVolumeTotalOriginal", "m_nVolumeTotal", "orderVolume", "order_volume", "totalVolume", "quantity"))),
        "traded": int(_safe_float(_field(info, "m_nVolumeTraded", "tradedVolume", "traded_volume", "volumeTraded", "deal_volume"))),
        "deal_volume": int(_safe_float(_field(info, "m_nVolume", "m_nTradeVolume", "deal_volume", "m_nVolumeTraded", "tradedVolume", "traded_volume", "volume"))),
        "price": _safe_float(_field(info, "m_dPrice", "price", "order_price", "traded_price")),
    }


def _find_order(inst, item):
    matches = []
    for order in inst["orders"]:
        if item.get("code") and item["code"] != inst["code"]:
            continue
        if item.get("order_id") and order.get("order_id"):
            if item["order_id"] == order["order_id"]:
                matches.append(order)
            continue
        if item.get("token") and order.get("token"):
            if item["token"] == order["token"]:
                matches.append(order)
            continue
        if not _order_active(order):
            continue
        if item.get("price", 0) > 0 and abs(item["price"] - order["price"]) > 0.005:
            continue
        if item.get("quantity", 0) > 0 and item["quantity"] != order["quantity"]:
            continue
        matches.append(order)
    return matches[0] if len(matches) == 1 else None


def _is_cancel_status(status, message):
    value = str(status or "").lower()
    text = str(message or "").lower()
    return value in ("5", "6", "53", "54", "canceled", "cancelled", "cancel") or any(
        marker in text for marker in ("\u64a4\u5355", "\u5e9f\u5355", "cancel")
    )


def _is_rejected_status(status, message):
    value = str(status or "").lower()
    text = str(message or "").lower()
    return value in ("57", "rejected", "reject", "junk", "invalid", "error") or any(
        marker in text for marker in (
            "\u62d2", "\u5e9f", "\u5931\u8d25", "\u4e0d\u8db3", "reject", "invalid", "error"
        )
    )


def _bind_order_id(inst, order, order_id):
    order_id = str(order_id or "").strip()
    if not order_id or order_id in ("0", "-1"):
        return False
    order["order_id"] = order_id
    if order["status"] == ORDER_SUBMITTING:
        order["status"] = ORDER_ACTIVE
    pending = order.pop("pending_update", None)
    if pending:
        _apply_order_update(inst, order, pending)
    pending_deals = order.pop("pending_deal_infos", [])
    for item in pending_deals:
        _apply_deal_update(inst, order, item)
    return True


def _apply_order_update(inst, order, item):
    if item.get("order_id") and not order.get("order_id"):
        order["order_id"] = item["order_id"]
    order["order_reported_traded_quantity"] = max(
        order.get("order_reported_traded_quantity", 0), item.get("traded", 0)
    )
    order["traded_quantity"] = max(
        order.get("order_reported_traded_quantity", 0), order.get("deal_traded_quantity", 0)
    )
    order["status_raw"] = item.get("status")
    status = str(item.get("status") or "").lower()
    if order["quantity"] > 0 and order["traded_quantity"] >= order["quantity"] or status in ("56", "filled", "succeeded"):
        order["status"] = ORDER_FILLED
    elif _is_rejected_status(item.get("status"), item.get("message")):
        order["status"] = ORDER_REJECTED
    elif _is_cancel_status(item.get("status"), item.get("message")):
        order["status"] = ORDER_CANCELED
    elif order["traded_quantity"] > 0:
        order["status"] = ORDER_PARTIAL
    else:
        order["status"] = ORDER_ACTIVE
    _log("[ORDER_UPDATE] %s id=%s status=%s traded=%d/%d message=%s" % (
        _label(inst), order.get("order_id", ""), order["status"],
        order["traded_quantity"], order["quantity"], item.get("message", "")
    ))


def _apply_deal_update(inst, order, item):
    if item.get("order_id") and not order.get("order_id"):
        order["order_id"] = item["order_id"]
    deal_id = item.get("deal_id")
    if deal_id and deal_id in inst["seen_deal_ids"]:
        return
    if deal_id:
        inst["seen_deal_ids"].add(deal_id)
    volume = max(0, int(item.get("deal_volume", 0)))
    if volume <= 0:
        return
    order["deal_traded_quantity"] = order.get("deal_traded_quantity", 0) + volume
    order["traded_quantity"] = max(
        order.get("order_reported_traded_quantity", 0), order["deal_traded_quantity"]
    )
    if order["quantity"] > 0 and order["traded_quantity"] >= order["quantity"]:
        order["status"] = ORDER_FILLED
    else:
        order["status"] = ORDER_PARTIAL
    _log("[DEAL] %s id=%s deal_id=%s volume=%d traded=%d/%d price=%.3f" % (
        _label(inst), order.get("order_id", ""), deal_id or "-", volume,
        order["traded_quantity"], order["quantity"], item.get("price", 0.0)
    ))


def order_callback(ContextInfo, orderInfo):
    item = _order_fields(orderInfo)
    inst = _INSTANCES.get(item.get("code"))
    order = _find_order(inst, item) if inst else None
    if order is None:
        _log("[ORDER_CALLBACK_UNMATCHED] id=%s token=%s code=%s" % (
            item.get("order_id", ""), item.get("token", ""), item.get("code", "")
        ))
        return
    _apply_order_update(inst, order, item)


def deal_callback(ContextInfo, dealInfo):
    item = _order_fields(dealInfo)
    inst = _INSTANCES.get(item.get("code"))
    order = _find_order(inst, item) if inst else None
    if order is not None:
        _apply_deal_update(inst, order, item)
        return
    pending = [
        order for order in inst.get("orders", [])
        if order.get("status") in (ORDER_SUBMITTING, ORDER_UNKNOWN)
    ] if inst else []
    if inst is not None and len(pending) == 1:
        pending[0].setdefault("pending_deal_infos", []).append(item)
        _log("[DEAL_PENDING] %s order_id=%s deal_id=%s" % (
            _label(inst), item.get("order_id", ""), item.get("deal_id", "")
        ))
        return
    _log("[DEAL_UNMATCHED] id=%s token=%s code=%s" % (
        item.get("order_id", ""), item.get("token", ""), item.get("code", "")
    ))


def stop(ContextInfo):
    global _POSITION_REFRESH_TIMER
    if _POSITION_REFRESH_TIMER is not None:
        try:
            ContextInfo.cancel_schedule_run(_POSITION_REFRESH_TIMER)
        except Exception:
            pass
        _POSITION_REFRESH_TIMER = None
    for sub_id in list(_SUBSCRIPTIONS):
        try:
            ContextInfo.unsubscribe_quote(sub_id)
        except Exception:
            pass
    _SUBSCRIPTIONS[:] = []
    for inst in _INSTANCES.values():
        inst["subscriptions"].clear()
        inst["subscription_tokens"].clear()
        _log("[STOP] %s active_order=%s" % (_label(inst), _has_active_order(inst)))


__all__ = ["init", "handlebar", "stop", "order_callback", "deal_callback"]
