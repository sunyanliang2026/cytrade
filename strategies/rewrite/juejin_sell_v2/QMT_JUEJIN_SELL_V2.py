# coding: utf-8
"""大 QMT 原生 Python 卖出策略（Juejin Sell V2，独立全新实现）。

核心设计：
- 仅订阅 l2quote 实时行情，启动时使用 get_instrument_detail 与 get_full_tick 预填基础信息。
- 严格区分集合竞价、静默/午休、连续竞价时段，并执行 2 秒新鲜度与同股乱序过滤。
- 信号决策（SignalEngine）与委托/持仓执行（BrokerAdapter / OrderTicket）彻底解耦。
- 默认开启实盘开关（ENABLE_LIVE_ORDERS = True，账号 32011276），但默认空池保护。
- 全程控制台 print 日志，不读写外部 CSV 或本地文件；兼容 QMT Python 3.6.8。
"""

import datetime as _dt
import math
import re
import time
import uuid


# ============================= 运营配置区 =============================
ENABLE_LIVE_ORDERS = True
ACCOUNT_ID = "32011276"
ACCOUNT_TYPE = "stock"
STRATEGY_NAME = "juejin_sell_v2"

# 大 QMT 原生下单常量（本机 xtconstant.py 已核对）
OP_TYPE_SELL = 24
ORDER_TYPE_LIMIT = 1101
PRICE_TYPE_LIMIT = 11
QUICK_TRADE = 2

# 每日交易池：运行前同时更新交易日和股票列表；格式为 (代码, exp, 计划卖出股数)
POOL_TRADE_DATE = ""
SELL_POOL = ()

# 时效与执行保护参数
MAX_QUOTE_DELAY_MS = 2000
FUTURE_EVENT_TOLERANCE_MS = 1000
FRESHNESS_LOG_INTERVAL_SECONDS = 10.0
POSITION_CACHE_MAX_AGE_SECONDS = 6.0
POSITION_REFRESH_INTERVAL_SECONDS = 2.0
PENDING_SIGNAL_MAX_AGE_SECONDS = 5.0
SIGNAL_RECHECK_DELAY_SECONDS = 0.1
CANCEL_WAIT_SECONDS = 2.0
CANCEL_RETRY_INTERVAL_SECONDS = 0.5
CANCEL_MAX_ATTEMPTS = 3
ORDER_ACK_TIMEOUT_SECONDS = 8.0
SUMMARY_INTERVAL_SECONDS = 300.0

# 策略规则阈值（与原 Juejin 卖出规则保持一致）
LIMIT_UP_CONFIRM_AMOUNT = 120000000.0
LIMIT_UP_WEAK_AMOUNT = 100000000.0
LIMIT_UP_WEAK_REDUCE_AMOUNT = 25000000.0
LIMIT_UP_LARGE_AMOUNT = 160000000.0
LIMIT_UP_LARGE_REDUCE_AMOUNT = 80000000.0
LIMIT_DOWN_CLEAR_AMOUNT = 50000000.0
LIMIT_OPEN_GRACE_SECONDS = 60.0
LIMIT_OPEN_RECOVERY_SECONDS = 300.0
LIMIT_OPEN_SELL_CUTOFF_SECONDS = 14 * 3600 + 56 * 60

WEAK_ENTER_RATIO = 0.9815         # 买一低于昨收 -1.85% 进入弱势
WEAK_FAIL_LOW_RATIO = 0.9715      # 弱势反弹失败要求日内最低价低于昨收 -2.85%
WEAK_FAIL_REMAINDER_RATIO = 1.04  # 弱势反弹失败超额可卖部分挂单价（昨收 +4%）

# 信号状态常量
FLAG_NORMAL = 0
FLAG_AUCTION_UNDER_EXP = 1
FLAG_WEAK = -3
FLAG_REBOUND = 5
FLAG_STRONG = 7
FLAG_LIMIT_UP = 10
FLAG_LIMIT_DOWN_CLEAR = 99
FLAG_SELL_DONE = -9

# 订单生命周期状态
ORDER_SUBMITTING = "SUBMITTING"
ORDER_ACTIVE = "ACTIVE"
ORDER_PARTIAL = "PARTIAL"
ORDER_CANCEL_REQUESTED = "CANCEL_REQUESTED"
ORDER_CANCELED = "CANCELED"
ORDER_FILLED = "FILLED"
ORDER_REJECTED = "REJECTED"
ORDER_UNKNOWN = "UNKNOWN"
ORDER_SIMULATED = "SIMULATED"

ACTIVE_ORDER_STATUSES = frozenset((
    ORDER_SUBMITTING,
    ORDER_ACTIVE,
    ORDER_PARTIAL,
    ORDER_CANCEL_REQUESTED,
    ORDER_UNKNOWN,
))
TERMINAL_ORDER_STATUSES = frozenset((
    ORDER_CANCELED,
    ORDER_FILLED,
    ORDER_REJECTED,
    ORDER_SIMULATED,
))

FLAG_LABELS = {
    FLAG_NORMAL: "正常",
    FLAG_AUCTION_UNDER_EXP: "竞价不及预期",
    FLAG_WEAK: "弱势",
    FLAG_REBOUND: "弱势反弹",
    FLAG_STRONG: "强势",
    FLAG_LIMIT_UP: "涨停确认",
    FLAG_LIMIT_DOWN_CLEAR: "跌停清仓",
    FLAG_SELL_DONE: "本轮已卖",
}

ORDER_STATUS_LABELS = {
    ORDER_SUBMITTING: "提交中",
    ORDER_ACTIVE: "已报活动",
    ORDER_PARTIAL: "部分成交",
    ORDER_CANCEL_REQUESTED: "撤单中",
    ORDER_CANCELED: "已撤单",
    ORDER_FILLED: "全部成交",
    ORDER_REJECTED: "已废单",
    ORDER_UNKNOWN: "状态未知",
    ORDER_SIMULATED: "模拟成交",
}

ACTION_LABELS = {
    "auction_under_expectation": "竞价不及预期",
    "early_under_expectation": "早盘不及预期",
    "weak_rebound_primary": "弱势反弹失败主单",
    "weak_rebound_remainder": "弱势反弹失败余量单",
    "limit_down_clear": "跌停清仓",
    "flag5_high_pullback": "反弹高点回落破5%",
    "flag5_break3": "反弹跌破3%",
    "flag7_break7_after_high": "强势冲高8.5%破7%",
    "flag7_high_pullback_25": "强势高点回落2.5%",
    "flag7_morning_take_profit": "强势早盘破6.5%",
    "limit_open_first_sell": "涨停开板首卖",
    "limit_open_second_sell": "涨停开板破3%二卖",
}

# 时段边界（秒）
AUCTION_START_S = 9 * 3600 + 15 * 60
AUCTION_SELL_START_S = 9 * 3600 + 24 * 60 + 56
AUCTION_END_S = 9 * 3600 + 25 * 60
AM_START_S = 9 * 3600 + 30 * 60
AM_END_S = 11 * 3600 + 30 * 60
PM_START_S = 13 * 3600
PM_END_S = 14 * 3600 + 57 * 60
EARLY_CUTOFF_S = 9 * 3600 + 31 * 60
WEAK_REBOUND_MIN_S = 9 * 3600 + 33 * 60
LIMIT_GRACE_CUTOFF_S = 9 * 3600 + 40 * 60

_STOCK_CODE_RE = re.compile(
    r"(?<![A-Za-z0-9_])(\d{6}\.(?:SH|SZ|BJ))(?![A-Za-z0-9_])", re.IGNORECASE
)


# ============================= 通用基础工具 =============================
def _monotonic():
    return time.monotonic()


def _wall_now():
    return _dt.datetime.now()


def _safe_float(value):
    try:
        num = float(value)
        if math.isfinite(num) and num > 0.0:
            return num
    except (TypeError, ValueError, OverflowError):
        pass
    return 0.0


def _safe_int(value):
    try:
        num = float(value)
        if math.isfinite(num):
            return int(num)
    except (TypeError, ValueError, OverflowError):
        pass
    return 0


def _field(source, *names):
    if source is None:
        return None
    if isinstance(source, dict):
        for name in names:
            val = source.get(name)
            if val not in (None, ""):
                return val
        return None
    for name in names:
        try:
            val = getattr(source, name)
        except Exception:
            continue
        if val not in (None, ""):
            return val
    return None


def _first_item(value):
    if isinstance(value, (list, tuple)):
        return value[0] if value else None
    return value


def normalize_stock_code(raw):
    text = str(raw or "").strip().upper()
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
    elif digits.startswith(("4", "8", "92")):
        market = "BJ"
    else:
        market = "SZ"
    return "%s.%s" % (digits, market)


def price_equal(left, right):
    return bool(left > 0.0 and right > 0.0 and abs(float(left) - float(right)) <= 0.005)


def infer_limit_ratio(code):
    digits = str(code or "").split(".", 1)[0]
    if digits.startswith(("300", "301", "688", "689")):
        return 0.20
    if digits.startswith(("4", "8", "92")):
        return 0.30
    return 0.10


def clamp_limit_price(raw_price, limit_down, limit_up):
    price = round(float(raw_price), 2)
    if limit_down > 0.0 and price < limit_down:
        price = round(float(limit_down), 2)
    if limit_up > 0.0 and price > limit_up:
        price = round(float(limit_up), 2)
    return round(price, 2)


def parse_event_epoch_ms(value):
    """解析带绝对日期与毫秒精度的行情时间戳，返回 epoch 毫秒；否则返回 None。"""
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        try:
            return int(round(value.timestamp() * 1000.0))
        except Exception:
            return None
    text = str(value).strip()
    if not text:
        return None
    whole, dot, frac = text.partition(".")
    digits = "".join(ch for ch in whole if ch.isdigit())
    frac_digits = "".join(ch for ch in frac if ch.isdigit()) if dot else ""
    try:
        if len(digits) == 13:
            return int(digits)
        if len(digits) == 10 and frac_digits:
            millis = int((frac_digits + "000")[:3])
            return int(digits) * 1000 + millis
        if len(digits) >= 14 and digits.startswith("20"):
            extra = digits[14:] + frac_digits
            if not extra:
                return None
            stamp = _dt.datetime.strptime(digits[:14], "%Y%m%d%H%M%S")
            millis = int((extra + "000")[:3])
            return int(stamp.timestamp() * 1000) + millis
    except (ValueError, OSError, OverflowError):
        return None
    return None


def epoch_ms_to_session_seconds(epoch_ms):
    dt = _dt.datetime.fromtimestamp(epoch_ms / 1000.0)
    return (
        dt.hour * 3600.0
        + dt.minute * 60.0
        + dt.second
        + dt.microsecond / 1000000.0
    )


def epoch_ms_to_hms_label(epoch_ms):
    dt = _dt.datetime.fromtimestamp(epoch_ms / 1000.0)
    return dt.strftime("%H:%M:%S.%f")[:-3]


def is_auction_session(seconds):
    return seconds is not None and AUCTION_START_S <= seconds < AUCTION_END_S


def is_continuous_session(seconds):
    if seconds is None:
        return False
    return (AM_START_S <= seconds <= AM_END_S) or (PM_START_S <= seconds <= PM_END_S)


def is_before_limit_open_cutoff(event_seconds):
    if event_seconds is None or event_seconds >= LIMIT_OPEN_SELL_CUTOFF_SECONDS:
        return False
    now = _wall_now()
    wall_seconds = (
        now.hour * 3600.0 + now.minute * 60.0 + now.second + now.microsecond / 1000000.0
    )
    return wall_seconds < LIMIT_OPEN_SELL_CUTOFF_SECONDS


def format_price(value):
    val = _safe_float(value)
    return "%.3f" % val if val > 0.0 else "-"


# ============================= 核心领域模型 =============================
class QuoteSnapshot(object):
    """规范化后的单条 L2 盘口快照。"""

    def __init__(self, event_ms, session_seconds, event_label, delay_ms,
                 bid, bid_volume, ask, ask_volume, last,
                 open_price, high, low, pre_close, limit_up, limit_down):
        self.event_ms = event_ms
        self.session_seconds = session_seconds
        self.event_label = event_label
        self.delay_ms = delay_ms
        self.bid = bid
        self.bid_volume = bid_volume
        self.ask = ask
        self.ask_volume = ask_volume
        self.last = last
        self.open_price = open_price
        self.high = high
        self.low = low
        self.pre_close = pre_close
        self.limit_up = limit_up
        self.limit_down = limit_down

    @property
    def bid_amount(self):
        return float(self.bid) * float(self.bid_volume) * 100.0

    @property
    def ask_amount(self):
        return float(self.ask) * float(self.ask_volume) * 100.0


class SellIntent(object):
    """策略规则层输出的卖出意图（纯数据，不直接触发交易接口）。"""

    def __init__(self, action, reason, price_mode, qty_mode="target",
                 next_flag=None, next_flag_reason="", set_exp=None,
                 mark_limit_open_first=False, mark_limit_open_second=False):
        self.action = action
        self.reason = reason
        self.price_mode = price_mode
        self.qty_mode = qty_mode
        self.next_flag = next_flag
        self.next_flag_reason = next_flag_reason
        self.set_exp = set_exp
        self.mark_limit_open_first = mark_limit_open_first
        self.mark_limit_open_second = mark_limit_open_second


class PendingIntent(object):
    """因等待旧单撤单或等待有效持仓缓存而暂存的卖出意图。"""

    def __init__(self, intent, initial_price, created_at, wait_cancel):
        self.intent = intent
        self.initial_price = initial_price
        self.created_at = created_at
        self.expires_at = created_at + PENDING_SIGNAL_MAX_AGE_SECONDS
        self.cancel_deadline = created_at + CANCEL_WAIT_SECONDS if wait_cancel else None


class OrderTicket(object):
    """强状态机的单笔卖出委托记录。"""

    def __init__(self, code, action, reason, price, quantity, token, created_at):
        self.code = code
        self.action = action
        self.reason = reason
        self.price = float(price)
        self.quantity = int(quantity)
        self.token = token
        self.order_id = ""
        self.status = ORDER_SUBMITTING
        self.status_raw = ""
        self.order_reported_traded = 0
        self.deal_traded = 0
        self.traded_quantity = 0
        self.created_at = created_at
        self.pending_cancel_reason = ""
        self.cancel_attempts = 0
        self.last_cancel_attempt_at = 0.0
        self.pending_deals = []

    def is_active(self):
        return self.status in ACTIVE_ORDER_STATUSES

    def is_terminal(self):
        return self.status in TERMINAL_ORDER_STATUSES

    def sync_traded_quantity(self):
        self.traded_quantity = max(self.order_reported_traded, self.deal_traded)

    def bind_order_id(self, order_id):
        cleaned = str(order_id or "").strip()
        if not cleaned or cleaned in ("0", "-1"):
            return False
        newly_bound = not self.order_id
        self.order_id = cleaned
        if self.status == ORDER_SUBMITTING:
            self.status = ORDER_ACTIVE
        return newly_bound


class StockContext(object):
    """单只股票的行情缓存、策略状态与订单集合。"""

    def __init__(self, code, exp, sell_quantity):
        self.code = code
        self.nick = code
        self.exp = int(exp)
        self.sell_quantity = int(sell_quantity)

        # 当日基准价格
        self.pre_close = 0.0
        self.limit_up = 0.0
        self.limit_down = 0.0

        # 连续竞价日内统计（集合竞价绝不写入）
        self.open_price = 0.0
        self.day_high = 0.0
        self.day_low = 0.0

        # 策略状态机字段
        self.flag = FLAG_NORMAL
        self.limit_up_confirmed_at = None
        self.limit_open_started_at = None
        self.limit_open_recovered = False
        self.limit_open_first_done = False
        self.limit_open_second_done = False
        self.prev_bid = 0.0
        self.prev_limit_up_amount = 0.0
        self.flag7_monitor_state = None

        # 最近有效 L2 快照与新鲜度统计
        self.last_quote = None
        self.last_quote_monotonic = 0.0
        self.last_event_ms = 0
        self.freshness_drops = 0
        self.last_freshness_log_at = 0.0

        # 订单与挂起意图
        self.orders = []
        self.submitted_actions = set()
        self.seen_deal_ids = set()
        self.pending_intent = None

        # 订阅状态（仅 l2quote）
        self.l2quote_sub_id = None
        self.l2quote_token = None
        self.l2quote_disabled = False

    def label(self):
        name = self.nick if (self.nick and self.nick != self.code) else "未知"
        return "%s(%s)" % (self.code, name)

    def traded_total(self):
        return sum(order.traded_quantity for order in self.orders)

    def remaining_target(self):
        return max(0, self.sell_quantity - self.traded_total())

    def active_orders(self):
        return [order for order in self.orders if order.is_active()]

    def has_active_orders(self):
        return any(order.is_active() for order in self.orders)

    def action_consumed(self, action):
        if action in self.submitted_actions:
            return True
        if self.pending_intent and self.pending_intent.intent.action == action:
            return True
        return False


# ============================= 策略规则引擎 =============================
class SignalEngine(object):
    """纯规则判断与状态转移引擎（不直接调用 QMT 下单/持仓接口）。"""

    def __init__(self, logger):
        self._log = logger

    def set_flag(self, stock, new_flag, reason):
        if stock.flag == new_flag:
            return
        old_flag = stock.flag
        stock.flag = new_flag
        self._log(
            "[STATUS] %s flag=%s(%s)->%s(%s) reason=%s"
            % (
                stock.label(),
                old_flag,
                FLAG_LABELS.get(old_flag, str(old_flag)),
                new_flag,
                FLAG_LABELS.get(new_flag, str(new_flag)),
                reason,
            )
        )

    def update_reference_prices(self, stock, pre_close, limit_up, limit_down):
        if pre_close > 0.0:
            stock.pre_close = pre_close
        if limit_up > 0.0:
            stock.limit_up = limit_up
        if limit_down > 0.0:
            stock.limit_down = limit_down
        if stock.pre_close > 0.0:
            ratio = infer_limit_ratio(stock.code)
            if stock.limit_up <= 0.0:
                stock.limit_up = round(stock.pre_close * (1.0 + ratio), 2)
            if stock.limit_down <= 0.0:
                stock.limit_down = round(stock.pre_close * (1.0 - ratio), 2)

    def update_continuous_extremes(self, stock, quote):
        """仅在连续竞价期间更新开盘价和日内高低点，杜绝集合竞价虚拟价污染。"""
        if quote.open_price > 0.0 and stock.open_price <= 0.0:
            stock.open_price = quote.open_price
        high_candidates = [v for v in (quote.high, quote.last, quote.bid) if v > 0.0]
        if high_candidates:
            stock.day_high = max(stock.day_high, max(high_candidates))
        low_candidates = [v for v in (quote.low, quote.last, quote.bid) if v > 0.0]
        if low_candidates:
            low_min = min(low_candidates)
            stock.day_low = low_min if stock.day_low <= 0.0 else min(stock.day_low, low_min)

    def compute_price(self, stock, quote, price_mode):
        if price_mode == "limit_down":
            return clamp_limit_price(stock.limit_down, stock.limit_down, stock.limit_up)
        if price_mode == "pre_close_104":
            return clamp_limit_price(
                stock.pre_close * WEAK_FAIL_REMAINDER_RATIO,
                stock.limit_down,
                stock.limit_up,
            )
        bid = quote.bid if quote is not None else 0.0
        if bid <= 0.0:
            return 0.0
        if price_mode == "bid_985_plus_001":
            raw = round(bid * 0.985, 2) + 0.01
        elif price_mode == "bid_982":
            raw = round(bid * 0.982, 2)
        else:
            raw = round(bid * 0.99, 2)
        return clamp_limit_price(raw, stock.limit_down, stock.limit_up)

    def evaluate(self, stock, quote, now_mono):
        """对单条新鲜 L2 快照执行规则评估，返回要排队执行的 SellIntent 列表。"""
        if stock.pre_close <= 0.0 or stock.limit_up <= 0.0 or stock.limit_down <= 0.0:
            return []

        sec = quote.session_seconds
        intents = []

        # 1. 集合竞价阶段：仅评估竞价不及预期，不污染日内高低点
        if is_auction_session(sec):
            if stock.remaining_target() > 0 and quote.bid > 0.0:
                intent = self._eval_auction(stock, quote, sec)
                if intent is not None:
                    intents.append(intent)
            return intents

        # 2. 非连续竞价（09:25–09:30 静默期、11:30–13:00 午休、14:57 后）：直接跳过
        if not is_continuous_session(sec):
            return []

        # 连续竞价：更新开盘价与日内高低点
        self.update_continuous_extremes(stock, quote)

        # 3. 跌停清仓规则：封死跌停时买一为 0，必须放在 bid > 0 守卫之前！
        ld_intent = self._eval_limit_down_clear(stock, quote)
        if ld_intent is not None:
            intents.append(ld_intent)

        # 其余盘中规则均依赖有效买一价与剩余目标卖出量
        if quote.bid <= 0.0:
            return intents

        if stock.remaining_target() <= 0:
            self._finish_quote(stock, quote)
            return intents

        first_done_before_tick = stock.limit_open_first_done

        # 4. 早盘不及预期（09:30–09:31）
        early = self._eval_early_under_exp(stock, quote, sec)
        if early is not None:
            intents.append(early)

        # 5. 涨停确认 / 真正回封清除 5 分钟开板计时
        self._update_limit_up_confirmation(stock, quote, now_mono)

        # 6. 标记弱势（flag=-3）
        self._update_weak_state(stock, quote)

        # 7. 弱势反弹失败（flag=-3 拆单）
        weak_fail = self._eval_weak_rebound_failure(stock, quote, sec)
        if weak_fail is not None:
            intents.append(weak_fail)

        # 8. flag=5 反弹失败
        f5 = self._eval_flag_five(stock, quote, sec)
        if f5 is not None:
            intents.append(f5)

        # 9. flag=7 强势卖出
        f7 = self._eval_flag_seven(stock, quote, sec)
        if f7 is not None:
            intents.append(f7)

        # 10. 涨停开板首卖与开板计时
        first_open = self._eval_limit_up_open(stock, quote, sec, now_mono)
        if first_open is not None:
            intents.append(first_open)

        # 11. 涨停开板后跌破 +3% 第二笔
        second_open = self._eval_limit_open_second_sell(
            stock, quote, first_done_before_tick, sec
        )
        if second_open is not None:
            intents.append(second_open)

        # 12. 开板超 5 分钟未回封恢复普通状态
        self._check_limit_open_recovery(stock, quote, now_mono)

        # 13. 更新强势 / 弱势反弹状态
        self._update_price_flags(stock, quote)
        self._log_flag7_monitor(stock, quote)

        # 14. 推进前值
        self._finish_quote(stock, quote)
        return intents

    def is_intent_still_valid(self, stock, quote, intent, now_mono):
        """延迟超过 0.1 秒后按最新新鲜 L2 行情重验信号是否仍然成立。"""
        if quote is None or now_mono - stock.last_quote_monotonic > PENDING_SIGNAL_MAX_AGE_SECONDS:
            return False
        sec = quote.session_seconds
        action = intent.action

        if action == "auction_under_expectation":
            return (
                sec is not None
                and AUCTION_SELL_START_S <= sec < AUCTION_END_S
                and stock.exp == 1
                and quote.bid > 0.0
                and stock.pre_close * 0.94 < quote.bid < stock.pre_close * 0.995
            )

        if not is_continuous_session(sec):
            return False

        # 跌停清仓允许 bid == 0
        if action == "limit_down_clear":
            return (
                stock.flag != FLAG_LIMIT_DOWN_CLEAR
                and stock.open_price > stock.pre_close * 0.91
                and price_equal(quote.ask, stock.limit_down)
                and quote.ask_amount > LIMIT_DOWN_CLEAR_AMOUNT
            )

        if quote.bid <= 0.0:
            return False

        if action in ("limit_open_first_sell", "limit_open_second_sell"):
            if not is_before_limit_open_cutoff(sec):
                return False

        if action == "early_under_expectation":
            return (
                stock.exp == 1
                and sec < EARLY_CUTOFF_S
                and stock.pre_close * 0.94 < quote.bid < stock.pre_close * 0.98
            )
        if action == "weak_rebound_primary":
            return (
                stock.flag == FLAG_WEAK
                and sec > WEAK_REBOUND_MIN_S
                and quote.bid < stock.pre_close * 1.02
                and stock.day_low > 0.0
                and stock.day_low < stock.pre_close * WEAK_FAIL_LOW_RATIO
            )
        if action == "flag5_high_pullback":
            if sec < EARLY_CUTOFF_S and stock.open_price < stock.pre_close * 1.05:
                return False
            return (
                stock.flag == FLAG_REBOUND
                and quote.bid < stock.pre_close * 1.05
                and stock.day_high > stock.pre_close * 1.065
            )
        if action == "flag5_break3":
            if sec < EARLY_CUTOFF_S and stock.open_price < stock.pre_close * 1.05:
                return False
            return stock.flag == FLAG_REBOUND and quote.bid < stock.pre_close * 1.03
        if action == "flag7_break7_after_high":
            return (
                stock.flag == FLAG_STRONG
                and stock.day_high > stock.pre_close * 1.085
                and quote.bid < stock.pre_close * 1.07
            )
        if action == "flag7_high_pullback_25":
            return (
                stock.flag == FLAG_STRONG
                and stock.day_high > 0.0
                and quote.bid < stock.day_high * 0.975
            )
        if action == "flag7_morning_take_profit":
            return (
                stock.flag == FLAG_STRONG
                and sec < EARLY_CUTOFF_S
                and quote.bid < stock.pre_close * 1.065
            )
        if action == "limit_open_first_sell":
            return stock.flag == FLAG_LIMIT_UP and self._is_limit_up_opened_or_weakened(
                stock, quote
            )
        if action == "limit_open_second_sell":
            return (
                stock.limit_open_first_done
                and not stock.limit_open_second_done
                and quote.bid < stock.pre_close * 1.03
            )
        return False

    # ----------------- 单条策略规则私有方法 -----------------
    def _eval_auction(self, stock, quote, sec):
        if not (
            AUCTION_SELL_START_S <= sec < AUCTION_END_S
            and stock.exp == 1
            and stock.flag == FLAG_NORMAL
            and stock.pre_close * 0.94 < quote.bid < stock.pre_close * 0.995
        ):
            return None
        return SellIntent(
            action="auction_under_expectation",
            reason="auction_under_expectation",
            price_mode="limit_down",
            qty_mode="target",
            next_flag=FLAG_AUCTION_UNDER_EXP,
            next_flag_reason="auction_under_expectation",
        )

    def _eval_early_under_exp(self, stock, quote, sec):
        if not (
            stock.exp == 1
            and sec < EARLY_CUTOFF_S
            and stock.pre_close * 0.94 < quote.bid < stock.pre_close * 0.98
        ):
            return None
        return SellIntent(
            action="early_under_expectation",
            reason="early_under_expectation",
            price_mode="bid_99",
            qty_mode="target",
            set_exp=-1,
        )

    def _update_limit_up_confirmation(self, stock, quote, now_mono):
        at_limit_up = price_equal(quote.bid, stock.limit_up)
        if not at_limit_up:
            return
        # 只要重新回封涨停，立刻清除“开板 5 分钟不回封”计时，避免回封后再瞬时漏单误判
        if stock.limit_open_started_at is not None:
            stock.limit_open_started_at = None
            self._log("[LIMIT_OPEN_RESEALED] %s clear_5min_timer=true" % stock.label())

        can_confirm = stock.flag not in (
            FLAG_LIMIT_UP, FLAG_LIMIT_DOWN_CLEAR, FLAG_SELL_DONE
        )
        if not can_confirm:
            return
        amount = quote.bid_amount
        if amount > LIMIT_UP_CONFIRM_AMOUNT and stock.remaining_target() > 0:
            stock.limit_up_confirmed_at = now_mono
            stock.limit_open_started_at = None
            stock.limit_open_recovered = False
            self.set_flag(stock, FLAG_LIMIT_UP, "limit_up_sealed_amount=%.0f" % amount)
            self._log(
                "[LIMIT_UP_CONFIRMED] %s bid=%.3f bid_vol=%d amount=%.0f"
                % (stock.label(), quote.bid, quote.bid_volume, amount)
            )

    def _update_weak_state(self, stock, quote):
        if quote.bid < stock.pre_close * WEAK_ENTER_RATIO and stock.flag not in (
            FLAG_LIMIT_DOWN_CLEAR, FLAG_WEAK, FLAG_SELL_DONE
        ):
            self.set_flag(stock, FLAG_WEAK, "bid_below_minus_1_85_percent")

    def _eval_weak_rebound_failure(self, stock, quote, sec):
        if not (
            stock.flag == FLAG_WEAK
            and sec > WEAK_REBOUND_MIN_S
            and stock.prev_bid >= stock.pre_close * 1.02
            and quote.bid < stock.pre_close * 1.02
            and stock.day_low > 0.0
            and stock.day_low < stock.pre_close * WEAK_FAIL_LOW_RATIO
        ):
            return None
        return SellIntent(
            action="weak_rebound_primary",
            reason="weak_rebound_failure",
            price_mode="bid_99",
            qty_mode="weak_rebound_split",
            next_flag=FLAG_NORMAL,
            next_flag_reason="weak_rebound_failure",
        )

    def _eval_limit_down_clear(self, stock, quote):
        if not (
            stock.flag != FLAG_LIMIT_DOWN_CLEAR
            and stock.open_price > stock.pre_close * 0.91
            and price_equal(quote.ask, stock.limit_down)
            and quote.ask_amount > LIMIT_DOWN_CLEAR_AMOUNT
        ):
            return None
        return SellIntent(
            action="limit_down_clear",
            reason="limit_down_clear",
            price_mode="limit_down",
            qty_mode="all_available",
            next_flag=FLAG_LIMIT_DOWN_CLEAR,
            next_flag_reason="limit_down_clear",
        )

    def _eval_flag_five(self, stock, quote, sec):
        if stock.flag != FLAG_REBOUND or quote.bid >= stock.pre_close * 1.05:
            return None
        if sec < EARLY_CUTOFF_S and stock.open_price < stock.pre_close * 1.05:
            self._log("[FLAG5_WAIT] %s reason=first_minute_open_below_5pct" % stock.label())
            return None
        if stock.day_high > stock.pre_close * 1.065:
            return SellIntent(
                action="flag5_high_pullback",
                reason="flag5_high_above_6_5_break_5",
                price_mode="bid_99",
                qty_mode="target",
                next_flag=FLAG_SELL_DONE,
                next_flag_reason="flag5_high_above_6_5_break_5",
            )
        if quote.bid < stock.pre_close * 1.03:
            return SellIntent(
                action="flag5_break3",
                reason="flag5_break_3",
                price_mode="bid_99",
                qty_mode="target",
                next_flag=FLAG_SELL_DONE,
                next_flag_reason="flag5_break_3",
            )
        return None

    def _eval_flag_seven(self, stock, quote, sec):
        if stock.flag != FLAG_STRONG:
            return None
        if stock.day_high > stock.pre_close * 1.085 and quote.bid < stock.pre_close * 1.07:
            return SellIntent(
                action="flag7_break7_after_high",
                reason="flag7_break_7_after_high_8_5",
                price_mode="bid_985_plus_001",
                qty_mode="target",
                next_flag=FLAG_SELL_DONE,
                next_flag_reason="flag7_break_7",
            )
        if stock.day_high > 0.0 and quote.bid < stock.day_high * 0.975:
            return SellIntent(
                action="flag7_high_pullback_25",
                reason="flag7_high_pullback_2_5",
                price_mode="bid_99",
                qty_mode="target",
                next_flag=FLAG_SELL_DONE,
                next_flag_reason="flag7_high_pullback_2_5",
            )
        if sec < EARLY_CUTOFF_S and quote.bid < stock.pre_close * 1.065:
            return SellIntent(
                action="flag7_morning_take_profit",
                reason="flag7_morning_break_6_5",
                price_mode="bid_99",
                qty_mode="target",
                next_flag=FLAG_SELL_DONE,
                next_flag_reason="flag7_morning_break_6_5",
            )
        return None

    def _is_limit_up_opened_or_weakened(self, stock, quote):
        if quote.bid < stock.limit_up:
            return True
        if not price_equal(quote.bid, stock.limit_up):
            return False
        amount = quote.bid_amount
        prev_amount = stock.prev_limit_up_amount
        return (
            (amount < LIMIT_UP_WEAK_AMOUNT and prev_amount - amount > LIMIT_UP_WEAK_REDUCE_AMOUNT)
            or (amount < LIMIT_UP_LARGE_AMOUNT and prev_amount - amount > LIMIT_UP_LARGE_REDUCE_AMOUNT)
        )

    def _eval_limit_up_open(self, stock, quote, sec, now_mono):
        # 无论首卖是否因封单锐减先触发，只要曾涨停确认或首卖后真正开板，就建立 5 分钟计时
        if (
            quote.bid < stock.limit_up
            and (stock.flag == FLAG_LIMIT_UP or stock.limit_open_first_done)
            and stock.limit_open_started_at is None
            and not stock.limit_open_recovered
        ):
            stock.limit_open_started_at = now_mono

        if not is_before_limit_open_cutoff(sec):
            return None
        if stock.flag != FLAG_LIMIT_UP or stock.limit_open_first_done:
            return None
        if not self._is_limit_up_opened_or_weakened(stock, quote):
            return None

        confirmed_at = stock.limit_up_confirmed_at
        gap = (now_mono - confirmed_at) if confirmed_at is not None else LIMIT_OPEN_GRACE_SECONDS
        if (
            gap < LIMIT_OPEN_GRACE_SECONDS
            and stock.open_price > 0.0
            and stock.open_price < stock.limit_up
            and sec < LIMIT_GRACE_CUTOFF_S
        ):
            self._log("[LIMIT_OPEN_WAIT] %s reason=within_first_minute" % stock.label())
            return None

        return SellIntent(
            action="limit_open_first_sell",
            reason="limit_open_first_sell",
            price_mode="bid_982",
            qty_mode="target",
            next_flag=FLAG_SELL_DONE,
            next_flag_reason="limit_open_first_sell",
            mark_limit_open_first=True,
        )

    def _eval_limit_open_second_sell(self, stock, quote, first_done_before_tick, sec):
        if not is_before_limit_open_cutoff(sec):
            return None
        if not (
            first_done_before_tick
            and not stock.limit_open_second_done
            and stock.prev_bid >= stock.pre_close * 1.03
            and quote.bid < stock.pre_close * 1.03
        ):
            return None
        return SellIntent(
            action="limit_open_second_sell",
            reason="limit_open_second_sell_break_3",
            price_mode="bid_99",
            qty_mode="target",
            next_flag=FLAG_SELL_DONE,
            next_flag_reason="limit_open_second_sell",
            mark_limit_open_second=True,
        )

    def _check_limit_open_recovery(self, stock, quote, now_mono):
        if stock.limit_open_started_at is None or quote.bid >= stock.limit_up:
            return
        if now_mono - stock.limit_open_started_at > LIMIT_OPEN_RECOVERY_SECONDS:
            stock.limit_open_started_at = None
            stock.limit_open_recovered = True
            self.set_flag(stock, FLAG_NORMAL, "limit_open_5_minutes_no_reseal")

    def _update_price_flags(self, stock, quote):
        if (
            quote.bid > stock.pre_close * 1.07
            and quote.bid < stock.limit_up
            and stock.flag >= 0
            and stock.flag not in (FLAG_LIMIT_UP, FLAG_LIMIT_DOWN_CLEAR)
        ):
            self.set_flag(stock, FLAG_STRONG, "bid_above_7_percent")
        elif (
            stock.pre_close * 1.04 < quote.bid < stock.pre_close * 1.07
            and stock.flag == FLAG_WEAK
        ):
            self.set_flag(stock, FLAG_REBOUND, "weak_state_rebound_4_to_7_percent")

    def _log_flag7_monitor(self, stock, quote):
        if stock.flag != FLAG_STRONG:
            stock.flag7_monitor_state = None
            return
        high_85 = stock.day_high > stock.pre_close * 1.085
        back_7 = quote.bid < stock.pre_close * 1.07
        state = (high_85, back_7)
        if state != stock.flag7_monitor_state:
            self._log(
                "[FLAG7_MONITOR] %s bid=%.3f high=%.3f high_8_5=%s back_7=%s pullback_2_5=%.3f"
                % (
                    stock.label(),
                    quote.bid,
                    stock.day_high,
                    high_85,
                    back_7,
                    stock.day_high * 0.975,
                )
            )
            stock.flag7_monitor_state = state

    def _finish_quote(self, stock, quote):
        if quote.bid > 0.0:
            stock.prev_bid = quote.bid
        if price_equal(quote.bid, stock.limit_up):
            stock.prev_limit_up_amount = quote.bid_amount


# ============================= 交易与持仓管理 =============================
class PositionCache(object):
    """全局持仓可卖量缓存（仅在 init、handlebar、定时回调刷新）。"""

    def __init__(self, logger):
        self._log = logger
        self.updated_at = 0.0
        self.available = {}

    def reset(self):
        self.updated_at = 0.0
        self.available = {}

    def is_valid(self, now_mono=None):
        if not ENABLE_LIVE_ORDERS:
            return True
        now_mono = _monotonic() if now_mono is None else now_mono
        return bool(self.updated_at) and (
            now_mono - self.updated_at <= POSITION_CACHE_MAX_AGE_SECONDS
        )

    def get_available(self, stock, now_mono=None):
        if not ENABLE_LIVE_ORDERS:
            return stock.remaining_target()
        if not self.is_valid(now_mono):
            return None
        return max(0, int(self.available.get(stock.code, 0)))

    def refresh(self, stocks_by_code):
        if not ENABLE_LIVE_ORDERS:
            return True
        getter = globals().get("get_trade_detail_data")
        if not callable(getter):
            self._log("[POSITION_QUERY_FAILED] reason=api_unavailable")
            self.updated_at = 0.0
            return False
        try:
            records = getter(ACCOUNT_ID, ACCOUNT_TYPE, "POSITION")
        except Exception as exc:
            self._log("[POSITION_QUERY_FAILED] error=%r" % (exc,))
            self.updated_at = 0.0
            return False
        if records is None:
            self._log("[POSITION_QUERY_FAILED] reason=empty_result")
            self.updated_at = 0.0
            return False
        if isinstance(records, dict):
            rows = list(records.values())
        elif isinstance(records, (list, tuple)):
            rows = list(records)
        else:
            rows = [records]

        fresh_available = {}
        for code in stocks_by_code:
            fresh_available[code] = 0
        for row in rows:
            code = normalize_stock_code(
                _field(row, "m_strInstrumentID", "m_strOrderCode", "stockCode", "stock_code", "code")
            )
            if code not in stocks_by_code:
                continue
            raw_vol = _field(
                row,
                "m_nCanUseVolume", "can_use_volume", "canUseVolume",
                "available_quantity", "m_nVolumeAvailable", "m_nAvailable",
            )
            if raw_vol is None:
                self._log("[POSITION_QUERY_FAILED] %s reason=available_volume_missing" % code)
                self.updated_at = 0.0
                return False
            fresh_available[code] = max(0, _safe_int(raw_vol))

        if fresh_available != self.available:
            readable = dict(
                (stocks_by_code[c].label(), v) for c, v in sorted(fresh_available.items())
            )
            self._log("[POSITION_CACHE] available=%s" % readable)
        self.available = fresh_available
        self.updated_at = _monotonic()
        return True


def _is_rejected_status(status, message):
    val = str(status or "").strip().lower()
    msg = str(message or "").strip().lower()
    if val in ("57", "rejected", "reject", "junk", "invalid", "error"):
        return True
    return any(k in msg for k in ("拒", "废", "失败", "不足", "reject", "invalid", "error"))


def _is_cancel_pending_status(status):
    return str(status or "").strip().lower() in (
        "51", "52", "reported_cancel", "partsucc_cancel", "cancel_pending"
    )


def _is_canceled_status(status, message):
    val = str(status or "").strip().lower()
    msg = str(message or "").strip().lower()
    if val in ("5", "6", "53", "54", "canceled", "cancelled", "撤单"):
        return True
    return any(k in msg for k in ("撤单", "cancel", "cancelled"))


def parse_callback_info(info):
    token = str(_field(
        info, "m_strRemark", "m_strUserOrderID", "m_strUserOrderId", "userOrderId",
        "user_order_id", "order_remark", "orderRemark", "remark"
    ) or "").strip()
    order_id = str(_field(
        info, "m_strOrderID", "m_nOrderID", "m_strOrderSysID", "orderID", "order_id", "orderId"
    ) or "").strip()
    raw_code = str(_field(
        info, "m_strInstrumentID", "stockCode", "stock_code", "code"
    ) or "").strip().upper()
    exchange = str(_field(
        info, "m_strExchangeID", "exchangeID", "exchange_id"
    ) or "").strip().upper()
    if raw_code and "." not in raw_code and exchange:
        exchange = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}.get(exchange, exchange)
        raw_code = "%s.%s" % (raw_code, exchange)
    return {
        "token": token,
        "order_id": order_id,
        "code": normalize_stock_code(raw_code),
        "deal_id": str(_field(
            info, "m_strTradeID", "m_strDealID", "tradeID", "dealID", "tradedID", "traded_id"
        ) or "").strip(),
        "status": _field(info, "m_nOrderStatus", "m_strOrderStatus", "status", "order_status"),
        "message": _field(info, "m_strStatusMsg", "m_strErrorMsg", "status_msg", "error_msg", "message"),
        "quantity": max(0, _safe_int(_field(
            info, "m_nVolumeTotalOriginal", "m_nVolumeTotal", "orderVolume",
            "order_volume", "totalVolume", "quantity"
        ))),
        "traded": max(0, _safe_int(_field(
            info, "m_nVolumeTraded", "tradedVolume", "traded_volume", "volumeTraded", "deal_volume"
        ))),
        "deal_volume": max(0, _safe_int(_field(
            info, "m_nVolume", "m_nTradeVolume", "deal_volume",
            "m_nVolumeTraded", "tradedVolume", "traded_volume", "volume"
        ))),
        "price": _safe_float(_field(info, "m_dPrice", "price", "order_price", "traded_price")),
    }


# ============================= 策略运行器（主控制器） =============================
class JuejinSellRuntime(object):
    """封装全部全局运行时状态，负责行情接入、信号调度、委托/撤单与汇总。"""

    def __init__(self):
        self.context = None
        self.stocks = {}
        self.subscriptions = []
        self.sub_success = 0
        self.sub_failed = 0
        self.last_summary_at = 0.0
        self.timer_id = None
        self.positions = PositionCache(self.log)
        self.engine = SignalEngine(self.log)

    def log(self, message):
        text = str(message)

        def attach_name(match):
            code = match.group(1).upper()
            if text[match.end():].startswith("("):
                return code
            stock = self.stocks.get(code)
            return stock.label() if stock else "%s(未知)" % code

        text = _STOCK_CODE_RE.sub(attach_name, text)
        stamp = _wall_now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        try:
            print("%s %s" % (stamp, text))
        except Exception:
            pass

    # ----------------- 初始化与停机 -----------------
    def validate_pool(self, trade_date=None):
        today = str(trade_date or _wall_now().strftime("%Y%m%d"))
        if not POOL_TRADE_DATE or today != POOL_TRADE_DATE:
            raise ValueError(
                "pool_date_mismatch configured=%s current=%s" % (POOL_TRADE_DATE or "empty", today)
            )
        if not SELL_POOL:
            raise ValueError("sell_pool_empty")
        plans = []
        seen = set()
        for idx, row in enumerate(SELL_POOL, 1):
            if not isinstance(row, (list, tuple)) or len(row) != 3:
                raise ValueError("invalid_pool_row_%d" % idx)
            code = normalize_stock_code(row[0])
            exp = _safe_int(row[1])
            qty = max(0, _safe_int(row[2]))
            if not code or qty <= 0:
                raise ValueError("invalid_pool_row_%d" % idx)
            if code in seen:
                raise ValueError("duplicate_pool_row_%d:%s" % (idx, code))
            seen.add(code)
            plans.append((code, exp, qty))
        return plans

    def on_init(self, C):
        self.context = C
        self.stocks.clear()
        self.subscriptions[:] = []
        self.sub_success = 0
        self.sub_failed = 0
        self.timer_id = None
        self.positions.reset()

        try:
            plans = self.validate_pool()
        except Exception as exc:
            self.log("[ABORT] pool_invalid error=%r" % (exc,))
            return

        if ACCOUNT_ID:
            setter = getattr(C, "set_account", None)
            if callable(setter):
                setter(ACCOUNT_ID, ACCOUNT_TYPE)

        for code, exp, qty in plans:
            stock = StockContext(code, exp, qty)
            self.stocks[code] = stock
            self._init_stock_snapshot(C, stock)
            self.log(
                "[STOCK_INIT] %s exp=%d target=%d flag=%d(%s) pre_close=%s up=%s down=%s open=%s"
                % (
                    stock.label(),
                    stock.exp,
                    stock.sell_quantity,
                    stock.flag,
                    FLAG_LABELS.get(stock.flag, str(stock.flag)),
                    format_price(stock.pre_close),
                    format_price(stock.limit_up),
                    format_price(stock.limit_down),
                    format_price(stock.open_price),
                )
            )

        refreshed = self.positions.refresh(self.stocks)
        if ENABLE_LIVE_ORDERS and refreshed:
            self._sync_subscriptions(C)
        else:
            for stock in self.stocks.values():
                self._subscribe_l2quote(C, stock)

        self._schedule_timer(C)
        self.last_summary_at = _monotonic()
        self.log(
            "[INIT] date=%s stocks=%d live=%s account=%s periods=l2quote max_delay_ms=%d"
            % (
                POOL_TRADE_DATE,
                len(self.stocks),
                ENABLE_LIVE_ORDERS,
                ACCOUNT_ID or "-",
                MAX_QUOTE_DELAY_MS,
            )
        )

    def _init_stock_snapshot(self, C, stock):
        try:
            detail_fn = getattr(C, "get_instrument_detail", None)
            if callable(detail_fn):
                detail = detail_fn(stock.code) or {}
                name = _first_item(_field(detail, "InstrumentName"))
                if name:
                    stock.nick = str(name).strip() or stock.code
                self.engine.update_reference_prices(
                    stock,
                    _safe_float(_field(detail, "PreClose", "lastClose", "preClose", "pre_close")),
                    _safe_float(_field(detail, "UpStopPrice", "upStopPrice", "upLimit", "upLimitPrice")),
                    _safe_float(_field(detail, "DownStopPrice", "downStopPrice", "downLimit", "downLimitPrice")),
                )

            tick_fn = getattr(C, "get_full_tick", None)
            if not callable(tick_fn):
                return
            raw_payload = tick_fn([stock.code])
            data = self._unwrap_payload(stock.code, raw_payload)
            if not data:
                return
            snap = self._extract_quote_fields(data, stock)
            self.engine.update_reference_prices(
                stock, snap.pre_close, snap.limit_up, snap.limit_down
            )
            # 只有连续竞价时段快照才允许预填开盘价/日内高低点与盘中涨停观察状态
            if is_continuous_session(snap.session_seconds):
                self.engine.update_continuous_extremes(stock, snap)
                if snap.bid > 0.0:
                    stock.prev_bid = snap.bid
                if (
                    snap.bid > 0.0
                    and price_equal(snap.bid, stock.limit_up)
                    and snap.bid_amount > LIMIT_UP_CONFIRM_AMOUNT
                ):
                    stock.limit_up_confirmed_at = _monotonic()
                    stock.prev_limit_up_amount = snap.bid_amount
                    self.engine.set_flag(stock, FLAG_LIMIT_UP, "startup_observed_limit_up")
                    self.log(
                        "[STARTUP_LIMIT_UP] %s amount=%.0f event=%s"
                        % (stock.label(), snap.bid_amount, snap.event_label or "-")
                    )
        except Exception as exc:
            self.log("[INIT_SNAPSHOT_FAILED] %s error=%r" % (stock.label(), exc))

    def _schedule_timer(self, C):
        scheduler = getattr(C, "schedule_run", None)
        if not callable(scheduler):
            self.log("[TIMER_FAILED] reason=schedule_run_unavailable")
            return
        try:
            self.timer_id = scheduler(
                lambda ContextInfo: self.on_timer(ContextInfo),
                _wall_now() + _dt.timedelta(seconds=POSITION_REFRESH_INTERVAL_SECONDS),
                repeat_times=-1,
                interval=_dt.timedelta(seconds=POSITION_REFRESH_INTERVAL_SECONDS),
                name="juejin_sell_v2_maintenance",
            )
            self.log(
                "[TIMER_SCHEDULED] interval=%.1fs id=%s"
                % (POSITION_REFRESH_INTERVAL_SECONDS, self.timer_id)
            )
        except Exception as exc:
            self.log("[TIMER_FAILED] error=%r" % (exc,))

    def on_timer(self, C):
        if C is not None:
            self.context = C
        now_mono = _monotonic()
        if ENABLE_LIVE_ORDERS:
            if self.positions.refresh(self.stocks):
                self._sync_subscriptions(self.context)
        self._maintain_orders_and_pending(now_mono)
        if now_mono - self.last_summary_at >= SUMMARY_INTERVAL_SECONDS:
            self.log_summary(now_mono)
            self.last_summary_at = now_mono

    def on_handlebar(self, C):
        is_last = getattr(C, "is_last_bar", None)
        if callable(is_last) and not is_last():
            return
        self.on_timer(C)

    def on_stop(self, C):
        ctx = C or self.context
        if self.timer_id is not None and ctx is not None:
            canceler = getattr(ctx, "cancel_schedule_run", None)
            if callable(canceler):
                try:
                    canceler(self.timer_id)
                except Exception:
                    pass
            self.timer_id = None

        for stock in self.stocks.values():
            self._unsubscribe_l2quote(ctx, stock, "stop")

        for sub_id in list(self.subscriptions):
            unsub = getattr(ctx, "unsubscribe_quote", None) if ctx is not None else None
            if callable(unsub):
                try:
                    unsub(sub_id)
                except Exception:
                    pass
        self.subscriptions[:] = []

        for stock in sorted(self.stocks.values(), key=lambda s: s.code):
            stock.l2quote_sub_id = None
            stock.l2quote_token = None
            stock.l2quote_disabled = False
            self.log(
                "[STOP] %s flag=%d(%s) traded=%d/%d active_orders=%d"
                % (
                    stock.label(),
                    stock.flag,
                    FLAG_LABELS.get(stock.flag, str(stock.flag)),
                    stock.traded_total(),
                    stock.sell_quantity,
                    len(stock.active_orders()),
                )
            )

    # ----------------- 行情订阅与退订 -----------------
    def _subscribe_l2quote(self, C, stock):
        if C is None:
            return
        if stock.l2quote_sub_id is not None:
            stock.l2quote_disabled = False
            return
        token = object()
        stock.l2quote_token = token
        stock.l2quote_disabled = False
        callback = lambda data, c=stock.code, t=token: self.on_l2quote(c, data, t)
        try:
            sub_id = C.subscribe_quote(
                stock.code,
                period="l2quote",
                dividend_type="follow",
                result_type="dict",
                callback=callback,
            )
            if sub_id and sub_id > 0:
                self.sub_success += 1
                stock.l2quote_sub_id = sub_id
                self.subscriptions.append(sub_id)
                self.log("[SUBSCRIBE] %s period=l2quote id=%s" % (stock.label(), sub_id))
            else:
                if stock.l2quote_token is token:
                    stock.l2quote_token = None
                self.sub_failed += 1
                self.log("[SUBSCRIBE_FAILED] %s period=l2quote return=%r" % (stock.label(), sub_id))
        except Exception as exc:
            if stock.l2quote_token is token:
                stock.l2quote_token = None
            self.sub_failed += 1
            self.log("[SUBSCRIBE_FAILED] %s period=l2quote error=%r" % (stock.label(), exc))

    def _unsubscribe_l2quote(self, C, stock, reason):
        if stock.l2quote_sub_id is None:
            return
        sub_id = stock.l2quote_sub_id
        stock.l2quote_disabled = True
        unsub = getattr(C, "unsubscribe_quote", None) if C is not None else None
        if not callable(unsub):
            self.log("[UNSUBSCRIBE_FAILED] %s id=%s reason=api_unavailable" % (stock.label(), sub_id))
            return
        try:
            res = unsub(sub_id)
        except Exception as exc:
            self.log("[UNSUBSCRIBE_FAILED] %s id=%s error=%r" % (stock.label(), sub_id, exc))
            return
        if res is False:
            self.log("[UNSUBSCRIBE_FAILED] %s id=%s return=False" % (stock.label(), sub_id))
            return
        stock.l2quote_sub_id = None
        stock.l2quote_token = None
        try:
            self.subscriptions.remove(sub_id)
        except ValueError:
            pass
        self.log("[UNSUBSCRIBE] %s period=l2quote id=%s reason=%s" % (stock.label(), sub_id, reason))

    def _sync_subscriptions(self, C):
        if not ENABLE_LIVE_ORDERS or C is None or not self.positions.is_valid():
            return
        for stock in self.stocks.values():
            available = self.positions.get_available(stock)
            if available is None:
                continue
            # 无可卖量或目标已卖完且无在途单/挂起信号时退订；若已触发跌停清仓且无可卖也退订
            done_for_day = available <= 0 or stock.remaining_target() <= 0
            if done_for_day:
                if stock.has_active_orders() or stock.pending_intent is not None:
                    continue
                self._unsubscribe_l2quote(C, stock, "no_sellable_or_target_done")
            else:
                self._subscribe_l2quote(C, stock)

    # ----------------- 行情解析、新鲜度闸门与驱动 -----------------
    def _unwrap_payload(self, code, payload):
        if isinstance(payload, dict) and code in payload:
            payload = payload.get(code)
        return payload if isinstance(payload, dict) else {}

    def _extract_quote_fields(self, data, stock, event_ms=None, delay_ms=None):
        if event_ms is None:
            raw_ts = _field(data, "time", "stime", "timestamp")
            event_ms = parse_event_epoch_ms(raw_ts)
        session_seconds = (
            epoch_ms_to_session_seconds(event_ms) if event_ms is not None else None
        )
        event_label = epoch_ms_to_hms_label(event_ms) if event_ms is not None else ""
        return QuoteSnapshot(
            event_ms=event_ms or 0,
            session_seconds=session_seconds,
            event_label=event_label,
            delay_ms=delay_ms,
            bid=_safe_float(_first_item(_field(data, "bidPrice", "bid", "bid1", "bidPrice1"))),
            bid_volume=max(0, _safe_int(_first_item(_field(
                data, "bidVol", "bidVolume", "bid1_volume", "bidVolume1"
            )))),
            ask=_safe_float(_first_item(_field(data, "askPrice", "ask", "ask1", "askPrice1"))),
            ask_volume=max(0, _safe_int(_first_item(_field(
                data, "askVol", "askVolume", "ask1_volume", "askVolume1"
            )))),
            last=_safe_float(_first_item(_field(data, "lastPrice", "last", "price", "close"))),
            open_price=_safe_float(_first_item(_field(data, "open", "openPrice", "Open"))),
            high=_safe_float(_first_item(_field(data, "high", "highest", "highPrice", "High"))),
            low=_safe_float(_first_item(_field(data, "low", "lowest", "lowPrice", "Low"))),
            pre_close=_safe_float(_first_item(_field(
                data, "lastClose", "preClose", "pre_close", "PreClose", "LastClose"
            ))),
            limit_up=_safe_float(_first_item(_field(
                data, "upLimit", "up_limit", "upperLimit", "limitUp", "upLimitPrice",
                "upStopPrice", "UpStopPrice"
            ))),
            limit_down=_safe_float(_first_item(_field(
                data, "downLimit", "down_limit", "lowerLimit", "limitDown", "downLimitPrice",
                "downStopPrice", "DownStopPrice"
            ))),
        )

    def _freshness_check(self, stock, data, now_mono):
        raw_ts = _field(data, "time", "stime", "timestamp")
        event_ms = parse_event_epoch_ms(raw_ts)
        if event_ms is None:
            self._record_freshness_drop(stock, "missing_or_low_precision_time", None, raw_ts, now_mono)
            return None, None
        now_ms = int(round(_wall_now().timestamp() * 1000.0))
        delay_ms = now_ms - event_ms
        if delay_ms > MAX_QUOTE_DELAY_MS:
            self._record_freshness_drop(stock, "stale_event", delay_ms, raw_ts, now_mono)
            return None, None
        if delay_ms < -FUTURE_EVENT_TOLERANCE_MS:
            self._record_freshness_drop(stock, "future_event", delay_ms, raw_ts, now_mono)
            return None, None
        if stock.last_event_ms and event_ms < stock.last_event_ms:
            self._record_freshness_drop(stock, "out_of_order", delay_ms, raw_ts, now_mono)
            return None, None
        stock.last_event_ms = event_ms
        return event_ms, delay_ms

    def _record_freshness_drop(self, stock, reason, delay_ms, raw_ts, now_mono):
        stock.freshness_drops += 1
        if (
            stock.last_freshness_log_at == 0.0
            or now_mono - stock.last_freshness_log_at >= FRESHNESS_LOG_INTERVAL_SECONDS
        ):
            stock.last_freshness_log_at = now_mono
            self.log(
                "[FRESHNESS_DROP] %s reason=%s delay_ms=%s event_time=%s drops=%d"
                % (
                    stock.label(),
                    reason,
                    str(int(delay_ms)) if delay_ms is not None else "n/a",
                    str(raw_ts or ""),
                    stock.freshness_drops,
                )
            )

    def on_l2quote(self, code, payload, subscription_token=None):
        stock = self.stocks.get(code)
        if stock is None:
            return
        if subscription_token is not None and (
            stock.l2quote_token is not subscription_token or stock.l2quote_disabled
        ):
            return
        data = self._unwrap_payload(code, payload)
        if not data:
            return
        now_mono = _monotonic()
        event_ms, delay_ms = self._freshness_check(stock, data, now_mono)
        if event_ms is None:
            return
        quote = self._extract_quote_fields(data, stock, event_ms=event_ms, delay_ms=delay_ms)
        self.engine.update_reference_prices(
            stock, quote.pre_close, quote.limit_up, quote.limit_down
        )
        stock.last_quote = quote
        stock.last_quote_monotonic = now_mono

        # 先处理已有挂起意图和超时/重试撤单
        self._maintain_stock(stock, now_mono)

        # 评估本条行情产生的新意图
        intents = self.engine.evaluate(stock, quote, now_mono)
        for intent in intents:
            self._enqueue_intent(stock, intent, quote, now_mono)

    # ----------------- 意图排队、撤单与下单执行 -----------------
    def _enqueue_intent(self, stock, intent, quote, now_mono):
        if stock.action_consumed(intent.action):
            return
        if (
            stock.pending_intent is not None
            and intent.action != "limit_down_clear"
        ):
            return
        initial_price = self.engine.compute_price(stock, quote, intent.price_mode)
        if initial_price <= 0.0:
            self.log(
                "[SELL_SKIP] %s action=%s reason=invalid_price"
                % (stock.label(), intent.action)
            )
            return
        had_active = stock.has_active_orders()
        stock.pending_intent = PendingIntent(
            intent=intent,
            initial_price=initial_price,
            created_at=now_mono,
            wait_cancel=had_active,
        )
        if had_active:
            self._request_cancel_active_orders(stock, "%s_cancel" % intent.action, now_mono)
        self._drain_pending_intent(stock, now_mono)

    def _request_cancel_active_orders(self, stock, reason, now_mono):
        for order in stock.active_orders():
            if not order.pending_cancel_reason:
                order.pending_cancel_reason = reason
            self._try_send_cancel(stock, order, now_mono)

    def _try_send_cancel(self, stock, order, now_mono):
        if not order.is_active() or not order.pending_cancel_reason:
            return False
        if not ENABLE_LIVE_ORDERS:
            order.status = ORDER_CANCELED
            order.pending_cancel_reason = ""
            return True
        if not order.order_id:
            # 尚未拿到委托号：保留 pending_cancel_reason，等 order_callback 绑定后立刻补发
            return False
        if order.cancel_attempts >= CANCEL_MAX_ATTEMPTS:
            return False
        if (
            order.last_cancel_attempt_at > 0.0
            and now_mono - order.last_cancel_attempt_at < CANCEL_RETRY_INTERVAL_SECONDS
        ):
            return False
        cancel_fn = globals().get("cancel")
        if not callable(cancel_fn):
            self.log(
                "[CANCEL_WAIT] %s action=%s id=%s reason=cancel_api_unavailable"
                % (stock.label(), order.action, order.order_id)
            )
            return False
        order.cancel_attempts += 1
        order.last_cancel_attempt_at = now_mono
        try:
            res = cancel_fn(order.order_id, ACCOUNT_ID, ACCOUNT_TYPE, self.context)
            self.log(
                "[CANCEL_REQUEST] %s action=%s id=%s attempt=%d/%d reason=%s return=%r"
                % (
                    stock.label(),
                    order.action,
                    order.order_id,
                    order.cancel_attempts,
                    CANCEL_MAX_ATTEMPTS,
                    order.pending_cancel_reason,
                    res,
                )
            )
            if res is not False:
                order.status = ORDER_CANCEL_REQUESTED
                return True
        except Exception as exc:
            self.log(
                "[CANCEL_FAILED] %s action=%s id=%s attempt=%d/%d error=%r"
                % (
                    stock.label(),
                    order.action,
                    order.order_id,
                    order.cancel_attempts,
                    CANCEL_MAX_ATTEMPTS,
                    exc,
                )
            )
        return False

    def _maintain_orders_and_pending(self, now_mono):
        for stock in self.stocks.values():
            self._maintain_stock(stock, now_mono)

    def _maintain_stock(self, stock, now_mono):
        for order in stock.active_orders():
            # 超时未收到任何委托回报的 SUBMITTING 订单标为 UNKNOWN，避免永久静默
            if (
                order.status == ORDER_SUBMITTING
                and not order.order_id
                and now_mono - order.created_at >= ORDER_ACK_TIMEOUT_SECONDS
            ):
                order.status = ORDER_UNKNOWN
                self.log(
                    "[ORDER_UNKNOWN] %s action=%s token=%s reason=ack_timeout"
                    % (stock.label(), order.action, order.token)
                )
            # 对已有待撤意图且拿到 order_id 的活动单执行撤单 / 重试
            if order.pending_cancel_reason:
                self._try_send_cancel(stock, order, now_mono)
        self._drain_pending_intent(stock, now_mono)

    def _drain_pending_intent(self, stock, now_mono):
        pending = stock.pending_intent
        if pending is None:
            return
        intent = pending.intent

        # 14:56 截止保护
        if intent.action in ("limit_open_first_sell", "limit_open_second_sell"):
            sec = stock.last_quote.session_seconds if stock.last_quote else None
            if not is_before_limit_open_cutoff(sec):
                self.log("[PENDING_ABORTED] %s action=%s reason=after_1456" % (stock.label(), intent.action))
                stock.pending_intent = None
                return

        if now_mono > pending.expires_at:
            self.log("[PENDING_ABORTED] %s action=%s reason=signal_expired" % (stock.label(), intent.action))
            stock.pending_intent = None
            return

        if stock.has_active_orders():
            if pending.cancel_deadline is not None and now_mono > pending.cancel_deadline:
                self.log("[PENDING_ABORTED] %s action=%s reason=cancel_timeout" % (stock.label(), intent.action))
                stock.pending_intent = None
            return

        if ENABLE_LIVE_ORDERS and not self.positions.is_valid(now_mono):
            return

        delayed = (now_mono - pending.created_at) > SIGNAL_RECHECK_DELAY_SECONDS
        if delayed and not self.engine.is_intent_still_valid(stock, stock.last_quote, intent, now_mono):
            self.log(
                "[PENDING_ABORTED] %s action=%s reason=signal_no_longer_valid"
                % (stock.label(), intent.action)
            )
            stock.pending_intent = None
            return

        price = (
            self.engine.compute_price(stock, stock.last_quote, intent.price_mode)
            if delayed
            else pending.initial_price
        )
        if price <= 0.0:
            self.log("[PENDING_ABORTED] %s action=%s reason=invalid_price" % (stock.label(), intent.action))
            stock.pending_intent = None
            return

        account_available = self.positions.get_available(stock, now_mono)
        if account_available is None:
            return

        stock.pending_intent = None
        accepted = self._execute_intent(stock, intent, price, account_available, now_mono)
        if accepted:
            if intent.mark_limit_open_first:
                stock.limit_open_first_done = True
                self.log("[LIMIT_OPEN_FIRST_SELL] %s" % stock.label())
            if intent.mark_limit_open_second:
                stock.limit_open_second_done = True
            if intent.set_exp is not None:
                stock.exp = intent.set_exp
            if intent.next_flag is not None:
                self.engine.set_flag(stock, intent.next_flag, intent.next_flag_reason)

    def _execute_intent(self, stock, intent, price, account_available, now_mono):
        if intent.qty_mode == "all_available":
            # 跌停清仓：卖出账户全部可卖数量
            order = self._submit_order(
                stock, intent.action, intent.reason, price, account_available, now_mono
            )
            return order is not None

        if intent.qty_mode == "weak_rebound_split":
            primary_qty = min(stock.remaining_target(), account_available)
            remainder_qty = max(0, account_available - primary_qty)
            primary_order = self._submit_order(
                stock, intent.action, intent.reason, price, primary_qty, now_mono
            )
            if primary_order is None:
                # 主单未提交成功时不再盲目提交余量单
                self.log(
                    "[WEAK_REBOUND_SPLIT_SKIP] %s reason=primary_not_submitted remainder=%d"
                    % (stock.label(), remainder_qty)
                )
                return False
            if remainder_qty > 0:
                rem_price = self.engine.compute_price(stock, stock.last_quote, "pre_close_104")
                self._submit_order(
                    stock,
                    "weak_rebound_remainder",
                    "weak_rebound_failure_remainder",
                    rem_price,
                    remainder_qty,
                    now_mono,
                    allow_parallel=True,
                )
            else:
                stock.submitted_actions.add("weak_rebound_remainder")
            self.log(
                "[WEAK_REBOUND_SPLIT] %s available=%d primary=%d remainder=%d"
                % (stock.label(), account_available, primary_qty, remainder_qty)
            )
            return True

        # 默认 qty_mode == "target"
        target_qty = min(stock.remaining_target(), account_available)
        order = self._submit_order(
            stock, intent.action, intent.reason, price, target_qty, now_mono
        )
        return order is not None

    def _submit_order(self, stock, action, reason, price, quantity, now_mono, allow_parallel=False):
        if action in stock.submitted_actions:
            return None
        if ENABLE_LIVE_ORDERS and stock.has_active_orders() and not allow_parallel:
            self.log("[SELL_SKIP] %s action=%s reason=active_order_exists" % (stock.label(), action))
            return None
        qty = max(0, int(quantity))
        if qty <= 0:
            stock.submitted_actions.add(action)
            self.log("[SELL_SKIP] %s action=%s reason=zero_sellable_volume" % (stock.label(), action))
            return None
        if price <= 0.0:
            self.log("[SELL_SKIP] %s action=%s reason=invalid_price" % (stock.label(), action))
            return None

        token = "JSV2_%s_%s_%s" % (stock.code.replace(".", ""), action, uuid.uuid4().hex[:8])
        order = OrderTicket(stock.code, action, reason, price, qty, token, now_mono)
        stock.orders.append(order)
        # 只要尝试实盘提交即锁定该 action，防止接口返回未知时重复卖出
        stock.submitted_actions.add(action)

        if not ENABLE_LIVE_ORDERS:
            order.status = ORDER_SIMULATED
            self.log(
                "[SELL_DRY_RUN] %s action=%s qty=%d price=%.2f reason=%s"
                % (stock.label(), action, qty, price, reason)
            )
            return order

        sender = globals().get("passorder")
        if not ACCOUNT_ID or not callable(sender):
            order.status = ORDER_UNKNOWN
            self.log(
                "[SELL_UNKNOWN] %s action=%s reason=account_or_passorder_unavailable"
                % (stock.label(), action)
            )
            return None

        try:
            result = sender(
                OP_TYPE_SELL,
                ORDER_TYPE_LIMIT,
                ACCOUNT_ID,
                stock.code,
                PRICE_TYPE_LIMIT,
                float(price),
                qty,
                STRATEGY_NAME,
                QUICK_TRADE,
                token,
                self.context,
            )
        except Exception as exc:
            order.status = ORDER_UNKNOWN
            self.log("[SELL_UNKNOWN] %s action=%s error=%r" % (stock.label(), action, exc))
            return None

        if result is False or (isinstance(result, (int, float)) and result < 0) or str(result) == "-1":
            order.status = ORDER_REJECTED
            self.log("[SELL_REJECTED] %s action=%s return=%r" % (stock.label(), action, result))
            return None

        if str(result).strip() not in ("", "0"):
            self._bind_order_and_replay(stock, order, result, now_mono)

        self.log(
            "[SELL_SUBMIT] %s action=%s qty=%d price=%.2f reason=%s token=%s return=%r"
            % (stock.label(), action, qty, price, reason, token, result)
        )
        return order

    # ----------------- 委托回报与成交回报处理 -----------------
    def _match_order(self, item):
        """严格按 order_id 或非空 token 匹配，绝不盲绑无 token 外部单。"""
        item_order_id = item.get("order_id") or ""
        item_token = item.get("token") or ""
        item_code = item.get("code") or ""

        if item_order_id:
            for stock in self.stocks.values():
                if item_code and stock.code != item_code:
                    continue
                for order in stock.orders:
                    if order.order_id and order.order_id == item_order_id:
                        return stock, order

        if item_token:
            for stock in self.stocks.values():
                if item_code and stock.code != item_code:
                    continue
                for order in stock.orders:
                    if order.token == item_token:
                        return stock, order
        return None, None

    def _bind_order_and_replay(self, stock, order, order_id, now_mono):
        if not order.bind_order_id(order_id):
            return
        # 回放绑定前暂存的成交回报（严格校验 order_id 或 token 匹配，防外部单混入）
        if order.pending_deals:
            queued = list(order.pending_deals)
            order.pending_deals[:] = []
            for deal_item in queued:
                d_id = deal_item.get("order_id") or ""
                d_tok = deal_item.get("token") or ""
                if (d_id and d_id == order.order_id) or (d_tok and d_tok == order.token):
                    self._apply_deal(stock, order, deal_item, now_mono)
                else:
                    self.log(
                        "[DEAL_PENDING_DROPPED] %s id=%s expected=%s reason=order_id_mismatch"
                        % (stock.label(), d_id, order.order_id)
                    )
        # 若绑定前已有待撤意图，拿到 order_id 后立刻补发 cancel()
        if order.pending_cancel_reason:
            self._try_send_cancel(stock, order, now_mono)

    def on_order_callback(self, orderInfo):
        item = parse_callback_info(orderInfo)
        stock, order = self._match_order(item)
        if stock is None or order is None:
            self.log(
                "[ORDER_UNMATCHED] id=%s token=%s code=%s"
                % (item.get("order_id", ""), item.get("token", ""), item.get("code", ""))
            )
            return
        now_mono = _monotonic()
        if item.get("order_id") and not order.order_id:
            self._bind_order_and_replay(stock, order, item["order_id"], now_mono)

        if item.get("traded", 0) > order.order_reported_traded:
            order.order_reported_traded = item["traded"]
        order.sync_traded_quantity()
        order.status_raw = item.get("status")

        raw_status = item.get("status")
        msg = item.get("message")
        status_lower = str(raw_status or "").strip().lower()

        if (order.quantity > 0 and order.traded_quantity >= order.quantity) or status_lower in (
            "56", "succeeded", "filled"
        ):
            order.status = ORDER_FILLED
            order.pending_cancel_reason = ""
        elif _is_rejected_status(raw_status, msg):
            order.status = ORDER_REJECTED
            order.pending_cancel_reason = ""
        elif _is_cancel_pending_status(raw_status):
            if not order.is_terminal():
                order.status = ORDER_CANCEL_REQUESTED
        elif _is_canceled_status(raw_status, msg):
            order.status = ORDER_CANCELED
            order.pending_cancel_reason = ""
        elif not order.is_terminal():
            if order.pending_cancel_reason and order.cancel_attempts > 0:
                order.status = ORDER_CANCEL_REQUESTED
            elif order.traded_quantity > 0:
                order.status = ORDER_PARTIAL
            else:
                order.status = ORDER_ACTIVE

        self.log(
            "[ORDER_UPDATE] %s action=%s id=%s status=%s traded=%d/%d msg=%s"
            % (
                stock.label(),
                order.action,
                order.order_id or "-",
                order.status,
                order.traded_quantity,
                order.quantity,
                msg or "",
            )
        )

        # 若有待撤意图且尚未到终态，尝试补发/重试撤单
        if order.pending_cancel_reason and order.is_active():
            self._try_send_cancel(stock, order, now_mono)

        # 任意终态（已撤单 / 已废单 / 全部成交）均立即推进挂起信号
        if order.is_terminal():
            self._drain_pending_intent(stock, now_mono)

    def on_deal_callback(self, dealInfo):
        item = parse_callback_info(dealInfo)
        now_mono = _monotonic()
        stock, order = self._match_order(item)
        if stock is not None and order is not None:
            self._apply_deal(stock, order, item, now_mono)
            return

        # 委托号尚未绑定时的早到成交：仅当该股存在唯一无 order_id 的 SUBMITTING 委托时暂存，
        # 并在绑定 order_id 后严格校验 order_id 一致性才回放
        code = item.get("code") or ""
        stock = self.stocks.get(code)
        if stock is not None:
            unbound = [
                o for o in stock.orders if o.status == ORDER_SUBMITTING and not o.order_id
            ]
            if len(unbound) == 1:
                unbound[0].pending_deals.append(item)
                self.log(
                    "[DEAL_PENDING] %s id=%s deal_id=%s reason=order_id_not_bound"
                    % (stock.label(), item.get("order_id", ""), item.get("deal_id", ""))
                )
                return

        self.log(
            "[DEAL_UNMATCHED] id=%s token=%s code=%s"
            % (item.get("order_id", ""), item.get("token", ""), code)
        )

    def _apply_deal(self, stock, order, item, now_mono):
        deal_id = item.get("deal_id") or ""
        if deal_id and deal_id in stock.seen_deal_ids:
            self.log("[DEAL_DUPLICATE] %s action=%s deal_id=%s" % (stock.label(), order.action, deal_id))
            return
        if deal_id:
            stock.seen_deal_ids.add(deal_id)
        vol = max(0, _safe_int(item.get("deal_volume", 0)))
        if vol <= 0:
            self.log("[DEAL_INVALID] %s action=%s deal_id=%s vol=%d" % (stock.label(), order.action, deal_id, vol))
            return
        order.deal_traded += vol
        order.sync_traded_quantity()

        # 终态单绝不允许被迟到成交回报复活为 PARTIAL！
        if order.quantity > 0 and order.traded_quantity >= order.quantity:
            order.status = ORDER_FILLED
            order.pending_cancel_reason = ""
        elif not order.is_terminal():
            if not (order.pending_cancel_reason and order.cancel_attempts > 0):
                order.status = ORDER_PARTIAL

        self.log(
            "[DEAL] %s action=%s id=%s deal_id=%s vol=%d traded=%d/%d status=%s"
            % (
                stock.label(),
                order.action,
                order.order_id or "-",
                deal_id or "-",
                vol,
                order.traded_quantity,
                order.quantity,
                order.status,
            )
        )
        if order.is_terminal():
            self._drain_pending_intent(stock, now_mono)

    # ----------------- 定期中文汇总 -----------------
    def log_summary(self, now_mono=None):
        now_mono = _monotonic() if now_mono is None else now_mono
        flag_counts = {}
        active_stocks = 0
        active_orders = 0
        total_drops = 0
        for stock in self.stocks.values():
            flag_counts[stock.flag] = flag_counts.get(stock.flag, 0) + 1
            act = len(stock.active_orders())
            if act > 0:
                active_stocks += 1
                active_orders += act
            total_drops += stock.freshness_drops
        flag_text = ",".join(
            "%s=%d" % (FLAG_LABELS.get(f, str(f)), c) for f, c in sorted(flag_counts.items())
        ) or "-"
        self.log(
            "[SUMMARY][概览] 日期=%s 股票=%d 订阅=%d 成功=%d 失败=%d 新鲜度丢弃=%d 活跃股=%d 活跃单=%d 状态=%s"
            % (
                POOL_TRADE_DATE,
                len(self.stocks),
                len(self.subscriptions),
                self.sub_success,
                self.sub_failed,
                total_drops,
                active_stocks,
                active_orders,
                flag_text,
            )
        )
        for stock in sorted(self.stocks.values(), key=lambda s: s.code):
            avail = self.positions.get_available(stock, now_mono)
            avail_text = str(avail) if avail is not None else "-"
            q = stock.last_quote
            self.log(
                "[SUMMARY][状态] %s flag=%d(%s) 可卖=%s 目标=%d 已成=%d 剩余=%d 丢弃=%d"
                % (
                    stock.label(),
                    stock.flag,
                    FLAG_LABELS.get(stock.flag, str(stock.flag)),
                    avail_text,
                    stock.sell_quantity,
                    stock.traded_total(),
                    stock.remaining_target(),
                    stock.freshness_drops,
                )
            )
            self.log(
                "[SUMMARY][行情] %s 买一=%s 卖一=%s 最新=%s 开=%s 高=%s 低=%s 昨收=%s 涨停=%s 跌停=%s 事件=%s"
                % (
                    stock.label(),
                    format_price(q.bid if q else 0.0),
                    format_price(q.ask if q else 0.0),
                    format_price(q.last if q else 0.0),
                    format_price(stock.open_price),
                    format_price(stock.day_high),
                    format_price(stock.day_low),
                    format_price(stock.pre_close),
                    format_price(stock.limit_up),
                    format_price(stock.limit_down),
                    q.event_label if q else "-",
                )
            )
            if not stock.orders:
                self.log("[SUMMARY][委托] %s 无委托" % stock.label())
            else:
                for order in stock.orders:
                    self.log(
                        "[SUMMARY][委托] %s 动作=%s(%s) 状态=%s(%s) 委号=%s 价=%s 成交=%d/%d"
                        % (
                            stock.label(),
                            order.action,
                            ACTION_LABELS.get(order.action, order.action),
                            order.status,
                            ORDER_STATUS_LABELS.get(order.status, order.status),
                            order.order_id or "-",
                            format_price(order.price),
                            order.traded_quantity,
                            order.quantity,
                        )
                    )


# ============================= QMT 原生入口 =============================
_RUNTIME = JuejinSellRuntime()


def init(ContextInfo):
    _RUNTIME.on_init(ContextInfo)


def handlebar(ContextInfo):
    _RUNTIME.on_handlebar(ContextInfo)


def stop(ContextInfo):
    _RUNTIME.on_stop(ContextInfo)


def order_callback(ContextInfo, orderInfo):
    _RUNTIME.on_order_callback(orderInfo)


def deal_callback(ContextInfo, dealInfo):
    _RUNTIME.on_deal_callback(dealInfo)


__all__ = ["init", "handlebar", "stop", "order_callback", "deal_callback"]
