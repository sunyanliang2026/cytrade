# Juejin Sell V2（大 QMT 原生 Python 全新重构版）

本目录是独立的 Juejin 卖出策略 V2 实现，不覆盖原 `juejin_sell_strategy/`，也不自动同步到 QMT 部署目录。

- 入口文件：`QMT_JUEJIN_SELL_V2.py`（UTF-8 编码，兼容 QMT Python 3.6.8）
- 设计文档：`DESIGN.md`
- 离线单测：`tests/test_juejin_sell_v2.py`

## 相对旧版的核心改进

1. **仅订阅 `l2quote`**，减半行情回调负载；加入 2 秒新鲜度、未来时间与同股倒序过滤。
2. **严格时段隔离**：`09:15–09:25` 集合竞价绝不污染 `open_price` / `day_high` / `day_low`；`09:25–09:30` 与 `11:30–13:00` 休市期不触发盘中规则。
3. **修复跌停清仓（`flag=99`）死代码问题**：允许封死跌停时 `bid == 0` 触发并卖出**账户全部可卖数量**。
4. **所有卖出限价统一裁剪至 `[limit_down, limit_up]`** 并精确两位小数，防止低价废单锁死动作。
5. **强状态机委托管理**：终态单不被迟到成交复活、真实 `order_callback` 绑定时回放早到成交、未拿到委托号时保留待撤并在绑定后自动补撤、撤单失败可重试、严格按 `order_id` / 非空 `token` 匹配不误绑外部单。
6. **修复涨停开板 5 分钟计时**：回封涨停自动清零计时；封单锐减先触发首卖后若再开板同样建立计时。

## 每日运行步骤

1. 在 `QMT_JUEJIN_SELL_V2.py` 顶部更新 `POOL_TRADE_DATE`（如 `"20261216"`）和 `SELL_POOL`（每项 `(代码, exp, 计划卖出股数)`）。
2. 核对 `ENABLE_LIVE_ORDERS = True` 与 `ACCOUNT_ID = "32011276"`（首次实机验证建议先用小股数或切 `False` 观察日志）。
3. 复制到 QMT 原生 Python 目录后重新编译并启动，观察控制台 `[INIT]`、`[STOCK_INIT]`、`[STATUS]`、`[SELL_SUBMIT]`、`[ORDER_UPDATE]`、`[DEAL]` 与每 5 分钟 `[SUMMARY]` 日志。
