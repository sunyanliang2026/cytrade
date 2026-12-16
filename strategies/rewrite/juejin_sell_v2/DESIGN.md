# Juejin Sell V2 设计说明

`strategies/rewrite/juejin_sell_v2/QMT_JUEJIN_SELL_V2.py` 是基于现有 Juejin 卖出规则**从零重构**的大 QMT 原生 Python 卖出策略，独立于原有 `juejin_sell_strategy/`，不覆盖原模型或已有部署文件。

## 架构分层

策略代码分为四层，规则与交易执行彻底解耦：

1. **规范化与时间闸门（`QuoteSnapshot` / `_freshness_check`）**
   - 仅订阅 `l2quote`；启动时用 `get_instrument_detail` 获取证券名称与基准价，用 `get_full_tick` 仅在连续竞价时段预填开盘价、日内高低点与既有涨停观察状态。
   - 严格校验绝对毫秒时间戳（13 位毫秒、10 位秒带小数、`YYYYMMDDHHMMSS.mmm`），丢弃延迟超过 `2000ms`、未来超过 `1000ms`、无毫秒精度或同股倒序行情。
   - 严格隔离时段：
     - `09:15:00–09:25:00`（集合竞价）：仅在 `09:24:56–09:25:00` 跑竞价不及预期，**绝不写入 `open_price` / `day_high` / `day_low`**；
     - `09:25:00–09:30:00`（静默期）与 `11:30:00–13:00:00`（午休）：不执行盘中规则；
     - `09:30:00–11:30:00`、`13:00:00–14:57:00`（连续竞价）：更新日内高低点并运行盘中卖出规则。
2. **纯规则引擎（`SignalEngine` -> `SellIntent`）**
   - 保留原 Juejin 卖出规则的全部价格阈值与状态含义（`0 / 1 / -3 / 5 / 7 / 10 / 99 / -9`），只产出不可变的 `SellIntent`，不直接调用下单或持仓接口。
   - **跌停清仓（`flag=99`）独立于 `bid > 0` 守卫**：封死跌停（`bid == 0`、`ask == limit_down`、`ask_amount > 5000万`、`open_price > pre_close * 0.91`）时正常触发，采用 `qty_mode="all_available"` 卖出**账户全部可卖数量**；延迟重验同样允许 `bid == 0`。
   - **所有卖出限价统一裁剪到 `[limit_down, limit_up]` 并严格保留两位小数**，消除接近跌停报低价废单与浮点尾差。
   - **涨停开板 5 分钟计时闭环**：无论是直接开板还是先封单锐减触发首卖后再开板，均正确启动 5 分钟计时；只要期间重新回封涨停（`bid == limit_up`）立刻清零计时，避免回封后瞬时漏单误重置。
3. **持仓缓存（`PositionCache`）**
   - 仅在 `init`、最新 bar 的 `handlebar` 以及每 2 秒 `schedule_run` 定时回调查询 `get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "POSITION")`，不在行情回调中查询持仓。
   - 缓存有效期 6 秒；失效时挂起信号最多等待 5 秒，刷新后按最新新鲜行情重验（延迟 >0.1s 时重验并重算限价）。
   - 当账户可卖量为 0 或计划目标量已完成、且无活动委托与挂起意图时自动退订 `l2quote`；可卖量恢复后自动重订。
4. **强状态机委托与回报管理（`OrderTicket` / `JuejinSellRuntime`）**
   - 11 参数原生 `passorder(24, 1101, ACCOUNT_ID, code, 11, price, qty, STRATEGY_NAME, 2, token, ContextInfo)`。
   - 严格按 `order_id` 或非空 `token` 匹配委托/成交回报，绝不把无 `token` 外部/人工单误绑到本策略未绑定订单。
   - 异步 `passorder` 返回 `0` 时：早到成交暂存并在真实 `order_callback` 首次绑定 `order_id` 时校验 ID 一致性后自动回放；未绑定前收到的撤单意图保存在 `pending_cancel_reason`，绑定 `order_id` 后立刻自动补发 `cancel()`；撤单异常/失败按 `0.5s` 间隔最多重试 3 次，不会把订单卡死。
   - 终态单（`CANCELED` / `FILLED` / `REJECTED` / `SIMULATED`）绝不允许被迟到的 `deal_callback` 复活为 `PARTIAL`；任意终态均立即驱动挂起信号队列。
   - 弱势反弹失败拆单仅在主单提交成功时才并行提交超额可卖余量单（`pre_close * 1.04`）。

## 运行边界与注意事项

- 入口文件为 UTF-8 编码（`# coding: utf-8`），兼容 QMT Python 3.6.8，不读写外部 CSV 或日志文件。
- 默认 `ENABLE_LIVE_ORDERS = True`、`ACCOUNT_ID = "32011276"`，但默认 `POOL_TRADE_DATE = ""`、`SELL_POOL = ()`，未填写当日池子时在初始化阶段直接安全中止。
- `stop()` 取消定时器和行情订阅，**不主动撤销账户中已有的活动委托**。
- 第一版不做跨重启历史委托接管；中途重启前需人工核对持仓与在途委托。
