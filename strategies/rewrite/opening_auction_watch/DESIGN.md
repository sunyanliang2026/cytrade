# 大 QMT 原生集合竞价高开筛选与尾盘 3 秒 L2 抢筹观察设计文档

## 1. 目标与边界

`QMT_OPENING_AUCTION_WATCH.py` 是运行在大 QMT 内置 Python 3.12 环境下的**纯观察分析模型**：

- **零交易边界**：不绑定交易账户，不包含任何 `passorder` / `cancel` 下单或撤单逻辑。
- **零文件读写**：不读写本地磁盘指定文件，全部状态、筛选漏斗、榜单与精选候选均通过 `_log()`（`print`）写入大 QMT 日志，参考 [QMT_LARGE_ORDER_LIMIT_UP_QUEUE_TRACKER.py](../large_order_limit_up_queue_tracker/QMT_LARGE_ORDER_LIMIT_UP_QUEUE_TRACKER.py) 的日志风格（毫秒时间戳 + 自动补全 `代码(中文名称)`）。
- **单线程非阻塞**：全部流程由 `init`、`schedule_run` 和 `subscribe_quote` 回调驱动，`handlebar` 为空实现，不使用线程或 `sleep`。
- **盘后不扰实盘**：`09:26:00` 统一汇总完成后，于 `09:26:05` 自动退订全部 L2 订阅并取消定时器，为 `09:30` 连续竞价实盘模型让出全部回调带宽。

## 2. 全流程时间轴

| 时间节点 | 动作 | 说明 |
| --- | --- | --- |
| 启动 `init`（建议 `09:10 ~ 09:20`） | 盘前静态底池锁定 | 读取沪深主板，剔除 ST/`*ST`/退市/显式停牌，按 `PreClose * FloatVolume <= 100亿` 锁定静态底池；打印 5 只样本供首日核对 `FloatVolume` 单位。 |
| `09:24:15` | 预热扫描（可选诊断） | 对静态底池分批调用 `get_full_tick`，仅打印耗时和当前 `> 5%` 数量，不订阅行情。 |
| `09:24:35`（`09:24:40` 前完成） | 最终筛选、定池与 L2 订阅 | 取 `09:24:35` 最新竞价虚拟撮合价，筛出高开 `> 5%`、非封死一字涨停的标的（保留涨停价但仍有未匹配卖单的标的）；超过 50 只按 `09:24:35` 虚拟匹配成交额降序截断前 50 只，立即订阅 `l2quote`、`l2order`、`l2transaction`。 |
| `09:24:57.000 ~ 09:25:00.000` | 最后 3 秒重点采样 | 缓存事件时间落在 `09:24:57.000 ~ 09:25:00.000` 的买方委托，并保留 `09:24:57` 前后与 `09:25:00` 的 `l2quote` 盘口。 |
| `09:25:00.000 ~ 09:26:00.000` | 撮合确认与延时消化尾窗 | 延长至 `09:26:00`，充分消化 `09:25` 爆发的延时 `l2order` / `l2transaction` / `l2quote`；剔除 `tradeFlag=3` 撤单，按 `buyNo` 聚合集合竞价实际成交。 |
| `09:26:00` | 统一关联与输出榜单 | 一次性执行 `get_full_tick` 小池兜底确认权威开盘价/开盘额，完成 `entrustNo <-> buyNo` 归因，输出 `[AUCTION_WATCH_SUMMARY]`、`[AUCTION_WATCH_RANK]`、`[AUCTION_WATCH_CANDIDATES]`。 |
| `09:26:05` | 自动退订与清理 | 退订全部 L2 订阅并清理定时器。 |

> **晚启动保护**：若在 `09:24:40` 之后启动模型（例如盘中误启动或盘后测试），仅完成盘前静态底池自检并打印 `[AUCTION_WATCH_LATE_START]`，不订阅任何盘中 L2 行情。

## 3. 关键筛选与盘口语义

### 3.1 主板与流通市值锁定

- 主板代码前缀：沪市 `600/601/603/605`，深市 `000/001/002/003`。
- 剔除名称含 `ST` 或 `退` 的标的，以及 `InstrumentStatus` / `IsSuspended` 显式停牌标的。
- 流通股本字段兼容 `FloatVolume` 与 `FloatVolumn`（QMT 常见拼写差异），盘前流通市值 `= PreClose * FloatVolume <= 100亿`。

### 3.2 竞价高开与“保留涨停价但有未匹配卖单”

在集合竞价阶段：

- 同价撮合盘口（`bidPrice[0] == askPrice[0] > 0`）：
  - `virtual_price = bidPrice[0]`
  - `matched_lots = min(bidVol[0], askVol[0])`
  - `matched_amount = virtual_price * matched_lots * 100`
  - `unmatched_buy_lots = bidVol[1]`
  - `unmatched_sell_lots = askVol[1]`
- 纯买一封死盘口（`bidPrice[0] > 0` 且 `askPrice[0] == 0`）：
  - `virtual_price = bidPrice[0]`，`matched_amount = 0`，`unmatched_sell_lots = 0`。

过滤判定：

1. 高开涨幅 `virtual_price / pre_close - 1 > 0.05`（带 `1e-9` 浮点保护，严格大于 `+5%`）。
2. 当 `virtual_price >= limit_up - 1e-6` 时：
   - 若 `unmatched_sell_lots <= 0`：判定为封死一字涨停，**剔除**；
   - 若 `unmatched_sell_lots > 0`：判定为涨停价但仍有未匹配卖单（可能开板），**保留**并标记 `risk_lu=Y`。
3. 超过 `MAX_WATCH_STOCKS = 50` 时，按 `09:24:35` 的 `matched_amount` 降序、再按涨幅降序截断前 50 只。

## 4. 尾盘 3 秒大单主动买入与 `buyNo` 成交归因

由于 `09:25:00` 集中撮合可能带来回调延迟或 `l2order` 与 `l2transaction` 到达乱序，模型采用**回调轻量缓存 + `09:26:00` 统一关联**的架构：

1. **`l2order`（委托流）**：
   - 仅保留事件时间在 `09:24:57.000 ~ 09:25:00.000` 内的非撤单买方委托（允许在 `09:25:00 ~ 09:26:00` 之间延迟到达）；
   - 委托金额 `order_amount = reported_amount or price * volume`（`l2order.volume` 单位为股）；
   - `order_amount > 1,000,000` 元标记为大单；
   - `entrustNo` 做规范化去前导零，全 0 视作无效编号不参与 `buyNo` 匹配。
2. **`l2transaction`（逐笔成交流）**：
   - 仅保留事件时间在 `09:25:00.000 ~ 09:26:00.000` 内且非撤单（排除 `tradeFlag == 3` 等撤单标志）的成交；
   - 按规范化后的 `buyNo` 聚合每笔买方委托对应的全部撮合分笔成交量与成交额（同一笔大买单拆成多笔成交时只计 1 笔大单，累加总成交额）。
3. **两套成交口径并存**：
   - **严格溢价已成交（主排序口径）**：`order_price > final_match_price` 且 `order_amount > 100万` 且 `buyNo` 确认已成交；
   - **有效大单已成交（辅口径）**：`order_price >= final_match_price` 且 `order_amount > 100万` 且 `buyNo` 确认已成交（包含平价申报并成交的大单）。
4. **沪深数据差异与降级标注（`l2_detail_status`）**：
   - `ORDER_AND_TX_MATCHED`：同时具备最后 3 秒买单与 `09:25` 成交，且 `buyNo` 命中（深市预期常态）；
   - `ORDER_AND_TX_NO_MATCH`：同时具备最后 3 秒买单与成交，但 `buyNo` 未命中（自动输出 `[AUCTION_WATCH_BUYNO_DIAG]` 样本便于核对券商编号格式）；
   - `TX_ONLY_NO_ORDER`：有 `09:25` 成交但竞价期未推 `l2order`（沪市常见情况，此时以 `l2quote` 的最后 3 秒盘口匹配额增量 `delta3s` 与价格抬升作为参考，精选标记为 `BOOK_3S_SURGE_NO_ORDER`，绝不与实证成交混淆）；
   - `ORDER_ONLY_NO_TX` / `QUOTE_ONLY`：缺少逐笔成交或仅收到盘口快照。

## 5. 光大 QMT 实机观测记录（2026-12-29 首日空跑）

2026-12-29 实机空跑已验证以下真实行为并反哺代码：

1. **股本与市值**：`FloatVolume` 单位确认是**股**；盘前筛选 5226 → 3193 主板 → 2042 静态底池耗时约 `110~125 ms`，`09:24:35` 终筛耗时 `63 ms`，`09:24:35.076` 完成 27 个订阅，远早于 `09:24:40`。
2. **沪深竞价 L2 完整度与延迟**：光大 QMT 沪深两市在竞价期间均推送 `l2order` 与 `l2transaction` 且 `buyNo` 可精准命中（当日 9 只中 8 只为 `ORDER_AND_TX_MATCHED`，仅 1 只极小成交额无最后 3 秒买单）。沪市回调最大延迟达 `10~15.6 秒`，延长尾窗至 `09:26:00` 完整消化了全部延迟数据。
3. **停牌状态字段**：实测 `InstrumentStatus > 0` 表示连续停牌天数（当日 08:08→09:08 观测到 `1->2, 4->5, 10->11, 17->18`），已将停牌过滤放宽至任意数值 `> 0`。
4. **逐笔成交去重字段**：实测光大 QMT `l2transaction` 唯一序号字段为 `tradeIndex`，已加入去重主键优先列表。
5. **日志防乱码/防吞数字**：大 QMT Python 3.12 输出 UTF-8 日志经过 C++ 日志桥按 GBK 切分时，紧跟数字的汉字会吞掉数字首位；因此结构化日志指标与单位统一采用纯 ASCII（`yi`/`w`/`ord=`/`fill=`/`pct=`/`lift=`），仅股票名称保留中文并用括号与空格隔离。

