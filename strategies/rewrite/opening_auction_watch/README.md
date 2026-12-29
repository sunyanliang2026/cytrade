# 大 QMT 集合竞价分层筛选与最后 1 秒 L2 抢筹观察策略（v2）

## 目录说明

- [QMT_OPENING_AUCTION_WATCH.py](QMT_OPENING_AUCTION_WATCH.py)：大 QMT 原生内置 Python 3.12 策略入口（GBK 编码，纯观察、零下单、零文件读写、纯 ASCII 数值日志）。
- [DESIGN.md](DESIGN.md)：两阶段定池（`09:24:35` + `09:24:53`）、封死一字开板拐头识别、最后 1 秒防拆单指标与 A/B 分级说明。
- `tests/test_opening_auction_watch.py`：离线单元测试。

## 快速使用（大 QMT）

1. 将 `QMT_OPENING_AUCTION_WATCH.py` 复制到大 QMT 的 Python 策略目录（保持 GBK 编码）并重新加载。
2. 在交易日 **`09:20` 之前** 启动该策略（不绑定账户、不下单）。
3. `09:26:00` 后在大 QMT 日志中检索以下标签查看结果：
   - `[AUCTION_WATCH_POOL_LOCKED]` / `[AUCTION_WATCH_STAGE2_TOPUP]`：`09:24:35` 第一梯队与 `09:24:53` 第二阶段延迟补池（含封死一字小配额与 `+2%~+5%` 偷袭池）；
   - `[AUCTION_WATCH_SUMMARY]`：整体漏斗、A/B 候选数与 L2 状态分布；
   - `[AUCTION_WATCH_CANDIDATES_A]` / `[AUCTION_WATCH_CANDIDATES_B]`：按开盘体量/换手率与开盘强度分级的精选标的；
   - `[AUCTION_WATCH_RANK]`：全部监控标的明细（含 `l1s_big`、`l1s_mid`、`l1s_all`、`l1s_lu`、`to`、`hook`、`lu_hook` 及纯观测 `l1s_sell`）；
   - `[AUCTION_WATCH_CLEANUP]`：`09:26:05` 自动退订确认。

## 本地验证命令

```bash
python3 -m py_compile strategies/rewrite/opening_auction_watch/QMT_OPENING_AUCTION_WATCH.py
python3 -m unittest discover -s strategies/rewrite/opening_auction_watch/tests -v
```
