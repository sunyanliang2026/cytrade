# 大 QMT 集合竞价高开筛选与尾盘 3 秒 L2 抢筹观察策略

## 目录说明

- [QMT_OPENING_AUCTION_WATCH.py](QMT_OPENING_AUCTION_WATCH.py)：大 QMT 原生内置 Python 3.12 策略入口（GBK 编码，纯观察、零下单、零文件读写）。
- [DESIGN.md](DESIGN.md)：筛选口径、盘口语义、尾盘 3 秒 `buyNo` 归因与日志标签说明。
- `tests/test_opening_auction_watch.py`：离线单元测试（覆盖盘前过滤、涨停带未匹配卖单保留、超 50 只截断、延迟/乱序 `buyNo` 成交归因、沪市兜底、晚启动保护与 `09:26:05` 自动退订）。

## 快速使用（大 QMT）

1. 将 `QMT_OPENING_AUCTION_WATCH.py` 复制到大 QMT 的 Python 策略目录（保持 GBK 编码）。
2. 在交易日 **`09:20` 之前** 启动该策略（实盘/模拟行情模式均可，策略不绑定账户也不下单）。
3. `09:26:00` 后在大 QMT 日志中检索以下标签查看结果：
   - `[AUCTION_WATCH_UNIVERSE]` / `[AUCTION_WATCH_FLOAT_SAMPLE]`：盘前主板底池与流通市值样本自检；
   - `[AUCTION_WATCH_POOL_LOCKED]` / `[AUCTION_WATCH_POOL_LIST]`：`09:24:35` 锁定的 `<= 50` 只监控池；
   - `[AUCTION_WATCH_SUMMARY]`：整体漏斗与 L2 数据状态分布；
   - `[AUCTION_WATCH_RANK]`：按最后 3 秒 `> 100 万` 严格溢价已成交额排序的完整榜单；
   - `[AUCTION_WATCH_CANDIDATES]`：精选抢筹标的汇总行；
   - `[AUCTION_WATCH_CLEANUP]`：`09:26:05` 自动退订确认。

## 本地验证命令

```bash
python3 -m py_compile strategies/rewrite/opening_auction_watch/QMT_OPENING_AUCTION_WATCH.py
python3 -m unittest discover -s strategies/rewrite/opening_auction_watch/tests -v
```
