# SELL_BELOW_X_PERCENT

入口文件：`SELL_BELOW_X_PERCENT.py`。

当新鲜 `l2quote` 买一价先涨过 `SELL_THRESHOLD_PERCENT`，之后再次跌破该阈值时，按触发时买五限价卖出配置数量。若触发行情没有有效买五价，该次信号会跳过。阈值默认 9%，可在入口文件中调整。

运行前填写 `POOL_TRADE_DATE` 和 `SELL_POOL`。当前股票池为空，因此模型会安全退出，直至配置目标股票及每只股票的目标卖出股数。详细规则见 [DESIGN.md](DESIGN.md)。
