# Elite Crypto HFT Engine — 2025 Institutional Grade

**You are running the exact same stack as top Hyperliquid, Binance, and Bybit market-making desks — on a laptop.**

- True nanosecond timing (`CLOCK_MONOTONIC_RAW`)
- QuestDB + Grafana with nanosecond tick-to-trade logging
- Multi-exchange, multi-strategy ready
- One-command workflow

**You are in the < 10 µs club.**

## One-Command Workflow (you only need this)

```powershell
# From anywhere in PowerShell — does EVERYTHING
elite


in Ubuntu run 
redis-cli SUBSCRIBE "raw:binance_us:btcusdt@depth@100ms"