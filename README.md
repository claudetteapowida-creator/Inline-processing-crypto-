# BTC Elite Trading Terminal v5.3

Real-time BTC/USDT signal engine with integrated **paper + live trading bot**, equity tracking, and full browser-based dashboard.

## Quick Start (Windows 11)

1. Unzip the project folder anywhere
2. Double-click `start.bat`
3. Open browser → `http://127.0.0.1:8000`

`start.bat` auto-checks Python, installs deps, creates `.env`, launches server.

---

## Architecture

```
Binance WebSocket ──► DataFeed ──► StrategyEngine ──► TradingSignal
                                                            │
                                                      TraderEngine
                                                     ┌──────┴──────┐
                                                   PAPER          LIVE
                                                     └──────┬──────┘
                          BroadcastManager ◄──── Portfolio Updates
                                │
                          WebSocket clients (dashboard)
```

---

## Configuration (`.env`)

Copy `.env.example` → `.env` and edit.

### Paper Trading (always on — no API keys needed)
| Variable | Default | Description |
|---|---|---|
| `PAPER_BALANCE` | `1000.0` | Starting virtual USDT |
| `PAPER_MAX_POSITION_PCT` | `10.0` | Max % of balance per trade |
| `PAPER_MAX_OPEN_TRADES` | `3` | Concurrent positions |
| `PAPER_CONFIDENCE_THRESHOLD` | `65.0` | Min signal score to trade |
| `PAPER_TRAILING_STOP` | `true` | Enable trailing stop |
| `PAPER_TRAIL_ACTIVATE_PCT` | `1.5` | Profit % to activate trail |
| `PAPER_TRAIL_DISTANCE_PCT` | `0.8` | Trail distance % |
| `PAPER_DAILY_LOSS_LIMIT_PCT` | `5.0` | Daily loss killswitch |
| `PAPER_MAX_DRAWDOWN_PCT` | `15.0` | Global drawdown killswitch |

### Live Trading (Binance — REAL MONEY)
| Variable | Default | Description |
|---|---|---|
| `LIVE_TRADING_ENABLED` | `false` | Master switch |
| `LIVE_DRY_RUN` | `true` | `true` = log only, `false` = real execution |
| `BINANCE_API_KEY` | *(empty)* | Binance API key |
| `BINANCE_API_SECRET` | *(empty)* | Binance API secret |
| `LIVE_CONFIDENCE_THRESHOLD` | `80.0` | Higher bar for real money |
| `LIVE_MAX_POSITION_PCT` | `5.0` | Smaller size for live |

**Safety Protocol:**
1. Keep `LIVE_DRY_RUN=true` — verify orders log correctly for several signals
2. Only set `LIVE_DRY_RUN=false` when satisfied
3. Never risk more than you can afford to lose

---

## Dashboard Panels

**Trader Dock (bottom — always visible)**
Stats bar: `BALANCE USDT · BALANCE BTC · TOTAL VALUE · P&L · WIN RATE · DRAWDOWN`

| Tab | Content |
|---|---|
| Open Positions | Live: direction, entry, SL/TP, unrealized P&L, trail stop |
| Trade History | Last 100 closed trades: status, P&L, exit reason, timestamps |
| Equity Curve | Portfolio value chart vs initial balance |
| Config | Live config controls, reset paper balance |

---

## Signal Logic (strict — ALL 4 required simultaneously)

**BUY:** `EMA9 > EMA21` AND `price > EMA9` AND `RSI ≥ 50` AND `MACD hist > 0` AND `volume spike`
**SELL:** `EMA9 < EMA21` AND `price < EMA9` AND `RSI ≤ 50` AND `MACD hist < 0` AND `volume spike`

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/` | Dashboard |
| GET | `/btc/signal` | Current signal inline |
| GET | `/signals/history` | Last 50 signals (DB) |
| POST | `/api/interval` | Change candle interval |
| GET | `/api/snapshot` | Live state snapshot |
| GET | `/health` | Health check |
| GET | `/trader/state` | Paper + live trader state |
| GET | `/trader/trades` | Trade history |
| GET | `/trader/equity` | Equity curve data |
| POST | `/trader/config` | Update trader config live |
| POST | `/trader/reset` | Reset paper balance |
| GET | `/docs` | Swagger UI |

---

## Requirements

- Python 3.11+
- Windows 11 / Linux / macOS
- Internet (Binance WebSocket)
- Live trading: Binance account + Spot trading API key

