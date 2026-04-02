"""
utils/config.py — Centralized configuration for BTC Elite v5.0

Changes from v4:
  - Removed Qt-specific settings
  - Added FastAPI / uvicorn settings
  - Added day_open refresh interval
"""

from pathlib import Path
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── Server ────────────────────────────────────────────────────────────────
    host: str = Field("127.0.0.1", description="Server bind host")
    port: int = Field(8000, ge=1024, le=65535, description="Server bind port")

    # ── WebSocket / Feed ──────────────────────────────────────────────────────
    ws_symbol: str = Field("btcusdt")
    ws_interval: str = Field("1m")
    ws_reconnect_delay: float = Field(1.0, ge=0.1)
    ws_max_reconnect_delay: float = Field(60.0, ge=1.0)
    ws_ping_interval: float = Field(20.0)
    ws_ping_timeout: float = Field(10.0)

    # ── Strategy / Indicators ─────────────────────────────────────────────────
    rsi_period: int = Field(14, ge=2, le=50)
    rsi_oversold: float = Field(35.0, ge=5.0, le=49.0)
    rsi_overbought: float = Field(65.0, ge=51.0, le=95.0)
    ema_fast: int = Field(9, ge=2, le=50)
    ema_slow: int = Field(21, ge=5, le=200)
    macd_fast: int = Field(12, ge=2, le=50)
    macd_slow: int = Field(26, ge=5, le=200)
    macd_signal_period: int = Field(9, ge=2, le=50)
    signal_confirmation_periods: int = Field(2, ge=1, le=10)
    volume_spike_multiplier: float = Field(1.5, ge=1.0, le=10.0)
    min_candles_for_signal: int = Field(30, ge=10)

    # ── Risk Management ───────────────────────────────────────────────────────
    stop_loss_pct: float = Field(2.0, ge=0.1, le=20.0)
    take_profit_pct: float = Field(4.0, ge=0.1, le=50.0)

    # ── Data Retention ────────────────────────────────────────────────────────
    candle_history_size: int = Field(200, ge=50, le=1000)

    # ── Logging ───────────────────────────────────────────────────────────────
    log_level: str = Field("INFO")
    log_file: str = Field("logs/btc_elite.log")
    log_max_bytes: int = Field(10 * 1024 * 1024)
    log_backup_count: int = Field(5)

    # ── Notifications (optional) ──────────────────────────────────────────────
    telegram_bot_token: str = Field("")
    telegram_chat_id: str = Field("")
    gmail_sender: str = Field("")
    gmail_app_password: str = Field("")
    gmail_recipient: str = Field("")

    # ── Trader — Paper mode ───────────────────────────────────────────────────
    paper_balance: float = Field(1000.0, ge=1.0, description="Starting virtual USDT balance")
    paper_max_position_pct: float = Field(10.0, ge=0.5, le=100.0, description="Max % of balance per trade")
    paper_max_open_trades: int = Field(3, ge=1, le=20, description="Max concurrent open positions")
    paper_confidence_threshold: float = Field(65.0, ge=0.0, le=100.0, description="Min signal confidence to trade")
    paper_trailing_stop: bool = Field(True, description="Enable trailing stop loss")
    paper_trail_activate_pct: float = Field(1.5, ge=0.1, le=20.0, description="Profit % to activate trail")
    paper_trail_distance_pct: float = Field(0.8, ge=0.1, le=20.0, description="Trail distance %")
    paper_daily_loss_limit_pct: float = Field(5.0, ge=0.1, le=50.0, description="Daily loss killswitch %")
    paper_max_drawdown_pct: float = Field(15.0, ge=1.0, le=100.0, description="Global drawdown killswitch %")

    # ── Trader — Live mode (Binance) ──────────────────────────────────────────
    binance_api_key: str = Field("", description="Binance API key (live trading)")
    binance_api_secret: str = Field("", description="Binance API secret (live trading)")
    live_trading_enabled: bool = Field(False, description="Enable live trading (requires API keys)")
    live_dry_run: bool = Field(True, description="Dry run: log orders but don't submit to exchange")
    live_confidence_threshold: float = Field(80.0, ge=0.0, le=100.0, description="Higher threshold for real money")
    live_max_position_pct: float = Field(5.0, ge=0.5, le=50.0, description="Smaller position size for live")

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        valid = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper = v.upper()
        if upper not in valid:
            raise ValueError(f"log_level must be one of {valid}")
        return upper

    @field_validator("ws_interval")
    @classmethod
    def validate_interval(cls, v: str) -> str:
        valid = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"}
        if v not in valid:
            raise ValueError(f"ws_interval must be one of {valid}")
        return v

    # ── Computed ──────────────────────────────────────────────────────────────

    @property
    def ws_kline_url(self) -> str:
        return f"wss://stream.binance.com:9443/ws/{self.ws_symbol}@kline_{self.ws_interval}"

    @property
    def ws_trade_url(self) -> str:
        return f"wss://stream.binance.com:9443/ws/{self.ws_symbol}@aggTrade"

    @property
    def binance_klines_url(self) -> str:
        symbol = self.ws_symbol.upper()
        return (
            f"https://api.binance.com/api/v3/klines"
            f"?symbol={symbol}&interval={self.ws_interval}&limit={self.candle_history_size}"
        )

    @property
    def binance_day_kline_url(self) -> str:
        symbol = self.ws_symbol.upper()
        return f"https://api.binance.com/api/v3/klines?symbol={symbol}&interval=1d&limit=1"

    @property
    def binance_price_url(self) -> str:
        return f"https://api.binance.com/api/v3/ticker/price?symbol={self.ws_symbol.upper()}"

    @property
    def coingecko_price_url(self) -> str:
        return "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd"

    @property
    def telegram_enabled(self) -> bool:
        return bool(self.telegram_bot_token and self.telegram_chat_id)

    @property
    def email_enabled(self) -> bool:
        return bool(self.gmail_sender and self.gmail_app_password and self.gmail_recipient)

    @property
    def telegram_api_url(self) -> str:
        return f"https://api.telegram.org/bot{self.telegram_bot_token}/sendMessage"

    @property
    def log_dir(self) -> Path:
        return Path(self.log_file).parent


settings = Settings()
