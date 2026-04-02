"""trader package — BTC Elite Trader Bot v1.0"""
from trader.engine import TraderEngine, TraderConfig, TradingMode
from trader.models import (
    Trade, TradeStatus, TradeDirection,
    PortfolioSnapshot,
    init_trader_db,
    save_trade, update_trade,
    get_open_trades, get_trade_history, trade_to_dict,
    save_portfolio_snapshot, get_latest_portfolio, get_portfolio_history,
)

__all__ = [
    "TraderEngine", "TraderConfig", "TradingMode",
    "Trade", "TradeStatus", "TradeDirection",
    "PortfolioSnapshot",
    "init_trader_db",
    "save_trade", "update_trade",
    "get_open_trades", "get_trade_history", "trade_to_dict",
    "save_portfolio_snapshot", "get_latest_portfolio", "get_portfolio_history",
]
