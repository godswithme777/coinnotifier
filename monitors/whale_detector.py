from __future__ import annotations
"""
WhaleDetector — detects large trades and order book imbalances.

Uses Binance public APIs (no key needed):
  /api/v3/trades       — recent trades, filter for large USDT values
  /api/v3/depth        — order book snapshot, compute buy/sell imbalance

A "whale trade" = single trade ≥ WHALE_TRADE_MIN_USDT (default $50,000)
A "buy wall"    = bid_volume / ask_volume ≥ BUY_WALL_RATIO (default 1.8)
"""

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional
import aiohttp

from utils.config import Config
from utils.logger import setup_logger

logger = setup_logger("whale")


@dataclass
class WhaleSignal:
    """Large trade or order book imbalance detected for a coin."""
    symbol: str
    signal_type: str          # "whale_buy" | "whale_sell" | "buy_wall" | "sell_wall"
    value_usdt: float         # trade size or wall depth in USDT
    bid_ask_ratio: float      # bid_vol / ask_vol from order book
    whale_trade_count: int    # number of whale trades in recent window
    largest_trade_usdt: float
    detected_at: datetime = field(default_factory=datetime.utcnow)

    @property
    def is_bullish(self) -> bool:
        return self.signal_type in ("whale_buy", "buy_wall")

    @property
    def summary(self) -> str:
        return (
            f"{self.symbol} {self.signal_type.upper()}: "
            f"${self.value_usdt:,.0f} | "
            f"bid/ask={self.bid_ask_ratio:.2f} | "
            f"{self.whale_trade_count} whale trades"
        )


class WhaleDetector:
    def __init__(self, config: Config):
        self.config = config
        self._session: Optional[aiohttp.ClientSession] = None
        # Cache order book per symbol (expensive to fetch for all coins)
        self._depth_cache: dict = {}    # symbol -> (timestamp, data)
        self._depth_ttl = 60            # 1 minute cache

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10),
                headers={"User-Agent": "CryptoPumpMonitor/1.0"},
            )
        return self._session

    async def get_signals_for_coins(self, symbols: List[str]) -> Dict[str, WhaleSignal]:
        """
        Analyze top candidates for whale activity.
        Returns dict of symbol -> WhaleSignal (only if whale activity detected).
        Limits to top 15 symbols to avoid rate limiting.
        """
        targets = symbols[:15]
        tasks = [self._analyze_symbol(sym) for sym in targets]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        signals = {}
        for i, result in enumerate(results):
            if isinstance(result, WhaleSignal):
                signals[targets[i]] = result
                logger.info(f"🐋 {result.summary}")

        return signals

    async def _analyze_symbol(self, symbol: str) -> Optional[WhaleSignal]:
        """Fetch trades + order book concurrently, combine into signal."""
        try:
            trades_task = self._fetch_recent_trades(symbol)
            depth_task = self._fetch_order_book(symbol)

            trades, depth = await asyncio.gather(trades_task, depth_task, return_exceptions=True)

            if isinstance(trades, Exception):
                trades = []
            if isinstance(depth, Exception):
                depth = None

            # ── Whale trade analysis ──────────────────────────────────
            whale_buys = []
            whale_sells = []

            for t in (trades or []):
                try:
                    qty = float(t["qty"])
                    price = float(t["price"])
                    value_usdt = qty * price
                    if value_usdt >= self.config.WHALE_TRADE_MIN_USDT:
                        is_buy = not t.get("isBuyerMaker", True)  # maker=sell, taker=buy
                        if is_buy:
                            whale_buys.append(value_usdt)
                        else:
                            whale_sells.append(value_usdt)
                except (KeyError, ValueError):
                    continue

            total_whale_trades = len(whale_buys) + len(whale_sells)
            largest = max(whale_buys + whale_sells, default=0)
            total_buy_value = sum(whale_buys)
            total_sell_value = sum(whale_sells)

            # ── Order book imbalance ─────────────────────────────────
            bid_ask_ratio = 1.0
            if depth:
                bid_vol = sum(float(b[1]) for b in depth.get("bids", [])[:20])
                ask_vol = sum(float(a[1]) for a in depth.get("asks", [])[:20])
                bid_ask_ratio = (bid_vol / ask_vol) if ask_vol > 0 else 1.0

            # ── Determine signal type ────────────────────────────────
            has_whale_activity = total_whale_trades >= self.config.WHALE_MIN_TRADES
            has_buy_wall = bid_ask_ratio >= self.config.BUY_WALL_RATIO
            has_sell_wall = bid_ask_ratio <= (1.0 / self.config.BUY_WALL_RATIO)

            if not has_whale_activity and not has_buy_wall and not has_sell_wall:
                return None

            # Classify signal
            if has_buy_wall and total_buy_value >= total_sell_value:
                signal_type = "buy_wall"
                value = total_buy_value
            elif has_sell_wall:
                signal_type = "sell_wall"
                value = total_sell_value
            elif total_buy_value > total_sell_value:
                signal_type = "whale_buy"
                value = total_buy_value
            else:
                signal_type = "whale_sell"
                value = total_sell_value

            return WhaleSignal(
                symbol=symbol,
                signal_type=signal_type,
                value_usdt=value,
                bid_ask_ratio=bid_ask_ratio,
                whale_trade_count=total_whale_trades,
                largest_trade_usdt=largest,
            )

        except Exception as e:
            logger.debug(f"Whale analysis error for {symbol}: {e}")
            return None

    async def _fetch_recent_trades(self, symbol: str) -> list:
        """Fetch last 500 trades for a symbol."""
        try:
            session = await self._get_session()
            url = f"{self.config.BINANCE_BASE_URL}/api/v3/trades"
            params = {"symbol": symbol, "limit": 500}
            async with session.get(url, params=params) as resp:
                if resp.status == 200:
                    return await resp.json()
        except Exception as e:
            logger.debug(f"Trades fetch failed for {symbol}: {e}")
        return []

    async def _fetch_order_book(self, symbol: str) -> Optional[dict]:
        """Fetch top 20 levels of order book."""
        import time
        now = time.time()
        cached = self._depth_cache.get(symbol)
        if cached and (now - cached[0]) < self._depth_ttl:
            return cached[1]

        try:
            session = await self._get_session()
            url = f"{self.config.BINANCE_BASE_URL}/api/v3/depth"
            params = {"symbol": symbol, "limit": 20}
            async with session.get(url, params=params) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    self._depth_cache[symbol] = (now, data)
                    return data
        except Exception as e:
            logger.debug(f"Order book fetch failed for {symbol}: {e}")
        return None
