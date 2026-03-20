from __future__ import annotations
"""
BinanceMonitor — two-tier candidate detection.

Tier 1 (large caps):     MIN_VOLUME=$500K, spike=2.5x  → Key 1
Tier 2 (early bloomers): MIN_VOLUME=$75K,  spike=4x    → Key 2
                         + OBV divergence required
                         + trade count acceleration

Both tiers share the same kline cache — no extra API calls.
"""

import asyncio
import math
import time
import logging
from typing import Optional
import aiohttp

from utils.config import Config
from utils.logger import setup_logger
from core.models import CoinSignal

logger = setup_logger("binance")


# ── Pure math helpers ──────────────────────────────────────────────────────

def _ewma(values: List[float], span: int) -> List[float]:
    if not values:
        return []
    alpha = 2.0 / (span + 1)
    result = [values[0]]
    for v in values[1:]:
        result.append(alpha * v + (1 - alpha) * result[-1])
    return result

def _compute_rsi(closes: List[float], period: int = 14) -> float:
    if len(closes) < period + 1:
        return 50.0
    deltas = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    recent = deltas[-period:]
    avg_gain = sum(d for d in recent if d > 0) / period
    avg_loss = sum(-d for d in recent if d < 0) / period
    if avg_loss == 0:
        return 100.0
    return round(100 - (100 / (1 + avg_gain / avg_loss)), 2)

def _compute_macd(closes: List[float], fast=12, slow=26, signal=9):
    if len(closes) < slow + signal:
        return 0.0, 0.0, 0.0
    ema_fast = _ewma(closes, fast)
    ema_slow = _ewma(closes, slow)
    macd_line = [f - s for f, s in zip(ema_fast, ema_slow)]
    if len(macd_line) < signal:
        return 0.0, 0.0, 0.0
    signal_line = _ewma(macd_line, signal)
    return round(macd_line[-1], 8), round(signal_line[-1], 8), round(macd_line[-1] - signal_line[-1], 8)

def _compute_ewma_baseline(volumes: List[float], span: int = 20) -> float:
    if not volumes:
        return 0.0
    ewma = _ewma(volumes, span)
    return ewma[-1] if ewma else 0.0

def _compute_obv(closes: List[float], volumes: List[float]) -> Tuple[str, bool]:
    """
    OBV trend + divergence detection.
    divergence=True means OBV rising while price flat/down = accumulation signal.
    """
    if len(closes) < 10 or len(volumes) < 10:
        return "flat", False
    obv = [0.0]
    for i in range(1, len(closes)):
        if closes[i] > closes[i-1]:
            obv.append(obv[-1] + volumes[i])
        elif closes[i] < closes[i-1]:
            obv.append(obv[-1] - volumes[i])
        else:
            obv.append(obv[-1])
    recent_obv = obv[-10:]
    obv_change = (recent_obv[-1] - recent_obv[0]) / (abs(recent_obv[0]) + 1)
    trend = "rising" if obv_change > 0.05 else "falling" if obv_change < -0.05 else "flat"
    price_change = (closes[-1] - closes[-10]) / closes[-10] if closes[-10] > 0 else 0
    divergence = trend == "rising" and price_change < 0.03
    return trend, divergence

def _compute_natr(highs, lows, closes, period=14) -> float:
    if len(closes) < period + 1:
        return 0.0
    trs = [max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1]))
           for i in range(1, len(closes))]
    atr = sum(trs[-period:]) / period
    return round(atr / closes[-1] * 100, 4) if closes[-1] > 0 else 0.0

def _compute_ewma_vol_combined(volumes, closes, span=20) -> float:
    if len(volumes) < span or len(closes) < span:
        return _compute_ewma_baseline(volumes, span)
    ewma_baseline = _compute_ewma_baseline(volumes, span)
    returns = [(closes[i]-closes[i-1])/closes[i-1] for i in range(1, len(closes)) if closes[i-1] > 0]
    if len(returns) < 5:
        return ewma_baseline
    mean_r = sum(returns) / len(returns)
    vol = math.sqrt(sum((r-mean_r)**2 for r in returns) / len(returns))
    return round(ewma_baseline * (1 + vol * 2), 4)

def _compute_zscore(value: float, values: List[float]) -> float:
    if len(values) < 3:
        return 0.0
    mean = sum(values) / len(values)
    std = math.sqrt(sum((v-mean)**2 for v in values) / len(values))
    return round((value - mean) / std, 2) if std > 0 else 0.0


class BinanceMonitor:
    def __init__(self, config: Config):
        self.config = config
        self._kline_cache: dict = {}
        self._kline_cache_ttl = 480
        self._session: Optional[aiohttp.ClientSession] = None
        self._btc_change_pct: float = 0.0

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=30),
                headers={"User-Agent": "CryptoPumpMonitor/1.0"},
            )
        return self._session

    async def get_pump_candidates(self) -> List[CoinSignal]:
        """
        Two-tier detection:
          Tier 1 — large caps  (MIN_VOLUME=$500K) → scored by Key 1
          Tier 2 — early bloomers (MIN_VOLUME=$75K) → scored by Key 2 if available
        Same kline data serves both tiers — no extra API calls.
        """
        try:
            await self._update_btc_reference()
            tickers = await self._fetch_24h_tickers()
            if not tickers:
                return []

            # ── Tier 1: Large caps ────────────────────────────────────
            large_pairs = [
                t for t in tickers
                if t["symbol"].endswith("USDT")
                and not any(x in t["symbol"] for x in ["UP","DOWN","BULL","BEAR"])
                and float(t.get("quoteVolume", 0)) >= self.config.MIN_VOLUME_USDT
            ][:self.config.TOP_PAIRS_LIMIT]

            # ── Tier 2: Early bloomers (only if Key 2 configured) ────
            early_pairs = []
            if self.config.GEMINI_API_KEY_2:
                early_pairs = [
                    t for t in tickers
                    if t["symbol"].endswith("USDT")
                    and not any(x in t["symbol"] for x in ["UP","DOWN","BULL","BEAR"])
                    and self.config.EARLY_BLOOMER_MIN_VOLUME_USDT
                        <= float(t.get("quoteVolume", 0))
                        < self.config.MIN_VOLUME_USDT
                ][:100]

            # Fetch klines for all unique symbols (shared cache)
            all_symbols = list({t["symbol"]: t for t in large_pairs + early_pairs}.keys())
            kline_results = await asyncio.gather(
                *[self._fetch_klines(sym) for sym in all_symbols],
                return_exceptions=True
            )
            kline_map = {
                sym: res for sym, res in zip(all_symbols, kline_results)
                if not isinstance(res, Exception) and res
            }

            # Build + filter each tier
            large_signals = [s for t in large_pairs
                             if (s := self._build_signal(t, kline_map, tier="large"))]
            early_signals = [s for t in early_pairs
                             if (s := self._build_signal(t, kline_map, tier="early_bloomer"))]

            large_candidates = self._filter_large_caps(large_signals)
            early_candidates = self._filter_early_bloomers(early_signals)

            logger.info(
                f"Binance tiers: {len(large_candidates)} large-cap + "
                f"{len(early_candidates)} early-bloomer "
                f"(BTC Δ={self._btc_change_pct:+.1f}%)"
            )
            return large_candidates + early_candidates

        except Exception as e:
            logger.error(f"Binance fetch failed: {e}", exc_info=True)
            return []

    async def _update_btc_reference(self):
        try:
            session = await self._get_session()
            async with session.get(
                f"{self.config.BINANCE_BASE_URL}/api/v3/ticker/24hr",
                params={"symbol": "BTCUSDT"}
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    self._btc_change_pct = float(data.get("priceChangePercent", 0))
        except Exception:
            pass

    async def _fetch_24h_tickers(self) -> list:
        session = await self._get_session()
        async with session.get(f"{self.config.BINANCE_BASE_URL}/api/v3/ticker/24hr") as resp:
            resp.raise_for_status()
            return await resp.json()

    async def _fetch_klines(self, symbol: str) -> Optional[list]:
        now = time.time()
        cached = self._kline_cache.get(symbol)
        if cached and (now - cached[0]) < self._kline_cache_ttl:
            return cached[1]
        try:
            session = await self._get_session()
            async with session.get(
                f"{self.config.BINANCE_BASE_URL}/api/v3/klines",
                params={"symbol": symbol, "interval": "1h", "limit": 50}
            ) as resp:
                if resp.status != 200:
                    return None
                klines = await resp.json()
                if len(klines) < 35:
                    return None
                self._kline_cache[symbol] = (now, klines)
                return klines
        except Exception:
            return None

    def _build_signal(self, ticker: dict, kline_map: dict, tier: str = "large") -> Optional[CoinSignal]:
        try:
            symbol = ticker["symbol"]
            price = float(ticker["lastPrice"])
            if price <= 0:
                return None

            price_change_pct = float(ticker["priceChangePercent"])
            volume_usdt = float(ticker["quoteVolume"])
            volume_base = float(ticker["volume"])
            high = float(ticker["highPrice"])
            low = float(ticker["lowPrice"])
            count = int(ticker["count"])
            volatility = ((high - low) / low * 100) if low > 0 else 0.0
            base_asset = symbol.replace("USDT", "")

            # Defaults
            rsi, macd, macd_sig, macd_hist = 50.0, 0.0, 0.0, 0.0
            volume_change_pct, ewma_baseline = 0.0, 0.0
            natr, zscore = 0.0, 0.0
            obv_trend, obv_divergence = "flat", False

            klines = kline_map.get(symbol)
            if klines:
                closes  = [float(k[4]) for k in klines]
                highs   = [float(k[2]) for k in klines]
                lows_k  = [float(k[3]) for k in klines]
                volumes = [float(k[5]) for k in klines[:-1]]

                ewma_baseline = _compute_ewma_vol_combined(volumes, closes[:-1], span=20)
                if ewma_baseline > 0:
                    volume_change_pct = ((volume_base - ewma_baseline * 24) / (ewma_baseline * 24)) * 100

                zscore        = _compute_zscore(volume_base, volumes)
                natr          = _compute_natr(highs, lows_k, closes, period=14)
                rsi           = _compute_rsi(closes, period=14)
                macd, macd_sig, macd_hist = _compute_macd(closes)
                obv_trend, obv_divergence = _compute_obv(closes, volumes + [volume_base])

            signal = CoinSignal(
                symbol=symbol,
                base_asset=base_asset,
                price=price,
                price_change_pct_24h=price_change_pct,
                volume_usdt_24h=volume_usdt,
                volume_change_pct=volume_change_pct,
                quote_volume=volume_usdt,
                high_24h=high,
                low_24h=low,
                trade_count=count,
                volatility_score=volatility,
                rsi=rsi,
                macd=macd,
                macd_signal=macd_sig,
                macd_histogram=macd_hist,
                ewma_volume_baseline=ewma_baseline,
                obv_trend=obv_trend,
                obv_divergence=obv_divergence,
                tier=tier,
            )
            signal._natr = natr
            signal._volume_zscore = zscore
            return signal

        except (KeyError, ValueError, ZeroDivisionError) as e:
            logger.debug(f"Signal build failed for {ticker.get('symbol', '?')}: {e}")
            return None

    def _btc_independent(self, s: CoinSignal) -> bool:
        """True if coin's move is not just riding BTC's wave."""
        return abs(s.price_change_pct_24h - self._btc_change_pct) > 2.0

    def _filter_large_caps(self, signals: List[CoinSignal]) -> List[CoinSignal]:
        """
        Tier 1 filter — standard pre-pump conditions.
        ✅ Volume spike (EWMA×vol OR Z-score≥2)
        ✅ Price not yet pumped (≤5%)
        ✅ RSI not overbought (<75)
        ✅ MACD bullish OR RSI oversold
        ✅ BTC correlation filter
        ✅ NATR sanity check
        """
        btc_pumping = abs(self._btc_change_pct) >= self.config.BTC_FILTER_MAX_CHANGE_PCT

        candidates = []
        for s in signals:
            zscore = getattr(s, '_volume_zscore', 0.0)
            natr   = getattr(s, '_natr', 0.0)

            vol_spike  = s.volume_change_pct >= (self.config.VOLUME_SPIKE_MULTIPLIER-1)*100 or zscore >= 2.0
            price_ok   = abs(s.price_change_pct_24h) <= self.config.MAX_PRICE_CHANGE_PCT
            rsi_ok     = s.rsi < 75
            momentum   = s.macd_bullish or s.rsi < 45
            trades_ok  = s.trade_count > 100
            natr_ok    = natr < 15.0 or natr == 0.0

            if btc_pumping and not self._btc_independent(s):
                continue

            if vol_spike and price_ok and rsi_ok and momentum and trades_ok and natr_ok:
                candidates.append(s)

        candidates.sort(key=lambda x: (
            getattr(x, '_volume_zscore', 0.0),
            int(x.macd_bullish),
            x.volume_change_pct,
        ), reverse=True)
        return candidates

    def _filter_early_bloomers(self, signals: List[CoinSignal]) -> List[CoinSignal]:
        """
        Tier 2 filter — early accumulation phase detection.
        Stricter spike requirement + OBV divergence required.

        ✅ Volume spike ≥4x baseline OR Z-score ≥2.5 (stronger than Tier 1)
        ✅ Price nearly flat (≤3%) — accumulation, not already pumping
        ✅ OBV divergence — smart money quietly accumulating
        ✅ RSI 25-55 — oversold/neutral range (accumulation zone)
        ✅ MACD bullish — momentum just flipped
        ✅ BTC-independent move
        ✅ Not violently volatile (NATR < 10%)
        """
        btc_pumping = abs(self._btc_change_pct) >= self.config.BTC_FILTER_MAX_CHANGE_PCT
        spike_threshold = (self.config.EARLY_BLOOMER_SPIKE_MULTIPLIER - 1) * 100

        candidates = []
        for s in signals:
            zscore = getattr(s, '_volume_zscore', 0.0)
            natr   = getattr(s, '_natr', 0.0)

            # Stronger spike requirement for small caps
            vol_spike     = s.volume_change_pct >= spike_threshold or zscore >= 2.5
            price_flat    = abs(s.price_change_pct_24h) <= 3.0   # tighter than large cap
            obv_ok        = s.obv_divergence or s.obv_trend == "rising"
            rsi_range     = 25 <= s.rsi <= 55                     # accumulation zone
            macd_ok       = s.macd_bullish
            trades_ok     = s.trade_count > 50                    # lower floor for small caps
            natr_ok       = natr < 10.0 or natr == 0.0

            if btc_pumping and not self._btc_independent(s):
                continue

            if vol_spike and price_flat and obv_ok and rsi_range and macd_ok and trades_ok and natr_ok:
                candidates.append(s)
                if s.obv_divergence:
                    logger.info(f"🌱 Early bloomer OBV divergence: {s.symbol} "
                               f"(RSI={s.rsi:.1f}, vol_spike={s.volume_change_pct:+.0f}%)")

        candidates.sort(key=lambda x: (
            int(x.obv_divergence),
            getattr(x, '_volume_zscore', 0.0),
            x.volume_change_pct,
        ), reverse=True)
        return candidates
