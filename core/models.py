from __future__ import annotations
"""
Shared data models used across the entire system.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass
class CoinSignal:
    """Raw on-chain / market signal from Binance."""
    symbol: str
    base_asset: str                    # e.g. BTC from BTCUSDT
    price: float
    price_change_pct_24h: float
    volume_usdt_24h: float
    volume_change_pct: float           # vs EWMA baseline
    quote_volume: float
    high_24h: float
    low_24h: float
    trade_count: int
    volatility_score: float            # (high-low)/low * 100

    # ── Upgrade 1: Technical indicators ──────────────────────
    rsi: float = 0.0
    macd: float = 0.0
    macd_signal: float = 0.0
    macd_histogram: float = 0.0
    ewma_volume_baseline: float = 0.0

    # ── Upgrade 4: Early bloomer indicators ──────────────────
    obv_trend: str = "flat"            # "rising" | "falling" | "flat"
    obv_divergence: bool = False       # OBV rising while price flat = accumulation
    trade_count_acceleration: float = 0.0  # current trades vs baseline
    tier: str = "large"                # "large" | "early_bloomer"

    timestamp: datetime = field(default_factory=datetime.utcnow)

    @property
    def volume_spike(self) -> bool:
        return self.volume_change_pct > 0

    @property
    def rsi_signal(self) -> str:
        """Interpret RSI for pre-pump context."""
        if self.rsi < 30:
            return "oversold_bullish"    # potential reversal up
        elif self.rsi < 50:
            return "building_momentum"   # early accumulation
        elif self.rsi < 70:
            return "neutral"
        else:
            return "overbought"          # already running hot

    @property
    def macd_bullish(self) -> bool:
        """True if MACD histogram just turned positive (momentum flip)."""
        return self.macd_histogram > 0 and self.macd > self.macd_signal

    def summary(self) -> str:
        return (
            f"{self.symbol}: price={self.price:.4f} "
            f"Δ={self.price_change_pct_24h:+.1f}% "
            f"vol_spike={self.volume_change_pct:+.0f}% "
            f"RSI={self.rsi:.1f} MACD={'▲' if self.macd_bullish else '▼'} "
            f"vol24h=${self.volume_usdt_24h:,.0f}"
        )


@dataclass
class ScoreStreak:
    """Tracks consecutive high scores for a coin across scans."""
    symbol: str
    scores: list = field(default_factory=list)   # last N scores
    first_seen: datetime = field(default_factory=datetime.utcnow)
    last_seen: datetime = field(default_factory=datetime.utcnow)

    def add_score(self, score: int):
        self.scores.append(score)
        self.last_seen = datetime.utcnow()
        if len(self.scores) > 5:   # keep last 5 scans only
            self.scores.pop(0)

    @property
    def consecutive_high(self) -> int:
        """Count consecutive scans above 60."""
        count = 0
        for s in reversed(self.scores):
            if s >= 60:
                count += 1
            else:
                break
        return count

    @property
    def is_confirmed(self) -> bool:
        """Confirmed pump signal = scored 60+ for 3+ consecutive scans."""
        return self.consecutive_high >= 3

    @property
    def is_strengthening(self) -> bool:
        """Score is rising across last 3 scans."""
        if len(self.scores) < 3:
            return False
        return self.scores[-1] > self.scores[-2] > self.scores[-3]

    @property
    def avg_score(self) -> float:
        return sum(self.scores) / len(self.scores) if self.scores else 0


@dataclass
class NewsSignal:
    """A news article mentioning a coin."""
    coin: str
    headline: str
    source: str
    url: str
    published: Optional[str] = None
    keywords_matched: list = field(default_factory=list)


@dataclass
class SocialSignal:
    """Social media mention spike for a coin."""
    coin: str
    platform: str
    mention_count: int
    sentiment: str           # "positive" | "negative" | "neutral"
    keywords_matched: list = field(default_factory=list)
    sample_tweets: list = field(default_factory=list)


@dataclass
class PumpCandidate:
    """Aggregated signal bundle sent to Gemini for scoring."""
    symbol: str
    base_asset: str
    market_signal: CoinSignal
    news_signals: list = field(default_factory=list)
    social_signals: list = field(default_factory=list)

    # Filled in after Gemini analysis
    pump_score: int = 0
    score_reasoning: str = ""
    key_catalysts: list = field(default_factory=list)
    risk_factors: list = field(default_factory=list)
    analyzed_at: Optional[datetime] = None

    # ── Upgrade 3: Streak tracking ────────────────────────────
    streak: Optional[ScoreStreak] = None  # injected by scheduler

    def is_alert_worthy(self, threshold: int) -> bool:
        return self.pump_score >= threshold

    @property
    def confirmation_label(self) -> str:
        if self.streak and self.streak.is_confirmed:
            return "🔒 CONFIRMED"
        elif self.streak and self.streak.consecutive_high >= 2:
            return "⚡ BUILDING"
        elif self.streak and self.streak.is_strengthening:
            return "📈 RISING"
        return "🆕 NEW"

    def alert_summary(self) -> str:
        catalysts = ", ".join(self.key_catalysts[:3]) if self.key_catalysts else "None identified"
        streak_info = ""
        if self.streak and self.streak.consecutive_high > 1:
            streak_info = f"\n🔁 Streak: {self.streak.consecutive_high} scans above threshold"
        return (
            f"🚨 *PUMP SIGNAL: {self.symbol}* {self.confirmation_label}\n"
            f"📊 Score: *{self.pump_score}/100*\n"
            f"💰 Price: ${self.market_signal.price:.4f} "
            f"({self.market_signal.price_change_pct_24h:+.1f}% 24h)\n"
            f"📈 Volume Spike: +{self.market_signal.volume_change_pct:.0f}%\n"
            f"📉 RSI: {self.market_signal.rsi:.1f} ({self.market_signal.rsi_signal})\n"
            f"📊 MACD: {'Bullish ▲' if self.market_signal.macd_bullish else 'Bearish ▼'}\n"
            f"🗞 News: {len(self.news_signals)} signals\n"
            f"🐦 Social: {sum(s.mention_count for s in self.social_signals)} mentions\n"
            f"⚡ Catalysts: {catalysts}"
            f"{streak_info}\n"
            f"🤖 AI: {self.score_reasoning[:300]}..."
        )
