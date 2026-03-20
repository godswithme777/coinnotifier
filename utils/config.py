from __future__ import annotations
"""
Configuration loader — reads from .env or environment variables.
"""

import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    # ── Scheduler ──────────────────────────────────────────────
    SCAN_INTERVAL_MINUTES: int = int(os.getenv("SCAN_INTERVAL_MINUTES", "9"))

    # ── Binance ────────────────────────────────────────────────
    BINANCE_BASE_URL: str = "https://api.binance.com"
    TOP_PAIRS_LIMIT: int = int(os.getenv("TOP_PAIRS_LIMIT", "150"))
    VOLUME_SPIKE_MULTIPLIER: float = float(os.getenv("VOLUME_SPIKE_MULTIPLIER", "2.5"))
    MIN_VOLUME_USDT: float = float(os.getenv("MIN_VOLUME_USDT", "500000"))
    MAX_PRICE_CHANGE_PCT: float = float(os.getenv("MAX_PRICE_CHANGE_PCT", "5.0"))
    BTC_FILTER_MAX_CHANGE_PCT: float = float(os.getenv("BTC_FILTER_MAX_CHANGE_PCT", "3.0"))

    # ── Early Bloomer (Tier 2) ─────────────────────────────────
    EARLY_BLOOMER_MIN_VOLUME_USDT: float = float(os.getenv("EARLY_BLOOMER_MIN_VOLUME_USDT", "75000"))
    EARLY_BLOOMER_SPIKE_MULTIPLIER: float = float(os.getenv("EARLY_BLOOMER_SPIKE_MULTIPLIER", "4.0"))
    EARLY_BLOOMER_THRESHOLD: int = int(os.getenv("EARLY_BLOOMER_THRESHOLD", "75"))

    # ── Gemini AI ──────────────────────────────────────────────
    GEMINI_API_KEY: str  = os.getenv("GEMINI_API_KEY", "")   # Key 1 → large caps
    GEMINI_API_KEY_2: str = os.getenv("GEMINI_API_KEY_2", "") # Key 2 → early bloomers
    GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-2.0-flash-lite")

    # ── Grok (xAI) ─────────────────────────────────────────────
    GROK_API_KEY: str = os.getenv("GROK_API_KEY", "")
    GROK_MODEL: str = os.getenv("GROK_MODEL", "grok-3-mini")
    GROK_BASE_URL: str = "https://api.x.ai/v1"
    TWITTER_BEARER_TOKEN: str = os.getenv("TWITTER_BEARER_TOKEN", "")

    # ── Telegram ───────────────────────────────────────────────
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")

    # Telethon — for reading public pump channels directly
    # Get API_ID and API_HASH from: my.telegram.org → API Development Tools
    TELEGRAM_API_ID: str = os.getenv("TELEGRAM_API_ID", "")
    TELEGRAM_API_HASH: str = os.getenv("TELEGRAM_API_HASH", "")
    TELEGRAM_PHONE: str = os.getenv("TELEGRAM_PHONE", "")  # e.g. +1234567890

    TELEGRAM_PUMP_CHANNELS: list = [
        c.strip() for c in os.getenv("TELEGRAM_PUMP_CHANNELS", "").split(",")
        if c.strip()
    ]

    # ── Discord ────────────────────────────────────────────────
    DISCORD_WEBHOOK_URL: str = os.getenv("DISCORD_WEBHOOK_URL", "")
    # Optional separate channel for early bloomers (noisier, higher risk)
    DISCORD_WEBHOOK_EARLY: str = os.getenv("DISCORD_WEBHOOK_EARLY", "")

    # ── Alert Threshold ────────────────────────────────────────
    PUMP_SCORE_THRESHOLD: int = int(os.getenv("PUMP_SCORE_THRESHOLD", "60"))

    # ── Whale Detection ────────────────────────────────────────
    WHALE_TRADE_MIN_USDT: float = float(os.getenv("WHALE_TRADE_MIN_USDT", "50000"))
    WHALE_MIN_TRADES: int = int(os.getenv("WHALE_MIN_TRADES", "3"))
    BUY_WALL_RATIO: float = float(os.getenv("BUY_WALL_RATIO", "1.8"))

    # ── Database ───────────────────────────────────────────────
    # Supabase PostgreSQL URL (get from Supabase → Settings → Database → URI)
    # Leave empty to use SQLite locally
    DATABASE_URL: str = os.getenv("DATABASE_URL", "")

    # ── SQLite History ─────────────────────────────────────────
    ENABLE_HISTORY_DB: bool = os.getenv("ENABLE_HISTORY_DB", "true").lower() == "true"

    # ── News RSS Feeds ─────────────────────────────────────────
    RSS_FEEDS: list = [
        "https://www.coindesk.com/arc/outboundfeeds/rss/",
        "https://cointelegraph.com/rss",
        "https://cryptoslate.com/feed/",
        "https://www.binance.com/en/feed/rss",
        "https://decrypt.co/feed",
        "https://thedefiant.io/feed",
    ]

    def validate(self):
        import logging
        log = logging.getLogger("config")
        if not self.GEMINI_API_KEY:
            log.warning("⚠  GEMINI_API_KEY not set — heuristic scoring only")
        if self.GEMINI_API_KEY_2:
            log.info("✅ GEMINI_API_KEY_2 set — early bloomer tier enabled")
        else:
            log.warning("⚠  GEMINI_API_KEY_2 not set — early bloomers disabled")
        if not self.GROK_API_KEY:
            log.warning("⚠  GROK_API_KEY not set — Grok cross-check disabled")
        if not self.TELEGRAM_BOT_TOKEN:
            log.warning("⚠  Telegram not configured — console alerts only")
        if not self.TELEGRAM_API_ID or not self.TELEGRAM_API_HASH:
            log.warning("⚠  TELEGRAM_API_ID/HASH not set — pump channel monitoring disabled")
        else:
            log.info(f"✅ Telethon configured — monitoring {len(self.TELEGRAM_PUMP_CHANNELS)} channels")
        if not self.DISCORD_WEBHOOK_URL:
            log.warning("⚠  Discord not configured")
