from __future__ import annotations
"""
TelegramMonitor — reads public pump channels directly using Telethon.

Telethon logs in as a real Telegram user (not a bot), so it can read
ANY public channel without needing admin access.

Setup:
  1. Go to my.telegram.org → Log in → API Development Tools
  2. Create new application → copy API_ID and API_HASH
  3. Add to .env:
       TELEGRAM_API_ID=12345678
       TELEGRAM_API_HASH=abc123def456...
       TELEGRAM_PHONE=+1234567890
       TELEGRAM_PUMP_CHANNELS=channel1,channel2,...

First run:
  You will be asked to enter a code Telegram sends to your phone.
  This creates a session file (telegram_session.session) in the
  project folder. After that it runs silently with no interaction.

Session file:
  Keep telegram_session.session safe — it's your login credential.
  Add it to .gitignore so it never gets pushed to GitHub.
"""

import asyncio
import re
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional

from utils.config import Config
from utils.logger import setup_logger

logger = setup_logger("telegram_monitor")

# ── Pump keywords ────────────────────────────────────────────────────────────

PUMP_KEYWORDS = [
    "pump", "target", "buy now", "accumulate", "entry", "buy zone",
    "listing", "listed", "launch", "announced", "partnership",
    "100x", "10x", "moonshot", "signal", "next pump", "coin of the day",
    "load up", "buy signal", "strong buy", "breaking", "urgent",
    "just listed", "new listing", "exchange listing", "binance listing",
    "airdrop", "burn", "buyback", "upgrade", "mainnet", "gem",
    "bullish", "moon", "rocket", "🚀", "💎", "🔥",
]

STRONG_TRIGGERS = [
    "buy now", "entry", "strong buy", "100x", "next pump",
    "load up", "coin of the day", "binance listing", "urgent", "gem"
]

# Regex: $BTC, #ETH, BTCUSDT, or plain BTC standalone
TICKER_RE = re.compile(
    r'[\$\#]([A-Z]{2,10})'
    r'|\b([A-Z]{2,10})(?:/USDT|USDT|/USD|USD)?\b'
)

FALSE_POSITIVES = {
    "USD", "USDT", "THE", "FOR", "AND", "NEW", "ALL", "ARE",
    "NOW", "NOT", "BUY", "TOP", "GET", "SET", "API", "BOT",
    "YOU", "CAN", "HOW", "WHY", "DID", "LET", "HAS", "ITS",
}


@dataclass
class TelegramSignal:
    coin: str
    channel: str
    message_text: str
    keywords_matched: list = field(default_factory=list)
    confidence: str = "low"
    detected_at: datetime = field(default_factory=datetime.utcnow)

    @property
    def is_strong(self) -> bool:
        return self.confidence in ("medium", "high")


class TelegramMonitor:
    def __init__(self, config: Config):
        self.config = config
        self._client = None           # Telethon client
        self._initialized = False
        self._init_failed = False
        # Cache messages per channel: channel -> list of message dicts
        self._msg_cache: dict = {}
        self._cache_time: dict = {}
        self._CACHE_TTL = 540         # 9 min (slightly under scan interval)

    # ── Initialization ────────────────────────────────────────────────────

    async def _ensure_client(self) -> bool:
        """
        Initialize Telethon client on first call.
        Returns True if ready, False if not configured or failed.
        """
        if self._initialized:
            return self._client is not None
        if self._init_failed:
            return False

        if not self.config.TELEGRAM_API_ID or not self.config.TELEGRAM_API_HASH:
            logger.warning(
                "⚠  TELEGRAM_API_ID/HASH not set — "
                "get them from my.telegram.org → API Development Tools"
            )
            self._init_failed = True
            return False

        if not self.config.TELEGRAM_PUMP_CHANNELS:
            logger.warning("⚠  TELEGRAM_PUMP_CHANNELS is empty — skipping Telegram monitor")
            self._init_failed = True
            return False

        try:
            from telethon import TelegramClient
            from telethon.errors import SessionPasswordNeededError

            self._client = TelegramClient(
                "telegram_session",          # session file name
                int(self.config.TELEGRAM_API_ID),
                self.config.TELEGRAM_API_HASH,
            )

            await self._client.start(phone=self.config.TELEGRAM_PHONE or None)

            if not await self._client.is_user_authorized():
                logger.error(
                    "Telegram session not authorized. "
                    "Run the bot manually once to complete login via phone code."
                )
                self._init_failed = True
                return False

            me = await self._client.get_me()
            logger.info(f"✅ Telethon connected as @{me.username or me.first_name}")
            self._initialized = True
            return True

        except ImportError:
            logger.error("telethon not installed — run: pip install telethon")
            self._init_failed = True
            return False
        except Exception as e:
            logger.error(f"Telethon init failed: {e}")
            self._init_failed = True
            return False

    # ── Main interface ────────────────────────────────────────────────────

    async def get_signals_for_coins(self, coins: List[str]) -> Dict[str, list[TelegramSignal]]:
        """
        Read recent messages from all configured pump channels.
        Match against monitored coins and return signals.
        """
        if not await self._ensure_client():
            return {}

        coin_set = {c.upper() for c in coins}
        result: Dict[str, list[TelegramSignal]] = {}

        # Fetch messages from all channels concurrently
        tasks = [
            self._fetch_channel(channel)
            for channel in self.config.TELEGRAM_PUMP_CHANNELS
        ]
        channel_results = await asyncio.gather(*tasks, return_exceptions=True)

        for channel, messages in zip(self.config.TELEGRAM_PUMP_CHANNELS, channel_results):
            if isinstance(messages, Exception) or not messages:
                continue

            for msg in messages:
                text = msg.get("text", "")
                if not text or len(text) < 5:
                    continue

                keywords    = self._extract_keywords(text)
                if not keywords:
                    continue

                detected    = self._extract_coins(text, coin_set)
                confidence  = self._calc_confidence(keywords, text)

                for coin in detected:
                    signal = TelegramSignal(
                        coin=coin,
                        channel=channel,
                        message_text=text[:400],
                        keywords_matched=keywords,
                        confidence=confidence,
                    )
                    result.setdefault(coin, []).append(signal)
                    if confidence in ("medium", "high"):
                        logger.info(
                            f"📢 [{confidence.upper()}] {coin} in @{channel} — "
                            f"keywords: {', '.join(keywords[:3])}"
                        )

        total = sum(len(v) for v in result.values())
        if total > 0:
            logger.info(f"Telegram: {total} signals across {len(result)} coins from {len(self.config.TELEGRAM_PUMP_CHANNELS)} channels")

        return result

    # ── Channel fetching ──────────────────────────────────────────────────

    async def _fetch_channel(self, channel: str) -> List[dict]:
        """
        Fetch recent messages from a public channel.
        Uses cache to avoid re-fetching every scan.
        """
        import time as _time
        now = _time.time()

        # Return cached if fresh
        if channel in self._msg_cache:
            if now - self._cache_time.get(channel, 0) < self._CACHE_TTL:
                return self._msg_cache[channel]

        try:
            from telethon.tl.types import MessageMediaPhoto, MessageMediaDocument

            # Fetch last 30 messages from last 2 hours
            cutoff = datetime.utcnow() - timedelta(hours=2)
            messages = []

            async for msg in self._client.iter_messages(
                channel,
                limit=30,
                offset_date=None,
            ):
                if msg.date.replace(tzinfo=None) < cutoff:
                    break

                text = msg.text or msg.message or ""
                # Also extract caption from media messages
                if not text and msg.media:
                    text = getattr(msg, 'message', "") or ""

                if text:
                    messages.append({
                        "text": text,
                        "date": msg.date.isoformat(),
                        "id": msg.id,
                    })

            self._msg_cache[channel] = messages
            self._cache_time[channel] = now
            logger.debug(f"@{channel}: fetched {len(messages)} recent messages")
            return messages

        except Exception as e:
            logger.warning(f"Failed to fetch @{channel}: {e}")
            return []

    # ── Text processing ───────────────────────────────────────────────────

    def _extract_coins(self, text: str, monitored: Set[str]) -> List[str]:
        """Extract coin tickers from message text that match monitored coins."""
        text_upper = text.upper()
        found = set()

        for match in TICKER_RE.finditer(text_upper):
            ticker = match.group(1) or match.group(2)
            if ticker and ticker in monitored and ticker not in FALSE_POSITIVES:
                found.add(ticker)

        # Direct word match fallback
        for word in re.split(r'\W+', text_upper):
            if word in monitored and word not in FALSE_POSITIVES:
                found.add(word)

        return list(found)

    def _extract_keywords(self, text: str) -> List[str]:
        text_lower = text.lower()
        return [kw for kw in PUMP_KEYWORDS if kw in text_lower]

    def _calc_confidence(self, keywords: List[str], text: str) -> str:
        """
        high   = strong trigger word OR 3+ keywords
        medium = 2 keywords
        low    = 1 keyword
        """
        text_lower = text.lower()
        has_strong = any(t in text_lower for t in STRONG_TRIGGERS)

        if has_strong or len(keywords) >= 3:
            return "high"
        elif len(keywords) >= 2:
            return "medium"
        return "low"

    async def close(self):
        """Cleanly disconnect Telethon client on shutdown."""
        if self._client and self._initialized:
            await self._client.disconnect()
            logger.info("Telethon disconnected")
