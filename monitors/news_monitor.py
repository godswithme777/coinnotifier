from __future__ import annotations
"""
NewsMonitor — scrapes RSS feeds and classifies news strength.

Upgrades v4:
  ✅ News strength classifier (1-5) — not all headlines are equal
  ✅ Source weighting — Binance > CoinDesk > random blog
  ✅ Recency weighting — last 30 min = 3x weight vs 24h old
  ✅ Strong news → instant priority flag (bypasses normal queue)
  ✅ More RSS feeds including Google News
"""

import asyncio
import re
import logging
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from typing import Optional
import aiohttp
import feedparser

from utils.config import Config
from utils.logger import setup_logger
from core.models import NewsSignal

logger = setup_logger("news")

# ── Pump keywords by strength tier ────────────────────────────────────────

# Tier 1 — Strongest signals (price moves within minutes)
TIER1_KEYWORDS = [
    "binance listing", "coinbase listing", "bybit listing",
    "cex listing", "exchange listing", "listed on binance",
    "strategic partnership", "acquisition", "merger",
    "etf approved", "etf approval", "sec approved",
    "mainnet launch", "token burn", "buyback",
]

# Tier 2 — Strong signals (price moves within hours)
TIER2_KEYWORDS = [
    "listing", "listed", "partnership", "integration",
    "upgrade", "airdrop", "staking launch", "mainnet",
    "collaboration", "major announcement", "breaking",
]

# Tier 3 — Moderate signals
TIER3_KEYWORDS = [
    "launch", "launches", "milestone", "adoption",
    "exchange", "announce", "burn", "burning",
]

# Tier 4 — Weak signals (general mentions)
TIER4_KEYWORDS = [
    "bullish", "rally", "surge", "record", "breakthrough",
    "hack", "exploit",   # moves price but usually negative
]

ALL_PUMP_KEYWORDS = TIER1_KEYWORDS + TIER2_KEYWORDS + TIER3_KEYWORDS + TIER4_KEYWORDS

# ── Source authority weights ───────────────────────────────────────────────
SOURCE_WEIGHTS = {
    "binance":       5,   # Official Binance announcements
    "coindesk":      4,
    "cointelegraph": 4,
    "reuters":       4,
    "bloomberg":     4,
    "cryptoslate":   3,
    "decrypt":       3,
    "theblock":      3,
    "coinmarketcap": 3,
    "coingecko":     3,
    "default":       2,
}


def _get_source_weight(source_name: str) -> int:
    source_lower = source_name.lower()
    for key, weight in SOURCE_WEIGHTS.items():
        if key in source_lower:
            return weight
    return SOURCE_WEIGHTS["default"]


def _classify_news_strength(title: str, summary: str, source: str,
                              published_minutes_ago: float) -> int:
    """
    Classify news strength 1-5:
      5 = Exchange listing / ETF approval / major acquisition
      4 = Partnership / mainnet launch / token burn
      3 = Upgrade / integration / airdrop
      2 = General positive mention
      1 = Noise / opinion

    Factors: keyword tier + source weight + recency
    """
    text = (title + " " + summary).lower()
    source_weight = _get_source_weight(source)

    # Keyword tier detection
    if any(kw in text for kw in TIER1_KEYWORDS):
        base_score = 5
    elif any(kw in text for kw in TIER2_KEYWORDS):
        base_score = 4
    elif any(kw in text for kw in TIER3_KEYWORDS):
        base_score = 3
    elif any(kw in text for kw in TIER4_KEYWORDS):
        base_score = 2
    else:
        base_score = 1

    # Source authority bonus
    if source_weight >= 4:
        base_score = min(5, base_score + 1)

    # Recency bonus — last 30 min = very fresh
    if published_minutes_ago <= 30:
        base_score = min(5, base_score + 1)
    elif published_minutes_ago <= 120:
        base_score = min(5, base_score)
    else:
        base_score = max(1, base_score - 1)  # old news loses weight

    return base_score


class NewsMonitor:
    def __init__(self, config: Config):
        self.config = config
        self._cache: dict = {}
        self._cache_ttl = 300
        self._session: Optional[aiohttp.ClientSession] = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=15),
                headers={"User-Agent": "CryptoPumpMonitor NewsBot/1.0"},
            )
        return self._session

    async def get_signals_for_coins(self, coins: List[str]) -> Dict[str, list[NewsSignal]]:
        all_articles = await self._fetch_all_feeds()
        result = {}
        coin_set = {c.upper() for c in coins}
        now = datetime.utcnow()

        for article in all_articles:
            text = article["title"] + " " + article.get("summary", "")

            for coin in coin_set:
                if not self._mentions_coin(text, coin):
                    continue

                keywords = self._extract_keywords(text)
                minutes_ago = article.get("minutes_ago", 999)
                strength = _classify_news_strength(
                    article["title"],
                    article.get("summary", ""),
                    article["source"],
                    minutes_ago,
                )

                signal = NewsSignal(
                    coin=coin,
                    headline=article["title"],
                    source=article["source"],
                    url=article.get("link", ""),
                    published=article.get("published", ""),
                    keywords_matched=keywords,
                )
                # Attach strength metadata
                signal._strength = strength
                signal._minutes_ago = minutes_ago
                signal._source_weight = _get_source_weight(article["source"])
                signal._is_breaking = strength >= 4 and minutes_ago <= 60

                result.setdefault(coin, []).append(signal)

        # Sort each coin's signals by strength descending
        for coin in result:
            result[coin].sort(key=lambda s: getattr(s, '_strength', 1), reverse=True)

        # Log strong signals
        for coin, signals in result.items():
            for s in signals:
                if getattr(s, '_strength', 1) >= 4:
                    logger.info(
                        f"📰 STRONG NEWS [{s._strength}/5] {coin}: "
                        f"'{s.headline[:80]}' ({s._minutes_ago:.0f}m ago)"
                    )

        return result

    async def _fetch_all_feeds(self) -> List[dict]:
        tasks = [self._fetch_feed(url) for url in self.config.RSS_FEEDS]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        articles = []
        for result in results:
            if isinstance(result, list):
                articles.extend(result)
        # Sort all articles by recency
        articles.sort(key=lambda a: a.get("minutes_ago", 999))
        return articles

    async def _fetch_feed(self, url: str) -> List[dict]:
        if url in self._cache:
            ts, items = self._cache[url]
            if (datetime.utcnow() - ts).seconds < self._cache_ttl:
                return items
        try:
            session = await self._get_session()
            async with session.get(url, ssl=False) as resp:
                content = await resp.text()

            feed = feedparser.parse(content)
            source_name = feed.feed.get("title", url.split("/")[2])
            articles = []
            now = datetime.utcnow()

            for entry in feed.entries[:50]:
                title = entry.get("title", "").strip()
                summary = entry.get("summary", "").strip()
                link = entry.get("link", "")
                published = entry.get("published", "")

                # Parse publication time for recency scoring
                minutes_ago = 999.0
                try:
                    import email.utils
                    pub_tuple = email.utils.parsedate(published)
                    if pub_tuple:
                        pub_dt = datetime(*pub_tuple[:6])
                        minutes_ago = (now - pub_dt).total_seconds() / 60
                except Exception:
                    pass

                # Only include last 24h
                if minutes_ago > 1440:
                    continue

                articles.append({
                    "title": title,
                    "summary": summary[:500],
                    "link": link,
                    "published": published,
                    "source": source_name,
                    "minutes_ago": minutes_ago,
                })

            self._cache[url] = (datetime.utcnow(), articles)
            logger.debug(f"News '{source_name}': {len(articles)} articles")
            return articles

        except Exception as e:
            logger.warning(f"Failed to fetch {url}: {e}")
            return []

    def _mentions_coin(self, text: str, coin: str) -> bool:
        text_upper = text.upper()
        pattern = r'\b' + re.escape(coin) + r'\b'
        return bool(re.search(pattern, text_upper))

    def _extract_keywords(self, text: str) -> List[str]:
        text_lower = text.lower()
        return [kw for kw in ALL_PUMP_KEYWORDS if kw in text_lower]

    def get_breaking_news(self, news_map: dict) -> Dict[str, list]:
        """
        Returns only strength-4/5 news from last 60 minutes.
        Used by scheduler for triple-confirmation fast-track.
        """
        breaking = {}
        for coin, signals in news_map.items():
            strong = [s for s in signals if getattr(s, '_is_breaking', False)]
            if strong:
                breaking[coin] = strong
        return breaking
