from __future__ import annotations
"""
SocialMonitor — uses Grok (xAI) as the primary social intelligence engine.

Grok is natively trained on X/Twitter data and has real-time access to posts.
We use it in two ways:
  1. Trend Detection  — ask Grok if a coin is trending / being discussed
  2. Sentiment Sweep  — ask Grok for current community sentiment + keywords

Reddit public JSON API is used as a free secondary signal.
"""

import asyncio
import json
import logging
import re
from typing import Optional
import aiohttp

from utils.config import Config
from utils.logger import setup_logger
from core.models import SocialSignal

logger = setup_logger("social")

PUMP_KEYWORDS = [
    "listing", "listed", "partnership", "upgrade", "burn", "burning",
    "airdrop", "integration", "mainnet", "staking", "bullish",
    "moon", "pump", "launch", "announcement", "collab", "acquisition",
    "breakthrough", "milestone", "cex listing", "exchange listing",
    "new exchange", "collaboration", "binance listing",
]

GROK_SOCIAL_PROMPT = """\
You are a real-time crypto social media analyst with access to X (Twitter) posts.

Analyze recent X/Twitter activity for the cryptocurrency ticker {coin}.
Return ONLY a JSON object, no markdown fences, no preamble:

{{
  "mention_count_estimate": <integer, estimated mentions in last 2 hours>,
  "trend_direction": "<rising|falling|stable>",
  "sentiment": "<positive|negative|neutral|mixed>",
  "keywords_spotted": ["<keyword1>", "<keyword2>"],
  "is_viral": <true|false>,
  "notable_context": "<1 sentence summary of what people are saying, or 'No notable activity'>",
  "confidence": "<low|medium|high>"
}}

Focus on: pump signals, exchange listings, partnerships, technical upgrades, burns, airdrops.
If you have no data on this coin, return mention_count_estimate: 0 and confidence: low."""


class SocialMonitor:
    def __init__(self, config: Config):
        self.config = config
        self._session: Optional[aiohttp.ClientSession] = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=20),
                headers={"User-Agent": "CryptoPumpMonitor/1.0"},
            )
        return self._session

    async def get_signals_for_coins(self, coins: List[str]) -> Dict[str, list[SocialSignal]]:
        result = {}

        grok_coins = coins[:25] if self.config.GROK_API_KEY else []
        reddit_coins = coins[:30]

        grok_tasks = [self._get_grok_signal(coin) for coin in grok_coins]
        reddit_tasks = [self._get_reddit_signal(coin) for coin in reddit_coins]

        all_results = await asyncio.gather(
            *grok_tasks, *reddit_tasks, return_exceptions=True
        )

        for r in all_results:
            if isinstance(r, SocialSignal):
                result.setdefault(r.coin, []).append(r)

        return result

    async def _get_grok_signal(self, coin: str) -> Optional[SocialSignal]:
        try:
            session = await self._get_session()
            prompt = GROK_SOCIAL_PROMPT.format(coin=coin)

            payload = {
                "model": self.config.GROK_MODEL,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": 0.2,
                "max_tokens": 300,
            }

            async with session.post(
                f"{self.config.GROK_BASE_URL}/chat/completions",
                json=payload,
                headers={
                    "Authorization": f"Bearer {self.config.GROK_API_KEY}",
                    "Content-Type": "application/json",
                },
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    text = data["choices"][0]["message"]["content"]
                    return self._parse_grok_response(coin, text)
                elif resp.status == 429:
                    logger.warning("Grok rate limit hit — backing off 5s")
                    await asyncio.sleep(5)
                else:
                    logger.debug(f"Grok returned {resp.status} for {coin}")
        except Exception as e:
            logger.debug(f"Grok signal error for {coin}: {e}")
        return None

    def _parse_grok_response(self, coin: str, text: str) -> Optional[SocialSignal]:
        try:
            clean = re.sub(r"```json|```", "", text).strip()
            data = json.loads(clean)

            mention_count = int(data.get("mention_count_estimate", 0))
            sentiment = data.get("sentiment", "neutral")
            keywords = data.get("keywords_spotted", [])
            is_viral = data.get("is_viral", False)
            context = data.get("notable_context", "")
            trend = data.get("trend_direction", "stable")
            confidence = data.get("confidence", "low")

            if mention_count < 5 and not is_viral and confidence == "low":
                return None

            if is_viral:
                mention_count = max(mention_count, 100)

            return SocialSignal(
                coin=coin,
                platform=f"X/Twitter via Grok ({trend} · {confidence})",
                mention_count=mention_count,
                sentiment=sentiment,
                keywords_matched=keywords,
                sample_tweets=[context] if context else [],
            )
        except (json.JSONDecodeError, KeyError, ValueError) as e:
            logger.debug(f"Failed to parse Grok response for {coin}: {e}")
        return None

    async def _get_reddit_signal(self, coin: str) -> Optional[SocialSignal]:
        try:
            session = await self._get_session()
            subreddits = ["CryptoCurrency", "CryptoMoonShots"]
            all_posts = []

            for sub in subreddits:
                url = f"https://www.reddit.com/r/{sub}/search.json"
                params = {"q": coin, "sort": "new", "t": "hour", "limit": 10}
                async with session.get(url, params=params) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        posts = data.get("data", {}).get("children", [])
                        all_posts.extend([p["data"]["title"] for p in posts])
                await asyncio.sleep(0.5)

            if not all_posts:
                return None

            combined = " ".join(all_posts).lower()
            keywords = [kw for kw in PUMP_KEYWORDS if kw in combined]

            pos = sum(1 for w in ["bullish", "moon", "pump", "listing", "launch"] if w in combined)
            neg = sum(1 for w in ["hack", "scam", "rug", "dump", "rekt"] if w in combined)
            sentiment = "positive" if pos > neg else "negative" if neg > pos else "neutral"

            return SocialSignal(
                coin=coin,
                platform="Reddit",
                mention_count=len(all_posts),
                sentiment=sentiment,
                keywords_matched=keywords,
                sample_tweets=all_posts[:3],
            )
        except Exception as e:
            logger.debug(f"Reddit signal error for {coin}: {e}")
        return None
