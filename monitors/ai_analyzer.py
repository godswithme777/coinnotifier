from __future__ import annotations
"""
GeminiAnalyzer — dual-key, dual-tier AI scoring pipeline.

Key 1 (GEMINI_API_KEY)   → Large-cap candidates
Key 2 (GEMINI_API_KEY_2) → Early-bloomer candidates

Triple confirmation fast-track:
  News strength≥4 + volume spike + social signal → bypass threshold, instant alert

Grok (optional) cross-checks Key 1 results.
Falls back to heuristic when no keys configured.
"""

import asyncio
import json
import re
import logging
from datetime import datetime
from typing import Optional
import aiohttp

from utils.config import Config
from utils.logger import setup_logger
from core.models import PumpCandidate

logger = setup_logger("ai_analyzer")

GEMINI_ENDPOINT = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"

ANALYSIS_SCHEMA = """\
Return ONLY a JSON object (no markdown, no extra text):
{
  "pump_score": <integer 0-100>,
  "reasoning": "<2-3 sentence explanation>",
  "key_catalysts": ["<catalyst 1>", "<catalyst 2>", "<catalyst 3>"],
  "risk_factors": ["<risk 1>", "<risk 2>"],
  "confidence": "<low|medium|high>",
  "time_horizon": "<1h|4h|24h|unknown>"
}"""

LARGE_CAP_SYSTEM = f"""You are a professional crypto quant analyst specializing in early pump detection for established coins.
Analyze signals for a Binance spot trading pair and score pump probability.

Scoring:
- 80-100: Multiple converging catalysts — imminent pump likely
- 60-79: Strong signals, some gaps
- 40-59: Moderate, uncertain
- 20-39: Weak signals, mostly noise
- 0-19: No meaningful catalyst

Be conservative. Avoid hype. Signal convergence matters most.
{ANALYSIS_SCHEMA}"""

EARLY_BLOOMER_SYSTEM = f"""You are a crypto analyst specializing in early accumulation phase detection for small/mid-cap coins.
These are coins with low absolute volume but showing unusual relative spikes — potential 10-100x early movers.

Key signals to weight heavily:
- OBV divergence (rising OBV + flat price = smart money accumulating quietly)
- RSI in 25-55 range = oversold/neutral accumulation zone
- MACD just turned bullish = momentum flip
- Volume Z-score ≥ 2.5 = statistically extreme spike for this coin's size

Scoring for early bloomers:
- 80-100: OBV divergence + MACD bullish + news/social catalyst = high conviction early entry
- 60-79: Strong technical setup but missing news/social confirmation
- 40-59: Some signals but uncertain
- 0-39: Noise

Be more speculative than large-cap scoring — these are higher risk/reward setups.
{ANALYSIS_SCHEMA}"""


class GeminiAnalyzer:
    def __init__(self, config: Config):
        self.config = config
        self._session: Optional[aiohttp.ClientSession] = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        return self._session

    async def analyze_batch(self, candidates: List[PumpCandidate]) -> List[PumpCandidate]:
        """
        Route candidates to the right key based on tier.
        Check for triple confirmation before sending to AI.
        """
        if not self.config.GEMINI_API_KEY and not self.config.GROK_API_KEY:
            logger.warning("No AI API keys — using heuristic scoring")
            return [self._heuristic_score(c) for c in candidates]

        # ── Triple confirmation fast-track check ─────────────────────
        triple_confirmed = []
        normal_queue = []
        for c in candidates:
            if self._is_triple_confirmed(c):
                triple_confirmed.append(c)
                logger.info(f"⚡ TRIPLE CONFIRMATION: {c.symbol} — fast-tracking to alert")
            else:
                normal_queue.append(c)

        semaphore = asyncio.Semaphore(5)

        async def analyze_one(c):
            async with semaphore:
                return await self._analyze_candidate(c)

        all_candidates = triple_confirmed + normal_queue
        results = await asyncio.gather(*[analyze_one(c) for c in all_candidates], return_exceptions=True)

        scored = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.warning(f"AI failed for {all_candidates[i].symbol}: {result}")
                scored.append(self._heuristic_score(all_candidates[i]))
            else:
                scored.append(result)

        # Triple-confirmed always get score boost
        for c in scored:
            if self._is_triple_confirmed(c) and c.pump_score < 75:
                c.pump_score = max(c.pump_score, 75)
                c.key_catalysts.insert(0, "Triple confirmation: news+volume+social")
                logger.info(f"⚡ {c.symbol} score boosted to {c.pump_score} (triple confirmation)")

        return scored

    def _is_triple_confirmed(self, c: PumpCandidate) -> bool:
        """
        Triple confirmation = strong news + volume spike + social signal.
        When all three converge, bypass threshold and fast-track to alert.
        """
        # Strong news (strength ≥ 4)
        has_strong_news = any(
            getattr(n, '_strength', 1) >= 4
            for n in c.news_signals
        )
        # Volume spike (significant)
        has_volume_spike = c.market_signal.volume_change_pct >= 100

        # Social signal
        has_social = (
            len(c.social_signals) > 0 or
            len(getattr(c, '_telegram_signals', [])) > 0
        )

        return has_strong_news and has_volume_spike and has_social

    async def _analyze_candidate(self, candidate: PumpCandidate) -> PumpCandidate:
        signal_text = self._build_signal_text(candidate)
        tier = candidate.market_signal.tier

        # Route to appropriate key + system prompt based on tier
        tasks = {}
        if tier == "early_bloomer" and self.config.GEMINI_API_KEY_2:
            tasks["gemini_k2"] = self._score_gemini(
                signal_text, self.config.GEMINI_API_KEY_2, EARLY_BLOOMER_SYSTEM
            )
        elif self.config.GEMINI_API_KEY:
            tasks["gemini_k1"] = self._score_gemini(
                signal_text, self.config.GEMINI_API_KEY, LARGE_CAP_SYSTEM
            )

        # Grok cross-check for large caps only (if available)
        if tier == "large" and self.config.GROK_API_KEY:
            tasks["grok"] = self._score_grok(candidate.symbol, signal_text)

        results = {}
        for name, coro in tasks.items():
            try:
                results[name] = await coro
            except Exception as e:
                logger.debug(f"{name} failed for {candidate.symbol}: {e}")

        return self._merge_scores(candidate, results)

    async def _score_gemini(self, signal_text: str, api_key: str, system_prompt: str) -> dict:
        url = GEMINI_ENDPOINT.format(model=self.config.GEMINI_MODEL)
        payload = {
            "contents": [{"role": "user", "parts": [{"text": signal_text}]}],
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "generationConfig": {"temperature": 0.3, "maxOutputTokens": 500},
        }
        session = await self._get_session()
        async with session.post(url, json=payload, params={"key": api_key}) as resp:
            if resp.status == 200:
                data = await resp.json()
                text = data["candidates"][0]["content"]["parts"][0]["text"]
                return self._parse_json_response(text)
            elif resp.status == 429:
                await asyncio.sleep(10)
                raise RuntimeError("Gemini rate limit")
            else:
                raise RuntimeError(f"Gemini HTTP {resp.status}")

    async def _score_grok(self, symbol: str, signal_text: str) -> dict:
        prompt = (
            f"You are a crypto trading signal analyst.\n"
            f"Given these signals for {symbol}, provide a pump probability score.\n"
            f"{ANALYSIS_SCHEMA}\n\nSignals:\n{signal_text}"
        )
        session = await self._get_session()
        async with session.post(
            f"{self.config.GROK_BASE_URL}/chat/completions",
            json={"model": self.config.GROK_MODEL,
                  "messages": [{"role": "user", "content": prompt}],
                  "temperature": 0.2, "max_tokens": 500},
            headers={"Authorization": f"Bearer {self.config.GROK_API_KEY}",
                     "Content-Type": "application/json"},
        ) as resp:
            if resp.status == 200:
                data = await resp.json()
                return self._parse_json_response(data["choices"][0]["message"]["content"])
            elif resp.status == 429:
                await asyncio.sleep(5)
                raise RuntimeError("Grok rate limit")
            else:
                raise RuntimeError(f"Grok HTTP {resp.status}")

    def _parse_json_response(self, text: str) -> dict:
        clean = re.sub(r"```json|```", "", text).strip()
        data = json.loads(clean)
        return {
            "pump_score": max(0, min(100, int(data["pump_score"]))),
            "reasoning": data.get("reasoning", ""),
            "key_catalysts": data.get("key_catalysts", []),
            "risk_factors": data.get("risk_factors", []),
            "confidence": data.get("confidence", "medium"),
            "time_horizon": data.get("time_horizon", "unknown"),
        }

    def _merge_scores(self, candidate: PumpCandidate, results: dict) -> PumpCandidate:
        if not results:
            return self._heuristic_score(candidate)

        scores = [r["pump_score"] for r in results.values()]
        all_catalysts, all_risks, reasonings = [], [], []
        for r in results.values():
            all_catalysts.extend(r.get("key_catalysts", []))
            all_risks.extend(r.get("risk_factors", []))
            if r.get("reasoning"):
                reasonings.append(r["reasoning"])

        final_score = round(sum(scores) / len(scores))
        if len(scores) == 2 and abs(scores[0] - scores[1]) <= 10:
            final_score = min(100, final_score + 3)

        seen = set()
        unique_catalysts = [c for c in all_catalysts if not (c.lower() in seen or seen.add(c.lower()))]
        source_label = "+".join(results.keys()).upper()

        candidate.pump_score = final_score
        candidate.score_reasoning = f"[{source_label}] {' | '.join(reasonings[:2])}"
        candidate.key_catalysts = unique_catalysts[:5]
        candidate.risk_factors = list(dict.fromkeys(all_risks))[:4]
        candidate.analyzed_at = datetime.utcnow()
        return candidate

    def _build_signal_text(self, c: PumpCandidate) -> str:
        m = c.market_signal
        tier_label = "EARLY BLOOMER 🌱" if m.tier == "early_bloomer" else "LARGE CAP"
        macd_dir = "BULLISH ▲" if m.macd_bullish else "BEARISH ▼"
        rsi_interp = m.rsi_signal.replace("_", " ").upper()

        lines = [
            f"=== SIGNAL BUNDLE: {c.symbol} [{tier_label}] ===",
            "",
            "MARKET (Binance):",
            f"  price=${m.price:.6f}  Δ24h={m.price_change_pct_24h:+.2f}%",
            f"  vol_usdt_24h=${m.volume_usdt_24h:,.0f}  vol_vs_ewma={m.volume_change_pct:+.1f}%",
            f"  zscore={getattr(m, '_volume_zscore', 0):.2f}  natr={getattr(m, '_natr', 0):.2f}%",
            f"  high=${m.high_24h:.6f}  low=${m.low_24h:.6f}  volatility={m.volatility_score:.2f}%",
            f"  trades={m.trade_count:,}",
            "",
            "TECHNICAL INDICATORS:",
            f"  RSI(14)={m.rsi:.1f} → {rsi_interp}",
            f"  MACD(12/26/9): histogram={m.macd_histogram:.8f} → {macd_dir}",
            f"  OBV trend={m.obv_trend}  divergence={m.obv_divergence}",
            f"  EWMA×vol baseline: {m.ewma_volume_baseline:.2f}",
        ]

        if c.streak and c.streak.consecutive_high > 1:
            lines += ["", "STREAK:",
                      f"  {c.streak.consecutive_high} consecutive scans above threshold",
                      f"  scores={c.streak.scores}",
                      f"  trend={'STRENGTHENING ▲' if c.streak.is_strengthening else 'STABLE'}"]

        if c.news_signals:
            lines += ["", "NEWS (sorted by strength):"]
            for n in c.news_signals[:5]:
                strength = getattr(n, '_strength', 1)
                mins_ago = getattr(n, '_minutes_ago', 999)
                breaking = "🔴 BREAKING " if getattr(n, '_is_breaking', False) else ""
                lines.append(f"  {breaking}[{n.source}] strength={strength}/5 ({mins_ago:.0f}m ago)")
                lines.append(f"    {n.headline}")
                if n.keywords_matched:
                    lines.append(f"    keywords: {', '.join(n.keywords_matched[:5])}")

        if c.social_signals:
            lines += ["", "SOCIAL:"]
            for s in c.social_signals:
                lines.append(f"  {s.platform}: {s.mention_count} mentions | sentiment={s.sentiment}")
                if s.sample_tweets:
                    lines.append(f"    context: {s.sample_tweets[0][:150]}")

        tg_signals = getattr(c, '_telegram_signals', [])
        if tg_signals:
            lines += ["", "TELEGRAM PUMP CHANNELS:"]
            for t in tg_signals[:3]:
                lines.append(f"  [{t.channel}] confidence={t.confidence}")
                lines.append(f"    {t.message_text[:200]}")

        whale = getattr(c, '_whale_signal', None)
        if whale:
            lines += ["", "WHALE ACTIVITY:",
                      f"  {whale.signal_type.upper()} | ${whale.value_usdt:,.0f}",
                      f"  bid/ask ratio={whale.bid_ask_ratio:.2f} | trades={whale.whale_trade_count}"]

        return "\n".join(lines)

    def _heuristic_score(self, candidate: PumpCandidate) -> PumpCandidate:
        score = 0
        catalysts = []
        m = candidate.market_signal

        # Volume spike
        if m.volume_change_pct >= 500:
            score += 35; catalysts.append(f"Extreme volume spike (+{m.volume_change_pct:.0f}%)")
        elif m.volume_change_pct >= 200:
            score += 22; catalysts.append(f"High volume spike (+{m.volume_change_pct:.0f}%)")
        elif m.volume_change_pct >= 100:
            score += 12

        # OBV divergence (early bloomer bonus)
        if m.obv_divergence:
            score += 15; catalysts.append("OBV divergence — smart money accumulating")
        elif m.obv_trend == "rising":
            score += 8

        # News (weighted by strength)
        for n in candidate.news_signals[:3]:
            strength = getattr(n, '_strength', 1)
            score += strength * 3
        if candidate.news_signals:
            catalysts.append(f"{len(candidate.news_signals)} news articles")

        # Social
        total_mentions = sum(s.mention_count for s in candidate.social_signals)
        if total_mentions > 50:
            score += 12; catalysts.append(f"{total_mentions} social mentions")
        elif total_mentions > 10:
            score += 6

        # Telegram
        tg = getattr(candidate, '_telegram_signals', [])
        if any(t.confidence == "high" for t in tg):
            score += 18; catalysts.append(f"Telegram pump signal ({tg[0].channel})")

        # Whale
        whale = getattr(candidate, '_whale_signal', None)
        if whale and whale.is_bullish:
            score += 12; catalysts.append(f"Whale buy (${whale.value_usdt:,.0f})")

        # Triple confirmation bonus
        if self._is_triple_confirmed(candidate):
            score += 15; catalysts.insert(0, "Triple confirmation: news+volume+social")

        candidate.pump_score = min(100, score)
        candidate.key_catalysts = catalysts
        candidate.score_reasoning = "[HEURISTIC] AI unavailable"
        candidate.analyzed_at = datetime.utcnow()
        return candidate
