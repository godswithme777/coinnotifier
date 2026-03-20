from __future__ import annotations
"""
AlertManager — tier-aware alert templates.

💎 Large Cap  → catalyst-focused, blue accent, 1-4h horizon
🌱 Early Bloomer → accumulation-focused, green accent, risk warning, 4-24h horizon

Both tiers include whale data when detected.
Separate Discord channels per tier (configurable).
30-min cooldown per coin.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Optional
import aiohttp

from utils.config import Config
from utils.logger import setup_logger
from core.models import PumpCandidate

logger = setup_logger("alerts")


class AlertManager:
    def __init__(self, config: Config):
        self.config = config
        self._session: Optional[aiohttp.ClientSession] = None
        self._alerted: Dict[str, datetime] = {}
        self._COOLDOWN_MINUTES = 30

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10),
            )
        return self._session

    async def send_alerts(self, candidates: List[PumpCandidate]):
        fresh = []
        now = datetime.utcnow()
        for c in candidates:
            last = self._alerted.get(c.symbol)
            if last and (now - last) < timedelta(minutes=self._COOLDOWN_MINUTES):
                logger.debug(f"Skipping {c.symbol} — alerted {(now-last).seconds//60}m ago")
                continue
            fresh.append(c)
            self._alerted[c.symbol] = now

        if not fresh:
            logger.info("All candidates within cooldown — no alerts sent.")
            return

        fresh.sort(key=lambda c: c.pump_score, reverse=True)
        await asyncio.gather(*[self._send_all_channels(c) for c in fresh], return_exceptions=True)

    async def _send_all_channels(self, candidate: PumpCandidate):
        is_early = candidate.market_signal.tier == "early_bloomer"
        tasks = [self._log_to_console(candidate)]

        if self.config.TELEGRAM_BOT_TOKEN and self.config.TELEGRAM_CHAT_ID:
            tasks.append(self._send_telegram(candidate))

        # Route to tier-specific Discord webhook
        webhook = (
            self.config.DISCORD_WEBHOOK_EARLY if is_early and self.config.DISCORD_WEBHOOK_EARLY
            else self.config.DISCORD_WEBHOOK_URL
        )
        if webhook:
            tasks.append(self._send_discord(candidate, webhook))

        await asyncio.gather(*tasks, return_exceptions=True)

    # ── Console ───────────────────────────────────────────────────────────

    async def _log_to_console(self, c: PumpCandidate):
        is_early = c.market_signal.tier == "early_bloomer"
        tier_icon = "🌱" if is_early else "💎"
        m = c.market_signal
        whale = getattr(c, '_whale_signal', None)
        score_bar = "█" * (c.pump_score // 10) + "░" * (10 - c.pump_score // 10)
        catalysts = " | ".join(c.key_catalysts[:3]) if c.key_catalysts else "Volume spike"
        whale_line = f"  ║  Whale   : {whale.signal_type.upper()} ${whale.value_usdt:,.0f} bid/ask={whale.bid_ask_ratio:.2f}\n" if whale else ""
        obv_line   = f"  ║  OBV     : {m.obv_trend} {'(divergence!)' if m.obv_divergence else ''}\n" if is_early else ""
        risk_line  = f"  ║  ⚠️  HIGH RISK — small cap — DYOR\n" if is_early else ""

        logger.info(
            f"\n"
            f"  ╔══════════════════════════════════════════╗\n"
            f"  ║  {tier_icon} {c.symbol:<12} Score: {c.pump_score:3d}/100 {c.confirmation_label:<12}  ║\n"
            f"  ╠══════════════════════════════════════════╣\n"
            f"{risk_line}"
            f"  ║  Price   : ${m.price:.6f}  ({m.price_change_pct_24h:+.1f}%)\n"
            f"  ║  Vol Δ   : +{m.volume_change_pct:.0f}%  Z={getattr(m,'_volume_zscore',0):.1f}\n"
            f"  ║  Vol 24h : ${m.volume_usdt_24h:,.0f}\n"
            f"  ║  RSI     : {m.rsi:.1f}  MACD: {'▲ Bull' if m.macd_bullish else '▼ Bear'}\n"
            f"{obv_line}"
            f"{whale_line}"
            f"  ║  Score   : [{score_bar}] {c.pump_score}\n"
            f"  ║  Catalyst: {catalysts[:50]}\n"
            f"  ║  Reason  : {c.score_reasoning[:90]}\n"
            f"  ╚══════════════════════════════════════════╝"
        )

    # ── Telegram ──────────────────────────────────────────────────────────

    async def _send_telegram(self, c: PumpCandidate):
        try:
            is_early = c.market_signal.tier == "early_bloomer"
            message = (
                self._build_telegram_early(c) if is_early
                else self._build_telegram_large(c)
            )
            session = await self._get_session()
            async with session.post(
                f"https://api.telegram.org/bot{self.config.TELEGRAM_BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": self.config.TELEGRAM_CHAT_ID,
                    "text": message,
                    "parse_mode": "Markdown",
                    "disable_web_page_preview": True,
                },
            ) as resp:
                if resp.status == 200:
                    logger.info(f"✅ Telegram alert sent: {c.symbol} ({c.market_signal.tier})")
                else:
                    logger.error(f"Telegram failed {resp.status}: {(await resp.text())[:200]}")
        except Exception as e:
            logger.error(f"Telegram error: {e}")

    def _build_telegram_large(self, c: PumpCandidate) -> str:
        """💎 Large cap template — catalyst focused."""
        m = c.market_signal
        whale = getattr(c, '_whale_signal', None)
        tg_signals = getattr(c, '_telegram_signals', [])

        score_emoji = "🔥" if c.pump_score >= 80 else "🚨" if c.pump_score >= 70 else "⚠️"
        streak_line = f"🔁 Streak: {c.streak.consecutive_high} scans above threshold\n" if c.streak and c.streak.consecutive_high > 1 else ""
        triple_line = "⚡ *TRIPLE CONFIRMATION* — news + volume + social\n" if any("Triple" in cat for cat in c.key_catalysts) else ""

        # News section (primary focus for large caps)
        news_lines = ""
        if c.news_signals:
            news_lines = "🗞 *News Catalyst*\n"
            for n in c.news_signals[:3]:
                strength = getattr(n, '_strength', 1)
                mins = getattr(n, '_minutes_ago', 999)
                breaking = "🔴 " if getattr(n, '_is_breaking', False) else ""
                news_lines += f"  {breaking}[{n.source}] strength `{strength}/5` · {mins:.0f}m ago\n"
                news_lines += f"  _{n.headline[:100]}_\n"
            news_lines += "\n"

        # Social
        social_lines = ""
        if c.social_signals:
            social_lines = "🐦 *Social*\n"
            for s in c.social_signals[:2]:
                social_lines += f"  {s.platform}: `{s.mention_count}` mentions · {s.sentiment}\n"
            social_lines += "\n"

        # Telegram pump channels
        tg_lines = ""
        if tg_signals:
            high = [t for t in tg_signals if t.confidence == "high"]
            if high:
                tg_lines = f"📢 *Telegram Signal*\n  [{high[0].channel}] confidence: `high`\n\n"

        # Whale
        whale_lines = ""
        if whale:
            whale_icon = "🐋" if whale.is_bullish else "🔴"
            whale_lines = (
                f"{whale_icon} *Whale Activity*\n"
                f"  `{whale.signal_type.upper()}` · ${whale.value_usdt:,.0f}\n"
                f"  bid/ask ratio: `{whale.bid_ask_ratio:.2f}` · {whale.whale_trade_count} whale trades\n\n"
            )

        # Catalysts
        catalysts = "\n".join([f"  • {cat}" for cat in c.key_catalysts[:4]]) or "  • Volume spike detected"

        return (
            f"{score_emoji} *PUMP SIGNAL — LARGE CAP* 💎\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"*{c.symbol}* · Score: `{c.pump_score}/100` · {c.confirmation_label}\n"
            f"{triple_line}"
            f"{streak_line}\n"
            f"💰 *Market*\n"
            f"  Price: `${m.price:.6f}` ({m.price_change_pct_24h:+.1f}%)\n"
            f"  Volume spike: `+{m.volume_change_pct:.0f}%` vs EWMA\n"
            f"  Vol 24h: `${m.volume_usdt_24h:,.0f}`\n\n"
            f"📊 *Technicals*\n"
            f"  RSI: `{m.rsi:.1f}` — {m.rsi_signal.replace('_',' ')}\n"
            f"  MACD: {'Bullish ▲' if m.macd_bullish else 'Bearish ▼'}\n\n"
            f"{news_lines}"
            f"{social_lines}"
            f"{tg_lines}"
            f"{whale_lines}"
            f"⚡ *Key Catalysts*\n{catalysts}\n\n"
            f"🤖 *AI Reasoning*\n_{c.score_reasoning[:350]}_\n\n"
            f"📊 [Trade {c.symbol} on Binance](https://www.binance.com/en/trade/{c.symbol})\n"
            f"_Est. horizon: 1–4h · {c.analyzed_at.strftime('%H:%M:%S UTC') if c.analyzed_at else ''}_"
        )

    def _build_telegram_early(self, c: PumpCandidate) -> str:
        """🌱 Early bloomer template — accumulation pattern focused."""
        m = c.market_signal
        whale = getattr(c, '_whale_signal', None)
        tg_signals = getattr(c, '_telegram_signals', [])
        zscore = getattr(m, '_volume_zscore', 0.0)

        # OBV divergence is the hero signal for early bloomers
        obv_status = "Rising divergence ▲ — smart money accumulating" if m.obv_divergence else f"{m.obv_trend} ▲"

        # Whale section (critical for early bloomers — confirms accumulation)
        whale_lines = ""
        if whale:
            if whale.is_bullish:
                whale_lines = (
                    f"🐋 *Whale Accumulation*\n"
                    f"  `{whale.signal_type.upper()}` · ${whale.value_usdt:,.0f}\n"
                    f"  bid/ask ratio: `{whale.bid_ask_ratio:.2f}` ({'strong' if whale.bid_ask_ratio >= 2.0 else 'moderate'} buy pressure)\n"
                    f"  Largest trade: `${whale.largest_trade_usdt:,.0f}`\n\n"
                )
            else:
                whale_lines = (
                    f"⚠️ *Whale Warning*\n"
                    f"  `{whale.signal_type.upper()}` detected · ${whale.value_usdt:,.0f}\n"
                    f"  bid/ask: `{whale.bid_ask_ratio:.2f}` — possible distribution\n\n"
                )

        # News (secondary for early bloomers but still shown if exists)
        news_lines = ""
        if c.news_signals:
            top = c.news_signals[0]
            strength = getattr(top, '_strength', 1)
            news_lines = (
                f"🗞 *News Signal* (strength `{strength}/5`)\n"
                f"  _{top.headline[:100]}_\n\n"
            )

        # Telegram pump channel signal
        tg_lines = ""
        if tg_signals:
            tg_lines = f"📢 *Telegram Signal*\n  [{tg_signals[0].channel}] `{tg_signals[0].confidence}` confidence\n\n"

        # Catalysts
        catalysts = "\n".join([f"  • {cat}" for cat in c.key_catalysts[:4]]) or "  • OBV accumulation detected"

        return (
            f"🌱 *EARLY SIGNAL — SMALL CAP*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"*{c.symbol}* · Score: `{c.pump_score}/100` · {c.confirmation_label}\n"
            f"⚠️ _High risk — small cap — always DYOR_\n\n"
            f"💰 *Market*\n"
            f"  Price: `${m.price:.6f}` ({m.price_change_pct_24h:+.1f}%)\n"
            f"  Volume spike: `+{m.volume_change_pct:.0f}%` · Z-score: `{zscore:.1f}`\n"
            f"  Vol 24h: `${m.volume_usdt_24h:,.0f}` _(small cap)_\n\n"
            f"📈 *Accumulation Pattern*\n"
            f"  RSI: `{m.rsi:.1f}` — {'🟢 oversold/accumulation zone' if m.rsi < 45 else m.rsi_signal.replace('_',' ')}\n"
            f"  MACD: {'🟢 Bullish crossover ▲' if m.macd_bullish else 'Bearish ▼'}\n"
            f"  OBV: {obv_status}\n\n"
            f"{whale_lines}"
            f"{news_lines}"
            f"{tg_lines}"
            f"⚡ *Key Signals*\n{catalysts}\n\n"
            f"🤖 *AI Reasoning* _(early bloomer model)_\n_{c.score_reasoning[:350]}_\n\n"
            f"📊 [Trade {c.symbol} on Binance](https://www.binance.com/en/trade/{c.symbol})\n"
            f"_Est. horizon: 4–24h · {c.analyzed_at.strftime('%H:%M:%S UTC') if c.analyzed_at else ''}_"
        )

    # ── Discord ───────────────────────────────────────────────────────────

    async def _send_discord(self, c: PumpCandidate, webhook_url: str):
        try:
            is_early = c.market_signal.tier == "early_bloomer"
            embed = (
                self._build_discord_early(c) if is_early
                else self._build_discord_large(c)
            )
            session = await self._get_session()
            async with session.post(webhook_url, json={"embeds": [embed]}) as resp:
                if resp.status in (200, 204):
                    logger.info(f"✅ Discord alert sent: {c.symbol} ({c.market_signal.tier})")
                else:
                    logger.error(f"Discord failed {resp.status}: {(await resp.text())[:200]}")
        except Exception as e:
            logger.error(f"Discord error: {e}")

    def _build_discord_large(self, c: PumpCandidate) -> dict:
        """💎 Large cap Discord embed — blue, catalyst focused."""
        m = c.market_signal
        whale = getattr(c, '_whale_signal', None)
        tg_signals = getattr(c, '_telegram_signals', [])

        # Blue accent, intensity by score
        color = 0x378ADD if c.pump_score >= 80 else 0x85B7EB if c.pump_score >= 70 else 0xB5D4F4

        # News field
        news_val = "\n".join(
            [f"• [{n.source}] strength {getattr(n,'_strength',1)}/5 · {getattr(n,'_minutes_ago',999):.0f}m ago\n  _{n.headline[:80]}_"
             for n in c.news_signals[:3]]
        ) or "No news signals"

        # Social field
        social_val = "\n".join(
            [f"• {s.platform}: {s.mention_count} mentions ({s.sentiment})" for s in c.social_signals[:3]]
        ) or "No social signals"

        # Whale field
        whale_val = "No whale activity"
        if whale:
            whale_val = (
                f"`{whale.signal_type.upper()}` · ${whale.value_usdt:,.0f}\n"
                f"bid/ask: `{whale.bid_ask_ratio:.2f}` · {whale.whale_trade_count} whale trades\n"
                f"Largest trade: `${whale.largest_trade_usdt:,.0f}`"
            )

        # Tags
        tags = ["💎 Large cap"]
        if any("Triple" in cat for cat in c.key_catalysts):
            tags.append("⚡ Triple confirmed")
        if c.streak and c.streak.consecutive_high >= 2:
            tags.append(f"🔁 {c.streak.consecutive_high}-scan streak")
        if whale and whale.is_bullish:
            tags.append("🐋 Whale buy")
        if tg_signals:
            tags.append("📢 Telegram signal")

        return {
            "title": f"🚨 {c.symbol} — Score {c.pump_score}/100 · {c.confirmation_label}",
            "color": color,
            "url": f"https://www.binance.com/en/trade/{c.symbol}",
            "fields": [
                {
                    "name": "💰 Market",
                    "value": (
                        f"Price: `${m.price:.6f}` ({m.price_change_pct_24h:+.1f}%)\n"
                        f"Vol spike: `+{m.volume_change_pct:.0f}%`\n"
                        f"Vol 24h: `${m.volume_usdt_24h:,.0f}`"
                    ),
                    "inline": True,
                },
                {
                    "name": "📊 Technicals",
                    "value": (
                        f"RSI: `{m.rsi:.1f}` — {m.rsi_signal.replace('_',' ')}\n"
                        f"MACD: {'Bullish ▲' if m.macd_bullish else 'Bearish ▼'}"
                    ),
                    "inline": True,
                },
                {
                    "name": "🗞 News",
                    "value": news_val[:1024],
                    "inline": False,
                },
                {
                    "name": "🐦 Social",
                    "value": social_val[:512],
                    "inline": True,
                },
                {
                    "name": "🐋 Whale Activity",
                    "value": whale_val[:512],
                    "inline": True,
                },
                {
                    "name": "⚡ Key Catalysts",
                    "value": "\n".join([f"• {cat}" for cat in c.key_catalysts[:4]]) or "• Volume spike",
                    "inline": False,
                },
                {
                    "name": "🤖 AI Reasoning",
                    "value": f"_{c.score_reasoning[:400]}_" or "N/A",
                    "inline": False,
                },
                {
                    "name": "Tags",
                    "value": "  ".join(tags),
                    "inline": False,
                },
            ],
            "footer": {
                "text": f"Est. horizon: 1–4h · {c.analyzed_at.strftime('%H:%M:%S UTC') if c.analyzed_at else 'N/A'} · Large cap tier"
            },
        }

    def _build_discord_early(self, c: PumpCandidate) -> dict:
        """🌱 Early bloomer Discord embed — green, accumulation focused."""
        m = c.market_signal
        whale = getattr(c, '_whale_signal', None)
        tg_signals = getattr(c, '_telegram_signals', [])
        zscore = getattr(m, '_volume_zscore', 0.0)

        # Green accent
        color = 0x3BA55D if c.pump_score >= 80 else 0x43B581 if c.pump_score >= 75 else 0x57F287

        obv_status = "Rising divergence ▲ (accumulation)" if m.obv_divergence else f"{m.obv_trend}"

        # Whale field — more prominent for early bloomers
        whale_val = "No whale activity detected"
        if whale:
            if whale.is_bullish:
                whale_val = (
                    f"✅ `{whale.signal_type.upper()}` — confirms accumulation\n"
                    f"${whale.value_usdt:,.0f} · bid/ask: `{whale.bid_ask_ratio:.2f}`\n"
                    f"{whale.whale_trade_count} whale trades · largest: `${whale.largest_trade_usdt:,.0f}`"
                )
            else:
                whale_val = (
                    f"⚠️ `{whale.signal_type.upper()}` — possible distribution\n"
                    f"${whale.value_usdt:,.0f} · bid/ask: `{whale.bid_ask_ratio:.2f}`"
                )

        # News (secondary)
        news_val = "No news catalyst"
        if c.news_signals:
            top = c.news_signals[0]
            news_val = f"[{top.source}] strength {getattr(top,'_strength',1)}/5\n_{top.headline[:100]}_"

        # Telegram signal
        tg_val = "No Telegram signals"
        if tg_signals:
            tg_val = "\n".join([f"• [{t.channel}] `{t.confidence}` confidence" for t in tg_signals[:3]])

        # Tags
        tags = ["🌱 Early bloomer", "⚠️ High risk"]
        if m.obv_divergence:
            tags.append("📈 OBV divergence")
        if whale and whale.is_bullish:
            tags.append("🐋 Whale accumulation")
        if tg_signals:
            tags.append("📢 Telegram signal")

        return {
            "title": f"🌱 {c.symbol} — Early Signal {c.pump_score}/100",
            "description": "⚠️ **High risk — small cap — always DYOR before trading**",
            "color": color,
            "url": f"https://www.binance.com/en/trade/{c.symbol}",
            "fields": [
                {
                    "name": "💰 Market",
                    "value": (
                        f"Price: `${m.price:.6f}` ({m.price_change_pct_24h:+.1f}%)\n"
                        f"Vol spike: `+{m.volume_change_pct:.0f}%` · Z-score: `{zscore:.1f}`\n"
                        f"Vol 24h: `${m.volume_usdt_24h:,.0f}` _(small cap)_"
                    ),
                    "inline": True,
                },
                {
                    "name": "📈 Accumulation Pattern",
                    "value": (
                        f"RSI: `{m.rsi:.1f}` — {'oversold ✅' if m.rsi < 45 else m.rsi_signal.replace('_',' ')}\n"
                        f"MACD: {'Bullish crossover ▲ ✅' if m.macd_bullish else 'Bearish ▼'}\n"
                        f"OBV: {obv_status}"
                    ),
                    "inline": True,
                },
                {
                    "name": "🐋 Whale Activity",
                    "value": whale_val[:512],
                    "inline": False,
                },
                {
                    "name": "🗞 News",
                    "value": news_val[:512],
                    "inline": True,
                },
                {
                    "name": "📢 Telegram Signals",
                    "value": tg_val[:512],
                    "inline": True,
                },
                {
                    "name": "⚡ Key Signals",
                    "value": "\n".join([f"• {cat}" for cat in c.key_catalysts[:4]]) or "• OBV accumulation",
                    "inline": False,
                },
                {
                    "name": "🤖 AI Reasoning (early bloomer model)",
                    "value": f"_{c.score_reasoning[:400]}_" or "N/A",
                    "inline": False,
                },
                {
                    "name": "Tags",
                    "value": "  ".join(tags),
                    "inline": False,
                },
            ],
            "footer": {
                "text": f"Est. horizon: 4–24h · {c.analyzed_at.strftime('%H:%M:%S UTC') if c.analyzed_at else 'N/A'} · Early bloomer tier"
            },
        }
