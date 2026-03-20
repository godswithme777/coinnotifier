from __future__ import annotations
"""
PumpMonitorScheduler — orchestrates all data sources every N minutes.

Pipeline:
  Binance → News → Social → Telegram → Whale Detection
       → Gemini AI → SQLite History → Alerts
       → Outcome checker (background, every scan)
       → Daily cleanup + CSV export (once per day)
"""

import asyncio
import logging
from datetime import datetime, timedelta

from utils.config import Config
from utils.logger import setup_logger
from core.models import PumpCandidate, ScoreStreak
from core.history_db import HistoryDB
from monitors.binance_monitor import BinanceMonitor
from monitors.news_monitor import NewsMonitor
from monitors.social_monitor import SocialMonitor
from monitors.telegram_monitor import TelegramMonitor
from monitors.whale_detector import WhaleDetector
from monitors.ai_analyzer import GeminiAnalyzer
from alerts.alert_manager import AlertManager

logger = setup_logger("scheduler")


class PumpMonitorScheduler:
    def __init__(self, config: Config):
        self.config = config
        self.running = False
        self.scan_count = 0

        self.binance = BinanceMonitor(config)
        self.news    = NewsMonitor(config)
        self.social  = SocialMonitor(config)
        self.telegram = TelegramMonitor(config)
        self.whale   = WhaleDetector(config)
        self.ai      = GeminiAnalyzer(config)
        self.alerts  = AlertManager(config)

        self._streaks: Dict[str, ScoreStreak] = {}
        self.db = HistoryDB(config.DATABASE_URL) if config.ENABLE_HISTORY_DB else None
        self._last_cleanup_date: str = ""   # track daily cleanup

    async def start(self):
        self.running = True
        # Init Supabase connection if configured
        if self.db and self.db._use_postgres:
            await self.db.init_postgres()
        logger.info("Scheduler started. Running first scan immediately...")
        while self.running:
            await self._run_scan()
            if self.running:
                wait_secs = self.config.SCAN_INTERVAL_MINUTES * 60
                logger.info(f"Next scan in {self.config.SCAN_INTERVAL_MINUTES} minutes...")
                await asyncio.sleep(wait_secs)

    async def stop(self):
        self.running = False
        logger.info("Scheduler stopped.")

    async def _run_scan(self):
        self.scan_count += 1
        start_time = datetime.utcnow()
        logger.info(f"━━━ SCAN #{self.scan_count} started at {start_time.strftime('%Y-%m-%d %H:%M:%S')} UTC ━━━")

        try:
            # ── Step 1: Binance — find volume spike candidates ──────────
            logger.info("📡 [1/6] Fetching Binance market data...")
            coin_signals = await self.binance.get_pump_candidates()
            logger.info(f"    → Found {len(coin_signals)} candidate pairs with unusual activity")

            if not coin_signals:
                logger.info("    No qualifying signals this cycle.")
                return

            symbols = [s.symbol for s in coin_signals]
            base_assets = [s.base_asset for s in coin_signals]

            # ── Step 2: News ─────────────────────────────────────────────
            logger.info("📰 [2/6] Scanning news feeds...")
            news_map = await self.news.get_signals_for_coins(base_assets)
            total_news = sum(len(v) for v in news_map.values())
            logger.info(f"    → {total_news} news items across {len(news_map)} coins")

            # ── Step 3: Social (Reddit + Grok) ───────────────────────────
            logger.info("🐦 [3/6] Checking social media signals...")
            social_map = await self.social.get_signals_for_coins(base_assets)
            total_social = sum(len(v) for v in social_map.values())
            logger.info(f"    → {total_social} social signals across {len(social_map)} coins")

            # ── Step 4: Telegram pump channels ───────────────────────────
            logger.info("📢 [4/6] Monitoring Telegram pump channels...")
            telegram_map = await self.telegram.get_signals_for_coins(base_assets)
            total_tg = sum(len(v) for v in telegram_map.values())
            logger.info(f"    → {total_tg} Telegram signals across {len(telegram_map)} coins")

            # ── Step 5: Whale detection ───────────────────────────────────
            logger.info("🐋 [5/6] Scanning for whale activity...")
            whale_map = await self.whale.get_signals_for_coins(symbols)
            bullish_whales = sum(1 for w in whale_map.values() if w.is_bullish)
            logger.info(f"    → {len(whale_map)} whale signals ({bullish_whales} bullish)")

            # ── Step 6: Bundle → prioritize → AI score ───────────────────
            logger.info("🤖 [6/6] Sending candidates to Gemini for analysis...")
            candidates = self._bundle_candidates(
                coin_signals, news_map, social_map, telegram_map, whale_map
            )

            # Smart prioritization: telegram + whale signals jump the queue
            prioritized = sorted(
                candidates,
                key=lambda c: (
                    # Telegram high-confidence signals are strongest
                    sum(1 for t in telegram_map.get(c.base_asset, []) if t.confidence == "high") * 3,
                    # Bullish whale = strong signal
                    int(whale_map.get(c.symbol) is not None and whale_map[c.symbol].is_bullish) * 2,
                    # News + social
                    len(c.news_signals) + len(c.social_signals),
                    # Volume spike magnitude
                    c.market_signal.volume_change_pct,
                ),
                reverse=True,
            )[:6]  # 6 × 160 scans/day = 960 req/day (free tier optimal)

            scored = await self.ai.analyze_batch(prioritized)

            # Update streaks
            self._update_streaks(scored)

            # Determine alert-worthy using tier-specific thresholds
            alert_worthy = []
            for c in scored:
                threshold = (
                    self.config.EARLY_BLOOMER_THRESHOLD
                    if c.market_signal.tier == "early_bloomer"
                    else self.config.PUMP_SCORE_THRESHOLD
                )
                if c.pump_score >= threshold:
                    alert_worthy.append(c)

            # Confirmed streaks always bypass cooldown
            for c in scored:
                if c.streak and c.streak.is_confirmed and c not in alert_worthy:
                    alert_worthy.append(c)
                    logger.info(f"🔒 {c.symbol} promoted — CONFIRMED streak ({c.streak.consecutive_high} scans)")

            # ── SQLite / Supabase logging ─────────────────────────────────
            if self.db:
                await self.db.log_scan_results(self.scan_count, scored, whale_map, telegram_map)
                filtered_alerts = []
                for c in alert_worthy:
                    if await self.db.symbol_was_recently_alerted(c.symbol, hours=1):
                        logger.info(f"⏭  {c.symbol} skipped — alerted in last hour (DB check)")
                        continue
                    await self.db.log_alert(c, channels=["telegram", "discord"])
                    filtered_alerts.append(c)
                alert_worthy = filtered_alerts
                await self.db.update_daily_summary(self.scan_count, scored, alert_worthy)

            logger.info(f"    → Scored {len(scored)} | {len(alert_worthy)} exceed threshold ({self.config.PUMP_SCORE_THRESHOLD})")

            # ── Alerts ───────────────────────────────────────────────────
            if alert_worthy:
                logger.info(f"🚨 Sending {len(alert_worthy)} alerts...")
                await self.alerts.send_alerts(alert_worthy)
            else:
                logger.info("    No alert-worthy signals this cycle.")

            elapsed = (datetime.utcnow() - start_time).total_seconds()
            logger.info(f"━━━ SCAN #{self.scan_count} complete in {elapsed:.1f}s ━━━\n")
            self._print_leaderboard(scored)

            # ── Background: check outcomes + daily cleanup ────────────
            if self.db:
                await self.db.check_pending_outcomes(self.config.BINANCE_BASE_URL)
                await self._run_daily_tasks()

        except Exception as e:
            logger.error(f"Scan failed: {e}", exc_info=True)

    async def _run_daily_tasks(self):
        """Run once per calendar day: cleanup + CSV export + hit rate log."""
        today = datetime.utcnow().strftime("%Y-%m-%d")
        if self._last_cleanup_date == today:
            return
        self._last_cleanup_date = today
        self.db.run_daily_cleanup()

        # Auto-export CSV at midnight
        csv_path = await self.db.export_csv(days=14)
        logger.info(f"📥 Daily CSV exported → {csv_path}")

        # Log hit rate summary
        stats = await self.db.get_alert_hit_rate(days=7)
        if stats["total"] > 0:
            logger.info(
                f"📊 7-day accuracy: {stats['hit_rate_pct']}% hit rate "
                f"({stats['correct']}/{stats['total']} correct) | "
                f"avg peak gain: {stats['avg_peak_pct']:+.1f}%"
            )

    def _bundle_candidates(self, coin_signals, news_map, social_map,
                           telegram_map=None, whale_map=None) -> list:
        telegram_map = telegram_map or {}
        whale_map = whale_map or {}
        candidates = []
        for signal in coin_signals:
            coin = signal.base_asset
            candidate = PumpCandidate(
                symbol=signal.symbol,
                base_asset=coin,
                market_signal=signal,
                news_signals=news_map.get(coin, []),
                social_signals=social_map.get(coin, []),
            )
            # Attach telegram + whale signals as extra context
            candidate._telegram_signals = telegram_map.get(coin, [])
            candidate._whale_signal = whale_map.get(signal.symbol)
            candidates.append(candidate)
        return candidates

    def _update_streaks(self, scored: List[PumpCandidate]):
        """Update in-memory streak tracker for each scored candidate."""
        for c in scored:
            if c.symbol not in self._streaks:
                self._streaks[c.symbol] = ScoreStreak(symbol=c.symbol)
            streak = self._streaks[c.symbol]
            streak.add_score(c.pump_score)
            c.streak = streak

            if streak.consecutive_high >= 2:
                logger.info(
                    f"🔁 Streak detected: {c.symbol} scored 60+ for "
                    f"{streak.consecutive_high} consecutive scans "
                    f"(avg={streak.avg_score:.0f})"
                )

    def _print_leaderboard(self, top_candidates: list):
        if not top_candidates:
            return
        logger.info("┌──────────────────────────────────────────────────────────────────────┐")
        logger.info("│                       TOP PUMP CANDIDATES                            │")
        logger.info("├──────────────┬───────┬───────┬──────┬─────────┬─────────────────────┤")
        logger.info("│ Symbol       │ Score │  RSI  │ OBV  │  Tier   │ Status              │")
        logger.info("├──────────────┼───────┼───────┼──────┼─────────┼─────────────────────┤")
        for c in top_candidates:
            m = c.market_signal
            obv_str = "▲ Div" if m.obv_divergence else ("▲" if m.obv_trend == "rising" else "─")
            tier_str = "🌱 Early" if m.tier == "early_bloomer" else "💎 Large"
            status = c.confirmation_label if c.streak else "🆕 NEW"
            logger.info(
                f"│ {c.symbol:<12} │  {c.pump_score:3d}  │ {m.rsi:5.1f} │ {obv_str:<4} │ {tier_str:<7} │ {status:<19} │"
            )
        logger.info("└──────────────┴───────┴───────┴──────┴─────────┴─────────────────────┘")
