from __future__ import annotations
"""
HistoryDB — Supabase (PostgreSQL) persistence layer.

Automatically uses Supabase when DATABASE_URL is set in .env,
falls back to SQLite for local development.

Tables:
  scan_results  — every scored candidate per scan
  alerts        — every alert sent + outcome tracking (T+1h/4h/24h/48h)
  daily_summary — per-day aggregates

Outcome tracking:
  Every scan checks pending alerts and fetches current price from Binance.
  Signal marked correct if price rises ≥5% within 48h.

CSV export:
  python main.py --export-csv  → exports/signal_history_YYYY-MM-DD.csv

Auto-cleanup:
  Records older than 14 days deleted daily.
"""

import asyncio
import csv
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import aiohttp

from utils.logger import setup_logger
from core.models import PumpCandidate

logger = setup_logger("history_db")

EXPORTS_DIR  = Path("exports")
HISTORY_DAYS = 14
CORRECT_PCT  = 5.0


# ── SQL statements (PostgreSQL-compatible, also works in SQLite) ───────────

CREATE_SCAN_RESULTS = """
CREATE TABLE IF NOT EXISTS scan_results (
    id               SERIAL PRIMARY KEY,
    scan_id          INTEGER NOT NULL,
    scanned_at       TIMESTAMPTZ NOT NULL,
    symbol           TEXT NOT NULL,
    tier             TEXT DEFAULT 'large',
    price            DOUBLE PRECISION,
    price_change_pct DOUBLE PRECISION,
    volume_usdt      DOUBLE PRECISION,
    volume_spike_pct DOUBLE PRECISION,
    volume_zscore    DOUBLE PRECISION,
    rsi              DOUBLE PRECISION,
    macd_bullish     INTEGER,
    obv_divergence   INTEGER DEFAULT 0,
    pump_score       INTEGER,
    confidence_label TEXT,
    key_catalysts    TEXT,
    risk_factors     TEXT,
    reasoning        TEXT,
    news_count       INTEGER DEFAULT 0,
    news_max_strength INTEGER DEFAULT 0,
    social_mentions  INTEGER DEFAULT 0,
    whale_signal     TEXT,
    telegram_signal  TEXT,
    streak_count     INTEGER DEFAULT 0
)
"""

CREATE_ALERTS = """
CREATE TABLE IF NOT EXISTS alerts (
    id                  SERIAL PRIMARY KEY,
    alerted_at          TIMESTAMPTZ NOT NULL,
    symbol              TEXT NOT NULL,
    tier                TEXT DEFAULT 'large',
    pump_score          INTEGER,
    price_at_alert      DOUBLE PRECISION,
    confirmation_label  TEXT,
    channels            TEXT,
    key_catalysts       TEXT,
    reasoning           TEXT,
    has_news            INTEGER DEFAULT 0,
    news_max_strength   INTEGER DEFAULT 0,
    has_whale           INTEGER DEFAULT 0,
    whale_type          TEXT,
    has_telegram        INTEGER DEFAULT 0,
    obv_divergence      INTEGER DEFAULT 0,
    price_1h            DOUBLE PRECISION,
    price_4h            DOUBLE PRECISION,
    price_24h           DOUBLE PRECISION,
    price_48h           DOUBLE PRECISION,
    pct_change_1h       DOUBLE PRECISION,
    pct_change_4h       DOUBLE PRECISION,
    pct_change_24h      DOUBLE PRECISION,
    pct_change_48h      DOUBLE PRECISION,
    peak_pct_gain       DOUBLE PRECISION,
    was_correct         INTEGER,
    outcome_checked_at  TIMESTAMPTZ
)
"""

CREATE_DAILY_SUMMARY = """
CREATE TABLE IF NOT EXISTS daily_summary (
    date              TEXT PRIMARY KEY,
    total_scans       INTEGER DEFAULT 0,
    total_candidates  INTEGER DEFAULT 0,
    total_alerts      INTEGER DEFAULT 0,
    correct_alerts    INTEGER DEFAULT 0,
    top_coin          TEXT,
    top_score         INTEGER DEFAULT 0
)
"""


class HistoryDB:
    def __init__(self, database_url: str = ""):
        EXPORTS_DIR.mkdir(exist_ok=True)
        self._database_url = database_url
        self._use_postgres  = bool(database_url)
        self._pg_pool       = None     # asyncpg pool (Supabase)
        self._sqlite_conn   = None     # fallback SQLite

        if self._use_postgres:
            logger.info("📦 HistoryDB → Supabase (PostgreSQL)")
        else:
            logger.info("📦 HistoryDB → SQLite (local fallback)")
            self._init_sqlite()

    # ── Initialization ────────────────────────────────────────────────

    def _init_sqlite(self):
        """SQLite fallback for local dev."""
        import sqlite3
        Path("data").mkdir(exist_ok=True)
        self._sqlite_conn = sqlite3.connect("data/pump_history.db", check_same_thread=False)
        self._sqlite_conn.row_factory = sqlite3.Row
        self._sqlite_conn.execute("PRAGMA journal_mode=WAL")
        # SQLite uses AUTOINCREMENT not SERIAL — patch the SQL
        for sql in [CREATE_SCAN_RESULTS, CREATE_ALERTS, CREATE_DAILY_SUMMARY]:
            self._sqlite_conn.execute(
                sql.replace("SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT")
                   .replace("TIMESTAMPTZ", "TEXT")
                   .replace("DOUBLE PRECISION", "REAL")
            )
        self._sqlite_conn.commit()
        self._cleanup_old_records_sqlite()

    async def init_postgres(self):
        """
        Call once at startup to connect to Supabase.
        Uses asyncpg for async PostgreSQL.
        """
        try:
            import asyncpg
            self._pg_pool = await asyncpg.create_pool(
                self._database_url,
                min_size=1,
                max_size=5,
                command_timeout=30,
            )
            # Create tables if they don't exist
            async with self._pg_pool.acquire() as conn:
                await conn.execute(CREATE_SCAN_RESULTS)
                await conn.execute(CREATE_ALERTS)
                await conn.execute(CREATE_DAILY_SUMMARY)
            logger.info("✅ Supabase connected + tables verified")
            await self._cleanup_old_records_pg()
        except ImportError:
            logger.error("asyncpg not installed — run: pip install asyncpg")
            self._use_postgres = False
            self._init_sqlite()
        except Exception as e:
            logger.error(f"Supabase connection failed: {e} — falling back to SQLite")
            self._use_postgres = False
            self._init_sqlite()

    # ── Generic execute helpers ───────────────────────────────────────

    def _pg_params(self, params: tuple) -> tuple:
        """Pass params as-is to asyncpg (datetime objects are fine)."""
        return params

    def _sqlite_params(self, params: tuple) -> tuple:
        """Convert datetime objects to ISO strings for SQLite."""
        result = []
        for p in params:
            if isinstance(p, datetime):
                result.append(p.isoformat())
            else:
                result.append(p)
        return tuple(result)

    async def _execute(self, sql: str, params: tuple = ()):
        """Run INSERT/UPDATE/DELETE."""
        if self._use_postgres and self._pg_pool:
            pg_sql = self._to_pg_placeholders(sql)
            async with self._pg_pool.acquire() as conn:
                await conn.execute(pg_sql, *self._pg_params(params))
        else:
            self._sqlite_conn.execute(sql, self._sqlite_params(params))
            self._sqlite_conn.commit()

    async def _executemany(self, sql: str, rows: list):
        if not rows:
            return
        if self._use_postgres and self._pg_pool:
            pg_sql = self._to_pg_placeholders(sql)
            async with self._pg_pool.acquire() as conn:
                await conn.executemany(pg_sql, rows)
        else:
            self._sqlite_conn.executemany(sql, rows)
            self._sqlite_conn.commit()

    async def _fetchall(self, sql: str, params: tuple = ()) -> list:
        if self._use_postgres and self._pg_pool:
            pg_sql = self._to_pg_placeholders(sql)
            async with self._pg_pool.acquire() as conn:
                rows = await conn.fetch(pg_sql, *self._pg_params(params))
                return [dict(r) for r in rows]
        else:
            rows = self._sqlite_conn.execute(sql, self._sqlite_params(params)).fetchall()
            return [dict(r) for r in rows]

    async def _fetchone(self, sql: str, params: tuple = ()) -> Optional[dict]:
        if self._use_postgres and self._pg_pool:
            pg_sql = self._to_pg_placeholders(sql)
            async with self._pg_pool.acquire() as conn:
                row = await conn.fetchrow(pg_sql, *self._pg_params(params))
                return dict(row) if row else None
        else:
            row = self._sqlite_conn.execute(sql, self._sqlite_params(params)).fetchone()
            return dict(row) if row else None

    def _to_pg_placeholders(self, sql: str) -> str:
        """Convert ? placeholders to $1, $2... for asyncpg."""
        i = 0
        result = []
        for ch in sql:
            if ch == "?":
                i += 1
                result.append(f"${i}")
            else:
                result.append(ch)
        return "".join(result)

    # ── Write operations ──────────────────────────────────────────────

    async def log_scan_results(self, scan_id: int, candidates: list,
                                whale_map: dict = None, telegram_map: dict = None):
        whale_map    = whale_map or {}
        telegram_map = telegram_map or {}
        now = datetime.utcnow()  # datetime object, not string
        rows = []

        for c in candidates:
            m        = c.market_signal
            whale    = whale_map.get(c.symbol)
            tg_sigs  = telegram_map.get(c.base_asset, [])
            news_max = max((getattr(n, '_strength', 1) for n in c.news_signals), default=0)

            rows.append((
                scan_id, now, c.symbol,
                getattr(m, 'tier', 'large'),
                m.price, m.price_change_pct_24h,
                m.volume_usdt_24h, m.volume_change_pct,
                getattr(m, '_volume_zscore', 0.0),
                m.rsi, int(m.macd_bullish), int(m.obv_divergence),
                c.pump_score, c.confirmation_label,
                json.dumps(c.key_catalysts),
                json.dumps(c.risk_factors),
                (c.score_reasoning or "")[:500],
                len(c.news_signals), news_max,
                sum(s.mention_count for s in c.social_signals),
                json.dumps({"type": whale.signal_type, "value": whale.value_usdt,
                            "ratio": whale.bid_ask_ratio}) if whale else None,
                json.dumps([{"channel": t.channel, "confidence": t.confidence}
                            for t in tg_sigs]) if tg_sigs else None,
                c.streak.consecutive_high if c.streak else 0,
            ))

        await self._executemany("""
            INSERT INTO scan_results (
                scan_id, scanned_at, symbol, tier,
                price, price_change_pct, volume_usdt, volume_spike_pct, volume_zscore,
                rsi, macd_bullish, obv_divergence,
                pump_score, confidence_label, key_catalysts, risk_factors, reasoning,
                news_count, news_max_strength, social_mentions,
                whale_signal, telegram_signal, streak_count
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, rows)
        logger.debug(f"Logged {len(rows)} scan results to DB")

    async def log_alert(self, candidate: PumpCandidate, channels: List[str]):
        m        = candidate.market_signal
        whale    = getattr(candidate, '_whale_signal', None)
        tg_sigs  = getattr(candidate, '_telegram_signals', [])
        news_max = max((getattr(n, '_strength', 1) for n in candidate.news_signals), default=0)

        await self._execute("""
            INSERT INTO alerts (
                alerted_at, symbol, tier, pump_score, price_at_alert,
                confirmation_label, channels, key_catalysts, reasoning,
                has_news, news_max_strength, has_whale, whale_type,
                has_telegram, obv_divergence
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            datetime.utcnow(),  # datetime object
            candidate.symbol,
            getattr(m, 'tier', 'large'),
            candidate.pump_score,
            m.price,
            candidate.confirmation_label,
            json.dumps(channels),
            json.dumps(candidate.key_catalysts),
            (candidate.score_reasoning or "")[:500],
            int(len(candidate.news_signals) > 0),
            news_max,
            int(whale is not None),
            whale.signal_type if whale else None,
            int(len(tg_sigs) > 0),
            int(m.obv_divergence),
        ))

    async def update_daily_summary(self, scan_id: int, candidates: list, alerts: list):
        today = datetime.utcnow().strftime("%Y-%m-%d")
        top   = max(candidates, key=lambda c: c.pump_score, default=None)

        if self._use_postgres and self._pg_pool:
            async with self._pg_pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO daily_summary (date, total_scans, total_candidates, total_alerts, top_coin, top_score)
                    VALUES ($1, 1, $2, $3, $4, $5)
                    ON CONFLICT (date) DO UPDATE SET
                        total_scans      = daily_summary.total_scans + 1,
                        total_candidates = daily_summary.total_candidates + EXCLUDED.total_candidates,
                        total_alerts     = daily_summary.total_alerts + EXCLUDED.total_alerts,
                        top_coin         = CASE WHEN EXCLUDED.top_score > daily_summary.top_score
                                           THEN EXCLUDED.top_coin ELSE daily_summary.top_coin END,
                        top_score        = GREATEST(daily_summary.top_score, EXCLUDED.top_score)
                """, today, len(candidates), len(alerts),
                    top.symbol if top else "", top.pump_score if top else 0)
        else:
            self._sqlite_conn.execute("""
                INSERT INTO daily_summary (date, total_scans, total_candidates, total_alerts, top_coin, top_score)
                VALUES (?, 1, ?, ?, ?, ?)
                ON CONFLICT(date) DO UPDATE SET
                    total_scans      = total_scans + 1,
                    total_candidates = total_candidates + excluded.total_candidates,
                    total_alerts     = total_alerts + excluded.total_alerts,
                    top_coin         = CASE WHEN excluded.top_score > top_score THEN excluded.top_coin ELSE top_coin END,
                    top_score        = MAX(top_score, excluded.top_score)
            """, (today, len(candidates), len(alerts),
                  top.symbol if top else "", top.pump_score if top else 0))
            self._sqlite_conn.commit()

    # ── Outcome tracking ──────────────────────────────────────────────

    async def check_pending_outcomes(self, binance_base_url: str = "https://api.binance.com"):
        """Fetch prices for alerts awaiting outcome checks."""
        now = datetime.utcnow()
        cutoff = now - timedelta(hours=50)  # datetime object for PG

        pending = await self._fetchall("""
            SELECT id, symbol, price_at_alert, alerted_at,
                   price_1h, price_4h, price_24h, price_48h
            FROM alerts
            WHERE was_correct IS NULL AND alerted_at >= ?
        """, (cutoff,))

        if not pending:
            return

        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            for row in pending:
                alert_id    = row["id"]
                symbol      = row["symbol"]
                price_entry = row["price_at_alert"]
                alerted_dt  = datetime.fromisoformat(str(row["alerted_at"]).replace("+00:00", ""))
                age_hours   = (now - alerted_dt).total_seconds() / 3600

                current_price = await self._fetch_price(session, symbol, binance_base_url)
                if not current_price:
                    continue

                updates = {}
                if age_hours >= 1 and not row["price_1h"]:
                    updates["price_1h"]      = current_price
                    updates["pct_change_1h"] = self._pct(price_entry, current_price)
                if age_hours >= 4 and not row["price_4h"]:
                    updates["price_4h"]      = current_price
                    updates["pct_change_4h"] = self._pct(price_entry, current_price)
                if age_hours >= 24 and not row["price_24h"]:
                    updates["price_24h"]      = current_price
                    updates["pct_change_24h"] = self._pct(price_entry, current_price)
                if age_hours >= 48 and not row["price_48h"]:
                    updates["price_48h"]      = current_price
                    updates["pct_change_48h"] = self._pct(price_entry, current_price)

                    all_prices = [p for p in [row["price_1h"], row["price_4h"],
                                              row["price_24h"], current_price] if p]
                    peak_gain = max((self._pct(price_entry, p) for p in all_prices), default=0.0)
                    was_correct = 1 if peak_gain >= CORRECT_PCT else 0
                    updates["peak_pct_gain"]     = round(peak_gain, 2)
                    updates["was_correct"]        = was_correct
                    updates["outcome_checked_at"] = now  # datetime object
                    label = "✅ CORRECT" if was_correct else "❌ MISSED"
                    logger.info(f"📊 Outcome: {symbol} {label} (peak={peak_gain:+.1f}%)")

                if updates:
                    set_clause = ", ".join(f"{k}=?" for k in updates)
                    await self._execute(
                        f"UPDATE alerts SET {set_clause} WHERE id=?",
                        (*updates.values(), alert_id)
                    )

    async def _fetch_price(self, session, symbol: str, base_url: str) -> Optional[float]:
        try:
            async with session.get(
                f"{base_url}/api/v3/ticker/price", params={"symbol": symbol}
            ) as resp:
                if resp.status == 200:
                    return float((await resp.json())["price"])
        except Exception:
            pass
        return None

    def _pct(self, entry: float, current: float) -> float:
        if not entry:
            return 0.0
        return round((current - entry) / entry * 100, 2)

    # ── CSV Export ────────────────────────────────────────────────────

    async def export_csv(self, days: int = 14) -> Path:
        since = datetime.utcnow() - timedelta(days=days)  # datetime object for PG
        rows  = await self._fetchall("""
            SELECT alerted_at, symbol, tier, pump_score,
                   price_at_alert, confirmation_label,
                   has_news, news_max_strength,
                   has_whale, whale_type, has_telegram, obv_divergence,
                   key_catalysts, reasoning,
                   price_1h, pct_change_1h,
                   price_4h, pct_change_4h,
                   price_24h, pct_change_24h,
                   price_48h, pct_change_48h,
                   peak_pct_gain, was_correct, outcome_checked_at
            FROM alerts
            WHERE alerted_at >= ?
            ORDER BY alerted_at DESC
        """, (since,))

        EXPORTS_DIR.mkdir(exist_ok=True)
        filename = EXPORTS_DIR / f"signal_history_{datetime.utcnow().strftime('%Y-%m-%d_%H-%M')}.csv"

        with open(filename, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "Alerted At (UTC)", "Symbol", "Tier", "Score",
                "Price at Alert", "Status",
                "Had News", "News Strength (1-5)",
                "Had Whale", "Whale Type",
                "Had Telegram", "OBV Divergence",
                "Key Catalysts", "AI Reasoning",
                "Price 1h", "Change 1h %",
                "Price 4h", "Change 4h %",
                "Price 24h", "Change 24h %",
                "Price 48h", "Change 48h %",
                "Peak Gain %", "Was Correct (≥5%)", "Outcome Checked At",
            ])
            for r in rows:
                correct_label = (
                    "YES" if r.get("was_correct") == 1
                    else "NO" if r.get("was_correct") == 0
                    else "Pending"
                )
                try:
                    catalysts = " | ".join(json.loads(r.get("key_catalysts") or "[]")[:3])
                except Exception:
                    catalysts = ""
                writer.writerow([
                    r["alerted_at"], r["symbol"], r["tier"], r["pump_score"],
                    r["price_at_alert"], r["confirmation_label"],
                    "Yes" if r["has_news"] else "No", r["news_max_strength"] or "",
                    "Yes" if r["has_whale"] else "No", r["whale_type"] or "",
                    "Yes" if r["has_telegram"] else "No",
                    "Yes" if r["obv_divergence"] else "No",
                    catalysts, (r["reasoning"] or "")[:200],
                    r["price_1h"] or "", r["pct_change_1h"] or "",
                    r["price_4h"] or "", r["pct_change_4h"] or "",
                    r["price_24h"] or "", r["pct_change_24h"] or "",
                    r["price_48h"] or "", r["pct_change_48h"] or "",
                    r["peak_pct_gain"] or "", correct_label,
                    r["outcome_checked_at"] or "",
                ])

        logger.info(f"📥 CSV exported: {filename} ({len(rows)} alerts)")
        return filename

    # ── Cleanup ───────────────────────────────────────────────────────

    def _cleanup_old_records_sqlite(self):
        cutoff = (datetime.utcnow() - timedelta(days=HISTORY_DAYS)).isoformat()
        total = 0
        for table, col in [("scan_results","scanned_at"),
                            ("alerts","alerted_at"), ("daily_summary","date")]:
            cur = self._sqlite_conn.execute(f"DELETE FROM {table} WHERE {col} < ?", (cutoff,))
            total += cur.rowcount
        self._sqlite_conn.commit()
        if total > 0:
            logger.info(f"🗑  Cleaned {total} old records (SQLite)")

    async def _cleanup_old_records_pg(self):
        cutoff = datetime.utcnow() - timedelta(days=HISTORY_DAYS)
        for table, col in [("scan_results","scanned_at"),
                            ("alerts","alerted_at"), ("daily_summary","date")]:
            try:
                async with self._pg_pool.acquire() as conn:
                    await conn.execute(
                        f"DELETE FROM {table} WHERE {col} < $1", cutoff
                    )
            except Exception as e:
                logger.debug(f"Cleanup {table}: {e}")
        logger.info(f"Supabase cleanup complete (>{HISTORY_DAYS} days old)")

    def run_daily_cleanup(self):
        if not self._use_postgres:
            self._cleanup_old_records_sqlite()
        # PG cleanup runs async — called separately via scheduler
        for f in EXPORTS_DIR.glob("signal_history_*.csv"):
            try:
                mtime = datetime.fromtimestamp(f.stat().st_mtime)
                if (datetime.utcnow() - mtime).days >= HISTORY_DAYS:
                    f.unlink()
                    logger.info(f"🗑  Deleted old CSV: {f.name}")
            except Exception:
                pass

    # ── Read helpers ──────────────────────────────────────────────────

    async def get_alert_hit_rate(self, days: int = 7) -> dict:
        since = datetime.utcnow() - timedelta(days=days)  # datetime object for PG
        row   = await self._fetchone("""
            SELECT
                COUNT(*) as total,
                SUM(CASE WHEN was_correct=1 THEN 1 ELSE 0 END) as correct,
                AVG(pct_change_4h)  as avg_4h,
                AVG(pct_change_24h) as avg_24h,
                AVG(peak_pct_gain)  as avg_peak
            FROM alerts
            WHERE alerted_at >= ? AND was_correct IS NOT NULL
        """, (since,))
        if row and row.get("total"):
            total = row["total"]
            correct = row.get("correct") or 0
            return {
                "total":        total,
                "correct":      correct,
                "hit_rate_pct": round(correct / total * 100, 1) if total else 0,
                "avg_4h_pct":   round(row.get("avg_4h")   or 0, 2),
                "avg_24h_pct":  round(row.get("avg_24h")  or 0, 2),
                "avg_peak_pct": round(row.get("avg_peak") or 0, 2),
            }
        return {"total": 0, "correct": 0, "hit_rate_pct": 0,
                "avg_4h_pct": 0, "avg_24h_pct": 0, "avg_peak_pct": 0}

    async def symbol_was_recently_alerted(self, symbol: str, hours: int = 1) -> bool:
        since = datetime.utcnow() - timedelta(hours=hours)  # datetime object for PG
        row   = await self._fetchone(
            "SELECT COUNT(*) as cnt FROM alerts WHERE symbol=? AND alerted_at>=?",
            (symbol, since)
        )
        return (row.get("cnt") or 0) > 0 if row else False

    def close(self):
        if self._sqlite_conn:
            self._sqlite_conn.close()
