from __future__ import annotations
"""
Crypto Pump Catalyst Monitor v1.0

Usage:
  python main.py               -- run the monitor
  python main.py --export-csv  -- export signal history to CSV and exit
  python main.py --stats       -- show 7-day accuracy stats and exit
"""

import asyncio
import logging
import sys
import os

# Fix Windows emoji/UTF-8 encoding BEFORE any other imports
if sys.platform == "win32":
    os.environ["PYTHONIOENCODING"] = "utf-8"
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from core.scheduler import PumpMonitorScheduler
from core.history_db import HistoryDB
from utils.logger import setup_logger
from utils.config import Config

logger = setup_logger("main")


async def main():
    config = Config()
    config.validate()

    # ── CLI commands ──────────────────────────────────────────────────
    if "--export-csv" in sys.argv:
        db = HistoryDB(config.DATABASE_URL)
        if db._use_postgres:
            await db.init_postgres()
        path = await db.export_csv(days=14)
        print(f"\nCSV exported -> {path}\n")
        db.close()
        return

    if "--stats" in sys.argv:
        db = HistoryDB(config.DATABASE_URL)
        if db._use_postgres:
            await db.init_postgres()
        stats = await db.get_alert_hit_rate(days=7)
        print(f"\nSignal Accuracy - last 7 days")
        print(f"  Total alerts  : {stats['total']}")
        print(f"  Correct (>=5%): {stats['correct']}")
        print(f"  Hit rate      : {stats['hit_rate_pct']}%")
        print(f"  Avg 4h return : {stats['avg_4h_pct']:+.2f}%")
        print(f"  Avg 24h return: {stats['avg_24h_pct']:+.2f}%")
        print(f"  Avg peak gain : {stats['avg_peak_pct']:+.2f}%\n")
        db.close()
        return

    # ── Normal monitor run ────────────────────────────────────────────
    logger.info("=" * 60)
    logger.info("  CRYPTO PUMP CATALYST MONITOR - Starting Up")
    logger.info(f"  Scan interval   : every {config.SCAN_INTERVAL_MINUTES} minutes")
    logger.info(f"  Alert threshold : {config.PUMP_SCORE_THRESHOLD}+ large / {config.EARLY_BLOOMER_THRESHOLD}+ early bloomer")
    logger.info(f"  Pairs monitored : {config.TOP_PAIRS_LIMIT} USDT large + early bloomers")
    logger.info(f"  History cleanup : auto-delete after 14 days")
    logger.info(f"  CSV exports     : exports/ folder")
    logger.info("=" * 60)

    scheduler = PumpMonitorScheduler(config)

    # Windows-compatible signal handling
    # (Windows doesn't support add_signal_handler)
    if sys.platform != "win32":
        import signal
        loop = asyncio.get_event_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(
                sig, lambda: asyncio.create_task(shutdown(scheduler))
            )

    try:
        await scheduler.start()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt — shutting down...")
        await scheduler.stop()


async def shutdown(scheduler):
    logger.info("Shutting down gracefully...")
    await scheduler.stop()
    sys.exit(0)


if __name__ == "__main__":
    asyncio.run(main())
