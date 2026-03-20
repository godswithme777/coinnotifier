from __future__ import annotations
"""
Logging setup — colored console output + rotating file logs.
Windows-compatible: forces UTF-8 encoding to support emojis.
"""

import logging
import sys
import io
from logging.handlers import RotatingFileHandler
from pathlib import Path


def setup_logger(name: str = "pump_monitor") -> logging.Logger:
    Path("logs").mkdir(exist_ok=True)

    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(logging.DEBUG)

    # ── Console handler — force UTF-8 on Windows ─────────────────────
    # Windows terminal defaults to cp1252 which can't handle emojis
    if sys.platform == "win32":
        utf8_stdout = io.TextIOWrapper(
            sys.stdout.buffer,
            encoding="utf-8",
            errors="replace",
            line_buffering=True,
        )
        console = logging.StreamHandler(utf8_stdout)
    else:
        console = logging.StreamHandler(sys.stdout)

    console.setLevel(logging.INFO)
    console.setFormatter(_ColorFormatter())
    logger.addHandler(console)

    # ── File handler — always UTF-8 ───────────────────────────────────
    file_handler = RotatingFileHandler(
        "logs/pump_monitor.log",
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    )
    logger.addHandler(file_handler)

    return logger


class _ColorFormatter(logging.Formatter):
    COLORS = {
        "DEBUG":    "\033[36m",
        "INFO":     "\033[32m",
        "WARNING":  "\033[33m",
        "ERROR":    "\033[31m",
        "CRITICAL": "\033[35m",
    }
    RESET = "\033[0m"

    def format(self, record):
        color = self.COLORS.get(record.levelname, self.RESET)
        record.levelname = f"{color}{record.levelname:<8}{self.RESET}"
        fmt = logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s - %(message)s",
            datefmt="%H:%M:%S"
        )
        return fmt.format(record)
