"""
main.py  ─  v1  (2026-03-28)
==============================
Entry point for the Polymarket football arbitrage bot.

Flow (runs forever, once per day)
──────────────────────────────────
  01:00 UTC  →  scan()          fetch today's Polymarket markets + SM fixtures
             →  Orchestrator    spawn agents, trade all day
             →  sleep           wait until next 01:00 UTC
             →  repeat

Usage
─────
    python main.py                     # production (real SportMonks)
    python main.py --mock              # mock SportMonks (no API key needed)
    python main.py --run-now           # skip sleep, scan immediately
    python main.py --mock --run-now    # both flags combined
    python main.py --date 2026-04-05   # scan a specific date (implies --run-now)

Environment variables  (.env)
──────────────────────────────
    WALLET_PRIVATE_KEY      Polygon EOA private key
    POLYMARKET_FUNDER       Proxy wallet address
    POLYMARKET_API_KEY      CLOB API key
    POLYMARKET_SECRET       CLOB API secret
    POLYMARKET_PASSPHRASE   CLOB API passphrase
    POLYGON_RPC_URL         Polygon RPC (e.g. Alchemy/Infura)
    SPORTMONKS_API_KEY      SportMonks V3 API key
    DAILY_LOSS_LIMIT        Hard stop in USD (default: 50.0)
    LEAGUES                 Comma-separated league codes (default: all)
    SCAN_HOUR_UTC           Hour to run daily scan (default: 1)
    DATA_DIR                Path to lambda_hat.csv / glm_betas.csv (default: data)
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from datetime import datetime, timezone, timedelta

from dotenv import load_dotenv

from polymarket import PolymarketClient, LEAGUE_SERIES
from scanner import scan
from orchestrator import Orchestrator
from agent import MockSportMonksClient, SportMonksClient
from sportmonks import RealSportMonksClient
from probability_engine import load_params, get_league_params

load_dotenv()

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("bot.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("main")

# ── Config from env ───────────────────────────────────────────────────────────

SCAN_HOUR_UTC  = int(os.getenv("SCAN_HOUR_UTC", "1"))
DATA_DIR       = os.getenv("DATA_DIR", "data")
_LEAGUES_ENV   = os.getenv("LEAGUES", "")
LEAGUES        = [l.strip() for l in _LEAGUES_ENV.split(",") if l.strip()] \
                 or list(LEAGUE_SERIES.keys())


# ── SportMonks factory ────────────────────────────────────────────────────────

def _real_sports_factory(fixture_id: str) -> SportMonksClient:
    """
    Real SportMonks client — swap MockSportMonksClient for RealSportMonksClient
    once sportmonks.py is implemented.  Zero changes to any other file needed.
    """
    return RealSportMonksClient(fixture_id=fixture_id)


def _mock_sports_factory(fixture_id: str) -> SportMonksClient:
    return MockSportMonksClient(fixture_id=fixture_id)


# ── Daily run ─────────────────────────────────────────────────────────────────

async def _run_day(
    poly:           PolymarketClient,
    league_params:  dict,
    sports_factory: callable,
    date_str:       str | None,
) -> None:
    """
    One full trading day:
      1. Scan for today's matches
      2. Run orchestrator until all matches finish or daily loss limit hit
    """
    date_str = date_str or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    log.info("═" * 55)
    log.info("Daily scan starting  date=%s  leagues=%s", date_str,
             ", ".join(l.upper() for l in LEAGUES))
    log.info("═" * 55)

    # ── 1. Scan ───────────────────────────────────────────────────────────────
    records = await scan(poly, leagues=LEAGUES, date_str=date_str)

    if not records:
        log.info("No tradeable matches found for %s — sleeping until tomorrow",
                 date_str)
        return

    log.info("Found %d match record(s) — starting orchestrator", len(records))

    # ── 2. Orchestrate ────────────────────────────────────────────────────────
    orch = Orchestrator(
        poly           = poly,
        records        = records,
        sports_factory = sports_factory,
        league_params  = league_params,
        data_dir       = DATA_DIR,
    )
    await orch.run()

    log.info("Day complete  daily_pnl=%+.2f  final_capital=%.2f",
             orch.daily_pnl, orch.total_capital)


# ── Sleep until next scan time ────────────────────────────────────────────────

async def _sleep_until_next_scan() -> None:
    """
    Sleep until the next SCAN_HOUR_UTC:00:00 UTC.
    If we are past today's scan time, sleep until tomorrow's.
    """
    now = datetime.now(timezone.utc)
    target = now.replace(hour=SCAN_HOUR_UTC, minute=0, second=0, microsecond=0)
    if now >= target:
        target += timedelta(days=1)

    delta = (target - now).total_seconds()
    log.info("Next scan at %s UTC  (%.0f s / %.1f h from now)",
             target.strftime("%Y-%m-%d %H:%M:%S"), delta, delta / 3600)
    await asyncio.sleep(delta)


# ── Main loop ─────────────────────────────────────────────────────────────────

async def _main(args: argparse.Namespace) -> None:
    sports_factory = _mock_sports_factory if args.mock else _real_sports_factory

    try:
        lam_df, beta_df = load_params(DATA_DIR)
        league_params = {}
        for lg in LEAGUES:
            param_key = "fif" if lg == "fif2" else lg
            if param_key in lam_df.index.get_level_values("league"):
                league_params[lg] = get_league_params(param_key, lam_df, beta_df)

        log.info("League params loaded for: %s",
                 ", ".join(league_params.keys()) or "none")
    except Exception as exc:
        log.warning("Could not load league params (%s) — "
                    "agents will use raw Polymarket prices", exc)
        league_params = {}

    poly = PolymarketClient()
    await poly.start()

    try:
        while True:
            # ── Always scan immediately on (re)start ──────────────────────────
            # If --date given, use that date. Otherwise use today UTC.
            await _run_day(
                poly           = poly,
                league_params  = league_params or None,
                sports_factory = sports_factory,
                date_str       = args.date or None,
            )

            # ── Single-run modes: exit after one day ──────────────────────────
            if args.date:
                log.info("--date mode complete — exiting")
                break

            # ── Production: sleep until next 01:00 UTC, then loop ─────────────
            await _sleep_until_next_scan()
            log.info("Woke up — starting new daily scan")

    except (KeyboardInterrupt, asyncio.CancelledError):
        log.info("Shutdown requested")
    finally:
        await poly.stop()
        log.info("Bot stopped cleanly")


# ── CLI ───────────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Polymarket football arbitrage bot")
    p.add_argument("--mock",    action="store_true",
                   help="Use MockSportMonksClient (no API key required)")
    p.add_argument("--run-now", action="store_true",
                   help="Skip sleep and scan immediately")
    p.add_argument("--date",    type=str, default=None,
                   metavar="YYYY-MM-DD",
                   help="Scan a specific date (implies --run-now)")
    return p.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    if args.date:
        args.run_now = True   # --date always implies --run-now
    asyncio.run(_main(args))
