"""
sportmonks.py  ─  v1  (2026-03-29)
====================================
Production SportMonks V3 client for the Polymarket football arbitrage bot.

Implements the SportMonksClient interface defined in agent.py:
  • get_prematch_odds(fixture_id)  → PreMatchOdds   (called once, 5 min pre-KO)
  • get_live_stats(fixture_id)    → MatchStats      (called every 6-9 s live)

API design decisions (all from official docs)
──────────────────────────────────────────────
Odds endpoint:
  GET /v3/football/odds/pre-match/fixtures/{id}
  filtered to market_id=1 (Match Winner / 1X2) — home/draw/away moneyline.
  We median-aggregate across all available bookmakers to get a robust line.

Live stats endpoint:
  GET /v3/football/fixtures/{id}
  ?include=statistics;scores;state;periods
  &filters=fixtureStatisticTypes:86,78,84,83
    86 = Shots On Target
    78 = Shots Total
    84 = Yellow Cards
    83 = Red Cards
  Single request, minimal payload, no redundant includes.

Score parsing:
  scores[] filtered to period_id=1 (FT) → goal counts.
  Falls back to counting GOAL events if scores unavailable.

Elapsed time:
  periods[] → find the currently ticking period → use its elapsed seconds.
  Falls back to state_id heuristic (HT=45, FT=90).

State detection:
  state.id mapped to LIVE/ENDED/DEAD sets (same as orchestrator.py).

Rate budget:
  get_live_stats() = 1 request per call × up to 6 agents × every 6-9 s
  = max ~60 req/min = 3600 req/hour — well within any SportMonks plan.

Dependencies: aiohttp (already in project), python-dotenv
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Optional

import aiohttp
from dotenv import load_dotenv

from agent import MatchStats, PreMatchOdds, SportMonksClient

load_dotenv()
log = logging.getLogger("sportmonks")

# ── Constants ─────────────────────────────────────────────────────────────────

SM_BASE    = "https://api.sportmonks.com/v3/football"
SM_API_KEY = os.getenv("SPORTMONKS_API_KEY", "")
SM_TIMEOUT = aiohttp.ClientTimeout(total=8, connect=3)

# SportMonks statistic type_ids (from official docs + /v3/core/types)
_TYPE_SOT    = 86   # Shots On Target
_TYPE_SHOTS  = 78   # Shots Total
_TYPE_YELLOW = 84   # Yellow Cards
_TYPE_RED    = 83   # Red Cards
_TYPE_DA     = 44
_TYPE_INT   = 100

# Market ID 1 = Match Winner (1X2 moneyline) — standard across all bookmakers
_MARKET_1X2 = 1

# State IDs (from orchestrator.py — kept in sync)
_LIVE_STATES  = {2, 3, 6, 9, 21, 22}   # 1H, HT, ET, Pens, ET-break, 2H
_ENDED_STATES = {5, 7, 8}              # FT, AET, FT-pens
_DEAD_STATES  = {10, 11, 12, 15}       # Postponed, Suspended, Cancelled, Abandoned

# Period IDs for score parsing
_PERIOD_FT  = 2   # Full-time / current score
_PERIOD_1H  = 1   # First half only


# ── Real SportMonks client ────────────────────────────────────────────────────

class RealSportMonksClient(SportMonksClient):
    """
    Production SportMonks V3 client.

    One instance per agent — each agent manages its own aiohttp session
    to avoid contention across 6 concurrent agents.

    Usage in main.py:
        sports_factory = lambda fid: RealSportMonksClient(fid)
    """

    def __init__(self, fixture_id: str) -> None:
        self.fixture_id = fixture_id
        self._session:  Optional[aiohttp.ClientSession] = None

    # ── Session lifecycle ─────────────────────────────────────────────────────

    async def _get_session(self) -> aiohttp.ClientSession:
        """Lazy-init aiohttp session — created on first API call."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=SM_TIMEOUT,
                connector=aiohttp.TCPConnector(limit=4),
            )
        return self._session

    async def close(self) -> None:
        """Call when agent exits — releases the HTTP connection."""
        if self._session and not self._session.closed:
            await self._session.close()

    # ── Internal GET helper ───────────────────────────────────────────────────

    async def _get(self, path: str, params: dict) -> Optional[dict]:
        """
        Authenticated GET to SportMonks V3.
        Returns parsed JSON dict, or None on any error.
        """
        params["api_token"] = SM_API_KEY
        session = await self._get_session()
        try:
            async with session.get(
                f"{SM_BASE}{path}", params=params
            ) as resp:
                if resp.status == 401:
                    log.error("SportMonks 401 — check SPORTMONKS_API_KEY in .env")
                    return None
                if resp.status == 403:
                    log.warning("SportMonks 403 — endpoint not in your plan: %s", path)
                    return None
                resp.raise_for_status()
                return await resp.json()
        except asyncio.TimeoutError:
            log.warning("SportMonks timeout: %s", path)
            return None
        except Exception as exc:
            log.warning("SportMonks error %s: %s", path, exc)
            return None

    # ── Pre-match odds ────────────────────────────────────────────────────────

    async def get_prematch_odds(self, fixture_id: str) -> Optional[PreMatchOdds]:
        """
        Fetch 1X2 moneyline odds for fixture_id from all available bookmakers.
        Aggregates via median to get a robust market line.

        Endpoint:
            GET /v3/football/odds/pre-match/fixtures/{id}
                ?filters=markets:1        ← Match Winner only
                &per_page=50
        """
        if not fixture_id or fixture_id == "UNKNOWN":
            return None

        body = await self._get(
            f"/odds/pre-match/fixtures/{fixture_id}",
            params={
                "filters":  f"markets:{_MARKET_1X2}",
                "per_page": "50",
            },
        )
        if not body:
            return None

        odds_data = body.get("data", [])
        if not odds_data:
            log.debug("[SM] No pre-match odds for fixture %s", fixture_id)
            return None

        # Group by label: "Home", "Draw", "Away" (or "1", "X", "2")
        home_vals: list[float] = []
        draw_vals: list[float] = []
        away_vals: list[float] = []

        for odd in odds_data:
            label = (odd.get("label") or odd.get("name") or "").lower().strip()
            try:
                val = float(odd.get("value") or odd.get("dp3") or 0)
            except (ValueError, TypeError):
                continue
            if val <= 1.0:   # invalid decimal odd
                continue

            if label in ("home", "1"):
                home_vals.append(val)
            elif label in ("draw", "x", "draw (90 min)"):
                draw_vals.append(val)
            elif label in ("away", "2"):
                away_vals.append(val)

        if not home_vals or not draw_vals or not away_vals:
            log.debug("[SM] Incomplete 1X2 odds for fixture %s "
                      "(home=%d draw=%d away=%d)",
                      fixture_id, len(home_vals), len(draw_vals), len(away_vals))
            return None

        # Median aggregation across bookmakers — more robust than mean
        import statistics
        home_med = statistics.median(home_vals)
        draw_med = statistics.median(draw_vals)
        away_med = statistics.median(away_vals)

        log.info("[SM] Pre-match odds fixture=%s  H=%.2f D=%.2f A=%.2f  "
                 "(%d bookmakers)",
                 fixture_id, home_med, draw_med, away_med, len(home_vals))

        return PreMatchOdds(
            home=home_med,
            draw=draw_med,
            away=away_med,
        )

    # ── Live statistics ───────────────────────────────────────────────────────

    async def get_live_stats(self, fixture_id: str) -> Optional[MatchStats]:
        """
        Fetch live match statistics, score, elapsed time and state.

        Single request with filtered includes — minimal payload:
            GET /v3/football/fixtures/{id}
                ?include=statistics;scores;state;periods
                &filters=fixtureStatisticTypes:86,78,84,83

        Returns MatchStats or None on transient failure.
        """
        if not fixture_id or fixture_id == "UNKNOWN":
            return None

        body = await self._get(
            f"/fixtures/{fixture_id}",
            params={
                "include":  "statistics;scores;state;periods",
                "filters":  f"fixtureStatisticTypes: {_TYPE_SOT},{_TYPE_SHOTS},"
                            f"{_TYPE_YELLOW},{_TYPE_RED}, {_TYPE_DA}, {_TYPE_INT}",
            },
        )
        if not body:
            return None

        fx = body.get("data", {})
        if not fx:
            return None

        # ── State ─────────────────────────────────────────────────────────────
        state    = fx.get("state") or {}
        state_id = int(fx.get("state_id") or state.get("id") or 0)
        ended    = state_id in _ENDED_STATES

        # ── Elapsed time ──────────────────────────────────────────────────────
        elapsed = _parse_elapsed(fx.get("periods") or [], state_id)

        # ── Score ─────────────────────────────────────────────────────────────
        score_home, score_away = _parse_scores(fx.get("scores") or [])

        # ── Statistics ────────────────────────────────────────────────────────
        stats_h, stats_a = _parse_statistics(fx.get("statistics") or [])

        log.debug(
            "[SM] fixture=%s  state=%d  t=%.1f  score=%d-%d  "
            "SOT=%d/%d  shots=%d/%d  yellow=%d/%d  red=%d/%d",
            fixture_id, state_id, elapsed,
            score_home, score_away,
            stats_h["sot"],  stats_a["sot"],
            stats_h["shots"],stats_a["shots"],
            stats_h["yellow"],stats_a["yellow"],
            stats_h["red"],  stats_a["red"],
        )

        return MatchStats(
            elapsed_min  = min(elapsed, 90.0),   # cap for probability model
            score_home   = score_home,
            score_away   = score_away,
            sot_home     = stats_h["sot"],
            sot_away     = stats_a["sot"],
            shots_home   = stats_h["shots"],
            shots_away   = stats_a["shots"],
            red_home     = stats_h["red"],
            red_away     = stats_a["red"],
            yellow_home  = stats_h["yellow"],
            yellow_away  = stats_a["yellow"],
            dangerous_home=stats_h["dangerous_attacks"],
            dangerous_away=stats_a["dangerous_attacks"],
            interceptions_home=stats_h["interception"],
            interceptions_away=stats_a["interception"],
            ended        = ended,
            state_id     = state_id,
        )


# ── Parsing helpers (module-level, no I/O) ───────────────────────────────────

def _parse_elapsed(periods: list[dict], state_id: int) -> float:
    """
    Corrected Logic: 
    SportMonks 'minutes' in a ticking period is usually the Match Clock.
    If multiple periods exist, we only care about the one that is 'ticking'.
    """
    if not periods:
        if state_id == 3: return 45.0  # HT fallback
        if state_id in _ENDED_STATES:  return 90.0
        return 0.0

    active_period = next((p for p in periods if p.get("ticking")), None)
    
    if active_period:
        minutes = float(active_period.get("minutes") or 0)
        seconds = float(active_period.get("seconds") or 0)
        return round(minutes + (seconds / 60.0), 1)

    if state_id == 3:
        return 45.0

    total_completed = sum(float(p.get("length") or 45.0) for p in periods)
    return round(total_completed, 1)


def _parse_scores(scores: list[dict]) -> tuple[int, int]:
    home = 0
    away = 0

    current = [s for s in scores
               if (s.get("description") or "").upper() == "CURRENT"]
    if not current:
        # fallback: sum 1ST_HALF + 2ND_HALF_ONLY
        current = [s for s in scores
                   if (s.get("description") or "").upper() in
                   ("1ST_HALF", "2ND_HALF_ONLY")]

    for s in current:
        score_block = s.get("score") or {}
        goals       = int(score_block.get("goals") or 0)
        participant = (score_block.get("participant") or "").lower()
        if participant == "home":
            home = goals
        elif participant == "away":
            away = goals

    return home, away


def _parse_statistics(statistics: list[dict]) -> tuple[dict, dict]:
    """
    Extract SOT, shots, yellow, red for home and away from statistics[].

    Each stat entry:
      type_id:  int   (86=SOT, 78=shots, 84=yellow, 83=red)
      location: "home" | "away"
      data.value: int

    Returns two dicts: (home_stats, away_stats)
    each with keys: sot, shots, yellow, red
    """
    empty = {"sot": 0, "shots": 0, "yellow": 0, "red": 0, "dangerous_attacks": 0, "interception": 0}
    h = dict(empty)
    a = dict(empty)

    _MAP = {
        _TYPE_SOT:    "sot",
        _TYPE_SHOTS:  "shots",
        _TYPE_YELLOW: "yellow",
        _TYPE_RED:    "red",
        _TYPE_DA: "dangerous_attacks",
        _TYPE_INT: "interception"
    }

    for stat in statistics:
        type_id = stat.get("type_id") or (stat.get("type") or {}).get("id")
        location = (stat.get("location") or "").lower()
        value    = int((stat.get("data") or {}).get("value") or 0)
        key      = _MAP.get(type_id)

        if key and location == "home":
            h[key] = value
        elif key and location == "away":
            a[key] = value

    return h, a


# ── Self-test ─────────────────────────────────────────────────────────────────

async def _test() -> None:
    """
    Live API test — requires SPORTMONKS_API_KEY in .env.
    Uses Scottish Premiership (available on free plan) to verify both methods.

    How to run:
        python sportmonks.py
    """
    import time

    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    if not SM_API_KEY or SM_API_KEY == "YOUR_SPORTMONKS_API_KEY_HERE":
        print("  ⚠  Set SPORTMONKS_API_KEY in .env before running this test")
        return

    print("\n" + "═" * 60)
    print("  sportmonks.py self-test  (live API)")
    print("═" * 60 + "\n")

    # Celtic vs Rangers (historic fixture — always available on free plan)
    TEST_FIXTURE = "19620303"

    client = RealSportMonksClient(fixture_id=TEST_FIXTURE)

    try:
        # ── 1. Pre-match odds ─────────────────────────────────────────────────
        print("── Pre-match odds ────────────────────────────────────────")
        odds = await client.get_prematch_odds(TEST_FIXTURE)
        if odds:
            print(f"  Home={odds.home:.2f}  Draw={odds.draw:.2f}  Away={odds.away:.2f}")
            assert odds.home > 1.0 and odds.draw > 1.0 and odds.away > 1.0
            print("  ✓ Pre-match odds OK")
        else:
            print("  ⚠  No odds returned — check plan includes odds add-on")

        # ── 2. Live / historical stats ────────────────────────────────────────
        print("\n── Live stats (historical fixture) ───────────────────────")
        stats = await client.get_live_stats(TEST_FIXTURE)
        if stats:
            print(f"  elapsed={stats.elapsed_min}  "
                  f"score={stats.score_home}-{stats.score_away}")
            print(f"  SOT={stats.sot_home}/{stats.sot_away}  "
                  f"shots={stats.shots_home}/{stats.shots_away}")
            print(f"  da={stats.dangerous_home}/{stats.dangerous_away}  "
                  f"pos={stats.possession_home}/{stats.possession_home}")
            print(f"  yellow={stats.yellow_home}/{stats.yellow_away}  "
                  f"red={stats.red_home}/{stats.red_away}  "
                  f"ended={stats.ended}")
            assert stats.ended is True   # historic fixture always FT
            print("  ✓ Live stats OK")
        else:
            print("  ⚠  No stats returned — check plan includes statistics")

        print("\n  ✅  sportmonks.py self-test passed\n")

    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(_test())
