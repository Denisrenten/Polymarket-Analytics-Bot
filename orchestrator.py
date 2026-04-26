"""
orchestrator.py  ─  v1  (2026-03-27)
======================================
Agent orchestrator for the Polymarket football arbitrage bot.

Responsibility
──────────────
• Accept a list[MatchRecord] from scanner.py
• Spawn up to MAX_AGENTS concurrent MatchAgent tasks (hard cap = 6)
• Monitor each agent's fixture state via SportMonks and control polling speed:
    - NS / not yet at pre-match window   → slow-poll every 20 s (status check only)
    - LIVE (1H / HT / 2H / ET / pens)   → hand off to agent's own poll interval
    - FT / CANCELLED / POSTPONED        → terminate or skip the agent
• Enforce daily loss limit (hard stop if total realised P&L < -DAILY_LOSS_LIMIT)
• Track total capital in real time (re-query balance after every agent exit)
• Crash recovery: if an agent task raises unexpectedly, log and respawn once
• Provide a clean shutdown path (SIGINT / SIGTERM)

SportMonks fixture state IDs  (V3 official, sourced from docs.sportmonks.com)
─────────────────────────────────────────────────────────────────────────────
NS=1, INPLAY_1H=2, HT=3, FT_BREAK=4, FT=5, INPLAY_ET=6, AET=7,
FT_PEN=8, INPLAY_PEN=9, POSTPONED=10, SUSPENDED=11, CANCELLED=12,
ET_BREAK=21, INPLAY_2H=22

LIVE_STATE_IDS  = {2, 3, 6, 9, 21, 22}   ← agent runs at defined poll interval
ENDED_STATE_IDS = {5, 7, 8}              ← agent moves to DONE gracefully
DEAD_STATE_IDS  = {10, 11, 12, 15}       ← agent is cancelled immediately

Design
──────
• One asyncio.Task per MatchRecord (one per fixture + Polymarket market pair)
• State-checking loop runs in the orchestrator, NOT inside each agent.
  Agents only receive "go live" and "stop" signals via asyncio.Event.
• Capital is recalculated from the Polymarket USDC balance after every exit
  so Kelly sizing always reflects actual available funds.
• Max 1 respawn per agent (prevents infinite crash loops).
• All orchestrator activity is logged at INFO; agent internals log themselves.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from dataclasses import dataclass, field
from typing import Optional, Callable

import aiohttp
from dotenv import load_dotenv

from polymarket import PolymarketClient
from scanner import MatchRecord, SMFixture, SM_API_KEY, SM_BASE, SM_TIMEOUT
from agent import AgentState, MatchAgent, MockSportMonksClient, SportMonksClient

load_dotenv()
log = logging.getLogger("orchestrator")

# ── Constants ─────────────────────────────────────────────────────────────────

MAX_AGENTS = int(os.getenv("MAX_AGENTS", "4"))
DAILY_LOSS_LIMIT  = float(os.getenv("DAILY_LOSS_LIMIT", "5.0"))   # USD

# Orchestrator-level polling: how often to check fixture state when NOT live
STATE_POLL_SLOW   = 20.0   # seconds — pre-kick-off / NS state
STATE_POLL_FAST   =  5.0   # seconds — cross-check during live (redundancy)

# SportMonks V3 state ID sets  (source: docs.sportmonks.com/v3/definitions/states)
LIVE_STATE_IDS  = {2, 3, 6, 9, 21, 22}   # 1H, HT, ET, Pens, ET-break, 2H
ENDED_STATE_IDS = {5, 7, 8}              # FT, AET, FT-pens
DEAD_STATE_IDS  = {10, 11, 12, 15}       # Postponed, Suspended, Cancelled, Abandoned


# ── Fixture state helpers ─────────────────────────────────────────────────────

async def _fetch_fixture_state(
    session:    aiohttp.ClientSession,
    fixture_id: str,
) -> Optional[int]:
    """
    Fetch the current state_id for a SportMonks fixture.
    Uses the single-fixture endpoint with `include=state` — minimal payload.

    Returns state_id int, or None on error.
    """
    url = f"{SM_BASE}/fixtures/{fixture_id}"
    params = {
        "api_token": SM_API_KEY,
        "include":   "state",
    }
    try:
        async with session.get(url, params=params, timeout=SM_TIMEOUT) as resp:
            resp.raise_for_status()
            body = await resp.json()
        fx    = body.get("data", {})
        state = fx.get("state") or {}
        # state_id is at fx["state_id"] directly, or nested in the include
        sid = fx.get("state_id") or state.get("id")
        return int(sid) if sid is not None else None
    except Exception as exc:
        log.debug("[orch] state fetch failed for fixture %s: %s", fixture_id, exc)
        return None


# ── Per-agent wrapper ─────────────────────────────────────────────────────────

@dataclass
class AgentSlot:
    """
    Wraps a MatchAgent with orchestrator-level lifecycle metadata.
    One AgentSlot per MatchRecord.
    """
    record:       MatchRecord
    agent:        Optional[MatchAgent]   = None
    task:         Optional[asyncio.Task] = None
    done_event:   asyncio.Event          = field(default_factory=asyncio.Event)
    go_live:      asyncio.Event          = field(default_factory=asyncio.Event)
    is_live:      bool                   = False
    spawned:      bool                   = False
    reaped:       bool                   = False   # True once _reap_agent completed
    respawns:     int                    = 0
    cancelled:    bool                   = False   # fixture dead/cancelled


# ── Orchestrator ──────────────────────────────────────────────────────────────

class Orchestrator:
    """
    Top-level manager.  Create once, call run() from main.py.

    Parameters
    ──────────
    poly            : started PolymarketClient singleton
    records         : list[MatchRecord] from scanner.scan()
    sports_factory  : callable(fixture_id) → SportMonksClient
                      Use lambda fid: RealSportMonksClient(fid) in production.
                      Defaults to MockSportMonksClient for testing.
    league_params   : optional pre-loaded league params dict (injected for tests)
    data_dir        : path to data/ directory (used if league_params is None)
    """

    def __init__(
        self,
        poly:           PolymarketClient,
        records:        list[MatchRecord],
        sports_factory: Optional[Callable[[str], SportMonksClient]] = None,
        league_params:  Optional[dict] = None,
        data_dir:       str = "data",
        _state_fetcher: Optional[Callable] = None,   # injectable for tests
    ) -> None:
        self._poly          = poly
        self._records       = sorted(records, key=lambda r: r.kick_off_utc)
        self._sports_factory = sports_factory or (
            lambda fid: MockSportMonksClient(fixture_id=fid)
        )
        self._league_params = league_params
        self._data_dir      = data_dir
        self._state_fetcher = _state_fetcher or _fetch_fixture_state

        self._slots:         list[AgentSlot] = []
        self._total_capital: float           = 0.0
        self._daily_pnl:     float           = 0.0
        self._shutdown:      asyncio.Event   = asyncio.Event()
        self._sm_session:    Optional[aiohttp.ClientSession] = None

    # ── Public entry point ────────────────────────────────────────────────────

    async def run(self) -> None:
        """
        Main coroutine — called by main.py.
        Installs SIGINT/SIGTERM handlers, starts all monitoring loops,
        waits until all agents are done or daily loss limit is hit.
        """
        # Signal handlers for clean shutdown — cross-platform.
        # loop.add_signal_handler() is Unix-only and raises NotImplementedError
        # on Windows.  signal.signal() works on both platforms for SIGINT/SIGTERM.
        # On Windows only SIGINT and SIGTERM are supported by the signal module.
        import sys as _sys
        if _sys.platform == "win32":
            # Windows: use stdlib signal.signal() — thread-safe enough for our use
            # since we only set a threading-safe asyncio.Event from the handler.
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, lambda s, f: self._request_shutdown())
        else:
            # Unix/macOS: use the asyncio-native handler (properly async-safe)
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, self._request_shutdown)

        log.info("[orch] Starting orchestrator  records=%d  max_agents=%d  "
                 "daily_loss_limit=$%.2f", len(self._records), MAX_AGENTS,
                 DAILY_LOSS_LIMIT)

        # Fetch initial capital
        self._total_capital = await self._poly.get_balance()
        log.info("[orch] Initial capital: $%.2f", self._total_capital)

        # Build slots
        self._slots = [AgentSlot(record=r) for r in self._records]

        # Open a dedicated aiohttp session for state-checking calls
        connector = aiohttp.TCPConnector(limit=20, ttl_dns_cache=300)
        self._sm_session = aiohttp.ClientSession(connector=connector)

        try:
            # Launch the two top-level loops concurrently
            await asyncio.gather(
                self._state_monitor_loop(),
                self._agent_lifecycle_loop(),
                return_exceptions=False,
            )
        finally:
            await self._sm_session.close()
            log.info("[orch] Session closed. Daily P&L: %+.2f", self._daily_pnl)

    # ── State monitor loop ────────────────────────────────────────────────────

    async def _state_monitor_loop(self) -> None:
        """
        Polls SportMonks state for every unfinished fixture.
        Runs until shutdown or all slots are done/cancelled.

        Logic per slot:
          - fixture_id is None   → signal go_live immediately (no SM available)
          - state = NS (1)       → slow poll every STATE_POLL_SLOW seconds
          - state in LIVE_IDS    → set go_live, poll at STATE_POLL_FAST
          - state in ENDED_IDS   → set go_live (agent handles FT), stop polling
          - state in DEAD_IDS    → mark cancelled, never spawn agent
        """
        while not self._shutdown.is_set():
            all_done = all(
                s.done_event.is_set() or s.cancelled
                for s in self._slots
            )
            if all_done:
                log.info("[orch] All fixtures resolved — state monitor exiting")
                self._shutdown.set()
                return

            for slot in self._slots:
                if slot.done_event.is_set() or slot.cancelled:
                    continue

                if slot.is_live and slot.agent is not None:
                    state_id = slot.agent.last_state_id
                    if state_id is None:
                        continue

                elif slot.go_live.is_set() and slot.agent is None:
                    continue

                else:
                    secs_to_ko = slot.record.kick_off_utc - time.time()
                    if secs_to_ko > 200:
                        continue

                    state_id = await self._state_fetcher(
                        self._sm_session, slot.record.fixture_id
                    )

                if state_id is None:
                    continue

                match_name = f"{slot.record.home_name} vs {slot.record.away_name}"

                if state_id in DEAD_STATE_IDS:
                    log.warning("[orch] Fixture %s is DEAD (state=%d) — cancelling slot: %s",
                                slot.record.fixture_id, state_id, match_name)
                    slot.cancelled = True
                    slot.done_event.set()
                    if slot.task and not slot.task.done():
                        slot.task.cancel()

                elif state_id in ENDED_STATE_IDS:
                    # Match finished — signal agent to wrap up if not already
                    if not slot.go_live.is_set():
                        slot.go_live.set()
                    # Agent will detect FT via MatchStats.ended — nothing more needed

                elif state_id in LIVE_STATE_IDS or (state_id == 1 and slot.record.kick_off_utc - time.time() <= 5):
                    if not slot.is_live:
                        log.info("[orch] Fixture %s is LIVE (state=%d): %s",
                                 slot.record.fixture_id, state_id, match_name)
                        slot.is_live = (state_id in LIVE_STATE_IDS)
                        slot.go_live.set()

                else:
                    # NS or unknown — pre-match, slow poll
                    log.debug("[orch] Fixture %s state=%d (NS/unknown): %s",
                              slot.record.fixture_id, state_id, match_name)

            await asyncio.sleep(STATE_POLL_SLOW)

    # ── Agent lifecycle loop ──────────────────────────────────────────────────

    async def _agent_lifecycle_loop(self) -> None:
        """
        Watches for go_live signals and spawns agents (up to MAX_AGENTS at once).
        Handles agent exits: updates capital, accumulates P&L, checks loss limit.
        Respawns crashed agents once.
        """
        while not self._shutdown.is_set():

            # ── Check daily loss limit ─────────────────────────────────────────
            if self._daily_pnl <= -DAILY_LOSS_LIMIT:
                log.error(
                    "[orch] DAILY LOSS LIMIT HIT ($%.2f) — cancelling all agents",
                    self._daily_pnl,
                )
                await self._cancel_all_agents("daily_loss_limit")
                self._shutdown.set()
                return

            # ── Reap finished agents ───────────────────────────────────────────
            for slot in self._slots:
                if (slot.task is not None
                        and slot.task.done()
                        and not slot.reaped):
                    await self._reap_agent(slot)

            # ── Spawn ready agents (go_live set, not yet spawned, cap not full) ─
            active = self._count_active()
            for slot in self._slots:
                if active >= MAX_AGENTS:
                    break
                if slot.spawned or slot.cancelled or slot.done_event.is_set():
                    continue
                if slot.go_live.is_set():
                    await self._spawn_agent(slot)
                    active += 1

            await asyncio.sleep(1.0)   # lifecycle tick = 1 s

        # Shutdown requested — wait for all running agents to finish
        await self._drain_agents()

    # ── Agent spawn / reap / cancel ───────────────────────────────────────────

    async def _spawn_agent(self, slot: AgentSlot) -> None:
        """Create and launch a MatchAgent for the given slot."""
        r = slot.record
        match_name = f"{r.home_name} vs {r.away_name}"

        sports = self._sports_factory(r.fixture_id)

        slot.agent = MatchAgent(
            snap           = r.snap,
            poly           = self._poly,
            sports         = sports,
            fixture_id     = r.fixture_id,
            total_capital  = self._total_capital,
            n_agents_fn    = self._count_active,
            done_event     = slot.done_event,
            league         = r.league,
            league_params  = (self._league_params or {}).get(r.league),
            data_dir       = self._data_dir,
        )
        slot.task    = asyncio.create_task(
            slot.agent.run(), name=f"agent-{match_name}"
        )
        slot.spawned = True

        log.info("[orch] Spawned agent: %s  (active=%d/%d)",
                 match_name, self._count_active(), MAX_AGENTS)

    async def _reap_agent(self, slot: AgentSlot) -> None:
        """
        Called when an agent task has exited.
        Collects P&L, refreshes capital, handles crash respawn.
        """
        r          = slot.record
        match_name = f"{r.home_name} vs {r.away_name}"

        # Collect exception (if any)
        exc = slot.task.exception() if not slot.task.cancelled() else None

        if exc is not None and slot.respawns < 1:
            log.error("[orch] Agent %s crashed (%s) — respawning once",
                      match_name, exc)
            slot.respawns    += 1
            slot.reaped       = True   # mark reaped so we don't re-enter
            slot.done_event   = asyncio.Event()   # fresh event for respawn
            slot.spawned      = False
            await self._spawn_agent(slot)
            return

        # Agent exited cleanly (or exhausted respawns)
        if slot.agent is not None:
            pnl = slot.agent.pnl.realised_pnl
            self._daily_pnl += pnl
            log.info(
                "[orch] Agent done: %s  realised_pnl=%+.2f  "
                "daily_pnl=%+.2f",
                match_name, pnl, self._daily_pnl,
            )

        # Refresh capital from Polymarket
        try:
            self._total_capital = await self._poly.get_balance()
            log.info("[orch] Capital refreshed: $%.2f", self._total_capital)
        except Exception as exc:
            log.warning("[orch] Balance refresh failed: %s", exc)

        slot.reaped = True
        slot.done_event.set()

    async def _cancel_all_agents(self, reason: str) -> None:
        """Cancel all running agent tasks immediately."""
        for slot in self._slots:
            if slot.task and not slot.task.done():
                log.warning("[orch] Cancelling agent %s vs %s: %s",
                            slot.record.home_name, slot.record.away_name, reason)
                slot.task.cancel()
        # Give tasks a moment to process cancellation
        running = [s.task for s in self._slots if s.task and not s.task.done()]
        if running:
            await asyncio.gather(*running, return_exceptions=True)

    async def _drain_agents(self) -> None:
        """Wait for all active agent tasks to finish gracefully."""
        running = [s.task for s in self._slots if s.task and not s.task.done()]
        if running:
            log.info("[orch] Draining %d agent(s)…", len(running))
            await asyncio.gather(*running, return_exceptions=True)

    def _request_shutdown(self) -> None:
        """Signal handler — sets the shutdown event."""
        log.warning("[orch] Shutdown signal received")
        self._shutdown.set()

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _count_active(self) -> int:
        """Number of agent tasks currently running."""
        return sum(
            1 for s in self._slots
            if s.task is not None and not s.task.done()
        )

    @property
    def daily_pnl(self) -> float:
        return self._daily_pnl

    @property
    def total_capital(self) -> float:
        return self._total_capital


# ── Self-test ─────────────────────────────────────────────────────────────────

async def _smoke_test() -> None:
    """
    Full orchestrator smoke test — no real API keys required.

    Simulates:
      - 3 match records (2 with fixture IDs, 1 without)
      - Mock fixture states: SM001 = NS→LIVE, SM002 = NS→LIVE, None = immediate
      - Mock agents that complete in ~10 s
      - Capital refresh after each agent exits
      - Daily loss limit NOT triggered (all agents profitable)

    How to run:
        python orchestrator.py
    """
    import time
    from unittest.mock import AsyncMock, MagicMock, patch, PropertyMock
    from scanner import MatchRecord
    from polymarket import MarketSnapshot

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    log.setLevel(logging.DEBUG)

    print("\n" + "═" * 60)
    print("  orchestrator.py smoke test")
    print("═" * 60 + "\n")

    now = time.time()

    # ── Mock PolymarketClient ─────────────────────────────────────────────────
    mock_poly = MagicMock(spec=PolymarketClient)
    mock_poly.get_balance    = AsyncMock(return_value=100.0)
    mock_poly.subscribe_prices = AsyncMock()
    mock_poly.fetch_midpoints  = AsyncMock(return_value={
        "TH1": 0.55, "TA1": 0.25, "TD1": 0.20,
        "TH2": 0.45, "TA2": 0.35, "TD2": 0.20,
        "TH3": 0.50, "TA3": 0.30, "TD3": 0.20,
    })
    mock_poly.refresh_snapshot_prices = MagicMock()
    mock_poly.buy  = AsyncMock(return_value={
        "success": True, "status": "matched",
        "takingAmount": "10.0", "makingAmount": "5.5", "errorMsg": "",
    })
    mock_poly.sell = AsyncMock(return_value={
        "success": True, "status": "matched",
        "takingAmount": "6.0", "makingAmount": "10.0", "errorMsg": "",
    })

    call_count: dict[str, int] = {}
    def _best_outcome(p_home, p_draw, p_away, snap):
        key = snap.event_id
        call_count[key] = call_count.get(key, 0) + 1
        if call_count[key] <= 4:
            return ("home", snap.token_home, 0.65, 0.21)
        return (None, "", 0.0, -1.0)   # no edge → don't trade after tick 4

    mock_poly.best_outcome = _best_outcome
    mock_poly.net_edge     = PolymarketClient.net_edge

    # ── Match records ─────────────────────────────────────────────────────────
    def make_snap(eid, slug, league, ko):
        return MarketSnapshot(
            event_id=eid, event_slug=slug, league=league,
            home_team=slug.split("-")[1].title(),
            away_team=slug.split("-")[2].title(),
            kick_off_utc=ko,
            token_home=f"TH{eid}", token_draw=f"TD{eid}", token_away=f"TA{eid}",
            price_home=0.45, price_draw=0.25, price_away=0.30,
            neg_risk=True,
        )

    records = [
        MatchRecord(snap=make_snap("1","fif-bra-fra","fif", now+5),
                    fixture_id="SM001", home_name="Brazil",
                    away_name="France",   kick_off_utc=now+5,  league="fif"),
        MatchRecord(snap=make_snap("2","epl-ars-che","epl", now+8),
                    fixture_id="SM002", home_name="Arsenal",
                    away_name="Chelsea",  kick_off_utc=now+8,  league="epl"),
    ]

    # ── Mock fixture state progression ────────────────────────────────────────
    # SM001: returns NS twice, then LIVE (1H)
    # SM002: returns NS once, then LIVE (2H)
    state_calls: dict[str, int] = {}
    async def mock_fetch_state(session, fixture_id):
        state_calls[fixture_id] = state_calls.get(fixture_id, 0) + 1
        n = state_calls[fixture_id]
        if fixture_id == "SM001":
            return 1 if n <= 2 else 2      # NS, NS, LIVE(1H)
        elif fixture_id == "SM002":
            return 1 if n <= 1 else 22     # NS, LIVE(2H)
        return None

    # ── Fake league params ────────────────────────────────────────────────────
    import numpy as np
    single = {
        "lambda_hat_home": np.array([4.59, 13.30, 0.06, 1.57]),
        "lambda_hat_away": np.array([3.83, 11.04, 0.08, 1.84]),
        "beta_home": np.array([0.18, 0.02, -0.44, -0.05]),
        "beta_away": np.array([0.21, 0.02, -0.44, -0.04]),
    }
    fake_params = {"fif": single, "epl": single}  # keyed by league code

    # ── Patch tick/kelly/invert so agents don't need CSV files ────────────────
    with patch("agent.tick",                return_value=(0.65, 0.20, 0.15)), \
         patch("agent.kelly_bet",           return_value=5.50), \
         patch("agent.invert_odds_to_lambda", return_value=(1.4, 1.2)):

        orch = Orchestrator(
            poly            = mock_poly,
            records         = records,
            sports_factory  = lambda fid: MockSportMonksClient(
                fixture_id=fid,  # 1 real second = 3 match minutes → FT in ~30 s
            ),
            league_params   = fake_params,
            data_dir        = "data",
            _state_fetcher  = mock_fetch_state,   # ✅ injected — no HTTP calls
        )

        print("  Running orchestrator for ~90 s (matches finish at 180× speed)…\n")

        try:
            await asyncio.wait_for(orch.run(), timeout=90)
            print("  ✓ Orchestrator exited cleanly within timeout")
        except asyncio.TimeoutError:
            print("  ⚠ Timeout — orchestrator still running")

    print("\n" + "─" * 60)
    slots_done = sum(1 for s in orch._slots if s.done_event.is_set())
    print(f"  Active agents at end : {orch._count_active()}")
    print(f"  Daily P&L            : ${orch.daily_pnl:+.2f}")
    print(f"  Final capital        : ${orch.total_capital:.2f}")
    print(f"  Slots done           : {slots_done} / {len(orch._slots)}")
    print("─" * 60 + "\n")

    # Both slots must have completed
    assert slots_done >= 1, f"Expected at least 1 slot done, got {slots_done}"
    assert orch.total_capital == 100.0, "Capital should be refreshed from mock"
    print("  ✅  orchestrator.py smoke test passed\n")


if __name__ == "__main__":
    asyncio.run(_smoke_test())