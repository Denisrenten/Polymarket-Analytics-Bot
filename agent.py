"""
agent.py  ─  v2  (2026-03-27)
==============================
Single-match football arbitrage agent for the Polymarket bot.

Fixes vs v1
───────────
① tick() call: fixed keyword arguments and array format to match
  probability_engine.py's actual signature:
    tick(lambda_pre_home, lambda_pre_away, stats_home, stats_away,
         score_h, score_a, elapsed, league_params)
  stats_home/away must be np.array([SOT, shots, red, yellow]).

② invert_odds_to_lambda() expects de-vigged PROBABILITIES, not decimal odds.
  _calibrate_prematch now converts: decimal odds → raw probs → devig() → λ.

③ league_params are loaded once at agent init from data files (or injected
  directly for testing). Passed into tick() every poll.

④ Smoke test patches fixed: mock_tick and mock_kelly now fire correctly
  because tick() is called with the right args and no longer raises.
"""

from __future__ import annotations

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum, auto
from typing import Optional, Callable

import numpy as np

from polymarket import MarketSnapshot, PolymarketClient, Position, MIN_EDGE
from probability_engine import (
    devig,
    get_league_params,
    invert_odds_to_lambda,
    kelly_bet,
    load_params,
    tick,
)

log = logging.getLogger("agent")


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 1 — SportMonks interface + mock stub
# ═══════════════════════════════════════════════════════════════════════════════

@dataclass
class MatchStats:
    """
    Live match statistics snapshot delivered by SportMonks every poll.
    All counts are CUMULATIVE from kick-off (not per-interval deltas).
    elapsed_min is the official elapsed time in minutes (float).
    """
    elapsed_min:  float
    score_home:   int
    score_away:   int
    sot_home:     int
    sot_away:     int
    shots_home:   int
    shots_away:   int
    red_home:     int
    red_away:     int
    yellow_home:  int
    yellow_away:  int
    dangerous_home: int
    dangerous_away: int
    interceptions_home: int
    interceptions_away: int
    ended:        bool
    state_id:     int = 0


@dataclass
class PreMatchOdds:
    """
    Bookmaker moneyline DECIMAL odds (e.g. 2.10 home, 3.50 draw, 3.20 away).
    Converted to probabilities inside _calibrate_prematch before use.
    """
    home: float
    draw: float
    away: float


class SportMonksClient(ABC):
    @abstractmethod
    async def get_prematch_odds(self, fixture_id: str) -> Optional[PreMatchOdds]: ...

    @abstractmethod
    async def get_live_stats(self, fixture_id: str) -> Optional[MatchStats]: ...


class MockSportMonksClient(SportMonksClient):
    """
    Functional stub. Generates realistic cumulative stats over 90 minutes.
    Replace with RealSportMonksClient once API key is active.
    """
    _SOT_RATE   = 5.5
    _SHOTS_RATE = 13.0
    _RED_RATE   = 0.08
    _YEL_RATE   = 2.2
    _GOAL_RATE  = 1.4

    def __init__(self, fixture_id: str) -> None:
        self.fixture_id   = fixture_id
        self._start_wall  = time.monotonic()
        self._goals_h     = 0
        self._goals_a     = 0
        self._last_min    = 0.0

    async def get_prematch_odds(self, fixture_id: str) -> Optional[PreMatchOdds]:
        await asyncio.sleep(0.01)
        return PreMatchOdds(home=2.10, draw=3.50, away=3.20)

    async def get_live_stats(self, fixture_id: str) -> Optional[MatchStats]:
        await asyncio.sleep(0.02)
        import random
        wall_elapsed = (time.monotonic() - self._start_wall) / 60.0
        elapsed = min(wall_elapsed, 93.0)

        dt = elapsed - self._last_min
        if dt > 0:
            if random.random() < self._GOAL_RATE / 90 * dt:
                self._goals_h += 1
            if random.random() < self._GOAL_RATE / 90 * dt:
                self._goals_a += 1
        self._last_min = elapsed

        t = elapsed
        return MatchStats(
            elapsed_min  = round(t, 1),
            score_home   = self._goals_h,
            score_away   = self._goals_a,
            sot_home     = int(self._SOT_RATE   * t / 90),
            sot_away     = int(self._SOT_RATE   * t / 90),
            shots_home   = int(self._SHOTS_RATE * t / 90),
            shots_away   = int(self._SHOTS_RATE * t / 90),
            red_home     = int(self._RED_RATE   * t / 90),
            red_away     = int(self._RED_RATE   * t / 90),
            yellow_home  = int(self._YEL_RATE   * t / 90),
            yellow_away  = int(self._YEL_RATE   * t / 90),
            dangerous_home=int(47.0 * t / 90),
            dangerous_away=int(38.0 * t / 90),
            interceptions_home=int(12.0 * t / 90),
            interceptions_away=int(12.0 * t / 90),
            ended        = elapsed >= 90.0,
        )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 2 — Agent state
# ═══════════════════════════════════════════════════════════════════════════════

class AgentState(Enum):
    WAITING    = auto()
    MONITORING = auto()
    BUYING     = auto()
    HOLDING    = auto()
    SELLING    = auto()
    DONE       = auto()


@dataclass
class AgentPnL:
    total_usdc_in:   float = 0.0
    total_usdc_out:  float = 0.0
    pending_shares:  float = 0.0
    pending_token:   str   = ""
    trades:          int   = 0
    realised_pnl:    float = 0.0


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 3 — Polling interval
# ═══════════════════════════════════════════════════════════════════════════════

def _poll_interval(n: int) -> float:
    if n >= 6: return 9.0
    if n == 5: return 8.0
    if n == 4: return 6.0
    return 5.0


_MIN_TOTAL_DA = 6

def compute_field_tilt(da_home: float, da_away: float,
                       int_home: float, int_away: float) -> tuple[float, float]:

    score_h = max(da_home * 0.70 - int_away * 0.30, 0.0)
    score_a = max(da_away * 0.70 - int_home * 0.30, 0.0)
    total_score = score_h + score_a

    if total_score < 1e-6:
        return 0.525, 0.475

    raw_h = score_h / total_score  # in (0, 1)

    # Early-game trust ramp: blend toward neutral until enough DA observed
    total_da = da_home + da_away
    trust = min(total_da / _MIN_TOTAL_DA, 1.0)
    tilt_h = 0.525 * (1.0 - trust) + raw_h * trust
    tilt_a = 1.0 - tilt_h

    return float(tilt_h), float(tilt_a)

# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 4 — MatchAgent
# ═══════════════════════════════════════════════════════════════════════════════

class MatchAgent:
    """
    Manages a single football match from pre-kick-off to full-time.

    Parameters
    ──────────
    snap           : MarketSnapshot from polymarket.fetch_football_markets()
    poly           : shared PolymarketClient singleton
    sports         : SportMonksClient (real or mock)
    fixture_id     : SportMonks fixture ID
    total_capital  : total bot USDC balance (from orchestrator)
    n_agents_fn    : callable → current active agent count (for poll interval)
    done_event     : asyncio.Event set when agent reaches DONE
    league         : league code e.g. "epl"
    league_params  : pre-loaded dict from probability_engine.get_league_params()
                     Pass None to auto-load from data/ directory.
    data_dir       : path to data/ folder (only used if league_params is None)
    """

    _SELL_BACKOFF_START = 0.5
    _SELL_BACKOFF_MAX   = 8.0

    def __init__(
        self,
        snap:           MarketSnapshot,
        poly:           PolymarketClient,
        sports:         SportMonksClient,
        fixture_id:     str,
        total_capital:  float,
        n_agents_fn:    Callable[[], int],
        done_event:     asyncio.Event,
        league:         str,
        league_params:  Optional[dict] = None,
        data_dir:       str = "data",
    ) -> None:
        self._snap          = snap
        self._poly          = poly
        self._sports        = sports
        self._fixture_id    = fixture_id
        self._total_capital = total_capital
        self._n_agents_fn   = n_agents_fn
        self._done_event    = done_event
        self._league        = league
        self._is_processing = False 

        # Load league params if not injected (normal production path)
        if league_params is not None:
            self._league_params = league_params
        else:
            try:
                lam_df, beta_df = load_params(data_dir)
                self._league_params = get_league_params(league, lam_df, beta_df)
            except Exception as exc:
                log.warning("[%s] Could not load league params: %s — tick() disabled",
                            snap.home_team + " vs " + snap.away_team, exc)
                self._league_params = None

        self._state:       AgentState          = AgentState.WAITING
        self._position:    Optional[Position]  = None
        self._pnl:         AgentPnL            = AgentPnL()
        self._last_stats:  Optional[MatchStats] = None
        self._last_state_id: Optional[int] = None
        self._lambda_pre:  Optional[tuple[float, float]] = None
        self._order_lock   = asyncio.Lock()
        self._pending_balance_checks: int = 0
        self._ended_consecutive_count = 0
        self._prior_probs = None
        self._last_poly_price: float = 0.0
        self._volatility_freeze_until: float = 0.0
        self._trail_task: Optional[asyncio.Task] = None
        self._last_outcome = None



        log.info("[%s] Agent created  state=WAITING  ko=%.0f",
                 self.match_name, snap.kick_off_utc)

    # ── Public properties ──────────────────────────────────────────────────────

    @property
    def state(self) -> AgentState:
        return self._state

    @property
    def pnl(self) -> AgentPnL:
        return self._pnl

    @property
    def match_name(self) -> str:
        return f"{self._snap.home_team} vs {self._snap.away_team}"

    @property
    def snap(self) -> MarketSnapshot:
        return self._snap

    @property
    def last_state_id(self) -> Optional[int]:
        return self._last_state_id

    # ── Entry point ───────────────────────────────────────────────────────────

    async def run(self) -> None:
        try:
            await self._run_inner()
        except asyncio.CancelledError:
            log.warning("[%s] Agent cancelled", self.match_name)
            await self._emergency_sell("cancelled")
        except Exception as exc:
            log.exception("[%s] Unhandled exception: %s", self.match_name, exc)
            await self._emergency_sell("exception")
        finally:
            self._state = AgentState.DONE
            self._done_event.set()
            self._log_final_pnl()

    async def _run_inner(self) -> None:
        await self._calibrate_prematch()
        await self._phase_live()

    # ── Pre-match calibration ─────────────────────────────────────────────────

    async def _calibrate_prematch(self) -> None:
        """
        FIX: PreMatchOdds contains DECIMAL odds (e.g. 2.10).
        Convert → implied probabilities → devig() → invert_odds_to_lambda().
        """
        odds = await self._sports.get_prematch_odds(self._fixture_id)

        if odds is not None:
            log.info("[%s] Pre-match odds: H=%.2f D=%.2f A=%.2f",
                     self.match_name, odds.home, odds.draw, odds.away)
            try:
                # Step 1: decimal odds → implied probabilities
                raw_h = 1.0 / odds.home
                raw_d = 1.0 / odds.draw
                raw_a = 1.0 / odds.away

                # Step 2: Shin de-vig → true probabilities
                p_h, p_d, p_a = devig(raw_h, raw_d, raw_a)
                self._prior_probs = (p_h, p_d, p_a)
                log.info("[%s] De-vigged: H=%.4f D=%.4f A=%.4f",
                         self.match_name, p_h, p_d, p_a)

                # Step 3: invert to λ (now receives valid probabilities)
                self._lambda_pre = invert_odds_to_lambda(p_h, p_d, p_a)
                log.info("[%s] λ_pre: home=%.4f away=%.4f",
                         self.match_name, *self._lambda_pre)
                return
            except Exception as exc:
                log.warning("[%s] λ calibration failed: %s — trying market fallback",
                            self.match_name, exc)

        # Fallback: derive λ from Polymarket mid-prices
        log.info("[%s] Fetching Polymarket midpoints for λ fallback", self.match_name)
        tokens = [t for t in [
            self._snap.token_home,
            self._snap.token_away,
            self._snap.token_draw,
        ] if t]
        mids = await self._poly.fetch_midpoints(tokens)

        p_h = mids.get(self._snap.token_home, 0.0)
        p_a = mids.get(self._snap.token_away, 0.0)
        p_d = mids.get(self._snap.token_draw, max(1.0 - p_h - p_a, 0.05))

        if p_h > 0 and p_a > 0:
            try:
                # Market prices are already approximate true probabilities
                p_h, p_d, p_a = devig(p_h, p_d, p_a)
                self._lambda_pre = invert_odds_to_lambda(p_h, p_d, p_a)
                log.info("[%s] λ_pre from market fallback: home=%.4f away=%.4f",
                         self.match_name, *self._lambda_pre)
            except Exception as exc:
                log.warning("[%s] Market λ fallback failed: %s — raw prices only",
                            self.match_name, exc)
                self._lambda_pre = None
        else:
            log.warning("[%s] No prices available — λ_pre=None", self.match_name)
            self._lambda_pre = None

    # ── Live loop ─────────────────────────────────────────────────────────────

    async def _phase_live(self) -> None:
        log.info("[%s] Starting live loop", self.match_name)
        self._state = AgentState.MONITORING
        tokens = [t for t in [
            self._snap.token_home,
            self._snap.token_draw,
            self._snap.token_away,
        ] if t]
        await self._poly.subscribe_prices(tokens)

        while self._state != AgentState.DONE:
            interval = _poll_interval(self._n_agents_fn())
            t_start  = asyncio.get_event_loop().time()
            try:
                await self._tick()
            except Exception as exc:
                log.error("[%s] tick() error: %s", self.match_name, exc, exc_info=True)
            if self._state == AgentState.DONE:
                return
            elapsed = asyncio.get_event_loop().time() - t_start
            await asyncio.sleep(max(interval - elapsed, 0.0))

    async def _tick(self) -> None:
        # 1. Live stats
        stats = await self._sports.get_live_stats(self._fixture_id)
        if stats is not None:
            self._last_stats = stats
            self._last_state_id = stats.state_id
        if self._last_stats is None:
            return
        stats = self._last_stats

        if self._is_processing:
            return

        if stats.elapsed_min == 45.0 and not stats.ended:
            return

        elif stats.elapsed_min <= 0 and not stats.ended:
            return

        p_home, p_draw, p_away = self._compute_probabilities(stats)

        self._poly.refresh_snapshot_prices(self._snap)

        outcome, token_id, our_prob, net_edge, gap = self._poly.best_outcome(
            p_home, p_draw, p_away, self._snap
        )

        current_poly_price = round(our_prob - net_edge, 4)

        # 5a. MONITORING → BUYING
        if self._state == AgentState.MONITORING:
            if self._last_poly_price > 0 and self._last_outcome == outcome:
                price_change = current_poly_price - self._last_poly_price
                if price_change <= -0.15:
                    self._volatility_freeze_until = time.time() + 20.0

            if (outcome is not None and (MIN_EDGE <= net_edge <= 0.35) and gap >= 0.1 and current_poly_price != 0.5000 and time.time() >= self._volatility_freeze_until):
                self._is_processing = True
                try:
                    await self._enter_position(outcome, token_id, our_prob, net_edge)
                finally:
                    self._is_processing = False
        
        self._last_poly_price = current_poly_price
        self._last_outcome = outcome

        if self._position and self._pending_balance_checks > 0:
            self._pending_balance_checks += 1
            real_balance = await self._poly.get_raw_token_balance(self._position.token_id)
            confirmed_shares = real_balance / 1e6
            if confirmed_shares >= self._position.shares * 0.5:
                self._position.shares = confirmed_shares
                self._trail_task = asyncio.create_task(
                    self._trail_loop(self._position.token_id)
                )
                log.info("[%s] Delayed order verified: %.6f shares confirmed on-chain",
                        self.match_name, self._position.shares)
                self._pending_balance_checks = 0
            elif self._pending_balance_checks >= 6:
                log.warning("[%s] Order never filled after %d polls — clearing phantom position",
                            self.match_name, self._pending_balance_checks)
                self._pnl.total_usdc_in  -= self._position.usdc_spent
                self._position  = None
                self._pending_balance_checks = 0
                self._state  = AgentState.MONITORING

        # 5b. HOLDING → check exit
        elif self._state == AgentState.HOLDING:
            assert self._position is not None
            if outcome is not None and outcome != self._position.outcome and gap >= 0.02:
                log.info("[%s] Winner changed: %s → %s — SELLING",
                        self.match_name, self._position.outcome,
                        outcome)
                await self._exit_position(reason="winner_changed")

        # 6. Full-time
        if stats.ended:
            self._ended_consecutive_count += 1
            if self._ended_consecutive_count >= 1 and stats.elapsed_min >= 85.0:
                await self._handle_fulltime(stats)
                return
            else:
                log.warning("[%s] Potential false FT signal (count %d) at min %.1f — STAYING ALIVE",
                            self.match_name, self._ended_consecutive_count, stats.elapsed_min)
                return
        else:
            self._ended_consecutive_count = 0

        log.info(
            "[%s] LIVE | t=%.1f | Score: %d-%d | SOT: %d-%d | DA: %d-%d |"
            "Model: [H:%.3f D:%.3f A:%.3f] | Poly: [H:%.3f D:%.3f A:%.3f]",
            self.match_name,
            stats.elapsed_min,
            stats.score_home, stats.score_away,
            stats.sot_home, stats.sot_away,
            stats.dangerous_home, stats.dangerous_away,
            p_home, p_draw, p_away,
            self._snap.price_home, self._snap.price_draw, self._snap.price_away,
        )


    def _compute_probabilities(self, stats: MatchStats) -> tuple[float, float, float]:
        """
        FIX: call tick() with its actual signature:
            tick(lambda_pre_home, lambda_pre_away,
                 stats_home, stats_away,      ← np.array([SOT, shots, red, yellow])
                 score_h, score_a, elapsed, league_params)
        Falls back to normalised Polymarket prices if λ_pre or league_params
        are unavailable.
        """
        if self._lambda_pre is None or self._league_params is None:
            return self._raw_price_probs()

        tilt_h, tilt_a = compute_field_tilt(
            stats.dangerous_home, stats.dangerous_away,
            stats.interceptions_home, stats.interceptions_away,)
        stats_home = np.array([
            stats.sot_home, stats.shots_home,
            stats.red_home, stats.yellow_home,
            stats.dangerous_home, tilt_h,
        ], dtype=np.float64)
        stats_away = np.array([
            stats.sot_away, stats.shots_away,
            stats.red_away, stats.yellow_away,
            stats.dangerous_away, tilt_a,
        ], dtype=np.float64)

        try:
            p_home, p_draw, p_away = tick(
                self._lambda_pre[0],    # lambda_pre_home
                self._lambda_pre[1],    # lambda_pre_away
                stats_home,             # np.array([SOT, shots, red, yellow])
                stats_away,
                stats.score_home,       # score_h
                stats.score_away,       # score_a
                stats.elapsed_min,      # elapsed
                self._league_params,    # league_params dict
            )

            if stats.elapsed_min < 5.0:
                if self._prior_probs:
                    pr_h, pr_d, pr_a = self._prior_probs
                else:
                    pr_h, pr_d, pr_a = self._raw_price_probs()

                trust_weight = stats.elapsed_min / 5.0
                prior_weight = 1.0 - trust_weight

                p_home = (p_home * trust_weight) + (pr_h * prior_weight)
                p_draw = (p_draw * trust_weight) + (pr_d * prior_weight)
                p_away = (p_away * trust_weight) + (pr_a * prior_weight)

                s = p_home + p_draw + p_away
                p_home, p_draw, p_away = p_home/s, p_draw/s, p_away/s

            return float(p_home), float(p_draw), float(p_away)

        except Exception as exc:
            log.warning("[%s] tick() failed: %s — raw prices", self.match_name, exc)
            return self._raw_price_probs()

    def _raw_price_probs(self) -> tuple[float, float, float]:
        """Normalised Polymarket prices as last-resort probability estimate."""
        p_h = self._snap.price_home or 1/3
        p_d = self._snap.price_draw or 1/3
        p_a = self._snap.price_away or 1/3
        total = p_h + p_d + p_a
        return p_h / total, p_d / total, p_a / total

    # ── Trade execution ───────────────────────────────────────────────────────

    async def _trail_loop(self, token_id: str) -> None:

        TRAIL_GAP       = 0.10
        COOLDOWN        = 20.0
        TICKS_PER_BUCKET = 20 

        b               = [0.0, 0.0, 0.0]
        tick_count      = 0 
        consecutive_high = 0

        initial_price = self._poly.get_price(token_id)
        if initial_price > 0 and round(initial_price, 4) != 0.5000:
            b[0] = initial_price
        else:
            b[0] = 0.001

        while self._state == AgentState.HOLDING and self._position is not None:
            await asyncio.sleep(0.5)

            if self._state != AgentState.HOLDING or self._position is None:
                break

            current_price = self._poly.get_price(token_id)
            if current_price <= 0 or round(current_price, 4) == 0.5000:
                continue

            filled_count = (b[0] > 0) + (b[1] > 0) + (b[2] > 0)
            reference_high = (b[0] + b[1] + b[2]) / filled_count

            if current_price <= reference_high - TRAIL_GAP:
                await self._exit_position(reason="trailing_stop")
                self._volatility_freeze_until = time.time() + COOLDOWN
                break

            if current_price > b[0]:
                consecutive_high += 1
                if consecutive_high == 20:
                    b[0] = current_price
                    consecutive_high = 0
            else:
                consecutive_high = 0

            tick_count += 1
            if tick_count == TICKS_PER_BUCKET:
                tick_count = 0
                b[2] = b[1]
                b[1] = b[0]

        log.info("[%s] Trail monitor stopped", self.match_name)

    async def _enter_position(
        self,
        outcome:   str,
        token_id:  str,
        our_prob:  float,
        net_edge:  float,
    ) -> None:
        poly_price = {
            "home": self._snap.price_home,
            "draw": self._snap.price_draw,
            "away": self._snap.price_away,
        }[outcome]

        usdc_amount = kelly_bet(
            edge=net_edge,
            p_poly=poly_price,
            capital=self._total_capital,
        )

        if usdc_amount < 1.0:
            log.info("[%s] Kelly bet below $1.00 (%.2f) — skip",
                      self.match_name, usdc_amount)
            return

        async with self._order_lock:
            self._state = AgentState.BUYING
            resp = await self._poly.buy(token_id, usdc_amount)

        log.info("[%s] BUY  outcome=%s  edge=%+.3f  price=%.4f  amount=$%.2f",
                self.match_name, outcome, net_edge, poly_price, usdc_amount)

        ACCEPTED_STATUSES = {"matched", "delayed", "live"}
        if resp.get("success") and resp.get("status") in ACCEPTED_STATUSES:

            shares = usdc_amount / max(poly_price, 0.01)
            spent = usdc_amount
            self._pending_balance_checks = 1
            log.info("[%s] Order %s: Using estimated shares=%.4f", 
                        self.match_name, resp.get("status"), shares)

            self._position = Position(
                outcome=outcome, token_id=token_id,
                shares=shares, entry_price=poly_price, usdc_spent=spent,
            )
            self._pnl.total_usdc_in += spent
            self._state = AgentState.HOLDING
            log.info("[%s] BUY filled  shares=%.4f  spent=$%.2f",
                    self.match_name, shares, spent)
        else:
            log.warning("[%s] BUY failed: %s — back to MONITORING",
                        self.match_name, resp.get("errorMsg", "unknown"))
            self._state = AgentState.MONITORING


    async def _exit_position(self, reason: str = "") -> None:
        if self._position is None:
            self._state = AgentState.MONITORING
            return

        pos = self._position
        log.info("[%s] EXIT  reason=%s  outcome=%s  shares=%.4f",
                 self.match_name, reason, pos.outcome, pos.shares)

        async with self._order_lock:
            self._state = AgentState.SELLING
            backoff = self._SELL_BACKOFF_START
            attempt = 0

            while True:
                attempt += 1
                resp = await self._poly.sell(pos.token_id, pos.shares)

                ACCEPTED_STATUSES = {"matched", "delayed", "live"}
                if resp.get("success") and resp.get("status") in ACCEPTED_STATUSES:
                    confirmed = False
                    for poll in range(1, 10):
                        real_balance = await self._poly.get_raw_token_balance(pos.token_id)
                        if real_balance / 1e6 <= pos.shares * 0.2:
                            confirmed = True
                            break
                        await asyncio.sleep(3.0)
                    
                    if confirmed:
                        current_price = {
                            "home": self._snap.price_home,
                            "draw": self._snap.price_draw,
                            "away": self._snap.price_away,
                        }.get(pos.outcome, pos.entry_price)
                        proceeds = pos.shares * current_price
                        self._pnl.total_usdc_out += proceeds
                        self._pnl.trades         += 1
                        self._pnl.realised_pnl    = (
                            self._pnl.total_usdc_out - self._pnl.total_usdc_in
                        )
                        log.info("[%s] SELL filled  attempt=%d  proceeds=$%.2f  pnl=%+.2f",
                                self.match_name, attempt, proceeds, self._pnl.realised_pnl)
                        self._position = None
                        self._pending_balance_checks = 0
                        self._state    = AgentState.MONITORING
                        return

                    log.warning("[%s] SELL order cancelled (shares still on-chain after 30s) — resubmitting",
                                self.match_name)
                    continue 

                log.warning("[%s] SELL attempt %d failed: %s — retry in %.1f s",
                            self.match_name, attempt,
                            resp.get("errorMsg", "unknown"), backoff)

                if attempt > 5:
                    log.error("[%s] SELL giving up after %d attempts — "
                              "clearing phantom position",
                              self.match_name, attempt - 1)
                    self._pnl.total_usdc_in -= pos.usdc_spent
                    self._position = None
                    self._pending_balance_checks = 0
                    self._state    = AgentState.MONITORING
                    return

                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self._SELL_BACKOFF_MAX)

    async def _emergency_sell(self, reason: str) -> None:
        if self._position and self._state == AgentState.HOLDING:
            log.warning("[%s] Emergency sell: %s", self.match_name, reason)
            try:
                async with asyncio.timeout(30):
                    await self._exit_position(reason=f"emergency:{reason}")
            except Exception as exc:
                log.error("[%s] Emergency sell failed: %s", self.match_name, exc)

    async def _handle_fulltime(self, stats: MatchStats) -> None:
        self._state = AgentState.DONE
        log.info("[%s] FULL TIME  %d-%d  elapsed=%.1f",
                 self.match_name, stats.score_home, stats.score_away,
                 stats.elapsed_min)
        if self._position is not None:
            pos = self._position
            log.info("[%s] Holding at FT: outcome=%s  shares=%.4f — awaiting resolution",
                     self.match_name, pos.outcome, pos.shares)
            self._pnl.pending_shares = pos.shares
            self._pnl.pending_token  = pos.token_id
            self._pnl.total_usdc_out += pos.shares * 1.0
            self._pnl.realised_pnl    = self._pnl.total_usdc_out - self._pnl.total_usdc_in
        else:
            log.info("[%s] No open position at FT — clean exit", self.match_name)

    def _log_final_pnl(self) -> None:
        p = self._pnl
        log.info(
            "[%s] ═══ FINAL P&L ═══  in=$%.2f  out=$%.2f  "
            "realised=%+.2f  trades=%d  pending=%.4f",
            self.match_name, p.total_usdc_in, p.total_usdc_out,
            p.realised_pnl, p.trades, p.pending_shares,
        )


# ═══════════════════════════════════════════════════════════════════════════════
# SECTION 5 — Smoke test
# ═══════════════════════════════════════════════════════════════════════════════

async def _smoke_test() -> None:
    from unittest.mock import AsyncMock, MagicMock, patch

    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    print("\n" + "═" * 60)
    print("  agent.py smoke test  (MockSportMonks + MockPolymarket)")
    print("═" * 60 + "\n")

    # ── Mock PolymarketClient ─────────────────────────────────────────────────
    mock_poly = MagicMock(spec=PolymarketClient)
    mock_poly.refresh_snapshot_prices = MagicMock()
    mock_poly.subscribe_prices = AsyncMock()
    mock_poly.fetch_midpoints  = AsyncMock(return_value={
        "TOKEN_HOME": 0.55,
        "TOKEN_AWAY": 0.25,
        "TOKEN_DRAW": 0.20,
    })
    mock_poly.buy = AsyncMock(return_value={
        "success": True, "status": "matched",
        "takingAmount": "10.00", "makingAmount": "6.00",
        "orderID": "0xBUY123", "errorMsg": "",
    })
    mock_poly.sell = AsyncMock(return_value={
        "success": True, "status": "matched",
        "takingAmount": "6.50", "makingAmount": "10.00",
        "orderID": "0xSELL456", "errorMsg": "",
    })

    # best_outcome: strong home edge for first 5 ticks, then flips to away
    call_count = 0
    def _best_outcome(p_home, p_draw, p_away, snap):
        nonlocal call_count
        call_count += 1
        if call_count <= 5:
            return ("home", snap.token_home, 0.65, 0.21)   # edge = +0.21
        else:
            return ("away", snap.token_away, 0.55, 0.23)   # triggers sell

    mock_poly.best_outcome = _best_outcome
    mock_poly.net_edge     = PolymarketClient.net_edge

    # ── Fake league params (bypass CSV loading) ───────────────────────────────
    fake_league_params = {
        "lambda_hat_home": np.array([4.59, 13.30, 0.06, 1.57]),
        "lambda_hat_away": np.array([3.83, 11.04, 0.08, 1.84]),
        "beta_home":       np.array([0.18,  0.02, -0.44, -0.05]),
        "beta_away":       np.array([0.21,  0.02, -0.44, -0.04]),
    }

    # ── Snapshot (KO in 5 s for fast test) ───────────────────────────────────
    snap = MarketSnapshot(
        event_id="TEST001", event_slug="fif-brazil-france-2026-03-27",
        home_team="Brazil", away_team="France",
        kick_off_utc=time.time() + 5,
        league="fif",
        token_home="TOKEN_HOME", token_draw="TOKEN_DRAW", token_away="TOKEN_AWAY",
        price_home=0.42, price_draw=0.20, price_away=0.30,
        neg_risk=True,
    )

    # ── Patch tick() and kelly_bet() ─────────────────────────────────────────
    # tick() returns model probabilities; kelly_bet() returns a $6 bet
    with patch("agent.tick", return_value=(0.65, 0.20, 0.15)) as _mt, \
         patch("agent.kelly_bet", return_value=6.00) as _mk, \
         patch("agent.invert_odds_to_lambda", return_value=(1.4, 1.2)) as _mi:

        done_event = asyncio.Event()
        agent = MatchAgent(
            snap=snap, poly=mock_poly,
            sports=MockSportMonksClient(fixture_id="MOCK_FIX_001"),
            fixture_id="MOCK_FIX_001",
            total_capital=100.0,
            n_agents_fn=lambda: 1,
            done_event=done_event,
            league="fif",
            league_params=fake_league_params,   # injected — no CSV needed
        )

        print("  KO in ~5 s — watch state transitions…\n")
        task = asyncio.create_task(agent.run())
        try:
            await asyncio.wait_for(done_event.wait(), timeout=120)
        except asyncio.TimeoutError:
            print("  ⚠ Timeout — cancelling")
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    print("\n" + "─" * 60)
    print(f"  Final state  : {agent.state.name}")
    print(f"  Trades       : {agent.pnl.trades}")
    print(f"  USDC in      : ${agent.pnl.total_usdc_in:.2f}")
    print(f"  USDC out     : ${agent.pnl.total_usdc_out:.2f}")
    print(f"  Realised P&L : ${agent.pnl.realised_pnl:+.2f}")
    print(f"  Pending shares: {agent.pnl.pending_shares:.4f}")
    print("─" * 60 + "\n")

    assert agent.state == AgentState.DONE, "Agent did not reach DONE"
    assert agent.pnl.trades >= 1,          "Expected at least one trade"
    print("  ✅  Smoke test passed\n")


if __name__ == "__main__":
    asyncio.run(_smoke_test())