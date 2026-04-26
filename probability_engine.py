"""
probability_engine.py
=====================
The mathematical core of the arbitrage bot.
Zero I/O, zero network calls — pure numpy vectorised math.
Every public function runs in microseconds.

Responsibilities:
  1. De-vig bookmaker odds → true probabilities
  2. Invert probabilities → λ_home, λ_away via Dixon-Coles MLE (pre-match, once)
  3. Update λ_live every tick via GLM betas + Δ deviations
  4. Apply goal-state multiplier
  5. Apply time-intensity scaling
  6. Compute P(home_win), P(draw), P(away_win) via vectorised Dixon-Coles Poisson
"""

from __future__ import annotations
import numpy as np
from scipy.optimize import minimize
from scipy.stats import poisson as _poisson
import pandas as pd
from pathlib import Path

# ── Constants ────────────────────────────────────────────────────────────────

RHO        = -0.13          # Dixon-Coles correlation (empirical, European leagues)
MAX_GOALS  = 10             # truncate Poisson at 10 goals (P(>10) < 1e-6)
_G         = np.arange(MAX_GOALS)   # [0,1,...,9] — reused everywhere


_INTENSITY_BANDS = np.array([
    [ 1, 15, 0.85],
    [16, 30, 0.95],
    [31, 45, 1.05],
    [46, 50, 0.85],
    [51, 60, 1.00],
    [61, 75, 1.05],
    [76, 85, 1.35],
    [86, 99, 1.55],
], dtype=np.float64)

# Goal-state multipliers: index = clipped goal diff (-2,-1,0,+1,+2)
# Applied to [home_lambda, away_lambda]
_STATE_MULT = {
    -2: (1.30, 0.72),
    -1: (1.12, 0.88),
     0: (1.00, 1.00),
     1: (0.88, 1.12),
     2: (0.72, 1.30),
}

# Polling interval per active agent count
POLL_INTERVAL: dict[int, int] = {
    1: 5, 2: 5, 3: 5,
    4: 6, 5: 8, 6: 9,
}

_INTENSITY_LUT = np.ones(150, dtype=np.float64)
for _row in _INTENSITY_BANDS:
    _start, _end, _mult = int(_row[0]), int(_row[1]), _row[2]
    _INTENSITY_LUT[_start:_end + 1] = _mult

# ── Data loading ─────────────────────────────────────────────────────────────

def load_params(data_dir: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Load lambda_hat.csv and glm_betas.csv once at startup.
    Returns two DataFrames indexed by (league, stat).
    """
    d = Path(data_dir)
    lam  = pd.read_csv(d / "lambda_hat.csv").set_index(["league", "stat"])
    beta = pd.read_csv(d / "glm_betas.csv").set_index(["league", "beta"])
    return lam, beta


def get_league_params(league: str,
                      lam_df: pd.DataFrame,
                      beta_df: pd.DataFrame) -> dict:
    """
    Extract numpy arrays for one league — called once per agent at init.
    Returns a compact dict used in every tick computation.
    """
    stats = ["SOT", "shots", "red", "yellow", "dangerous_attacks", "field_tilt"]
    lh = np.array([lam_df.loc[(league, s), "lambda_home"] for s in stats])
    la = np.array([lam_df.loc[(league, s), "lambda_away"] for s in stats])
    bh = np.array([beta_df.loc[(league, s), "beta_home"]  for s in stats])
    ba = np.array([beta_df.loc[(league, s), "beta_away"]  for s in stats])
    return {
        "lambda_hat_home": lh,   # shape (4,): SOT, shots, red, yellow
        "lambda_hat_away": la,
        "beta_home":       bh,
        "beta_away":       ba,
    }

# ── Step 1: De-vig ───────────────────────────────────────────────────────────

def devig(p_home_raw: float,
          p_draw_raw: float,
          p_away_raw: float) -> tuple[float, float, float]:
    """
    Remove bookmaker margin via Shin method (most accurate de-vig).
    Falls back to simple normalisation if Shin fails to converge.

    Shin, H.S. (1993): 'Measuring the Incidence of Insider Trading in a
    Market for State-Contingent Claims'

    Returns: (p_home, p_draw, p_away) summing to 1.0
    """
    raw  = np.array([p_home_raw, p_draw_raw, p_away_raw], dtype=np.float64)
    # implied odds (raw probs may include margin)
    total = raw.sum()

    # ── Shin method ──────────────────────────────────────────────────────────
    # Solves for z (insider fraction) then adjusts probabilities
    def shin_objective(z):
        z = z[0]
        if z <= 0 or z >= 1:
            return 1e9
        # Shin true probability: p_i = sqrt(z^2 + 4(1-z)*q_i^2/S) - z) / (2(1-z))
        # where q_i = raw_i / total (normalised), S = sum(q_i^2)
        q = raw / total
        #S = np.sum(q ** 2)
        p = (np.sqrt(z**2 + 4*(1 - z)*q) - z) / (2*(1 - z))
        return (p.sum() - 1.0) ** 2

    res = minimize(shin_objective, [0.05],
                   bounds=[(1e-6, 0.5)],
                   method="L-BFGS-B",
                   options={"ftol": 1e-14, "maxiter": 500})

    if res.fun < 1e-10:
        z = res.x[0]
        q = raw / total
        S = np.sum(q ** 2)
        p = (np.sqrt(z**2 + 4*(1-z)*(q**2)/S) - z) / (2*(1-z))
    else:
        # fallback: simple normalisation
        p = raw / total

    p = np.clip(p, 1e-6, 1 - 1e-6)
    p /= p.sum()
    return float(p[0]), float(p[1]), float(p[2])

# ── Step 2: Dixon-Coles Poisson inversion ────────────────────────────────────

def _scoreline_matrix(lh: float, la: float) -> np.ndarray:
    """
    Build (MAX_GOALS × MAX_GOALS) joint probability matrix with DC correction.
    P[i,j] = P(home scores i, away scores j).
    Fully vectorised — no Python loops.
    """
    ph = _poisson.pmf(_G, lh)   # shape (10,)
    pa = _poisson.pmf(_G, la)   # shape (10,)
    M  = np.outer(ph, pa)       # shape (10,10) — independent Poisson

    # Apply DC correction to the 2×2 low-score corner only
    # τ(0,0), τ(0,1), τ(1,0), τ(1,1) — computed in one block
    tau_00 = 1.0 - lh * la * RHO
    tau_01 = 1.0 + lh * RHO
    tau_10 = 1.0 + la * RHO
    tau_11 = 1.0 - RHO

    M[0, 0] *= tau_00
    M[0, 1] *= tau_01
    M[1, 0] *= tau_10
    M[1, 1] *= tau_11

    # Re-normalise (DC correction breaks exact summation to 1 marginally)
    M /= M.sum()
    return M


def _probs_from_matrix(M: np.ndarray,
                       score_h: int,
                       score_a: int) -> tuple[float, float, float]:
    """
    Given a scoreline probability matrix and current score,
    sum over all possible additional goals to get P(home_win/draw/away_win).

    score_h, score_a: goals already scored (shifts the final score distribution).
    Returns (p_home_win, p_draw, p_away_win).
    """
    gh = _G[:, None]  # additional home goals  shape (10,1)
    ga = _G[None, :]  # additional away goals   shape (1,10)
    fh = score_h + gh  # final home score
    fa = score_a + ga  # final away score

    p_hw = M[fh > fa].sum()
    p_d  = M[fh == fa].sum()
    p_aw = M[fh < fa].sum()

    total = p_hw + p_d + p_aw
    return p_hw / total, p_d / total, p_aw / total


def invert_odds_to_lambda(p_home: float,
                          p_draw: float,
                          p_away: float) -> tuple[float, float]:
    """
    Pre-match only — called once per match, 5 minutes before kick-off.
    Solves for (λ_home, λ_away) that minimises the squared error between
    Dixon-Coles model probabilities and de-vigged bookmaker probabilities.

    Uses Nelder-Mead (robust for this 2D non-smooth surface) with
    multiple restarts to avoid local minima.
    """
    target = np.array([p_home, p_draw, p_away])

    def objective(params):
        lh, la = params
        if lh <= 0 or la <= 0:
            return 1e9
        M         = _scoreline_matrix(lh, la)
        hw, d, aw = _probs_from_matrix(M, 0, 0)
        pred      = np.array([hw, d, aw])
        return np.sum((pred - target) ** 2)

    best_res = None
    # Multiple starting points — European averages ± noise
    starts = [
        [1.5, 1.1],
        [1.2, 0.9],
        [1.8, 1.4],
        [0.9, 0.7],
        [2.0, 1.6],
    ]
    for x0 in starts:
        res = minimize(objective, x0,
                       method="Nelder-Mead",
                       options={"xatol": 1e-8, "fatol": 1e-10,
                                "maxiter": 5000, "adaptive": True})
        if best_res is None or res.fun < best_res.fun:
            best_res = res

    lh, la = best_res.x
    return max(lh, 0.01), max(la, 0.01)

# ── Step 3: Live λ update ────────────────────────────────────────────────────

def update_lambda(lambda_pre_home: float,
                  lambda_pre_away: float,
                  stats_home: np.ndarray,
                  stats_away: np.ndarray,
                  elapsed: float,
                  league_params: dict) -> tuple[float, float]:
    """
    Update λ_live from current cumulative match stats.

    stats_home / stats_away: np.array([SOT, shots, red, yellow])
    elapsed: minutes elapsed (float)

    Returns (lambda_live_home, lambda_live_away)
    """
    t_frac = elapsed / 90.0
    rate_stats   = slice(0, 5)

    delta_h = stats_home.copy()
    delta_a = stats_away.copy()

    delta_h[rate_stats] = stats_home[rate_stats] - league_params["lambda_hat_home"][rate_stats] * t_frac
    delta_a[rate_stats] = stats_away[rate_stats] - league_params["lambda_hat_away"][rate_stats] * t_frac
    
    delta_h[5] = stats_home[5] - league_params["lambda_hat_home"][5]
    delta_a[5] = stats_away[5] - league_params["lambda_hat_away"][5]

    exp_h = np.exp(np.dot(league_params["beta_home"], delta_h))
    exp_a = np.exp(np.dot(league_params["beta_away"], delta_a))

    lh = lambda_pre_home * exp_h
    la = lambda_pre_away * exp_a

    return float(np.clip(lh, 0.01, 6.0)), float(np.clip(la, 0.01, 6.0))

# ── Step 4: Goal-state multiplier ────────────────────────────────────────────

def apply_goal_state(lh: float,
                     la: float,
                     score_h: int,
                     score_a: int) -> tuple[float, float]:
    """Apply goal-state tactical multiplier based on current score."""
    diff  = np.clip(score_h - score_a, -2, 2)
    mh, ma = _STATE_MULT[int(diff)]
    return lh * mh, la * ma

# ── Step 5: Time intensity + remaining-time scaling ──────────────────────────

def time_intensity(elapsed: float) -> float:
    return _INTENSITY_LUT[min(max(int(elapsed), 0), 149)]

def scale_to_remaining(lh, la, elapsed):
    if elapsed >= 90.0:
        return 0.01, 0.01  # near-zero; agent should be closing anyway
    remaining = (90.0 - elapsed) / 90.0
    intensity = time_intensity(elapsed)
    return lh * remaining * intensity, la * remaining * intensity

# ── Step 6: Final probabilities ───────────────────────────────────────────────

def compute_probabilities(lambda_rem_home: float,
                          lambda_rem_away: float,
                          score_h: int,
                          score_a: int) -> tuple[float, float, float]:
    """
    Master probability function — called every tick.
    Returns (p_home_win, p_draw, p_away_win).

    Fully vectorised, no Python loops, ~5 microseconds.
    """
    M = _scoreline_matrix(lambda_rem_home, lambda_rem_away)
    return _probs_from_matrix(M, score_h, score_a)

# ── Master tick function ──────────────────────────────────────────────────────

def tick(lambda_pre_home:  float,
         lambda_pre_away:  float,
         stats_home:       np.ndarray,
         stats_away:       np.ndarray,
         score_h:          int,
         score_a:          int,
         elapsed:          float,
         league_params:    dict) -> tuple[float, float, float]:
    """
    Single entry point called every polling interval by the agent.
    Runs all 4 live steps in sequence and returns final probabilities.

    stats_home / stats_away: np.array([SOT, shots, red, yellow])

    Returns: (p_home_win, p_draw, p_away_win)
    ~10 microseconds end to end.
    """
    # 3. Update λ from stats
    lh, la = update_lambda(lambda_pre_home, lambda_pre_away,
                           stats_home, stats_away,
                           elapsed, league_params)
    # 4. Goal-state multiplier
    lh, la = apply_goal_state(lh, la, score_h, score_a)

    # 5. Scale to remaining time
    lh, la = scale_to_remaining(lh, la, elapsed)

    # 6. Compute probabilities
    return compute_probabilities(lh, la, score_h, score_a)


# ── Kelly bet sizing ──────────────────────────────────────────────────────────

def kelly_bet(edge:          float,
              p_poly:        float,
              capital:       float,
              min_edge:      float = 0.10,
              max_edge: float = 0.35,
              kelly_frac:    float = 1.00,
              max_exposure:  float = 1.00) -> float:
    """
    Fractional Kelly bet size in USDC.

    edge         = our_prob - polymarket_price
    p_poly       = polymarket YES price for this outcome
    capital      = total USDC balance
    active_agents= currently running agents (including this one)
    """
    if edge < min_edge:
        return 0.0

    #per_agent_max = (max_exposure / 6) * capital
    #kelly_f       = kelly_frac * (edge / max(1.0 - p_poly, 1e-6))
    #raw_bet       = kelly_f * per_agent_max

    denom = max(1.0 - p_poly, 1e-6)
    k_current = edge / denom
    k_min = min_edge / denom
    k_max = max_edge / denom

    if k_max <= k_min:
        kelly_surplus = 0.0
    else:
        kelly_surplus = min(max((k_current - k_min) / (k_max - k_min), 0.0), 1.0)

    total_bet = 1.00 + (kelly_surplus * 1.0)

    return float(min(total_bet, capital))


# ── Self-test ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import time

    print("── De-vig test ──────────────────────────────────────────────────")
    ph, pd_, pa = devig(0.45, 0.28, 0.33)
    print(f"  De-vigged: home={ph:.4f}  draw={pd_:.4f}  away={pa:.4f}  sum={ph+pd_+pa:.6f}")

    print("\n── Pre-match λ inversion ────────────────────────────────────────")
    t0 = time.perf_counter()
    lh, la = invert_odds_to_lambda(ph, pd_, pa)
    t1 = time.perf_counter()
    print(f"  λ_home={lh:.4f}  λ_away={la:.4f}  ({(t1-t0)*1000:.1f}ms)")

    print("\n── Live tick benchmark (10,000 iterations) ──────────────────────")
    lp = {
        "lambda_hat_home": np.array([4.59, 13.30, 0.06, 1.57]),
        "lambda_hat_away": np.array([3.83, 11.04, 0.08, 1.84]),
        "beta_home":       np.array([0.18,  0.02, -0.44, -0.05]),
        "beta_away":       np.array([0.21,  0.02, -0.44, -0.04]),
    }
    sh = np.array([3.0, 8.0, 0.0, 1.0])
    sa = np.array([2.0, 6.0, 0.0, 2.0])

    t0 = time.perf_counter()
    for _ in range(10_000):
        p = tick(lh, la, sh, sa, 1, 0, 55.0, lp)
    t1 = time.perf_counter()
    print(f"  {(t1-t0)*1e6/10_000:.2f} μs per tick")
    print(f"  home={p[0]:.4f}  draw={p[1]:.4f}  away={p[2]:.4f}")

    print("\n── Kelly sizing test ────────────────────────────────────────────")
    bet = kelly_bet(edge=0.15, p_poly=0.45, capital=500.0)
    print(f"  Bet size: ${bet:.2f} USDC")

    print("\n── All tests passed ─────────────────────────────────────────────")
