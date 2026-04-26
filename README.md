# Polymarket Football Arbitrage Bot

A fully automated trading bot that monitors live football matches via the SportMonks V3 API, computes real-time win probabilities using a Poisson-GLM model, and places bets on Polymarket when the model price diverges from the market price by a statistically significant margin.

---

## Overview

The bot runs continuously on a daily cycle. At a configurable UTC hour (default 01:00), it scans Polymarket for football markets matching today's fixtures across up to twelve supported leagues. For each matched fixture it spawns a trading agent that polls live match statistics, updates a Bayesian-adjusted Poisson lambda, derives implied probabilities for home win, draw and away win, and trades against the Polymarket CLOB when the net edge after fees exceeds the configured minimum.

The probability model is built on a per-league GLM that uses shots on target, total shots, yellow cards, red cards, dangerous attacks and field tilt (a territorial dominance metric derived from dangerous attacks and interceptions) as live covariates. Pre-match bookmaker odds anchor the initial lambda estimate. As the match progresses the model continuously revises the remaining-time probability distribution based on the current score, elapsed time and live statistical deviation from league baselines.

Risk management includes Kelly criterion position sizing, a daily loss limit hard stop, per-trade trailing stop-loss, volatility freeze on rapid price movement, and automatic emergency liquidation on agent cancellation.

---

## Architecture

```
main.py
  └── scanner.py          Match Polymarket events to SportMonks fixtures
  └── orchestrator.py     Lifecycle manager for up to 6 concurrent agents
        └── agent.py      Per-fixture trading logic and probability model interface
              └── sportmonks.py     Live stats and pre-match odds from SportMonks V3
              └── probability_engine.py   Poisson-GLM lambda update and probability computation
        └── polymarket.py           CLOB order placement and WebSocket price streaming
```

**Orchestrator** manages fixture state polling, agent spawning up to the configured maximum, crash recovery with one respawn per agent, daily P&L tracking and capital refresh after each agent exit.

**Agent** runs three phases: pre-match calibration (fetch bookmaker odds, invert to lambda), live trading loop (poll stats, update lambda, compute probabilities, evaluate edge, enter or exit position), and full-time handling (liquidate any open position, record realised P&L).

**Probability engine** loads per-league lambda baselines and GLM beta coefficients from CSV files at startup. Live stat deviations from expected rates are multiplied by the beta vector to produce an additive correction to log-lambda. The corrected lambda is scaled to remaining match time and fed into a bivariate Poisson distribution to produce win, draw and loss probabilities.

---

## Supported Leagues

| Code | Competition |
|------|-------------|
| epl  | English Premier League |
| lal  | La Liga |
| bun  | Bundesliga |
| sea  | Serie A |
| fl1  | Ligue 1 |
| ucl  | UEFA Champions League |
| uel  | UEFA Europa League |
| ere  | Eredivisie |
| por  | Primeira Liga |
| col  | UEFA Conference League |
| fif  | FIFA Friendlies |
| fif2 | FIFA Friendlies (variant) |

---

## Requirements

- Python 3.11 or later
- A SportMonks V3 API key with the Football plan (statistics and odds add-ons required)
- A Polymarket account with a funded Polygon EOA wallet and CLOB API credentials
- A Polygon RPC endpoint (Alchemy or Infura recommended)

---

## Installation

Clone the repository and install dependencies:

```bash
git clone https://github.com/your-username/your-repo.git
cd your-repo
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

---

## Environment Variables

Create a `.env` file in the project root. All variables listed below are required unless marked optional.

```env
# Polygon wallet
WALLET_PRIVATE_KEY=0xyour_eoa_private_key
POLYMARKET_FUNDER=0xyour_proxy_wallet_address

# Polymarket CLOB API credentials
# Obtain from https://polymarket.com → Account → API Keys
POLYMARKET_API_KEY=your_clob_api_key
POLYMARKET_SECRET=your_clob_api_secret
POLYMARKET_PASSPHRASE=your_clob_api_passphrase

# Polygon RPC
POLYGON_RPC_URL=https://polygon-mainnet.g.alchemy.com/v2/your_key

# SportMonks
SPORTMONKS_API_KEY=your_sportmonks_api_key

# Risk parameters (optional — defaults shown)
DAILY_LOSS_LIMIT=50.0            # Hard stop in USD. Bot halts all trading if daily P&L reaches this loss.
LEAGUES=epl,lal,bun,sea,fl1      # Comma-separated league codes to scan. Omit to scan all supported leagues.
SCAN_HOUR_UTC=1                  # UTC hour at which the daily scan runs (0–23).
DATA_DIR=data                    # Path to the directory containing lambda_hat.csv and glm_betas.csv.
```

**Security note.** Never commit `.env` to version control. The `.gitignore` already excludes it. The private key grants full control of your Polygon wallet.

---

## Data Files

The `data/` directory contains two CSV files that parameterise the probability model. These must be present at startup.

### `data/lambda_hat.csv`

League-level baseline expected statistics per match. The model uses these as the prior rate against which live deviations are measured.

Required columns: `league`, `stat`, `home`, `away`

Supported stats (one row per stat per league): `SOT`, `shots`, `red`, `yellow`, `dangerous_attacks`, `field_tilt`

Example rows:

```csv
league,stat,home,away
epl,SOT,4.59,3.83
epl,shots,13.30,11.04
epl,red,0.06,0.08
epl,yellow,1.57,1.84
epl,dangerous_attacks,47.0,40.0
epl,field_tilt,0.525,0.475
```

### `data/glm_betas.csv`

GLM coefficients that map live stat deviations to log-lambda corrections. Higher beta means that stat has stronger predictive weight for goals.

Required columns: `league`, `stat`, `beta_home`, `beta_away`

Example rows:

```csv
league,stat,beta_home,beta_away
epl,SOT,0.18,0.21
epl,shots,0.02,0.02
epl,red,-0.44,-0.44
epl,yellow,-0.05,-0.04
epl,dangerous_attacks,0.008,0.008
epl,field_tilt,0.150,0.150
```

Both files must contain entries for every league code listed in the `LEAGUES` environment variable. The `fif2` league code shares parameters with `fif` and does not require a separate entry.

---

## Running the Bot

**Production mode** — real SportMonks data, runs the daily cycle forever:

```bash
python main.py
```

**Mock mode** — simulated SportMonks data, no API key required, useful for testing the full pipeline:

```bash
python main.py --mock
```

**Scan a specific date** — runs one trading day for the given date then exits:

```bash
python main.py --date 2026-05-01
```

**Skip the sleep and scan immediately** — production credentials, starts trading right now:

```bash
python main.py --run-now
```

**Combined flags:**

```bash
python main.py --mock --run-now
python main.py --mock --date 2026-05-01
```

---

## Component Self-Tests

Each module includes a standalone smoke test that can be run independently without the full bot stack.

```bash
# Test SportMonks connectivity (requires SPORTMONKS_API_KEY in .env)
python sportmonks.py

# Test the orchestrator lifecycle with mock agents (~90 s runtime)
python orchestrator.py

# Test the probability engine parameter loading
python probability_engine.py
```

---

## API Rate Limits

The bot makes two categories of SportMonks API calls. Verify which quota each consumes on your plan.

**Fixture-type calls** (count toward the fixture request quota):

- Orchestrator state polling: one call per fixture every 20 seconds during the pre-match window only (within 5 minutes of kickoff). Polling stops permanently once the fixture goes live. Maximum 15 calls per fixture.
- Agent live stats: one call per agent per poll interval. With 6 concurrent agents the interval is 9 seconds, producing 2,400 calls per hour at maximum load.

**Odds-type calls** (may count toward a separate quota depending on plan):

- Agent pre-match calibration: one call per agent at spawn time, plus one additional call if the agent respawns after a crash. Maximum 12 calls per trading day.

The absolute worst-case fixture-type call rate with 6 concurrent live agents is approximately 2,415 calls per hour. Ensure your SportMonks plan supports at least 2,500 fixture requests per hour.

---

## Risk Disclosure

This software places real money orders on a live prediction market using an automated model. The model may produce incorrect probability estimates. Market conditions, API latency, and liquidity constraints can all result in losses exceeding the configured daily limit. The daily loss limit is a best-effort software control and does not constitute a guarantee against loss. Use this software only with funds you are prepared to lose entirely.

---

## License

MIT
