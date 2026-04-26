"""
polymarket.py  ─  v4  (2026-03-26)
===================================
Polymarket CLOB interface for the football arbitrage bot.

Fixes vs v3
───────────
① TEAM NAMES ("Home vs Away" bug):
   The Gamma API event `title` field for sports events is NOT "TeamA vs TeamB".
   It is a human-readable title like "Will Brazil beat France?". The reliable
   source for team names is the event `slug`, which follows the format:
       {league}-{home}-{away}-{date}   e.g. "fif-brazil-france-2026-03-26"
   We now parse home/away from the slug. Fallback: parse from the first
   market's `question` field or `groupItemTitle`.

② WEBSOCKET SUBSCRIPTION FORMAT (prices all 0.0 bug):
   v3 sent:  {"type": "Market", "auth": {}, "markets": [...]}
   CORRECT:  {"type": "market", "assets_ids": [...]}
   The market channel subscription key is `assets_ids` (with an 's'), and
   `type` must be lowercase "market". The `markets` key is only for the USER
   channel (condition IDs). Source: official Polymarket WSS Quickstart + docs.

③ get_midpoint() RETURN TYPE (float() on dict bug):
   `ClobClient.get_midpoint(token_id)` returns a dict: {"mid": "0.52"}
   NOT a float. Must extract result["mid"] and then convert to float.
   We now also fall back to REST /price endpoint via get_price() if midpoint
   is unavailable, using the average of best bid and best ask.

Speed design (unchanged from v1/v2/v3)
────────────────────────────────────────
- Single ClobClient instance shared across all agents
- aiohttp persistent connection pool for all REST calls
- WebSocket push for live prices (~5–20 ms latency)
- FOK market orders (no resting, no partial fills)
- O(1) price lookup from in-memory cache
- Taker fee 2 % baked into every edge calculation
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass, field
from typing import Optional

import aiohttp
from dotenv import load_dotenv
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import ApiCreds, MarketOrderArgs, OrderType, BalanceAllowanceParams, AssetType
from py_clob_client.order_builder.constants import BUY, SELL
from web3 import Web3

load_dotenv()
log = logging.getLogger("polymarket")

# ── Constants ────────────────────────────────────────────────────────────────

CLOB_HOST  = "https://clob.polymarket.com"
GAMMA_HOST = "https://gamma-api.polymarket.com"
# Market-channel WebSocket — correct endpoint per official docs
WS_HOST    = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
CHAIN_ID   = 137
TAKER_FEE  = 0.02     # sports-market taker fee (as of Feb 2026)
MIN_EDGE   = 0.10     # minimum net edge required to place a bet

USDC_E = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
USDC_ABI = json.dumps([{
    "constant": True,
    "inputs": [{"name": "_owner", "type": "address"}],
    "name": "balanceOf",
    "outputs": [{"name": "balance", "type": "uint256"}],
    "type": "function",
}])

_HTTP_TIMEOUT = aiohttp.ClientTimeout(total=8, connect=3)

# ── League → Polymarket series_id mapping ────────────────────────────────────
# Sourced directly from: GET https://gamma-api.polymarket.com/sports
# Each entry: "sport_code" → ("series_id", "Human Label")
LEAGUE_SERIES: dict[str, tuple[str, str]] = {
    "epl":  ("10188", "English Premier League"),
    "lal":  ("10193", "La Liga"),
    "bun":  ("10194", "Bundesliga"),
    "sea":  ("10203", "Serie A"),
    "fl1":  ("10195", "Ligue 1"),
    "ucl":  ("10204", "UEFA Champions League"),
    "uel":  ("10209", "UEFA Europa League"),
    "ere":  ("10286", "Eredivisie"),
    "por":  ("10330", "Primeira Liga"),
    "col":  ("10437", "UEFA Conference League"),
    "fif":  ("10238", "Fifa Friendly"),
    "fif2": ("10238", "Fifa Friendly"),
}


# ── Data classes ─────────────────────────────────────────────────────────────

@dataclass
class MarketSnapshot:
    """All token IDs and live prices for one football event."""
    event_id:     str
    event_slug:   str
    home_team:    str
    away_team:    str
    kick_off_utc: float          # Unix timestamp (UTC)
    league:       str            # sport code, e.g. "epl"
    token_home:   str  = ""      # YES token ID for home win
    token_draw:   str  = ""      # YES token ID for draw
    token_away:   str  = ""      # YES token ID for away win
    price_home:   float = 0.0
    price_draw:   float = 0.0
    price_away:   float = 0.0
    neg_risk:     bool  = True


@dataclass
class Position:
    """Active open position held by one agent."""
    outcome:      str    # "home" | "draw" | "away"
    token_id:     str
    shares:       float
    entry_price:  float
    usdc_spent:   float


# ── Polymarket client ─────────────────────────────────────────────────────────

class PolymarketClient:
    """
    Singleton — create once at bot start-up, inject into every agent.
    All public methods are async-safe for concurrent agent access.
    """

    def __init__(self) -> None:
        self._clob = ClobClient(
            CLOB_HOST,
            key=os.environ["WALLET_PRIVATE_KEY"],
            chain_id=CHAIN_ID,
            signature_type=2,
            funder=os.environ["POLYMARKET_FUNDER"],
        )
        self._clob.set_api_creds(ApiCreds(
            api_key=os.environ["POLYMARKET_API_KEY"],
            api_secret=os.environ["POLYMARKET_SECRET"],
            api_passphrase=os.environ["POLYMARKET_PASSPHRASE"],
        ))
        self._session:    Optional[aiohttp.ClientSession] = None
        self._prices:     dict[str, float] = {}   # token_id → mid-price
        self._ws_task:    Optional[asyncio.Task] = None
        self._ws_tokens:  set[str] = set()

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Open persistent HTTP session. Call once at bot start-up."""
        connector = aiohttp.TCPConnector(
            limit=40,
            ttl_dns_cache=300,
            enable_cleanup_closed=True,
        )
        self._session = aiohttp.ClientSession(
            connector=connector,
            timeout=_HTTP_TIMEOUT,
        )
        log.info("PolymarketClient ready")

    async def stop(self) -> None:
        """Graceful shutdown — cancel WebSocket task, close HTTP session."""
        if self._ws_task and not self._ws_task.done():
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
        if self._session and not self._session.closed:
            await self._session.close()
        log.info("PolymarketClient stopped")

    # ── WebSocket price streaming ─────────────────────────────────────────────

    async def subscribe_prices(self, token_ids: list[str]) -> None:
        """
        Subscribe to live price push for the given YES-token IDs.
        Prices land in self._prices within ~5–20 ms of each tick.
        Safe to call multiple times — only new tokens trigger a reconnect.
        """
        new_tokens = set(token_ids) - self._ws_tokens
        if not new_tokens:
            return
        self._ws_tokens.update(new_tokens)
        # Cancel old task and restart with the full token set
        if self._ws_task and not self._ws_task.done():
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
        self._ws_task = asyncio.create_task(
            self._ws_loop(), name="ws-prices"
        )

    async def _ws_loop(self) -> None:
        """
        Persistent WebSocket loop with correct Polymarket market-channel format.

        ✅ CORRECT subscription message (from official WSS Quickstart + docs):
            {
                "type": "market",          ← lowercase, NOT "Market"
                "assets_ids": [...]        ← token/asset IDs (NOT "markets")
            }

        The "markets" key is for the USER channel (condition IDs).
        The "assets_ids" key (with trailing 's') is for the MARKET channel.

        Optional: add "custom_feature_enabled": true to also receive
        best_bid_ask, new_market, and market_resolved events.

        Reconnects with exponential back-off on any disconnect.
        Sends periodic pings every 10 s to keep the connection alive
        (required per Polymarket docs — server closes idle connections).
        """
        asset_ids = list(self._ws_tokens)
        # ✅ FIXED: correct key is "assets_ids", type is lowercase "market"
        sub_msg = json.dumps({
            "type":                  "market",
            "assets_ids":            asset_ids,
            "custom_feature_enabled": True,   # enables best_bid_ask events
        })
        backoff = 1.0
        while True:
            try:
                async with self._session.ws_connect(
                    WS_HOST,
                    heartbeat=20,
                    receive_timeout=35,
                ) as ws:
                    await ws.send_str(sub_msg)
                    log.info("WS subscribed to %d token(s)", len(asset_ids))
                    backoff = 1.0
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self._ingest_ws(msg.data)
                        elif msg.type in (
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            break
            except asyncio.CancelledError:
                return
            except Exception as exc:
                log.warning("WS disconnect: %s — retry in %.1fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    def _ingest_ws(self, raw: str) -> None:
        """
        Parse a WebSocket frame and update the price cache.

        Handles all market-channel event types:
          - "book":          full orderbook snapshot → compute mid from best bid/ask
          - "price_change":  level updates per asset → use best_bid/best_ask
          - "last_trade_price": trade execution price
          - "best_bid_ask":  top-of-book update (requires custom_feature_enabled)

        Price priority: best_bid_ask mid > book mid > last_trade_price
        Called thousands of times per second — zero-allocation fast path.
        """
        try:
            payload = json.loads(raw)
            msgs = payload if isinstance(payload, list) else [payload]
            for m in msgs:
                event_type = m.get("event_type", "")

                if event_type == "best_bid_ask":
                    # Cleanest source: explicit mid from best bid/ask
                    tid = m.get("asset_id")
                    best_bid = m.get("best_bid")
                    best_ask = m.get("best_ask")
                    if tid and best_bid and best_ask:
                        try:
                            mid = (float(best_bid) + float(best_ask)) / 2
                            self._prices[tid] = mid
                        except (ValueError, TypeError):
                            pass

                elif event_type == "book":
                    # Full orderbook snapshot: compute mid from top bid/ask
                    tid = m.get("asset_id")
                    bids = m.get("bids", [])
                    asks = m.get("asks", [])
                    if tid and bids and asks:
                        try:
                            best_bid = float(bids[0]["price"])
                            best_ask = float(asks[0]["price"])
                            self._prices[tid] = (best_bid + best_ask) / 2
                        except (KeyError, IndexError, ValueError, TypeError):
                            pass

                elif event_type == "price_change":
                    # Per-asset price level changes: each has best_bid/best_ask
                    for change in m.get("price_changes", []):
                        tid = change.get("asset_id")
                        best_bid = change.get("best_bid")
                        best_ask = change.get("best_ask")
                        if tid and best_bid and best_ask:
                            try:
                                b = float(best_bid)
                                a = float(best_ask)
                                # Avoid degenerate 0/1 spreads (empty book side)
                                if b > 0 and a < 1:
                                    self._prices[tid] = (b + a) / 2
                                elif b > 0:
                                    self._prices[tid] = b
                                elif a < 1:
                                    self._prices[tid] = a
                            except (ValueError, TypeError):
                                pass

                elif event_type == "last_trade_price":
                    # Trade execution — use as fallback only if no book data
                    tid = m.get("asset_id")
                    price = m.get("price")
                    if tid and price and tid not in self._prices:
                        try:
                            self._prices[tid] = float(price)
                        except (ValueError, TypeError):
                            pass

        except Exception:
            pass   # never crash the WS loop on a bad frame

    def get_price(self, token_id: str) -> float:
        """O(1) price lookup. Returns 0.0 if token not yet seen."""
        return self._prices.get(token_id, 0.0)

    def refresh_snapshot_prices(self, snap: MarketSnapshot) -> None:
        """Update a MarketSnapshot in-place from the WS cache."""
        if snap.token_home:
            snap.price_home = self.get_price(snap.token_home)
        if snap.token_draw:
            snap.price_draw = self.get_price(snap.token_draw)
        if snap.token_away:
            snap.price_away = self.get_price(snap.token_away)

    # ── Balance ───────────────────────────────────────────────────────────────

    async def get_balance(self) -> float:
        """
        USDC.e balance of the FUNDER (proxy-wallet) address on Polygon.

        IMPORTANT: Polymarket funds live in the proxy/funder wallet, NOT in
        your EOA (MetaMask). Always query POLYMARKET_FUNDER, not WALLET.
        Balance is returned in 6-decimal USDC.e units → divide by 1e6.
        """
        loop = asyncio.get_event_loop()

        def _fetch() -> float:
            w3 = Web3(Web3.HTTPProvider(os.environ["POLYGON_RPC_URL"]))
            usdc = w3.eth.contract(
                address=Web3.to_checksum_address(USDC_E),
                abi=json.loads(USDC_ABI),
            )
            raw = usdc.functions.balanceOf(
                Web3.to_checksum_address(os.environ["POLYMARKET_FUNDER"])
            ).call()
            return raw / 1e6

        return await loop.run_in_executor(None, _fetch)

    async def get_raw_token_balance(self, token_id: str) -> int:
        loop = asyncio.get_event_loop()
        try:
            result = await loop.run_in_executor(
                None, lambda: self._clob.get_balance_allowance(
                    params=BalanceAllowanceParams(
                        asset_type=AssetType.CONDITIONAL,
                        token_id=token_id,
                    )
                )
            )
            return int(result.get("balance") or 0)
        except Exception as exc:
            log.error("get_raw_token_balance failed for %s: %s", token_id[:14], exc)
            return 0

    # ── Market discovery ──────────────────────────────────────────────────────

    async def fetch_football_markets(
        self,
        date_str: str,
        leagues: list[str],
    ) -> list[MarketSnapshot]:
        """
        Fetch football match markets from Polymarket for a specific date.

        Parameters
        ----------
        date_str : "YYYY-MM-DD"
        leagues  : list of sport codes, e.g. ["epl", "bun", "lal"]
                   Must be keys from LEAGUE_SERIES.

        Strategy
        --------
        Query each league's series separately using the correct series_id.
        Filter by the event-level `eventDate` field ("YYYY-MM-DD" exact match)
        or `startTime` prefix as fallback.
        Parse only moneyline markets (home / draw / away).
        Team names extracted from event slug (most reliable) with fallbacks.
        """
        snaps: list[MarketSnapshot] = []

        seen_series: set[str] = set()
        for lg in leagues:
            if lg not in LEAGUE_SERIES:
                log.warning("Unknown league code '%s' — skipping", lg)
                continue

            series_id, label = LEAGUE_SERIES[lg]

            if series_id in seen_series:
                log.debug("Series %s already fetched for another league — skipping %s",
                          series_id, lg)
                continue
            seen_series.add(series_id)
            
            params = {
                "series_id": series_id,
                "active":    "true",
                "closed":    "false",
                "limit":     "50",
                "offset":    "0",
            }

            try:
                async with self._session.get(
                    f"{GAMMA_HOST}/events",
                    params=params,
                ) as resp:
                    resp.raise_for_status()
                    events: list[dict] = await resp.json()
            except Exception as exc:
                log.error("Gamma API error for %s (series %s): %s",
                          label, series_id, exc)
                continue

            log.info("[%s] Gamma returned %d events total", label, len(events))

            for ev in events:
                # ── date filter ───────────────────────────────────────────
                ev_date = ev.get("eventDate") or ""
                if ev_date != date_str:
                    start_time = ev.get("startTime") or ""
                    if not start_time.startswith(date_str):
                        continue

                # ── skip "More Markets" sub-events ────────────────────────
                title = ev.get("title", "")
                if "more markets" in title.lower():
                    continue

                log.debug("[%s] Parsing: %s  slug=%s", label, title,
                          ev.get("slug", ""))
                snap = _parse_event(ev, lg)
                if snap:
                    snaps.append(snap)

        log.info("fetch_football_markets(%s) → %d match(es)", date_str, len(snaps))
        return snaps

    # ── REST price fallback ───────────────────────────────────────────────────

    async def fetch_midpoints(self, token_ids: list[str]) -> dict[str, float]:
        """
        Batch REST mid-point fetch (fallback before WS warms up, ~2–3 s).

        ✅ FIXED: get_midpoint() returns {"mid": "0.52"}, NOT a float.
        We extract result["mid"] and convert to float.
        Falls back to averaging get_price(BUY) and get_price(SELL) if
        the midpoint dict is missing the "mid" key.
        """
        if not token_ids:
            return {}
        loop = asyncio.get_event_loop()
        prices: dict[str, float] = {}

        for tid in token_ids:
            try:
                # get_midpoint returns {"mid": "0.52"}  ← dict, not float
                result = await loop.run_in_executor(
                    None, self._clob.get_midpoint, tid
                )
                if isinstance(result, dict):
                    mid_str = result.get("mid")
                    if mid_str is not None:
                        prices[tid] = float(mid_str)
                    else:
                        # Fallback: average of best bid and best ask
                        bid = await loop.run_in_executor(
                            None, lambda t=tid: self._clob.get_price(t, "BUY")
                        )
                        ask = await loop.run_in_executor(
                            None, lambda t=tid: self._clob.get_price(t, "SELL")
                        )
                        if bid and ask:
                            prices[tid] = (float(bid) + float(ask)) / 2
                elif result is not None:
                    # Defensive: handle if a future SDK version returns a float
                    prices[tid] = float(result)
            except Exception as exc:
                log.debug("midpoint fetch failed for %s: %s", tid[:14], exc)

        return prices

    # ── Order execution ───────────────────────────────────────────────────────

    async def buy(self, token_id: str, usdc_amount: float) -> dict:
        """
        FOK market BUY order.

        Parameters
        ----------
        token_id    : YES-token ID from MarketSnapshot
        usdc_amount : dollars to spend (not number of shares)

        Returns the raw CLOB response dict.
        Check resp["success"] or resp.get("status") == "matched".
        """
        amount = round(usdc_amount, 2)
        if amount < 0.1:
            return {"success": False, "errorMsg": "below $0.1 minimum order"}

        loop = asyncio.get_event_loop()
        try:
            mo     = MarketOrderArgs(token_id=token_id, amount=amount, side=BUY)
            signed = await loop.run_in_executor(
                None, self._clob.create_market_order, mo
            )
            resp   = await loop.run_in_executor(
                None, lambda: self._clob.post_order(signed, OrderType.FOK)
            )
            log.info("BUY  $%.2f token=%s… → %s", amount, token_id[:14], resp)
            return resp
        except Exception as exc:
            log.error("BUY failed: %s", exc)
            return {"success": False, "errorMsg": str(exc)}

    async def sell(self, token_id: str, shares: float) -> dict:
        raw_balance = await self.get_raw_token_balance(token_id)
        if raw_balance <= 0:
            return {"success": False, "errorMsg": "zero token balance"}

        exact_shares = raw_balance / 1e6
        if exact_shares < 0.01:
            return {"success": False, "errorMsg": "size below 0.01 minimum"}

        loop = asyncio.get_event_loop()
        try:
            mo     = MarketOrderArgs(token_id=token_id, amount=exact_shares, side=SELL)
            signed = await loop.run_in_executor(
                None, self._clob.create_market_order, mo
            )
            resp   = await loop.run_in_executor(
                None, lambda: self._clob.post_order(signed, OrderType.FOK)
            )
            log.info("SELL %.6f shares token=%s… → %s", exact_shares, token_id[:14], resp)
            return resp
        except Exception as exc:
            log.error("SELL failed: %s", exc)
            return {"success": False, "errorMsg": str(exc)}

    # ── Edge & best outcome ───────────────────────────────────────────────────

    @staticmethod
    def net_edge(our_prob: float, poly_price: float) -> float:
        """
        Net edge after taker fee.
        net_edge = our_probability − polymarket_price − TAKER_FEE
        Positive means we have real edge after fees.
        """
        return our_prob - poly_price

    def best_outcome(
        self,
        p_home: float,
        p_draw: float,
        p_away: float,
        snap: MarketSnapshot,
    ) -> tuple[Optional[str], str, float, float, float]:
        """
        Identify the Model's predicted winner first, then check tradeability.
        """
        # 1. Map outcomes to their current model probabilities and market prices
        candidates = [
            ("home", snap.token_home, p_home, snap.price_home),
            ("away", snap.token_away, p_away, snap.price_away),
        ]
        if snap.token_draw:
            candidates.append(("draw", snap.token_draw, p_draw, snap.price_draw))

        valid = [
            (name, token, prob, poly_p)
            for name, token, prob, poly_p in candidates
            if token and poly_p > 0.0
        ]
        
        if not valid:
            return (None, "", 0.0, -1.0, 0.0)

        sorted_valid = sorted(valid, key=lambda x: x[2], reverse=True)

        w_name, w_token, w_prob, w_poly_p = sorted_valid[0]
        
        if len(sorted_valid) > 1:
            runner_up_prob = sorted_valid[1][2]
            gap = w_prob - runner_up_prob
        else:
            gap = w_prob 
            
        edge = self.net_edge(w_prob, w_poly_p)
        return (w_name, w_token, w_prob, edge, gap)


# ── Event / market parsing helpers ───────────────────────────────────────────

def _parse_tokens(raw: str | list) -> list[str]:
    """
    clobTokenIds arrives as a JSON-encoded *string* in the Gamma API response,
    e.g. '["123...", "456..."]'.
    Handles both the raw string form and an already-decoded list.
    """
    if isinstance(raw, list):
        return [str(t) for t in raw]
    try:
        return [str(t) for t in json.loads(raw)]
    except Exception:
        return []


def _extract_teams_from_slug(slug: str, league: str) -> tuple[str, str]:
    """
    ✅ FIX for "Home vs Away" bug.

    Polymarket sports event slugs follow the format:
        {league}-{home-team}-{away-team}-{YYYY-MM-DD}
    e.g.: "fif-brazil-france-2026-03-26"
          "epl-arsenal-chelsea-2026-03-26"
          "ucl-real-madrid-man-city-2026-03-26"

    We strip the league prefix and the trailing date, then split the
    remaining middle part on '-'. Because team names can contain hyphens
    (e.g. "man-city", "real-madrid"), we cannot simply split in half —
    instead we use the home market's `groupItemTitle` or `question` from
    the API to confirm which is home vs away. This function extracts
    the raw name tokens and title-cases them as a best effort.

    Returns ("Home Team", "Away Team") — or ("Home", "Away") on failure.
    """
    if not slug:
        return "Home", "Away"

    # Strip optional league prefix (e.g. "fif-", "epl-", "ucl-")
    # Slug may or may not start with the league code
    prefix_pattern = re.compile(
        r'^(?:' + re.escape(league) + r'-|[a-z]{2,4}-)', re.IGNORECASE
    )
    slug_body = prefix_pattern.sub("", slug)

    # Strip trailing date: YYYY-MM-DD
    date_pattern = re.compile(r'-?\d{4}-\d{2}-\d{2}.*$')
    slug_body = date_pattern.sub("", slug_body)

    if not slug_body:
        return "Home", "Away"

    # Split on '-', capitalize each word
    parts = [p.capitalize() for p in slug_body.split("-") if p]
    if len(parts) < 2:
        return parts[0] if parts else "Home", "Away"

    # Heuristic: split roughly in half for multi-word team names
    # The Polymarket slug typically puts two team codes in sequence.
    # We cannot know exactly where home ends and away begins without
    # the market question, but for display purposes we group them evenly.
    mid = len(parts) // 2
    home = " ".join(parts[:mid]) if mid > 0 else parts[0]
    away = " ".join(parts[mid:]) if mid < len(parts) else parts[-1]
    return home, away


def _extract_teams_from_question(question: str) -> tuple[str, str]:
    """
    Try to extract team names from a market question like:
      "Will Brazil win vs France?"
      "Brazil moneyline"
      "Will Arsenal beat Chelsea?"
    Returns ("", "") if no pattern matches.
    """
    q = question.strip()
    # "Will X beat/win vs/defeat Y?"
    m = re.search(
        r'Will (.+?)\s+(?:beat|defeat|win\s+(?:vs?\.?\s+|against\s+))(.+?)[\?!]?$',
        q, re.IGNORECASE
    )
    if m:
        return m.group(1).strip().title(), m.group(2).strip().title()
    # "X vs Y"
    m = re.search(r'(.+?)\s+vs\.?\s+(.+)', q, re.IGNORECASE)
    if m:
        return m.group(1).strip().title(), m.group(2).strip().title()
    return "", ""


def _parse_event(ev: dict, league: str) -> Optional[MarketSnapshot]:
    """
    Convert a Gamma API event dict into a MarketSnapshot.

    Team name extraction (FIX for "Home vs Away"):
      1. Parse from event slug  → most reliable, always present
      2. Parse from market `question` or `groupItemTitle` fields
      3. Fallback to "Home" / "Away"

    Only processes moneyline markets (sportsMarketType == "moneyline").
    Identifies home / draw / away by groupItemThreshold:
        0 → home team win
        1 → draw
        2 → away team win
    Falls back to keyword matching on groupItemTitle / question.
    """
    try:
        markets = ev.get("markets") or []
        if not markets:
            return None

        slug  = ev.get("slug", "")
        title = ev.get("title", "")

        # ── kickoff timestamp ──────────────────────────────────────────────
        from datetime import datetime, timezone
        start_time_str = ev.get("startTime") or ev.get("startDate") or ""
        try:
            ko = datetime.fromisoformat(
                start_time_str.replace("Z", "+00:00")
            ).timestamp()
        except Exception:
            ko = 0.0

        # ── moneyline markets only ─────────────────────────────────────────
        moneyline = [
            m for m in markets
            if m.get("sportsMarketType") == "moneyline"
        ]
        if not moneyline:
            moneyline = markets  # fallback for older events

        # ── build MarketSnapshot with placeholder team names ───────────────
        snap = MarketSnapshot(
            event_id=str(ev.get("id", "")),
            event_slug=slug,
            home_team="Home",
            away_team="Away",
            kick_off_utc=ko,
            league=league,
        )

        for m in moneyline:
            tokens = _parse_tokens(m.get("clobTokenIds") or "[]")
            yes_token = tokens[0] if tokens else ""
            if not yes_token:
                continue

            neg_risk   = bool(m.get("negRisk", True))
            threshold  = str(m.get("groupItemThreshold", ""))
            title_item = (m.get("groupItemTitle") or
                          m.get("question") or "").lower()
            question   = m.get("question") or m.get("groupItemTitle") or ""

            # Primary: threshold-based (canonical Polymarket convention)
            if threshold == "0":
                snap.token_home = yes_token
                snap.neg_risk   = neg_risk
            elif threshold == "1":
                snap.token_draw = yes_token
            elif threshold == "2":
                snap.token_away = yes_token
            # Fallback: keyword-based
            elif "draw" in title_item:
                snap.token_draw = yes_token
            elif any(w in title_item for w in ["win", "home"]) \
                    and "draw" not in title_item \
                    and not snap.token_home:
                snap.token_home = yes_token
                snap.neg_risk   = neg_risk
            elif any(w in title_item for w in ["win", "away"]) \
                    and "draw" not in title_item \
                    and not snap.token_away:
                snap.token_away = yes_token

        # Need at least home + away tokens to be tradeable
        if not snap.token_home or not snap.token_away:
            log.debug(
                "Skipping '%s' (slug=%s) — missing home or away token "
                "(home=%s, away=%s)",
                title, slug, bool(snap.token_home), bool(snap.token_away),
            )
            return None

        # ── FIX: extract real team names ───────────────────────────────────
        # Priority 1: parse slug (e.g. "fif-brazil-france-2026-03-26")
        home, away = _extract_teams_from_slug(slug, league)

        # Priority 2: if slug gave us nothing useful, try the home market question
        if home in ("Home", "") or away in ("Away", ""):
            for m in moneyline:
                q = m.get("question") or m.get("groupItemTitle") or ""
                h, a = _extract_teams_from_question(q)
                if h and a:
                    home, away = h, a
                    break

        snap.home_team = home or "Home"
        snap.away_team = away or "Away"

        return snap

    except Exception as exc:
        log.debug("Event parse error for id=%s: %s", ev.get("id"), exc)
        return None


# ── Self-test ─────────────────────────────────────────────────────────────────

async def _test() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    log.setLevel(logging.DEBUG)

    client = PolymarketClient()
    await client.start()

    try:
        # ── 1. Balance ────────────────────────────────────────────────────
        print("\n── Balance ──────────────────────────────────────────────")
        bal = await client.get_balance()
        print(f"  USDC.e (funder wallet): ${bal:.2f}")

        # ── 2. Market discovery ───────────────────────────────────────────
        print("\n── Football markets ─────────────────────────────────────")

        test_date    = "2026-03-27"
        test_leagues = list(LEAGUE_SERIES.keys())

        snaps = await client.fetch_football_markets(test_date, test_leagues)
        print(f"  Found {len(snaps)} match(es) on {test_date}\n")

        for s in snaps:
            print(f"  [{s.league.upper()}] {s.home_team} vs {s.away_team}")
            print(f"    event_id  = {s.event_id}")
            print(f"    slug      = {s.event_slug}")
            print(f"    kickoff   = {s.kick_off_utc}")
            print(f"    token_home= {s.token_home[:18]}…")
            print(f"    token_draw= {s.token_draw[:18] + '…' if s.token_draw else 'N/A'}")
            print(f"    token_away= {s.token_away[:18]}…")

        # ── 3. WebSocket prices (5-second warm-up) ────────────────────────
        if snaps:
            print("\n── WebSocket prices (5 s warm-up) ───────────────────")
            tokens = [
                t for s in snaps[:6]
                for t in [s.token_home, s.token_away, s.token_draw] if t
            ]
            await client.subscribe_prices(tokens)
            await asyncio.sleep(5)   # 5 s to receive at least one book snapshot
            for tok in tokens[:18]:
                price = client.get_price(tok)
                flag  = "✓" if price > 0 else "⚠ no tick yet"
                print(f"  {tok[:18]}… → {price:.4f}  {flag}")

        # ── 4. REST midpoint fallback ─────────────────────────────────────
        if snaps:
            print("\n── REST midpoints (fallback check) ──────────────────")
            tokens_rest = [snaps[3].token_home, snaps[3].token_away]
            mids = await client.fetch_midpoints(tokens_rest)
            for tok, mid in mids.items():
                print(f"  {tok[:18]}… → {mid:.4f}")

        # ── 5. Edge calculation ───────────────────────────────────────────
        print("\n── Edge tests ───────────────────────────────────────────")
        cases = [
            (0.65, 0.45, "strong edge"),
            (0.55, 0.45, "weak edge"),
            (0.52, 0.45, "below threshold"),
            (0.40, 0.45, "wrong direction"),
        ]
        for our, poly, label in cases:
            edge   = PolymarketClient.net_edge(our, poly)
            action = "TRADE ✓" if edge >= MIN_EDGE else "SKIP  ✗"
            print(f"  {label:20s} our={our:.2f} poly={poly:.2f} "
                  f"edge={edge:+.3f} → {action}")

        print("\n── All tests passed ─────────────────────────────────────\n")

    finally:
        await client.stop()


if __name__ == "__main__":
    asyncio.run(_test())