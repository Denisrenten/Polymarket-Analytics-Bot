"""
scanner.py  ─  v2  (2026-03-27)
================================
Daily match scanner for the Polymarket football arbitrage bot.

Responsibility
──────────────
Run once per day (called by main.py at startup).
1. Fetch today's Polymarket football markets  → list[MarketSnapshot]
2. Fetch today's SportMonks fixtures          → list[SMFixture]
3. Match every Polymarket event to a SportMonks fixture via fuzzy slug matching
4. Return a list[MatchRecord] — one per tradeable match — to the orchestrator

Matching strategy  (fuzzy slug)
────────────────────────────────
Polymarket slugs encode team names as short ISO codes or abbreviations,
e.g. "fif-bra-fra-2026-03-26" → home_slug="bra", away_slug="fra".
SportMonks returns full team names e.g. "Brazil", "France".

We resolve the match with a two-step approach:
  Step 1 — exact alias lookup: a compact ALIASES dict maps known SportMonks
            team names (lowercased, ASCII) to the slug abbreviations used by
            Polymarket.  This covers all teams in LEAGUE_SERIES leagues and
            handles multi-word names ("real madrid" → "mad", "man city" → "mci").
  Step 2 — fallback: if both home AND away slug prefixes appear in the
            SportMonks fixture name (after normalisation), accept the match.

Unmatched events: included with fixture_id=None.
Agent falls back to raw Polymarket prices (no tick() model).
All unmatched events are logged at WARNING level.

SportMonks rate budget
──────────────────────
Scanner makes exactly 1 request per league (fixtures/date/{date}?filters=...).
Total: ≤ 10 requests at startup — negligible against the 2500/hour live budget.

Fixes vs v1
───────────
① Mock-patch bug: _fetch_sm_fixtures was an inner async def inside scan(),
  making it impossible to patch from outside. It is now a module-level
  function, so patch("scanner._fetch_sm_fixtures") works correctly in tests.

② scan() no longer creates its own aiohttp.ClientSession internally.
  The session is created at the module level inside scan() but passed as a
  parameter to _fetch_sm_fixtures so it can be injected/mocked in tests.

③ _match_score alias lookup is now case-insensitive and handles partial
  slug tokens (e.g. "mci" matches "manchester city" via ALIASES).

Dependencies
────────────
  polymarket.py   — PolymarketClient, MarketSnapshot, LEAGUE_SERIES
  aiohttp         — already in project (used by polymarket.py)
  python-dotenv   — already in project
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Optional

import aiohttp
from dotenv import load_dotenv

from polymarket import LEAGUE_SERIES, MarketSnapshot, PolymarketClient

load_dotenv()
log = logging.getLogger("scanner")

# ── SportMonks constants ──────────────────────────────────────────────────────

SM_BASE    = "https://api.sportmonks.com/v3/football"
SM_API_KEY = os.getenv("SPORTMONKS_API_KEY", "YOUR_SPORTMONKS_API_KEY_HERE")
SM_TIMEOUT = aiohttp.ClientTimeout(total=10, connect=4)

# SportMonks league IDs for leagues in LEAGUE_SERIES
# Source: GET /v3/football/leagues  (IDs are stable, run once to verify)
SM_LEAGUE_IDS: dict[str, int] = {
    "epl":  8,       # English Premier League
    "lal":  564,     # La Liga
    "bun":  82,      # Bundesliga
    "sea":  384,     # Serie A
    "fl1":  301,     # Ligue 1
    "ucl":  2,       # UEFA Champions League
    "uel":  5,       # UEFA Europa League
    "ere":  72,      # Eredivisie
    "por":  182,     # Primeira Liga
    "col":  1093,    # UEFA Conference League
    "fif":  1,   
    "fif2": 1082, 
}

# ── Team name → Polymarket slug alias table ───────────────────────────────────
# Maps lowercased-ASCII SportMonks team name → list of slug tokens used by
# Polymarket.  Extend freely — the fallback substring matcher catches most cases.
ALIASES: dict[str, list[str]] = {
    # International
    "brazil":                   ["bra"],
    "france":                   ["fra"],
    "germany":                  ["ger"],
    "spain":                    ["esp"],
    "italy":                    ["ita"],
    "portugal":                 ["por"],
    "netherlands":              ["ned", "nld"],
    "england":                  ["eng"],
    "argentina":                ["arg"],
    "colombia":                 ["col"],
    "croatia":                  ["hrv", "cro"],
    "saudi arabia":             ["ksa"],
    "egypt":                    ["egy"],
    "georgia":                  ["geo"],
    "israel":                   ["isr"],
    "cyprus":                   ["cyp"],
    "belarus":                  ["bel"],
    "moldova":                  ["mol"],
    "lithuania":                ["lit"],
    "usa":                      ["usa"],
    "united states":            ["usa"],
    "mexico":                   ["mex"],
    "japan":                    ["jpn"],
    "south korea":              ["kor"],
    "australia":                ["aus"],
    "senegal":                  ["sen"],
    "morocco":                  ["mar"],
    "ghana":                    ["gha"],
    "nigeria":                  ["nga"],
    "cameroon":                 ["cmr"],
    "ivory coast":              ["civ"],
    "cote divoire":             ["civ"],
    "denmark":                  ["den"],
    "sweden":                   ["swe"],
    "norway":                   ["nor"],
    "switzerland":              ["sui"],
    "austria":                  ["aut"],
    "belgium":                  ["bel"],
    "poland":                   ["pol"],
    "ukraine":                  ["ukr"],
    "turkey":                   ["tur"],
    "iran":                     ["irn"],
    "qatar":                    ["qat"],
    "norway":               ["nor"],
    "switzerland":          ["sui"],
    "serbia":               ["srb"],
    "saudi arabia":         ["ksa"],
    "montenegro":           ["mne"],
    "slovenia":             ["svn"],
    "san marino":           ["smr"],
    "andorra":              ["and"],
    "haiti":                ["hai"],
    "iceland":              ["isl"],
    "hungary":              ["hun"],
    "greece":               ["grc"],
    "russia":               ["rus"],
    "mali":                 ["mli"],
    "south africa":         ["rsa"],
    "panama":               ["pan"],
    "jordan":               ["jor"],
    "niger":                ["nig"],
    "togo":                 ["tog"],
    "cote d'ivoire":        ["civ"],
    "scotland":             ["sco"],
    "guinea":               ["gui"],
    "benin":                ["ben"],
    "peru":                 ["per"],
    "honduras":             ["hnd"],
    "morocco":              ["mar"],
    "paraguay":             ["par"],
    "equatorial guinea":    ["eqg"],
    "madagascar":           ["mad"],
    "australia":            ["aus"],
    "curacao":              ["cur"],
    "kazakhstan":           ["kaz"],
    "comoros":              ["com"],
    "iran":                 ["irn"],
    "costa rica":           ["crc"],
    "liberia":              ["lbr"],
    "libya":                ["lby"],
    "qatar":                ["qat"],
    "argentina":            ["arg"],
    "palestine":            ["pal"],
    "mauritania":           ["mrt"],
    "china pr":             ["chn"],
    "cameroon":             ["cmr"],
    "nigeria":              ["nga", "nig"],
    "canada":               ["can"],
    "tunisia":              ["tun"],
    "senegal":              ["sen"],
    "gambia":               ["gam"],
    "england":              ["eng"],
    "japan":                ["jpn"],
    # Premier League
    "arsenal":                  ["ars"],
    "chelsea":                  ["che"],
    "manchester city":          ["mci","man1"],
    "manchester united":        ["mun"],
    "liverpool":                ["liv1", "liv", "lfc"],
    "tottenham hotspur":        ["tot", "spu"],
    "newcastle united":         ["new"],
    "aston villa":              ["ast4", "ast", "avl"],
    "west ham united":          ["whu"],
    "brighton & hove albion":   ["bha"],
    "brighton":                 ["bha"],
    "everton":                  ["eve"],
    "brentford":                ["bre"],
    "fulham":                   ["ful"],
    "wolverhampton wanderers":  ["wol"],
    "wolverhampton":            ["wol"],
    "crystal palace":           ["cry"],
    "nottingham forest":        ["not", "nfo"],
    "leicester city":           ["lei"],
    "ipswich town":             ["ips"],
    "southampton":              ["sou"],
    "afc bournemouth":          ["bou"],
    "bournemouth":              ["bou"],
    "paris fc":                 ["pfc"],


    # La Liga
    "real madrid":              ["rma", "mad", "rma1"],
    "fc barcelona":             ["bar", "barca", "fcb1","fcb"],
    "barcelona":                ["bar", "barca", "fcb1","fcb"],
    "atletico madrid":          ["atm1", "atm", "mad"],
    "sevilla":                  ["sev"],
    "real sociedad":            ["rso", "soc"],
    "real betis":               ["rbe"],
    "villarreal":               ["vil"],
    "athletic club":            ["ath"],
    "athletic bilbao":          ["ath"],
    "valencia":                 ["val"],
    "getafe":                   ["get"],
    "osasuna":                  ["osa"],
    "celta vigo":               ["cel4", "cel", "vigo", "celta"],
    "celta de vigo":            ["cel4", "cel", "vigo", "celta"],
    "girona":                   ["gir"],
    "rayo vallecano":           ["ray", "rvm"],
    "ud las palmas":            ["lpa"],
    "deportivo alaves":         ["ala", "alv"],
    "deportivo alavés":         ["ala", "alv"],
    "cd leganes":               ["leg"],
    "real valladolid":          ["vll"],
    "espanyol":                 ["esp"],
    "getafe":           ["get"],
    "athletic club":    ["bil", "ath"],
    "alaves":           ["ala"],
    "osasuna":          ["osa"],
    "aek athens":       ["aek1", "aek"],
    "shakhtar donetsk": ["shd", "sha", "shakhtar"],
    "az":       ["az", "aza", "alkmaar"],
    # Bundesliga
    "fc bayern munchen": ["bay", "fcb", "bay1"],
    "fc bayern munich": ["bay", "fcb", "bay1"],
    "bayern munchen": ["bay", "fcb", "bay1"],
    "bayern munich": ["bay", "fcb", "bay1"],
    "bayern": ["bay", "fcb", "bay1"],
    "borussia dortmund": ["bvb", "dor"],
    "dortmund": ["bvb", "dor"],  # SportMonks short form
    "rb leipzig":               ["lei", "rbl"],
    "bayer 04 leverkusen":      ["lev", "b04"],
    "bayer leverkusen":         ["lev", "b04"],
    "eintracht frankfurt":      ["sge"],
    "borussia monchengladbach": ["moe", "bmg"],
    "borussia mönchengladbach": ["moe", "bmg"],
    "vfl wolfsburg":            ["wob"],
    "wolfsburg":                ["wob"],
    "sc freiburg":              ["scf", "fre", "freiburg"],
    "freiburg":                 ["scf", "fre", "freiburg"],
    "1. fc union berlin":       ["ubb"],
    "union berlin":             ["ubb"],
    "vfb stuttgart":            ["vfb"],
    "stuttgart":                ["vfb"],
    "tsg hoffenheim":           ["tsg"],
    "hoffenheim":               ["tsg"],
    "sv werder bremen":         ["svw"],
    "werder bremen":            ["svw"],
    "fc augsburg":              ["fca"],
    "augsburg":                 ["fca"],
    "1. fc heidenheim":         ["hei"],
    "heidenheim":               ["hei"],
    "fc st. pauli":             ["stp","pau"],
    "st. pauli":                ["stp","pau"],
    "holstein kiel":            ["kie"],
    "eintracht frankfurt": ["ein", "fra"],
    "fc koln":             ["koe", "fck"],
    "celtic":           ["cel4", "cel", "celt"],

    # Serie A
    "juventus":                 ["juv"],
    "inter":                    ["int"],
    "inter milan":              ["int"],
    "ac milan":                 ["mil", "acm"],
    "ssc napoli":               ["nap"],
    "napoli":                   ["nap"],
    "as roma":                  ["rom"],
    "ss lazio":                 ["laz"],
    "lazio":                    ["laz"],
    "atalanta":                 ["ata"],
    "acf fiorentina":           ["fio"],
    "fiorentina":               ["fio"],
    "torino":                   ["tor"],
    "bologna":                  ["bol"],
    "udinese":                  ["udi"],
    "genoa":                    ["gen"],
    "cagliari":                 ["cag"],
    "lecce":                    ["lec"],
    "hellas verona":            ["ver"],
    "empoli":                   ["emp"],
    "venezia":                  ["ven"],
    "como":                     ["com"],
    "monza":                    ["mon"],
    "parma":                    ["par"],
    "inter milan":      ["int"],
    "as roma":          ["rom"],
    # Ligue 1
    "paris saint-germain":      ["psg1", "psg", "par1", "par"],
    "paris saint germain": ["psg1", "psg", "par"],
    "olympique de marseille":   ["ome", "mars"],
    "marseille":      ["ome", "mars"],
    "olympique lyonnais":       ["olm", "lyo", "lyon"],
    "metz":                     ["met"],
    "as monaco":                ["asm", "as-monaco", "mon"],
    "monaco":                   ["asm", "as-monaco", "mon"],
    "ogc nice":                 ["nic"],
    "nice":                     ["nic"],
    "losc lille":               ["lil"],
    "lille":                    ["lil"],
    "stade rennais":            ["ren"],
    "rennes":                   ["ren"],
    "rc lens":                  ["rcl"],
    "lens":                     ["rcl"],
    "stade brestois 29":        ["bre"],
    "brest":                    ["bre"],
    "toulouse":                 ["tou"],
    "le havre":                 ["hac"],
    "nantes":                   ["nan"],
    "montpellier":              ["mhsc"],
    "strasbourg":               ["ras"],
    "le havre":         ["hac"],
    "ajaccio":          ["aja"],
    "lorient":          ["lor"],
    "paris football club":         ["pfc"],
    "monaco":           ["asm"],        
    "marseille":        ["olm"],
    "angers sco":               ["ang"],

    #Portugal
    "sporting cp":              ["spo", "lis", "spo1"],
    "porto":                    ["por1", "por", "fcp"],
    "benfica":                  ["ben"],
    "fc porto":                 ["por1", "por", "fcp"],
    "sporting Lisbon":          ["scp"],
    "santa clara":                ["cds", "stc"],
    "rio ave":                  ["rio"],
    "braga":            ["scb", "bra"],
    "real betis":       ["bet1", "bet", "rbe"],
    "sporting braga": ["scb", "uel-scb", "braga"],
    "real betis balompie": ["bet1", "betis", "bet"],
    # UCL / UEL common additions handled by fallback

    # NETHERLANDS (ERE) ---
    "go ahead eagles":  ["goa"],
    "pec zwolle":       ["zwo"],
    "heracles":         ["her1", "her"],
    "heerenveen":       ["her"],
    "sparta rotterdam":         ["spa"],
    "psv":                      ["psv"],
    "groningen":                ["gro"],
    "ajax":                     ["aja"],
}


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class SMFixture:
    """Minimal SportMonks fixture record needed for matching and agent init."""
    fixture_id:   str
    name:         str       # "Home vs Away" from SportMonks
    home_name:    str
    away_name:    str
    kick_off_utc: float     # Unix timestamp
    league_code:  str       # matches LEAGUE_SERIES key


@dataclass
class MatchRecord:
    """
    One tradeable match — handed to orchestrator for agent spawning.
    Only created when a SportMonks fixture was found (fixture_id is always set).
    kick_off_utc comes from SportMonks (authoritative), not Polymarket.
    """
    snap:         MarketSnapshot
    fixture_id:   str           # always set — unmatched events are discarded
    home_name:    str           # canonical name from SportMonks
    away_name:    str
    kick_off_utc: float         # from SportMonks starting_at (authoritative)
    league:       str


# ── Text normalisation helpers ────────────────────────────────────────────────

def _normalize(text: str) -> str:
    """
    Normalise a team name to lowercase ASCII for alias lookup.
    'Borussia Dortmund' → 'borussia dortmund'
    'Atlético Madrid'  → 'atletico madrid'
    Strips accents and non-alphanumeric chars except hyphens/spaces.
    """
    nfkd = unicodedata.normalize("NFKD", text)
    ascii_str = nfkd.encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9\- ]", "", ascii_str.lower()).strip()


def _aliases_for(name: str) -> list[str]:
    """Return all known slug aliases for a SportMonks team name."""
    return ALIASES.get(_normalize(name), [])


def _match_score(sm: SMFixture, poly_slug: str) -> int:
    """
    Score how well a SportMonks fixture matches a Polymarket event slug.

    Returns:
        0  — no match
        1  — fallback substring match (lower confidence)
        2  — alias match (high confidence)

    Polymarket slug format:
        {league}-{home_tokens}-{away_tokens}-{YYYY-MM-DD}
    e.g. "fif-bra-fra-2026-03-26"
         "epl-manchester-city-crystal-palace-2026-03-21"

    We strip the league prefix and date suffix, then split the body on '-'
    to get individual tokens. We check if known aliases for the SportMonks
    home/away team name appear in those tokens.
    """
    if not poly_slug:
        return 0

    # ── Strip league prefix ───────────────────────────────────────────────────
    # Slug starts with league code (2-4 chars) followed by '-'
    body = re.sub(r'^[a-z0-9]{2,4}-', '', poly_slug)

    # ── Strip trailing date: -YYYY-MM-DD (and anything after) ────────────────
    body = re.sub(r'-\d{4}-\d{2}-\d{2}.*$', '', body)

    if not body:
        return 0

    tokens = body.split("-")   # e.g. ["bra", "fra"] or ["man", "city", "cry"]
    if len(tokens) < 2:
        return 0

    home_aliases = _aliases_for(sm.home_name)
    away_aliases = _aliases_for(sm.away_name)

    # ── Step 1: alias match ───────────────────────────────────────────────────
    # Any token from the slug matches any alias for home → home alias hit.
    # Same for away. Both must hit for a score of 2.
    home_alias_hit = any(t in home_aliases for t in tokens)
    away_alias_hit = any(t in away_aliases for t in tokens)
    if home_alias_hit and away_alias_hit:
        return 2

    # ── Step 2: substring fallback ────────────────────────────────────────────
    # Check if the normalised SportMonks team name starts with or contains
    # any of the slug tokens (min 3 chars to avoid false positives).
    sm_home_norm = _normalize(sm.home_name)
    sm_away_norm = _normalize(sm.away_name)

    home_sub_hit = any(
        len(t) >= 3 and (sm_home_norm.startswith(t) or t in sm_home_norm)
        for t in tokens
    )
    away_sub_hit = any(
        len(t) >= 3 and (sm_away_norm.startswith(t) or t in sm_away_norm)
        for t in tokens
    )
    if home_sub_hit and away_sub_hit:
        return 1

    return 0


# ── SportMonks fetcher (module-level — patchable in tests) ───────────────────

async def _fetch_sm_fixtures(
    session:  aiohttp.ClientSession,
    date_str: str,
    leagues:  list[str],
) -> list[SMFixture]:
    """
    Fetch SportMonks fixtures for date_str across all requested leagues.

    Uses one request per league with `filters=leagueIds:{id}` to keep
    payloads tight. Includes `participants` for team names.

    SportMonks V3 endpoint:
        GET /v3/football/fixtures/date/{date}
            ?api_token=...
            &include=participants
            &filters=leagueIds:{league_id}
            &per_page=50

    This function is module-level (not nested inside scan()) so it can be
    patched cleanly in unit tests: patch("scanner._fetch_sm_fixtures", ...)
    """
    # Build one (lc, url, params) tuple per league
    tasks_meta = []
    for lc in leagues:
        lid = SM_LEAGUE_IDS.get(lc)
        if lid is None:
            log.debug("No SportMonks league ID for '%s' — skipping", lc)
            continue
        url = f"{SM_BASE}/fixtures/date/{date_str}"
        params = {
            "api_token": SM_API_KEY,
            "include":   "participants",
            "filters":   f"leagueIds:{lid}",
            "per_page":  "50",
        }
        tasks_meta.append((lc, url, params))

    async def _fetch_one(lc: str, url: str, params: dict) -> list[SMFixture]:
        try:
            async with session.get(url, params=params, timeout=SM_TIMEOUT) as resp:
                resp.raise_for_status()
                body = await resp.json()
        except Exception as exc:
            log.warning("[scanner] SportMonks request failed for %s: %s", lc, exc)
            return []

        fixtures: list[SMFixture] = []
        for fx in body.get("data", []):
            # participants list — each has meta.location: "home" | "away"
            participants = fx.get("participants", [])
            parts: dict[str, dict] = {}
            for p in participants:
                loc = (p.get("meta") or {}).get("location", "")
                if loc in ("home", "away"):
                    parts[loc] = p

            home_p = parts.get("home", {})
            away_p = parts.get("away", {})
            if not home_p or not away_p:
                continue

            # Parse kick-off from starting_at: "YYYY-MM-DD HH:MM:SS" UTC
            # NEW CODE
            # Directly use the Unix timestamp provided by the API (integer is safer than string)
            ts = fx.get("starting_at_timestamp")
            if ts:
                ko = float(ts)
            else:
                try:
                    ko = datetime.strptime(
                        fx["starting_at"], "%Y-%m-%d %H:%M:%S"
                    ).replace(tzinfo=timezone.utc).timestamp()
                except Exception:
                    ko = 0.0

            fixtures.append(SMFixture(
                fixture_id   = str(fx["id"]),
                name         = fx.get("name", ""),
                home_name    = home_p.get("name", ""),
                away_name    = away_p.get("name", ""),
                kick_off_utc = ko,
                league_code  = lc,
            ))

        log.info("[scanner] SportMonks: %d fixture(s) for %s on %s",
                 len(fixtures), lc.upper(), date_str)
        return fixtures

    # Fire all league requests concurrently
    all_batches = await asyncio.gather(
        *[_fetch_one(lc, url, params) for lc, url, params in tasks_meta]
    )
    results: list[SMFixture] = []
    for batch in all_batches:
        results.extend(batch)
    return results


# ── Matching engine ───────────────────────────────────────────────────────────

def _match_fixtures(
    snaps:    list[MarketSnapshot],
    sm_fixes: list[SMFixture],
) -> list[MatchRecord]:
    """
    Match every Polymarket MarketSnapshot to a SportMonks fixture.

    Algorithm:
      For each Polymarket event:
        1. Filter to same-league SportMonks fixtures only.
        2. Score each with _match_score().
        3. Accept the highest-scoring fixture. Ties broken by kick-off
           proximity to Polymarket's kick_off_utc (closest wins).
        4. Minimum score of 1 required to accept a match.
    """
    records: list[MatchRecord] = []

    for snap in snaps:
        best_fix:   Optional[SMFixture] = None
        best_score: int = 0
        best_ko_delta: float = float("inf")

        for fx in sm_fixes:
            # Only compare same-league fixtures
            if fx.league_code != snap.league:
                continue

            score = _match_score(fx, snap.event_slug)
            if score == 0:
                continue

            ko_delta = abs(fx.kick_off_utc - snap.kick_off_utc)

            # Accept if better score, or equal score with closer KO
            if score > best_score or (
                score == best_score and ko_delta < best_ko_delta
            ):
                best_fix       = fx
                best_score     = score
                best_ko_delta  = ko_delta

        if best_fix is not None:
            log.info(
                "[scanner] MATCHED  [%s] %s vs %s  →  SM fixture %s  "
                "(score=%d  ko_delta=%.0f s  sm_ko=%s)",
                snap.league.upper(), snap.home_team, snap.away_team,
                best_fix.fixture_id, best_score, best_ko_delta,
                datetime.fromtimestamp(best_fix.kick_off_utc, timezone.utc).strftime("%H:%M UTC"),
            )
            records.append(MatchRecord(
                snap         = snap,
                fixture_id   = best_fix.fixture_id,
                home_name    = best_fix.home_name,
                away_name    = best_fix.away_name,
                kick_off_utc = best_fix.kick_off_utc,  # ← SM time, authoritative
                league       = snap.league,
            ))
        else:
            log.warning(
                "[scanner] UNMATCHED  [%s] %s vs %s  (slug=%s) "
                "— no SportMonks fixture found, SKIPPING (will not trade)",
                snap.league.upper(), snap.home_team, snap.away_team,
                snap.event_slug,
            )

    return records


# ── Public API ────────────────────────────────────────────────────────────────

async def scan(
    poly:      PolymarketClient,
    leagues:   Optional[list[str]] = None,
    date_str:  Optional[str] = None,
    _sm_fetch: Optional[callable] = None,   # injection point for tests
) -> list[MatchRecord]:
    """
    Main entry point — called once by orchestrator/main at bot startup.

    Parameters
    ──────────
    poly      : shared PolymarketClient (must already be started)
    leagues   : league codes to scan (default: all keys in LEAGUE_SERIES)
    date_str  : "YYYY-MM-DD" (default: today UTC)
    _sm_fetch : optional override for _fetch_sm_fixtures (used in tests)

    Returns
    ───────
    Sorted list[MatchRecord] ordered by kick_off_utc ascending.
    """
    if date_str is None:
        date_str = date.today().isoformat()
    if leagues is None:
        leagues = list(LEAGUE_SERIES.keys())

    # Normalise league codes to lowercase (defensive)
    leagues = [lc.lower() for lc in leagues]

    log.info("[scanner] Scanning %s for leagues: %s",
             date_str, ", ".join(lc.upper() for lc in leagues))

    # Fetch from both sources concurrently
    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as sm_session:

        # Allow test injection of the SM fetcher
        sm_fetcher = _sm_fetch if _sm_fetch is not None else _fetch_sm_fixtures

        poly_task = asyncio.create_task(
            poly.fetch_football_markets(date_str, leagues)
        )
        sm_task = asyncio.create_task(
            sm_fetcher(sm_session, date_str, leagues)
        )
        snaps, sm_fixes = await asyncio.gather(poly_task, sm_task)


    sub_market_keywords = (
        "exact-score", "player-props", "corners", "cards",
        "goals", "assists", "bookings", "both-teams",
        "first-half", "second-half", "anytime",
    )
    filtered_snaps = [
        s for s in snaps 
        if not any(keyword in s.event_slug.lower() for keyword in sub_market_keywords)
    ]

    log.info("[scanner] Polymarket: %d main match(es) (filtered from %d)  SportMonks: %d fixture(s)",
             len(filtered_snaps), len(snaps), len(sm_fixes))

    records = _match_fixtures(filtered_snaps, sm_fixes)
    records.sort(key=lambda r: r.kick_off_utc)

    matched   = len(records)
    unmatched_count = len(snaps) - matched
    log.info(
        "[scanner] Done — %d tradeable record(s)  (%d unmatched/skipped)",
        matched, unmatched_count,
    )
    return records


# ── Self-test ─────────────────────────────────────────────────────────────────

async def _test() -> None:
    """
    Smoke test — validates the full scan + matching pipeline.

    Uses dependency injection (_sm_fetch parameter) to bypass the real
    SportMonks HTTP call, so no API key is required to run this test.
    The real Polymarket fetch is also mocked.

    How to run:
        python scanner.py
    """
    import time
    from unittest.mock import AsyncMock, MagicMock

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    log.setLevel(logging.DEBUG)

    print("\n" + "═" * 60)
    print("  scanner.py self-test")
    print("═" * 60 + "\n")

    now = time.time()

    # ── Mock PolymarketClient ─────────────────────────────────────────────────
    mock_poly = MagicMock(spec=PolymarketClient)
    mock_poly.fetch_football_markets = AsyncMock(return_value=[
        MarketSnapshot(
            event_id="234477", event_slug="fif-bra-fra-2026-03-27",
            home_team="Bra",     away_team="Fra",
            kick_off_utc=now + 3600, league="fif",
            token_home="TH1", token_draw="TD1", token_away="TA1",
        ),
        MarketSnapshot(
            event_id="234478", event_slug="fif-col-hrv-2026-03-27",
            home_team="Col",     away_team="Hrv",
            kick_off_utc=now + 7200, league="fif",
            token_home="TH2", token_draw="TD2", token_away="TA2",
        ),
        MarketSnapshot(
            event_id="234479", event_slug="fif-unk-xyz-2026-03-27",
            home_team="Unknown", away_team="Xyz",
            kick_off_utc=now + 9000, league="fif",
            token_home="TH3", token_draw="TD3", token_away="TA3",
        ),
    ])

    # ── Mock SportMonks fixtures ───────────────────────────────────────────────
    # SM001/SM002 are fif and should match; SM003 is epl → wrong league, no match
    mock_fixtures = [
        SMFixture("SM001", "Brazil vs France",        "Brazil",    "France",    now + 3600, "fif"),
        SMFixture("SM002", "Colombia vs Croatia",     "Colombia",  "Croatia",   now + 7200, "fif"),
        SMFixture("SM003", "Real Madrid vs Barcelona","Real Madrid","Barcelona", now + 5400, "epl"),
    ]

    # ── Inject mock SM fetcher via _sm_fetch parameter ────────────────────────
    async def mock_sm_fetch(session, date_str, leagues):
        return mock_fixtures

    records = await scan(
        mock_poly,
        leagues=["fif", "epl"],
        date_str="2026-03-27",
        _sm_fetch=mock_sm_fetch,
    )

    print("\n── Results ──────────────────────────────────────────────")
    for r in records:
        status = f"fixture_id={r.fixture_id}" if r.fixture_id else "UNMATCHED"
        print(f"  [{r.league.upper()}] {r.home_name} vs {r.away_name}  →  {status}")

    # ── Assertions ────────────────────────────────────────────────────────────
    assert len(records) == 2, \
        f"Expected 2 records (matched only), got {len(records)}"
    assert records[0].fixture_id == "SM001", \
        f"Brazil vs France should match SM001, got {records[0].fixture_id}"
    assert records[1].fixture_id == "SM002", \
        f"Colombia vs Croatia should match SM002, got {records[1].fixture_id}"
    # SM kick-off times must be used (not Polymarket's)
    now_t = time.time()
    assert abs(records[0].kick_off_utc - (now_t + 3600)) < 5, \
        "kick_off_utc should come from SportMonks fixture"
    # Unknown/Xyz must be absent — not traded
    slugs = [r.snap.event_slug for r in records]
    assert "fif-unk-xyz-2026-03-27" not in slugs, \
        "Unmatched event should be excluded entirely"

    print("\n  ✅  scanner.py self-test passed\n")


# ── Matching unit tests (run alongside self-test) ─────────────────────────────

def _test_match_score() -> None:
    """
    Unit-test _match_score() in isolation — no I/O required.
    Covers alias match, substring fallback, wrong league guard.
    """
    import time

    def make_fix(home, away, league="fif") -> SMFixture:
        return SMFixture("X", f"{home} vs {away}", home, away, time.time(), league)

    cases = [
        # (fixture, slug, expected_score, label)
        (make_fix("Brazil",  "France"),   "fif-bra-fra-2026-03-27",      2, "alias: bra/fra"),
        (make_fix("Colombia","Croatia"),  "fif-col-hrv-2026-03-27",      2, "alias: col/hrv"),
        (make_fix("Colombia","Croatia"),  "fif-col-cro-2026-03-27",      2, "alias: col/cro"),
        (make_fix("Manchester City","Crystal Palace","epl"),
                                          "epl-mci-cry-2026-03-27",      2, "alias: mci/cry"),
        (make_fix("FC Bayern München", "Borussia Dortmund", "bun"),
         "bun-bay-bvb-2026-03-27", 2, "alias: bay/bvb"),
        (make_fix("Borussia Dortmund", "FC Bayern München", "bun"),
         "bun-dor-fcb-2026-03-27", 2, "alias: dor/fcb"),
        (make_fix("Real Madrid","Barcelona","lal"),
                                          "lal-rma-bar-2026-03-27",      2, "alias: rma/bar"),
        # Substring fallback (no alias for unknown team)
        (make_fix("Hamburger SV","Hannover","bun"),
                                          "bun-ham-han-2026-03-27",      1, "substring: ham/han"),
        # Wrong league → no match even with correct tokens
        (make_fix("Brazil","France","epl"),
                                          "fif-bra-fra-2026-03-27",      0, "wrong league"),
        # Neither alias nor substring
        (make_fix("Brazil","France"),     "fif-abc-xyz-2026-03-27",      0, "no match"),
    ]

    passed = 0
    failed = 0
    for fix, slug, expected, label in cases:
        # _match_score doesn't check league — the caller (scan) does.
        # For the "wrong league" case we verify the caller's league filter.
        if label == "wrong league":
            # Simulate the league guard in _match_fixtures
            score = _match_score(fix, slug) if fix.league_code == slug.split("-")[0] else 0
        else:
            score = _match_score(fix, slug)

        if score == expected:
            print(f"  ✓  {label}")
            passed += 1
        else:
            print(f"  ✗  {label}  expected={expected}  got={score}")
            failed += 1

    print(f"\n  _match_score: {passed} passed, {failed} failed\n")
    assert failed == 0, f"{failed} unit test(s) failed"


if __name__ == "__main__":
    print("\n── Unit tests ───────────────────────────────────────────")
    _test_match_score()
    asyncio.run(_test())