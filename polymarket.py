"""Public Polymarket data, directional paper fills, and a SQLite ledger."""
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
import json
import math
import sqlite3
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

GAMMA = 'https://gamma-api.polymarket.com'
CLOB = 'https://clob.polymarket.com'
DATA = 'https://data-api.polymarket.com/v2'
SETTLEMENT_ESTIMATE = 150
STALE_AFTER = 6
BOOK_SKEW_MAX_MS = 100
OUTCOMES = ('Up', 'Down')
PAIR = 'Up+Down'
DURATIONS = {'5m': 300, '15m': 900, 'hourly': 3600, '4h': 14400, 'daily': 86400}


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, ensure_ascii=False, allow_nan=False), flush=True)


def json_request(url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(url, data=data, headers={
        "Accept": "application/json", "Content-Type": "application/json",
        "User-Agent": "polymarket-early-filter/0.1",
    })
    with urlopen(request, timeout=8) as response:
        return json.load(response)


def array(value):
    return json.loads(value) if isinstance(value, str) else value


def levels(entries, *, bids):
    valid = [(float(row["price"]), float(row["size"])) for row in entries]
    return sorted([(p, s) for p, s in valid if 0 < p < 1 and 0 < s < math.inf], reverse=bids)[:10]


def timestamp(value):
    return datetime.fromisoformat(value).timestamp()


def iso(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat()


def catalogue():
    params = {
        "tag_slug": "up-or-down", "active": "true", "closed": "false", "limit": 100,
        "order": "endDate", "ascending": "true", "end_date_min": iso(time.time()),
    }
    seen_ids, cursors, result = set(), set(), []
    while True:
        request = Request(f"{GAMMA}/events/keyset?{urlencode(params)}", headers={
            "Accept": "application/json", "Accept-Encoding": "gzip", "User-Agent": "Mozilla/5.0",
        })
        with urlopen(request, timeout=15) as response:
            data = response.read()
        page = json.loads(gzip.decompress(data) if data.startswith(b"\x1f\x8b") else data)
        for event in page["events"]:
            if event["id"] in seen_ids:
                raise ValueError("Duplicate event in catalogue")
            seen_ids.add(event["id"])
            if any(tag["slug"].lower() == "crypto" for tag in event.get("tags", [])):
                result.append(event)
        cursor = page.get("next_cursor")
        if not cursor:
            return result
        if cursor in cursors:
            raise ValueError("Repeated catalogue cursor")
        cursors.add(cursor)
        params["after_cursor"] = cursor


def order_terms(market):
    enabled = market.get("feesEnabled")
    if not isinstance(enabled, bool):
        raise ValueError("Fee schedule unavailable")
    schedule = market.get("feeSchedule") or {}
    if enabled and not schedule.get("takerOnly"):
        raise ValueError("Unexpected fee schedule")
    return Terms(
        float(schedule["rate"]) if enabled else 0, float(schedule["exponent"]) if enabled else 1,
        float(market["orderMinSize"]),
    )


def markets(events):
    eligible = []
    for event in events:
        series = (event.get("series") or [{}])[0]
        series_slug = event.get("seriesSlug") or series.get("slug")
        if not series_slug:
            continue
        for market in event["markets"]:
            if market["closed"] or not market["acceptingOrders"]:
                continue
            outcomes = array(market["outcomes"])
            if len(outcomes) != 2 or set(outcomes) != set(OUTCOMES):
                continue
            ids = array(market["clobTokenIds"])
            if len(ids) != 2 or len(set(ids)) != 2:
                continue
            start = market.get("eventStartTime") or event.get("startTime")
            end = timestamp(market["endDate"])
            recurrence = series.get("recurrence")
            open_time = timestamp(start) if start else end - DURATIONS[recurrence]
            eligible.append({
                "series": series_slug, "cadence": recurrence, "start": open_time, "end": end,
                "market": market["slug"], "symbol": market["slug"].split("-updown-", 1)[0].upper(),
                "condition": market["conditionId"], "tokens": dict(zip(outcomes, ids, strict=True)),
                "terms": order_terms(market),
            })
    return eligible


def snapshot(active):
    tokens = [token for market in active for token in market["tokens"].values()]
    response = json_request(f"{CLOB}/books", [{"token_id": token} for token in tokens])
    by_token = {item["asset_id"]: item for item in response}
    return time.time(), by_token


def books_for(market, now, states):
    books, stamps = {}, []
    for side, token in market["tokens"].items():
        if token not in states:
            return "missing", None
        item = states[token]
        stamp = int(item["timestamp"])
        if item["market"] != market["condition"] or not -2 <= now - stamp / 1000 <= STALE_AFTER:
            return "stale_or_mismatch", None
        stamps.append(stamp)
        books[side] = {
            "asks": levels(item["asks"], bids=False), "bids": levels(item["bids"], bids=True),
            "min_order": float(item.get("min_order_size") or 0),
        }
    if max(stamps) - min(stamps) > BOOK_SKEW_MAX_MS:
        return "unsynchronized", None
    return "ok", books


@dataclass(frozen=True)
class Terms:
    rate: float
    exponent: float
    min_order: float

    def fee_per_share(self, price):
        return self.rate * (price * (1 - price)) ** self.exponent


def fill(asks, shares, limit, terms):
    residual = float(shares)
    cost = 0.0
    limit_used = 0.0
    for price, available in asks:
        if price > limit + 1e-9:
            break
        quantity = min(residual, available)
        cost += quantity * price + round(quantity * terms.fee_per_share(price), 5)
        residual -= quantity
        limit_used = price
        if residual < 1e-8:
            return cost, limit_used
    return None


@dataclass(frozen=True)
class Order:
    side: str
    shares: int
    limit: float
    quoted_cost: float
    probability: float
    score: float


def choose_order(p_up, books, terms, budget, time_left, minimum_edge):
    best = None
    for side, probability in zip(OUTCOMES, (p_up, 1-p_up)):
        asks = books[side]["asks"]
        quantity, remaining = 0.0, budget - .0001
        for price, available in asks:
            unit_cost = price + terms.fee_per_share(price)
            if probability - unit_cost <= minimum_edge:
                break
            take = min(available, remaining / unit_cost)
            if take <= 0:
                break
            quantity += take
            remaining -= take * unit_cost
        shares = math.floor(quantity + 1e-8)
        if shares < max(1, terms.min_order):
            continue
        quote = fill(asks, shares, 1, terms)
        if quote is None:
            continue
        cost, limit = quote
        expected = probability * shares - cost
        if cost > budget or expected <= minimum_edge * shares:
            continue
        score = expected / (cost * (time_left + SETTLEMENT_ESTIMATE))
        order = Order(side, shares, limit, cost, probability, score)
        if best is None or order.score > best.score:
            best = order
    return best


class Ledger:
    """Persist cash and prevent two entries in the same market."""
    def __init__(self, filename, bankroll):
        self.db = sqlite3.connect(filename)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS wallet (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                initial REAL NOT NULL, cash REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS positions (
                market TEXT PRIMARY KEY, side TEXT NOT NULL, shares INTEGER NOT NULL,
                cost REAL NOT NULL, deadline REAL NOT NULL, entered REAL NOT NULL,
                probability REAL NOT NULL, score REAL NOT NULL, limit_price REAL NOT NULL,
                payout REAL, settled REAL, up_payout REAL
            );
        """)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO wallet VALUES (1, ?, ?)", (bankroll, bankroll))
        initial = self.db.execute("SELECT initial FROM wallet").fetchone()[0]
        if initial != bankroll:
            raise ValueError(f"Ledger was created with bankroll {initial:.2f}; use that bankroll or another file")

    def cash(self):
        return self.db.execute("SELECT cash FROM wallet").fetchone()[0]

    def had_position(self, market):
        return self.db.execute("SELECT 1 FROM positions WHERE market = ?", (market,)).fetchone() is not None

    def expired(self, now):
        rows = self.db.execute("SELECT market FROM positions WHERE payout IS NULL AND deadline <= ?", (now,))
        return [row["market"] for row in rows]

    def open(self, market, deadline, now, order, cost):
        if now >= deadline or (order.side == PAIR and not 0 < cost < order.shares):
            return False
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.had_position(market) or self.cash() < cost:
                return False
            self.db.execute(
                "INSERT INTO positions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL)",
                (market, order.side, order.shares, cost, deadline, now, order.probability, order.score, order.limit),
            )
            self.db.execute("UPDATE wallet SET cash = cash - ? WHERE id = 1", (cost,))
        return True

    def settle(self, market, up_payout, now):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute(
                "SELECT side, shares, cost FROM positions WHERE market = ? AND payout IS NULL", (market,),
            ).fetchone()
            if row is None:
                return None
            if row["side"] == PAIR:
                entitlement = 1.0
            else:
                entitlement = up_payout if row["side"] == "Up" else 1 - up_payout
            payout = row["shares"] * entitlement
            self.db.execute(
                "UPDATE positions SET payout = ?, settled = ?, up_payout = ? WHERE market = ?",
                (payout, now, up_payout, market),
            )
            self.db.execute("UPDATE wallet SET cash = cash + ? WHERE id = 1", (payout,))
        return round(payout - row["cost"], 6)
