"""Confirmation signals and limit-priced paper fills for Chainlink TWAP markets."""
from bisect import bisect_right
from dataclasses import dataclass
from math import exp, hypot, isfinite, log, sqrt
from statistics import mean, pstdev

from polymarket import Terms, choose_order, fill

HORIZONS = (55, 45, 32)
LOOKBACK = 60
MAX_BOOK_DELAY_MS = 1500
BANKROLL = 500.0
MAX_STAKE = 23.59


@dataclass(frozen=True)
class Filter:
    edge: float = .01
    minimum_probability: float = .90
    minimum_z: float = 1.5
    boost: float = .35
    maximum_spread: float = .03


FROZEN = Filter()


def twap_asset(market):
    """Read the actual resolution configuration, independent of the display name."""
    config = market.get("cryptoMarketConfig") or {}
    asset = config.get("asset")
    if not asset or config.get("twapLookbackSeconds") != LOOKBACK:
        return None
    source = f"https://data.chain.link/streams/{asset.lower()}-usd-twap-60s-streams"
    if (market.get("resolutionSource") or "").lower().rstrip("/") != source:
        return None
    if "greater than or equal to" not in (market.get("description") or "").lower():
        return None
    return asset.lower()


def window(history, deadline):
    """Get exactly 60 contiguous previously available one-second closes."""
    if history is None:
        return None
    times, prices = history
    index = bisect_right(times, deadline)
    if index < LOOKBACK:
        return None
    recent_times = times[index-LOOKBACK:index]
    if deadline - recent_times[-1] >= 1000 or any(b-a != 1000 for a, b in zip(recent_times, recent_times[1:])):
        return None
    return recent_times[-1], prices[index-LOOKBACK:index]


def projected_z(opening, recent, end, maximum_remaining=30):
    if opening is None or recent is None:
        return None
    _, opening_prices = opening
    latest, recent_prices = recent
    remaining = (end-latest)//1000
    if not 1 <= remaining <= min(LOOKBACK, maximum_remaining):
        return None
    start_price = mean(opening_prices)
    if not isfinite(start_price) or start_price <= 0:
        return None
    final_window = recent_prices[remaining:] + [recent_prices[-1]] * remaining
    sigma = pstdev(b-a for a, b in zip(recent_prices, recent_prices[1:]))
    noise = hypot(.00008*start_price, sigma*sqrt(remaining*(remaining+1)*(2*remaining+1)/6)/LOOKBACK)
    return (mean(final_window)-start_price)/noise


def valid_books(books):
    """Both binary sides must be coherent at the displayed best prices."""
    for side in ("Up", "Down"):
        book = books.get(side)
        if not book or not book["bids"] or not book["asks"] or book["bids"][0][0] >= book["asks"][0][0]:
            return False
    up, down = books["Up"], books["Down"]
    return (abs(up["bids"][0][0] + down["asks"][0][0] - 1) < 1e-8
            and abs(down["bids"][0][0] + up["asks"][0][0] - 1) < 1e-8)


def forecast(books, z, config=FROZEN):
    """Apply the directional confirmation filter to Polymarket's midpoint."""
    if z is None or not isfinite(z) or abs(z) < config.minimum_z or not valid_books(books):
        return None
    bid, ask = books["Up"]["bids"][0][0], books["Up"]["asks"][0][0]
    prior = (bid+ask)/2
    if (prior-.5)*z <= 0 or ask-bid > config.maximum_spread + 1e-9:
        return None
    prior = min(.9975, max(.0025, prior))
    corrected = log(prior/(1-prior)) + config.boost*max(-5, min(5, z))
    return 1/(1+exp(-corrected))


def book_terms(terms, books):
    minima = (books[side].get("min_order", 0) for side in ("Up", "Down"))
    return Terms(terms.rate, terms.exponent, max(terms.min_order, *minima))


def candidate(books, z, terms, budget, time_left, config=FROZEN):
    p_up = forecast(books, z, config)
    if p_up is None:
        return None
    order = choose_order(p_up, books, book_terms(terms, books), budget, time_left, config.edge)
    if order is not None and order.probability >= config.minimum_probability:
        return order
    return None


def confirmed_cost(books, order, terms):
    if not valid_books(books) or order.shares < book_terms(terms, books).min_order:
        return None
    matched = fill(books[order.side]["asks"], order.shares, order.limit, terms)
    if matched is None or matched[0] > order.quoted_cost + .0001:
        return None
    return matched[0]
