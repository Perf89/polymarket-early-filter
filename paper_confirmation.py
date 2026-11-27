"""Paper-trade the Binance + Polymarket filter on all discovered TWAP series."""
import argparse
import asyncio
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, replace
import gzip
import json
import math
from pathlib import Path
import time
from urllib.parse import urlencode

import websockets

from polymarket import (
    DATA, GAMMA, OUTCOMES, Ledger, Order, array, books_for, catalogue, json_request, log, markets, snapshot,
)
from confirmation import (
    BANKROLL, FROZEN, HORIZONS, MAX_BOOK_DELAY_MS, MAX_STAKE, candidate, confirmed_cost,
    projected_z, twap_asset, valid_books, window,
)

SPOT = "https://data-api.binance.vision/api/v3/klines"
STREAM = "wss://data-stream.binance.vision/stream?streams="


def now_ms():
    return round(time.time() * 1000)


def universe(events):
    raw = {raw["slug"]: raw for event in events for raw in event["markets"]}
    result = []
    for market in markets(events):
        asset = twap_asset(raw[market["market"]])
        if asset is not None:
            result.append({**market, "asset": asset, "start_ms": round(market["start"] * 1000),
                           "end_ms": round(market["end"] * 1000)})
    return result


def opening_spot(asset, start):
    params = {"symbol": f"{asset.upper()}USDT", "interval": "1s",
              "startTime": start-60000, "endTime": start-1, "limit": 60}
    rows = json_request(f"{SPOT}?{urlencode(params)}")
    return window(([int(row[6]) for row in rows], [float(row[4]) for row in rows]), start)


async def stream_spot(assets, tape, stats):
    url = STREAM + "/".join(f"{asset}usdt@kline_1s" for asset in sorted(assets))
    while True:
        try:
            async with websockets.connect(url, open_timeout=8) as conn:
                async for payload in conn:
                    bar = json.loads(payload)["data"]["k"]
                    if bar["i"] == "1s" and bar["x"] and bar["s"].endswith("USDT"):
                        asset = bar["s"][:-4].lower()
                        observed, stamp = now_ms(), int(bar["T"])
                        price = float(bar["c"])
                        if asset not in assets or not -100 <= observed-stamp <= 2500 or not 0 < price < math.inf:
                            continue
                        past = tape[asset]
                        if not past or stamp > past[-1][0]:
                            stats[asset]["binance_closed_bars"] += 1
                            past.append((stamp, price, observed))
        except (OSError, TimeoutError, ValueError, KeyError, websockets.WebSocketException) as error:
            log("paper_confirmation_spot_retry", message=str(error))
            await asyncio.sleep(2)


def latest_spot(ticks, decision):
    available = [(t, p) for t, p, received in ticks if received <= decision and t < decision]
    if not available:
        return None
    times, prices = map(list, zip(*available))
    return window((times, prices), decision)


def check_snapshot(market, observed, raw):
    status, books = books_for(market, observed / 1000, raw)
    if status != "ok":
        return status, None, None
    stamps = [int(raw[token]["timestamp"]) for token in market["tokens"].values()]
    event = min(stamps)
    if abs(observed-event) > MAX_BOOK_DELAY_MS:
        return "late_book", None, None
    if not valid_books(books):
        return "incomplete_book", None, None
    return "ok", (max(observed, max(stamps)), event), books


def official_payout(slug):
    """Use finalized condition payouts, including a possible split payout."""
    market = json_request(f"{GAMMA}/markets/slug/{slug}")
    outcomes = array(market["outcomes"])
    if len(outcomes) != 2 or set(outcomes) != set(OUTCOMES):
        raise ValueError(f"Invalid outcomes for {slug}")
    condition = market["conditionId"]
    query = urlencode({"condition": condition})
    rows = json_request(f"{DATA}/resolutions?{query}")["data"]
    if not rows or rows[0]["status"] != "resolved":
        return None
    payouts = [int(x) for x in rows[0]["payouts"]]
    if len(payouts) != 2 or min(payouts) < 0 or sum(payouts) == 0:
        raise ValueError(f"Invalid finalized payout for {slug}")
    return payouts[outcomes.index("Up")] / sum(payouts)


@dataclass(frozen=True)
class Pending:
    order: Order
    decision: int
    earliest: int
    latest: int


async def paper(args):
    ledger = Ledger(args.ledger, args.bankroll)
    started = now_ms()
    deadline = time.monotonic() + args.seconds if args.seconds else math.inf
    series_stats, spread_stats = defaultdict(Counter), defaultdict(Counter)
    spot_stats = defaultdict(Counter)
    tape = defaultdict(lambda: deque(maxlen=180))
    opening, bootstraps, pending, sampled = {}, {}, {}, set()
    opening_retry = {}
    config = replace(FROZEN, minimum_probability=args.minimum_probability,
                     edge=args.minimum_edge, maximum_spread=args.maximum_spread)
    horizons = HORIZONS
    observation_lead = max(horizons) + 3
    fills = []
    run_assets = set()
    ws_task = catalog_task = refresh = None
    resolution_jobs = {}
    pnl, rounds, upstream_errors = 0.0, 0, 0
    next_full = 0
    try:
        if args.catalogue:
            with gzip.open(args.catalogue, "rt") as handle:
                events = json.load(handle)
        else:
            events = await asyncio.to_thread(catalogue)
        listed = universe(events)
        print(f"Paper scan ready. {len({row['series'] for row in listed})} TWAP series.", flush=True)
        while time.monotonic() < deadline:
            tick = time.monotonic()
            stamp = now_ms()
            if not args.catalogue:
                if catalog_task is not None and catalog_task.done():
                    try:
                        update = universe(catalog_task.result())
                        if update:
                            listed = update
                    except (OSError, ValueError) as error:
                        log("paper_confirmation_catalogue_retry", message=str(error))
                    catalog_task = None
                if catalog_task is None and (refresh is None or tick >= refresh):
                    catalog_task = asyncio.create_task(asyncio.to_thread(catalogue))
                    refresh = tick + 120
            assets = {row["asset"] for row in listed}
            if ws_task is None or assets != run_assets:
                if ws_task is not None:
                    ws_task.cancel()
                    await asyncio.gather(ws_task, return_exceptions=True)
                run_assets = assets
                if assets:
                    ws_task = asyncio.create_task(stream_spot(assets, tape, spot_stats))

            for slug, task in list(resolution_jobs.items()):
                if task.done():
                    try:
                        payout = task.result()
                        if payout is not None:
                            profit = ledger.settle(slug, payout, time.time())
                            if profit is not None:
                                pnl += profit
                                log("paper_confirmation_settlement", market=slug, pnl=profit, up_payout=payout)
                    except (OSError, ValueError, KeyError) as error:
                        log("paper_confirmation_resolution_retry", market=slug, message=str(error))
                    del resolution_jobs[slug]
            if rounds % 20 == 0:
                for slug in ledger.expired(time.time()):
                    if slug not in resolution_jobs:
                        resolution_jobs[slug] = asyncio.create_task(asyncio.to_thread(official_payout, slug))

            live = [m for m in listed if m["start_ms"] <= stamp < m["end_ms"]]
            active_slugs = {m["market"] for m in live}
            for slug, plan in list(pending.items()):
                if slug not in active_slugs or stamp > plan.latest:
                    del pending[slug]
            for key, task in list(bootstraps.items()):
                if task.done():
                    try:
                        result = task.result()
                        if result is not None:
                            opening[key] = result
                    except (OSError, ValueError, TypeError, KeyError) as error:
                        log("paper_confirmation_spot_open_retry", asset=key[0], message=str(error))
                    opening_retry[key] = tick + 10
                    del bootstraps[key]
            for m in live:
                key = m["asset"], m["start_ms"]
                if key not in opening and key not in bootstraps and tick >= opening_retry.get(key, 0):
                    bootstraps[key] = asyncio.create_task(asyncio.to_thread(opening_spot, *key))

            full = stamp >= next_full
            targets = live if full else [m for m in live if m["end_ms"] - stamp <= 1000*observation_lead]
            if full:
                next_full = stamp + 20000
                active_keys = {(m["asset"], m["start_ms"]) for m in live}
                sampled = {marker for marker in sampled if marker[0] in active_slugs}
                for cache in (opening, opening_retry):
                    for key in cache.keys() - active_keys:
                        del cache[key]
            queued = []
            if targets:
                try:
                    end, raw = await asyncio.to_thread(snapshot, targets)
                    observed = round(end*1000)
                except (OSError, ValueError, KeyError) as error:
                    log("paper_confirmation_books_retry", message=str(error))
                    raw, observed = {}, now_ms()
                    upstream_errors += 1
                for market in targets:
                    slug, end = market["market"], market["end_ms"]
                    name = market["series"]
                    stats = series_stats[name]
                    stats["quote_requests"] += 1
                    key = market["asset"], market["start_ms"]
                    recent = latest_spot(tape[market["asset"]], observed)
                    stats["open_spot_ready"] += int(opening.get(key) is not None)
                    stats["recent_spot_ready"] += int(recent is not None)
                    try:
                        status, timing, books = check_snapshot(market, observed, raw)
                    except (ValueError, TypeError, KeyError):
                        stats["invalid_book"] += 1
                        continue
                    stats[status] += 1
                    if timing is None:
                        continue
                    decision, event = timing
                    if decision >= end:
                        continue
                    if full:
                        book = books["Up"]
                        spread_stats[name][str(round(book["asks"][0][0]-book["bids"][0][0], 4))] += 1
                    plan = pending.get(slug)
                    if plan and event >= plan.earliest:
                        del pending[slug]
                        cost = confirmed_cost(books, plan.order, market["terms"]) if decision <= plan.latest else None
                        if cost is not None and ledger.open(slug, end/1000, decision/1000, plan.order, cost):
                            stats["paper_fills"] += 1
                            entry = {"market": slug, "asset": market["asset"], "cadence": market["cadence"],
                                     "side": plan.order.side, "shares": plan.order.shares,
                                     "cost": round(cost, 6), "latency_ms": decision-plan.decision}
                            fills.append(entry)
                            log("paper_confirmation_fill", **entry)
                        else:
                            stats["latency_or_depth_misses"] += 1
                    if slug in pending or ledger.had_position(slug):
                        continue
                    for horizon in horizons:
                        target = end-1000*horizon
                        marker = (slug, horizon)
                        if marker in sampled or not target <= event <= decision <= target+MAX_BOOK_DELAY_MS:
                            continue
                        sampled.add(marker)
                        stats["decision_windows"] += 1
                        z = projected_z(opening.get(key), recent, end, max(30, observation_lead))
                        if z is None:
                            stats["spot_unavailable"] += 1
                            continue
                        stats["spot_estimates"] += 1
                        order = candidate(books, z, market["terms"], args.stake, (end-decision)/1000, config)
                        if order is not None:
                            stats["candidates"] += 1
                            queued.append((order, decision, slug, name))
                        break
            available = ledger.cash() - sum(plan.order.quoted_cost+.0001 for plan in pending.values())
            for order, decision, slug, name in sorted(queued, key=lambda item: (-item[0].score, item[2])):
                reserve = order.quoted_cost + .0001
                if reserve > available:
                    series_stats[name]["cash_skips"] += 1
                    continue
                earliest = decision + args.delay_ms
                pending[slug] = Pending(order, decision, earliest, earliest + MAX_BOOK_DELAY_MS)
                available -= reserve
            rounds += 1
            if full:
                log("paper_confirmation_progress", active=len(live), requested=len(targets),
                    coherent=sum(row["ok"] for row in series_stats.values()),
                    decision_windows=sum(row["decision_windows"] for row in series_stats.values()),
                    spot_assets=sorted(spot_stats), fills=len(fills))
            await asyncio.sleep(max(0, min(args.interval - (time.monotonic()-tick), deadline-time.monotonic())))
    finally:
        tasks = [job for job in [ws_task, catalog_task, *bootstraps.values(), *resolution_jobs.values()] if job is not None]
        for job in tasks:
            job.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        summary = {
            "started_ms": started, "finished_ms": now_ms(), "rounds": rounds, "upstream_errors": upstream_errors,
            "bankroll": args.bankroll, "stake": args.stake, "delay_ms": args.delay_ms,
            "minimum_probability": args.minimum_probability,
            "minimum_edge": args.minimum_edge, "maximum_spread": args.maximum_spread,
            "horizons": horizons,
            "cash": round(ledger.cash(), 6), "session_realized_pnl": round(pnl, 6), "fills": fills,
            "series": series_stats, "spreads": spread_stats, "spot": spot_stats,
        }
        if args.output:
            args.output.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        log("paper_confirmation_summary", **{k: v for k,v in summary.items() if k not in {"fills","series","spreads","spot"}},
            entries=len(fills), series_observed=len(series_stats))
        ledger.db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=0)
    parser.add_argument("--bankroll", type=float, default=BANKROLL)
    parser.add_argument("--stake", type=float, default=MAX_STAKE)
    parser.add_argument("--delay-ms", type=int, default=1000)
    parser.add_argument("--minimum-probability", type=float, default=FROZEN.minimum_probability)
    parser.add_argument("--minimum-edge", type=float, default=FROZEN.edge)
    parser.add_argument("--maximum-spread", type=float, default=FROZEN.maximum_spread)
    parser.add_argument("--interval", type=float, default=.45)
    parser.add_argument("--ledger", default="paper-early.sqlite3")
    parser.add_argument("--catalogue", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not all(map(math.isfinite, [args.seconds,args.bankroll,args.stake,args.interval])) or not (
        args.seconds >= 0 and args.bankroll > 0 and 0 < args.stake <= args.bankroll
        and args.interval >= .25 and args.delay_ms >= 0 and .5 <= args.minimum_probability <= 1
        and 0 <= args.minimum_edge < 1 and 0 < args.maximum_spread <= 1
    ):
        parser.error("Invalid bankroll, stake, interval, delay, or runtime")
    try:
        asyncio.run(paper(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
