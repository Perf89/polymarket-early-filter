"""Regression tests for the confirmation path and its paper execution checks."""
from dataclasses import replace
import unittest

from polymarket import Ledger, Order, Terms
from confirmation import (
    FROZEN, HORIZONS, candidate, confirmed_cost, forecast, projected_z, twap_asset, valid_books, window,
)
from paper_confirmation import latest_spot


def books(bid=.87, ask=.89, size=100):
    up = {"bids": [(bid, size)], "asks": [(ask, size)]}
    down = {"bids": [(round(1-ask, 5), size)], "asks": [(round(1-bid, 5), size)]}
    return {"Up": up, "Down": down}


class ConfirmationTest(unittest.TestCase):
    def test_defaults_match_the_early_profile(self):
        self.assertEqual(HORIZONS, (55, 45, 32))
        self.assertEqual((FROZEN.edge, FROZEN.maximum_spread), (.01, .03))

    def test_paper_balance_reserves_and_credits_once(self):
        ledger = Ledger(":memory:", 500)
        self.addCleanup(ledger.db.close)
        order = Order("Up", 10, .89, 9.0, .95, .0002)
        self.assertTrue(ledger.open("sample", 120, 75, order, 9.0))
        self.assertFalse(ledger.open("sample", 120, 80, order, 9.0))
        self.assertEqual(ledger.cash(), 491)
        self.assertEqual(ledger.expired(120), ["sample"])
        self.assertEqual(ledger.settle("sample", 1, 130), 1)
        self.assertIsNone(ledger.settle("sample", 1, 131))
        self.assertEqual(ledger.cash(), 501)

    def test_only_contiguous_spot_closes_are_used(self):
        times = list(range(999, 62000, 1000))
        prices = [100.] * len(times)
        self.assertEqual(len(window((times, prices), 60000)[1]), 60)
        self.assertIsNone(window((times[2:], prices[2:]), 60000))
        missing = times[:30] + times[31:]
        self.assertIsNone(window((missing, prices[:30]+prices[31:]), 61000))
        self.assertIsNone(window((times, prices), 64000))

    def test_receipt_time_blocks_future_spot(self):
        stream = [(t, 100., t+10) for t in range(999, 61000, 1000)]
        self.assertIsNone(latest_spot(stream, 60000))
        self.assertEqual(latest_spot(stream, 60020)[0], 59999)

    def test_z_sign_uses_only_the_completed_window(self):
        opening = (59999, [100.] * 60)
        recent_up = (119999, [101.] * 60)
        recent_down = (119999, [99.] * 60)
        self.assertGreater(projected_z(opening, recent_up, 140000), 0)
        self.assertLess(projected_z(opening, recent_down, 140000), 0)
        self.assertIsNone(projected_z(opening, recent_up, 151000))

    def test_resolution_source_and_lookback_must_match(self):
        market = {
            "cryptoMarketConfig": {"asset": "zec", "twapLookbackSeconds": 60},
            "description": "Up when the TWAP is greater than or equal to the opening level",
            "resolutionSource": "https://data.chain.link/streams/zec-usd-twap-60s-streams",
        }
        self.assertEqual(twap_asset(market), "zec")
        self.assertIsNone(twap_asset({**market, "resolutionSource": "https://www.binance.com"}))
        self.assertIsNone(twap_asset({**market, "cryptoMarketConfig": {"asset": "zec", "twapLookbackSeconds": 30}}))

    def test_direction_spread_and_probability_thresholds(self):
        quoted = books()
        self.assertGreater(forecast(quoted, 1.6), .90)
        self.assertIsNone(forecast(quoted, -2.0))
        self.assertIsNone(forecast(quoted, 1.49))
        self.assertIsNone(forecast(books(.84, .89), 2.0, replace(FROZEN, maximum_spread=.03)))
        terms = Terms(.07, 1, 5)
        self.assertIsNotNone(candidate(quoted, 1.6, terms, 23.59, 22))
        self.assertIsNone(candidate(quoted, 1.6, terms, 23.59, 22, replace(FROZEN, minimum_probability=.95)))

    def test_paper_fill_respects_size_price_and_fees(self):
        quoted = books()
        terms = Terms(.07, 1, 5)
        trade = candidate(quoted, 1.6, terms, 23.59, 22)
        self.assertLessEqual(trade.quoted_cost, 23.59)
        self.assertGreater(trade.quoted_cost, trade.shares*.89)
        self.assertAlmostEqual(confirmed_cost(quoted, trade, terms), trade.quoted_cost)
        self.assertIsNone(confirmed_cost(books(.87, .90), trade, terms))
        self.assertIsNone(confirmed_cost(books(size=trade.shares-1), trade, terms))

    def test_one_sided_or_inconsistent_quotes_are_skipped(self):
        one = books()
        one["Up"]["asks"] = []
        self.assertFalse(valid_books(one))
        self.assertIsNone(forecast(one, 3))
        two = books()
        two["Down"]["asks"][0] = (.14, 100)
        self.assertFalse(valid_books(two))


if __name__ == "__main__":
    unittest.main()
