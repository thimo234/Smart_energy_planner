"""Purchase and feed-in tariffs from one stored market price."""
from datetime import date, datetime, timedelta, timezone
import types
import unittest
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

from test_support import install_package_stub

install_package_stub()
from custom_components.smart_energy_planner import prices
from custom_components.smart_energy_planner.price_helpers import extract_price_windows

NL = ZoneInfo('Europe/Amsterdam')


def payload(day, price=100., skip=None, area='NL'):
    left, end = prices.day_bounds(day, NL)
    stamp = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    return {'multiAreaEntries': [
        {'deliveryStart': stamp(t), 'deliveryEnd': stamp(t + 900), 'entryPerArea': {area: price}}
        for i, t in enumerate(range(left, end, 900)) if i != skip]}


class TariffTest(unittest.TestCase):
    def test_tax_and_vat_only_apply_to_buying(self):
        config = {'price_markup': .02, 'price_feed_in': .015}
        self.assertEqual(prices.tariffs(.1, 2026, config), {'buy': round(.121 + .09161*1.21 + .02, 5), 'sell': .115})
        self.assertEqual(prices.tariffs(.1, 2027, config), {'buy': round(.121 + .08802*1.21 + .02, 5), 'sell': .115})
        # The newest known rate remains until the table is extended.
        self.assertEqual(prices.tariffs(.1, 2031, config), prices.tariffs(.1, 2027, config))
        self.assertEqual(prices.tariffs(.1, 2027, {'price_energy_tax': 0}), {'buy': .121, 'sell': .1})
        self.assertEqual(prices.tariffs(-.05, 2027, {'price_feed_in': -.01})['sell'], -.06)

    def test_only_a_complete_day_is_accepted(self):
        for day, quarters in ((date(2026, 12, 28), 96), (date(2026, 10, 25), 100), (date(2026, 3, 29), 92)):
            bounds = prices.day_bounds(day, NL)
            self.assertEqual(len(prices.parse(payload(day), *bounds)), quarters)
            for broken in (payload(day, skip=0), payload(day, skip=40), payload(day, skip=quarters - 1),
                           payload(day, price=float('nan')), {'multiAreaEntries': []}):
                with self.assertRaises(ValueError):
                    prices.parse(broken, *bounds)
        with self.assertRaises(KeyError):
            prices.parse(payload(date(2026, 12, 28), area='BE'), *prices.day_bounds(date(2026, 12, 28), NL))


class PriceSourceTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.source = prices.PriceSource(None, {'price_markup': .02}, 'Stroomprijzen', 'sub')
        self.source.store = types.SimpleNamespace(async_save=AsyncMock())
        self.fetched = []

        async def fetch(day, tzinfo):
            self.fetched.append(day.day)
            return prices.parse(payload(day, day.day * 10.), *prices.day_bounds(day, tzinfo))
        self.source.fetch = fetch

    async def test_only_missing_days_are_fetched_and_kept_through_midnight(self):
        noon = datetime(2026, 12, 28, 12, 54, tzinfo=NL)
        await self.source.update(noon)
        self.assertEqual(self.fetched, [28, 27])
        await self.source.update(noon)
        self.assertEqual(self.fetched, [28, 27])
        await self.source.update(noon + timedelta(minutes=1))
        self.assertEqual(self.fetched, [28, 27, 29])
        late = datetime(2026, 12, 29, 0, 0, tzinfo=NL)
        self.assertEqual(self.source.current('sell', late), .29)
        attrs = self.source.attributes('sell', late)
        self.assertEqual([len(attrs[k]) for k in ('raw_yesterday', 'raw_today', 'raw_tomorrow')], [96, 96, 0])
        self.assertFalse(attrs['tomorrow_valid'])
        await self.source.update(late + timedelta(hours=13))
        self.assertEqual(sorted(self.source.days), ['2026-12-28', '2026-12-29', '2026-12-30'])

    async def test_an_outage_keeps_stored_prices_and_retries(self):
        now = datetime(2026, 12, 28, 14, tzinfo=NL)
        await self.source.update(now - timedelta(hours=2))
        good, self.source.fetch = self.source.fetch, AsyncMock(side_effect=TimeoutError)
        with self.assertLogs(prices._LOGGER, 'WARNING') as logs:
            await self.source.update(now)
            await self.source.update(now + timedelta(minutes=5))
        self.assertEqual(len(logs.output), 1, 'one warning for each outage')
        self.assertEqual(self.source.current('sell', now), .28)
        self.source.fetch = AsyncMock(return_value=None)
        await self.source.update(now)
        self.assertNotIn('2026-12-29', self.source.days)
        self.source.fetch = good
        await self.source.update(now)
        self.assertIn('2026-12-29', self.source.days)
        # Without today's prices there is no tariff, never a stale one.
        self.assertIsNone(self.source.current('buy', now + timedelta(days=3)))

    async def test_new_year_uses_the_new_tax_for_known_prices(self):
        self.source.fetch = None
        for day in (date(2026, 12, 31), date(2027, 1, 1)):
            self.source.days[day.isoformat()] = prices.parse(payload(day), *prices.day_bounds(day, NL))
        attrs = self.source.attributes('buy', datetime(2026, 12, 31, 15, tzinfo=NL))
        change = attrs['raw_today'][-1]['value'] - attrs['raw_tomorrow'][0]['value']
        self.assertAlmostEqual(change, (.09161 - .08802) * 1.21, 4)

    async def test_the_planner_reads_it_like_a_nord_pool_sensor(self):
        now = datetime(2026, 10, 25, 15, tzinfo=NL)
        await self.source.update(now)
        attrs = self.source.attributes('buy', now)
        windows = extract_price_windows(attrs, None, 'quarter_hourly', include_past=True, now=now)
        self.assertEqual(len(windows), 100 + 96)
        self.assertEqual({w.end.timestamp() - w.start.timestamp() for w in windows}, {900.})
        self.assertEqual([w.end for w in windows[:-1]], [w.start for w in windows[1:]])


if __name__ == '__main__':
    unittest.main()
