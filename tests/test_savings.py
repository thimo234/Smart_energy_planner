"""Savings per quarter: the parts add up and every quarter counts once."""
from datetime import datetime, timedelta
import json
import types
import unittest
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

from test_support import install_package_stub

install_package_stub()
from custom_components.smart_energy_planner import prices, savings
from custom_components.smart_energy_planner.savings import quarter_savings

NL = ZoneInfo('Europe/Amsterdam')
METERS = {'import': ['in'], 'export': ['out'], 'solar': ['pv'], 'charge': ['ch'], 'discharge': ['dis']}


def flow(**kwh):
    return {**dict.fromkeys(savings.FLOWS, 0.), 'output': None, **kwh}


class QuarterTest(unittest.TestCase):
    def test_solar_is_worth_the_purchase_price_at_home_and_the_feed_in_price_outside(self):
        result = quarter_savings(flow(export=1., solar=1.5), .30, .10)
        self.assertAlmostEqual(result['cost'], -.10)
        self.assertAlmostEqual(result['solar'], .5 * .30 + 1. * .10)
        self.assertAlmostEqual(result['battery'], 0)

    def test_battery_pays_when_charging_and_earns_when_discharging(self):
        charging = quarter_savings(flow(**{'import': 1.5}, charge=.95, output=0.), .10, .05)
        self.assertAlmostEqual(charging['battery'], -.10)
        discharging = quarter_savings(flow(discharge=1., output=.9), .40, .05)
        self.assertAlmostEqual(discharging['battery'], .36)
        # Without the output meter an assumed loss takes its place.
        self.assertAlmostEqual(quarter_savings(flow(discharge=1.), .40, .05)['battery'], .38)

    def test_stored_solar_costs_the_battery_the_missed_feed_in(self):
        result = quarter_savings(flow(solar=1., charge=1., output=0.), .30, .10)
        self.assertAlmostEqual(result['battery'], -.10)
        self.assertAlmostEqual(result['solar'], .10)

    def test_parts_always_add_up_to_the_costs_without_them(self):
        for f in (flow(**{'import': .2}, export=.1, solar=.8, discharge=.4, output=1.15),
                  flow(**{'import': 2.}, solar=.3, charge=1.2, output=0.), flow(export=2., solar=1., discharge=1.2)):
            result = quarter_savings(f, .30, .10)
            produced = (f['output'] if f['output'] is not None else f['discharge'] * .95 + f['solar']
                        - min(f['charge'], f['solar'])) - max(0, f['charge'] - f['solar']) / .95
            home = f['import'] - f['export'] + produced
            self.assertAlmostEqual(sum(result.values()), home * (.30 if home > 0 else .10))

    def test_netting_ends_in_2027(self):
        price = {'buy': .3, 'sell': .1}
        self.assertEqual([savings.feed_in_price(price, year) for year in (2026, 2027)], [.3, .1])

    def test_meters_come_from_the_energy_dashboard(self):
        found = savings.energy_meters({'energy_sources': [
            {'type': 'grid', 'stat_energy_from': 'a', 'stat_energy_to': 'b'}, {'type': 'grid', 'stat_energy_from': 'c'},
            {'type': 'solar', 'stat_energy_from': 'pv'}, {'type': 'gas', 'stat_energy_from': 'gas'},
            {'type': 'battery', 'stat_energy_from': 'dis', 'stat_energy_to': 'ch'}]})
        self.assertEqual(found, {'import': ['a', 'c'], 'export': ['b'], 'solar': ['pv'], 'charge': ['ch'], 'discharge': ['dis']})
        self.assertEqual(savings.energy_meters(None)['import'], [])


class SourceTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.source = self.create()
        meters = patch.object(savings, 'async_energy_meters', AsyncMock(return_value=METERS))
        meters.start()
        self.addCleanup(meters.stop)

    def create(self, state=None, start=100.):
        price = prices.PriceSource(None, {'price_energy_tax': 0}, 'P', 'p')
        # Purchase price .121 in the first half of the day and .363 in the second.
        for day in (datetime(2026, 12, 30).date(), datetime(2026, 12, 31).date(), datetime(2027, 1, 1).date()):
            left, right = prices.day_bounds(day, NL)
            price.days[day.isoformat()] = [[left, left + 43200, 100.], [left + 43200, right, 300.]]
        device = lambda **data: types.SimpleNamespace(data=data)
        source = savings.SavingsSource(None, price, solar=device(savings_start=start), battery=device(savings_start=0),
                                       smart=device(appliances=[{'entity_id': 'dish', 'name': 'Vaatwasser', 'savings_start': 5}]))
        source.state = state or {}
        source.store = types.SimpleNamespace(async_save=AsyncMock())
        self.lag = 0

        async def read(wanted, begin, end):
            self.assertLessEqual({'in', 'dish'}, wanted)
            return {meter: {at: kwh for at in range(begin, end - self.lag, 300)}
                    for meter, kwh in (('in', .1), ('dish', .02))}
        source.read = read
        return source

    async def test_counts_today_once_and_survives_a_restart(self):
        now = datetime(2026, 12, 31, 6, 1, 30, tzinfo=NL)
        await self.source.update(now)
        self.assertAlmostEqual(self.source.today('cost', now), 24 * .3 * .121, places=3)
        self.assertAlmostEqual(self.source.today('smart:dish', now), 24 * .06 * .121, places=3)
        self.assertAlmostEqual(self.source.total('smart:dish'), 5 + 24 * .06 * .121, places=3)
        await self.source.update(now + timedelta(minutes=5))
        self.source.store.async_save.assert_awaited_once()
        again = self.create(json.loads(json.dumps(self.source.state)))
        await again.update(now + timedelta(minutes=15))
        self.assertAlmostEqual(again.today('cost', now), 25 * .3 * .121, places=3)

    async def test_a_new_day_starts_at_zero_and_the_total_continues(self):
        await self.source.update(datetime(2026, 12, 31, 23, 46, 30, tzinfo=NL))
        midnight = datetime(2027, 1, 1, 0, 0, 5, tzinfo=NL)
        self.assertEqual(self.source.today('cost', midnight), 0)
        await self.source.update(midnight + timedelta(minutes=16))
        self.assertAlmostEqual(self.source.today('cost', midnight), .3 * .121, places=3)
        # Equal use all day at .121 and .363 saves nothing; the first new quarter does.
        self.assertAlmostEqual(self.source.total('smart:dish'), 5 + .06 * .121, places=3)

    async def test_waits_for_late_statistics_and_missing_prices(self):
        now = datetime(2026, 12, 31, 6, 1, 30, tzinfo=NL)
        self.lag = 300
        await self.source.update(now)
        self.assertEqual(self.source.state, {})
        await self.source.update(now.replace(minute=6))
        self.assertEqual(self.source.state, {})
        self.lag = 0
        known = self.source.prices.days
        self.source.prices.days = {}
        await self.source.update(now)
        self.assertEqual((self.source.state, self.source.status), ({}, 'waiting_for_prices'))
        self.source.prices.days = known
        await self.source.update(now)
        self.assertEqual(self.source.status, 'ok')

    async def test_total_stays_unknown_until_every_start_is_entered(self):
        source = self.create(start=None)
        now = datetime(2026, 12, 31, 6, 1, 30, tzinfo=NL)
        await source.update(now)
        self.assertIsNone(source.total('solar'))
        self.assertIsNone(source.total('total'))
        self.assertIsNotNone(source.total('battery'))
        self.assertIsNotNone(source.today('total', now))
        await self.source.update(now)
        self.assertAlmostEqual(self.source.total('total'), 105 + self.source.today('total', now), places=3)

    async def test_an_implausible_meter_jump_is_not_counted(self):
        read = self.source.read

        async def jump(wanted, begin, end):
            rows = await read(wanted, begin, end)
            rows['in'][begin] = 739.
            return rows
        self.source.read = jump
        now = datetime(2026, 12, 31, 6, 1, 30, tzinfo=NL)
        await self.source.update(now)
        self.assertAlmostEqual(self.source.today('cost', now), 23 * .3 * .121, places=3)

    def test_sensors_of_a_removed_appliance_disappear(self):
        entity = lambda uid, owner='home': types.SimpleNamespace(unique_id=uid, entity_id=uid, config_entry_id=owner)
        removed = []
        ids = ['home_savings_smart:dish_total', 'home_savings_smart:oven_total', 'home_savings_solar_today', 'home_prices_buy']
        registry = types.SimpleNamespace(entities={i: entity(i) for i in ids}, async_remove=removed.append)
        savings.remove_stale_sensors(types.SimpleNamespace(entry_id='home'), self.source, registry)
        self.assertEqual(removed, ['home_savings_smart:oven_total'])


if __name__ == '__main__':
    unittest.main()
