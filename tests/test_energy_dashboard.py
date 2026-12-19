"""Home Assistant Energy Dashboard solar forecast contract."""
from datetime import datetime, timedelta
from types import SimpleNamespace
import unittest
from zoneinfo import ZoneInfo

from test_local_solar import ROOF, START, weather
from custom_components.smart_energy_planner import local_solar as pv
from custom_components.smart_energy_planner.const import DOMAIN
from custom_components.smart_energy_planner.solar_source import SolarSource


class DashboardTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.hass = SimpleNamespace(data={}, config=SimpleNamespace(
            latitude=52., longitude=5., time_zone='UTC'))
        self.source = SolarSource(self.hass, dict(pv_roofs=[ROOF], solar_energy_sensor='sensor.pv'))
        self.source.subentry_id = 'roof'
        self.hass.data[f'{DOMAIN}_solar'] = {'house': self.source}

    def prepare(self, start, now):
        source = self.source
        source.clock = lambda: now
        source.fetched = now.timestamp()
        source.base = pv.combine([(ROOF, weather(start))])
        source.result = pv.predict(source.base, source.log, now, source.limit)

    async def forecast(self, entry_id='house'):
        from custom_components.smart_energy_planner.energy import async_get_solar_forecast
        return await async_get_solar_forecast(self.hass, entry_id)

    async def test_learned_wh_by_hour_start_without_battery(self):
        now = START + timedelta(hours=2)
        self.source.log = {'hour': {str(int(START.timestamp())): [2., 25, 2., None]},
                           'actual': {str(int(START.timestamp())): 1.}}
        self.prepare(START, now)
        result = self.source.result
        self.assertFalse(self.source.primary)
        self.assertLess(result['factor'], 1)
        forecast = await self.forecast()
        self.assertEqual(set(forecast), {'wh_hours'})
        hours = forecast['wh_hours']
        self.assertEqual(len(hours), 72)
        self.assertIn(START.isoformat(), hours)
        quarters = result['quarters']
        expected = sum(quarters[int(now.timestamp()) + i * 900] for i in range(4))
        self.assertAlmostEqual(hours[now.isoformat()], expected * 1000)
        for i, key in enumerate(('today', 'tomorrow', 'day_after')):
            day = (START + timedelta(days=i)).date().isoformat()
            self.assertAlmostEqual(sum(v for k, v in hours.items() if k.startswith(day)),
                                   result[key] * 1000)

    async def test_only_live_matching_household(self):
        self.assertIsNone(await self.forecast())  # setup not complete
        self.source.clock = lambda: START
        self.assertIsNone(await self.forecast())  # first update not ready
        self.prepare(START, START)
        self.assertIsNone(await self.forecast('roof'))
        self.assertIsNone(await self.forecast('other'))
        self.source.clock = lambda: START + timedelta(hours=3)
        self.assertIsNone(await self.forecast())
        self.source.clock = lambda: START
        self.source.close()
        self.assertIsNone(await self.forecast())
        self.hass.data.clear()
        self.assertIsNone(await self.forecast())

    async def test_daylight_saving_hour_keys(self):
        for month, day, count in ((3, 29, 23), (10, 25, 25)):
            with self.subTest(month=month):
                start = datetime(2026, month, day, tzinfo=ZoneInfo('Europe/Amsterdam'))
                self.prepare(start, start)
                hours = (await self.forecast())['wh_hours']
                today = {k: v for k, v in hours.items() if k.startswith(start.date().isoformat())}
                self.assertEqual(len(today), count)
                self.assertAlmostEqual(sum(today.values()), self.source.result['today'] * 1000)
                for offset in ('+02:00', '+01:00'):
                    key = f'{start.date()}T02:00:00{offset}'
                    self.assertEqual(key in today, count == 25)
