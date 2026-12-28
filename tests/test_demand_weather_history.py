"""Weather history persists only complete UTC hours from the selected source."""
import asyncio
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_battery_energy_accounting import coordinator
from custom_components.smart_energy_planner import demand_coordinator as demand

HOUR = timedelta(hours=1)
NOW = datetime(2026, 11, 10, 10, tzinfo=timezone.utc)
WEATHER = 'weather.test'


def reading(at, value, unit='°C'):
    return SimpleNamespace(last_updated=at, state='cloudy', attributes={
        'temperature': value, 'temperature_unit': unit, 'supported_features': 2})


class WeatherHistoryTest(unittest.TestCase):
    def setUp(self):
        self.storage = {}
        self.writes = 0
        self.rows = {WEATHER: []}
        self.states = {}
        self.forecast = AsyncMock(return_value={WEATHER: {'forecast': [
            {'datetime': (NOW + h*HOUR).isoformat(), 'temperature': 33} for h in range(-4, 3)]}})
        self.restart()
        fixture = self

        class Store:
            def __init__(self, hass, version, key):
                self.key = key

            async def async_load(self):
                return json.loads(fixture.storage.get(self.key, 'null'))

            async def async_save(self, data):
                fixture.storage[self.key] = json.dumps(data, allow_nan=False)
                fixture.writes += 1

        async def run(job):
            return job()

        self.enterContext(patch.object(demand, 'Store', Store, create=True))
        self.enterContext(patch.object(demand, 'get_instance', return_value=SimpleNamespace(
            async_add_executor_job=run)))
        self.recorder = self.enterContext(patch.object(demand.history, 'get_significant_states',
                                                       return_value=self.rows, create=True))

    def restart(self, entry='home', weather=WEATHER):
        self.c = coordinator()
        self.c.config_entry = SimpleNamespace(entry_id=entry, data={'weather_entity': weather}, options={})
        self.c.hass = SimpleNamespace(states=self.states, services=SimpleNamespace(async_call=self.forecast))

    def inputs(self, at=NOW):
        return asyncio.run(demand.async_weather_inputs(self.c, at))

    def test_live_weather_closes_hours_only_with_fresh_observations(self):
        def observe(minutes, value):
            at = NOW + timedelta(minutes=minutes)
            self.states[WEATHER] = reading(at, value)
            return self.inputs(at)

        self.assertEqual(observe(0, 4)[0], {})
        self.assertEqual(observe(30, 8)[0], {})
        self.assertEqual(self.inputs(NOW + HOUR)[0], {})  # same old state, no extrapolation
        self.assertEqual(self.writes, 0)
        self.assertEqual(observe(65, 12)[0], {NOW: 6})
        self.assertEqual(self.writes, 1)
        self.assertEqual(self.recorder.call_count, 2)
        observe(90, None)
        observe(120, 10)
        observed, combined, _ = self.inputs(NOW + 4*HOUR)
        self.assertEqual(observed, {NOW: 6})
        self.assertNotIn(NOW + 4*HOUR, combined)
        self.assertEqual(observe(240, 2)[0], {NOW: 6})
        self.restart()
        self.assertEqual(self.inputs(NOW + 4*HOUR)[0], {NOW: 6})

    def test_recent_recorder_points_merge_with_live_state_but_not_across_sources(self):
        self.rows[WEATHER] = [reading(NOW - HOUR, 5), reading(NOW - HOUR/2, 9)]
        self.assertEqual(self.inputs()[0], {})
        self.states[WEATHER] = reading(NOW + timedelta(minutes=10), 8)
        self.assertEqual(self.inputs(NOW + timedelta(minutes=10))[0], {NOW - HOUR: 7})
        self.c.config_entry.data['weather_entity'] = 'weather.other'
        self.states['weather.other'] = reading(NOW + HOUR, 20)
        self.assertEqual(self.inputs(NOW + HOUR)[0], {})

    def test_solar_weather_completes_missed_hours_without_entering_the_store(self):
        self.rows[WEATHER] = [reading(NOW - HOUR, 7), reading(NOW, 9)]
        past = {NOW - 2*HOUR: 3., NOW - HOUR: 20.}
        self.c.shared_sources = SimpleNamespace(solar=SimpleNamespace(
            past_temperatures=AsyncMock(return_value=past)))
        observed, combined, sources = self.inputs()
        self.assertEqual(observed, {NOW - 2*HOUR: 3., NOW - HOUR: 7})
        self.assertEqual(combined[NOW - 2*HOUR], 3.)
        self.assertEqual(sources['temperature_hours_completed'], 1)
        data, = self.storage.values()
        self.assertEqual(json.loads(data), {(NOW - HOUR).isoformat(): 7})

    def test_reject_stale_future_misaligned_and_corrupt_temperatures(self):
        self.rows[WEATHER] = [reading(NOW - HOUR, 7), reading(NOW, 9)]
        self.inputs()
        key, = self.storage
        data = json.loads(self.storage[key])
        self.assertEqual(data, {(NOW - HOUR).isoformat(): 7})
        data.update({(NOW - timedelta(days=28, hours=1)).isoformat(): 10,
                     (NOW - 2*HOUR).isoformat(): True, (NOW - 3*HOUR).isoformat(): 'nan',
                     (NOW - 4*HOUR).isoformat(): 65, (NOW - HOUR/2).isoformat(): 10,
                     NOW.isoformat(): 16, (NOW + HOUR).isoformat(): 4, 'invalid': 7})
        self.storage[key] = json.dumps(data)
        self.rows[WEATHER] = [reading(NOW - 6*HOUR, 5), reading(NOW - 5*HOUR, 8),
                              reading(NOW - HOUR, 6), reading(NOW + HOUR/10, 4),
                              reading(NOW.replace(tzinfo=None), 11)]
        self.states[WEATHER] = reading(NOW + HOUR, 8)
        self.restart()
        observed, combined, _ = self.inputs()
        self.assertEqual(observed, {NOW - HOUR: 7, NOW - 6*HOUR: 5})
        self.assertEqual(combined[NOW], 33)
        self.assertEqual(json.loads(self.storage[key]), {t.isoformat(): v for t, v in observed.items()})

    def test_storage_and_recorder_failures_are_nonfatal_and_retried(self):
        self.rows[WEATHER] = [reading(NOW - HOUR, 6), reading(NOW, 7)]
        self.inputs()
        original = self.storage.copy()
        self.restart()
        self.rows[WEATHER] = [reading(NOW, 7), reading(NOW + HOUR, 8)]
        self.states[WEATHER] = reading(NOW + HOUR, 8)
        with patch.object(demand.Store, 'async_load', side_effect=OSError('private')):
            observed, combined, sources = self.inputs(NOW + HOUR)
        self.assertEqual(observed, {NOW: 7})
        self.assertEqual(combined[NOW + HOUR], 8)
        self.assertEqual(combined[NOW + 2*HOUR], 33)
        self.assertEqual(sources['history_storage'], 'unavailable: OSError')
        self.assertEqual(self.storage, original)
        self.recorder.side_effect = RuntimeError('private')
        with patch.object(demand.Store, 'async_save', side_effect=OSError('private')):
            observed, _, sources = self.inputs(NOW + 2*HOUR)
        self.assertEqual(observed, {NOW - HOUR: 6, NOW: 7})
        self.assertEqual(sources['history_storage'], 'unavailable: OSError')
        self.assertEqual(sources['history'], 'unavailable: RuntimeError')
        self.assertNotIn('private', json.dumps(sources))
        self.assertEqual(self.storage, original)
        self.assertNotIn('history_storage', self.inputs(NOW + 3*HOUR)[2])
        self.restart()
        self.assertEqual(self.inputs(NOW + 3*HOUR)[0], observed)

    def test_full_window_stays_bounded_across_dst_and_recorder_corrections(self):
        from zoneinfo import ZoneInfo
        zone = ZoneInfo('Europe/Amsterdam')
        self.rows[WEATHER] = [reading((NOW - h*HOUR).astimezone(zone), 6) for h in range(700)]
        observed, _, _ = self.inputs(NOW.astimezone(zone))
        self.assertEqual(len(observed), 28*24)
        self.assertEqual(min(observed), NOW - timedelta(days=28))
        self.rows[WEATHER] = [reading(NOW - HOUR, 7), reading(NOW, 9), reading(NOW + HOUR, 10)]
        observed, _, _ = self.inputs(NOW + HOUR)
        self.assertEqual(observed[NOW - HOUR], 7)
        self.assertEqual(observed[NOW], 9)
        self.assertEqual(len(observed), 28*24)
        self.assertEqual(len(json.loads(next(iter(self.storage.values())))), 28*24)

    def test_purge_restart_merge_and_hourly_expiry(self):
        first = NOW - timedelta(days=28)
        self.rows[WEATHER] = [reading(first, 50, '°F'), reading(first + HOUR, 9),
                              reading(NOW - 2*HOUR, 0), reading(NOW - HOUR, 4)]
        self.states[WEATHER] = reading(NOW + timedelta(minutes=25), 6)
        now = NOW + timedelta(minutes=30)
        observed, combined, _ = self.inputs(now)
        self.assertEqual(observed, {first: 10, NOW - 2*HOUR: 0})
        self.assertEqual(combined, {NOW - 2*HOUR: 0, NOW: 6, NOW + HOUR: 33, NOW + 2*HOUR: 33})
        self.inputs(now)
        self.recorder.assert_called_once()
        self.assertEqual(self.writes, 1)
        self.rows.clear()
        self.states.clear()
        self.restart()
        self.assertEqual(self.inputs(now)[0], observed)
        self.assertEqual(self.writes, 1)
        self.assertEqual(self.inputs(NOW + HOUR)[0], {NOW - 2*HOUR: 0})
        self.assertEqual(self.writes, 2)
        self.rows[WEATHER] = [reading(NOW, 8), reading(NOW + HOUR, 9)]
        merged = {NOW - 2*HOUR: 0, NOW: 8}
        self.assertEqual(self.inputs(NOW + 2*HOUR)[0], merged)
        self.rows.clear()
        self.restart()
        self.assertEqual(self.inputs(NOW + 2*HOUR)[0], merged)

    def test_cache_and_store_isolated_by_weather_and_entry(self):
        self.rows[WEATHER] = [reading(NOW - HOUR, 10), reading(NOW, 11)]
        self.assertEqual(self.inputs()[0], {NOW - HOUR: 10})
        self.rows.clear()
        self.c.config_entry.data['weather_entity'] = 'weather.other'
        self.assertEqual(self.inputs()[0], {})
        self.restart(weather='weather.other')
        self.assertEqual(self.inputs()[0], {})
        self.restart(entry='other')
        self.assertEqual(self.inputs()[0], {})
        self.restart()
        self.assertEqual(self.inputs()[0], {NOW - HOUR: 10})
