"""PV physics, meter learning and independent, pre-issued forecast comparisons."""
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import unittest
from zoneinfo import ZoneInfo

from test_support import install_package_stub
install_package_stub()
from custom_components.smart_energy_planner import local_solar as pv


START = datetime(2026, 5, 1, tzinfo=timezone.utc)
ROOF = dict(panels=10, wp=400, tilt=30, orientation=90)


def weather(start=START, days=4, gti=500):
    n = 96 * days
    return {'minutely_15': {
        'time': [int(start.timestamp()) + (i+1)*900 for i in range(n)],
        'temperature_2m': [10]*n, 'cloud_cover': [25]*n,
        'global_tilted_irradiance': [gti]*n}}


def scored_day(start):
    t = int(start.timestamp())
    return {'hour': {str(t): [2., 25, 2., 1.5]}, 'day': {str(t): [t + 86400, 48., 36.]},
            'actual': {str(t + i * 3600): 1. for i in range(24)}}


class SolarTest(unittest.TestCase):
    def test_roof_geometry_units_temperature_clipping(self):
        args = pv.query(52.123456, 4.23111, ROOF)
        self.assertEqual((args['latitude'], args['longitude'], args['tilt'], args['azimuth']),
                         (52.12, 4.23, 30, -90))
        self.assertEqual(pv.query(0, 0, dict(ROOF, orientation=270))['azimuth'], 90)
        data = weather()
        base = pv.combine([(ROOF, data), (ROOF, data)])
        t = int(START.timestamp())
        self.assertAlmostEqual(base[t][0], 4 * .90)
        data['minutely_15']['temperature_2m'][0] = 40
        self.assertLess(pv.combine([(ROOF, data)])[t][0], 1.8)
        out = pv.predict(base, {}, START + timedelta(minutes=5), 3000)
        self.assertEqual(out['power'], 3000)
        self.assertAlmostEqual(out['today'], 72)
        self.assertAlmostEqual(out['remaining'], 71.75)
        self.assertEqual(out['tomorrow'], out['day_after'])
        self.assertEqual(len(out['quarters']), 288)
        self.assertEqual(out['factor'], 1)
        self.assertIsNone(out['mae'])
        history = {}
        pv.freeze(history, out, START + timedelta(minutes=45), [])
        self.assertAlmostEqual(history['hour'][str(t+3600)][0], 3.0)

    def test_incomplete_or_invalid_not_zero(self):
        data = weather()
        data['minutely_15']['global_tilted_irradiance'][33] = None
        self.assertIsNone(pv.predict(pv.combine([(ROOF, data), (ROOF, weather())]), {}, START, 0))
        self.assertEqual(pv.predict(pv.combine([(ROOF, weather(gti=0))]), {}, START, 0)['power'], 0)

    def test_dst(self):
        for month, day, length in [(3, 29, 92), (10, 25, 100)]:
            now = datetime(2026, month, day, tzinfo=ZoneInfo('Europe/Amsterdam'))
            out = pv.predict(pv.combine([(ROOF, weather(now))]), {}, now, 0)
            self.assertEqual(len(out['quarters']), length + 192)
            self.assertAlmostEqual(out['today'], length*.45)

    def test_reference_orders_autumn_repeated_hour_by_instant(self):
        zone = ZoneInfo('Europe/Amsterdam')
        start, end, *_ = pv.bounds(datetime(2026, 10, 25, tzinfo=zone))
        rows = [(datetime.fromtimestamp(t, zone), datetime.fromtimestamp(t + 1800, zone), .5)
                for t in range(start, end, 1800)]
        self.assertEqual(pv._reference(rows, start, end), 25.)

    def test_explicit_reset_without_a_decrease_rejects_only_the_open_hour(self):
        history = {'hour': {str(int(START.timestamp())): [.6, 20, .6, .7]}}
        for i in range(9):
            at = START + timedelta(minutes=15*i)
            reset = START + timedelta(minutes=16 if i >= 2 else -60)
            meter = SimpleNamespace(state=str((i+1)/10), last_reported=at, attributes=dict(
                state_class='total', unit_of_measurement='kWh', last_reset=reset.isoformat()))
            pv.measure(history, at, pv.read_meter(meter, at), 4)
        self.assertEqual(history['actual'], {str(int(START.timestamp()) + 3600): .4})

    def test_reset_event_between_samples_invalidates_hour_and_is_json_safe(self):
        history = {}
        meter = SimpleNamespace(state='1', last_reported=START, attributes=dict(
            state_class='total', unit_of_measurement='kWh', last_reset=START))
        pv.measure(history, START, pv.read_meter(meter, START), 4)
        at = START + timedelta(minutes=5)
        meter.last_reported = meter.attributes['last_reset'] = at
        pv.observe(history, pv.read_meter(meter, at))
        self.assertIsNone(history['reading'][1])
        self.assertEqual(json.loads(json.dumps(history)), history)

    def test_learn_only_from_completed_preissued_hours_and_persist(self):
        history = {}
        base = pv.combine([(ROOF, weather())])
        issue = START + timedelta(minutes=45)
        out = pv.predict(base, history, issue, 0)
        pv.freeze(history, out, issue, [])
        pv.measure(history, START+timedelta(hours=1), 10, 4)
        self.assertEqual(pv.predict(base, history, issue+timedelta(minutes=30), 0)['factor'], 1)
        pv.measure(history, START+timedelta(hours=2), 10.9, 4)
        loaded = json.loads(json.dumps(history))
        learned = pv.predict(base, loaded, START+timedelta(hours=2), 0)
        self.assertLess(learned['factor'], 1)
        self.assertLess(learned['power'], 1800)
        self.assertAlmostEqual(learned['mae'], .9)
        self.assertEqual(learned['samples'], 1)
        self.assertIsNone(learned['comparison']['local_hour'])

    def test_only_cumulative_energy_meters_are_usable(self):
        meter = SimpleNamespace(state='1', attributes={'unit_of_measurement': 'kWh'}, last_updated=START)
        for kind in (None, 'measurement', 'total', 'total_increasing'):
            with self.subTest(kind=kind):
                meter.attributes['state_class'] = kind
                expected = (1., None) if kind in ('total', 'total_increasing') else None
                self.assertEqual(pv.read_meter(meter, START), expected)

    def test_hourly_meter_requires_timestamp_within_one_minute_of_boundary(self):
        end = START + timedelta(hours=1)
        now = end + timedelta(seconds=15)
        meter = SimpleNamespace(state='2', attributes=dict(unit_of_measurement='kWh', state_class='total'))
        for offset in (-540, -61, -60, 15, None):
            with self.subTest(offset=offset):
                meter.last_reported = end + timedelta(seconds=offset) if offset is not None else None
                history = {}
                pv.measure(history, START, 1., 4)
                pv.measure(history, now, pv.read_meter(meter, now), 4)
                self.assertEqual(bool(history.get('actual')), offset in (-60, 15))

    def test_learning_corrects_the_inverter_limited_baseline(self):
        base = {t: (4., 25) for t in pv.combine([(ROOF, weather())])}
        history = {}
        for hour in range(1, 10):
            at = START + timedelta(hours=hour)
            issue = at - timedelta(minutes=15)
            pv.freeze(history, pv.predict(base, history, issue, 2000), issue, [])
            pv.measure(history, at, hour * 1.5, 4)
        out = pv.predict(base, history, at, 2000)
        self.assertEqual(out['samples'], 8)
        self.assertLess(out['power'], 2000)
        self.assertAlmostEqual(out['power'], 2000 * out['factor'])

    def test_expired_history_is_removed_before_prediction(self):
        history = scored_day(START - timedelta(days=121))
        out = pv.predict(pv.combine([(ROOF, weather())]), history, START, 0)
        self.assertEqual((out['samples'], out['factor'], out['comparison']['hours']), (0, 1., 0))
        for period in ('hour', 'day', 'actual'):
            self.assertFalse(history[period])

    def test_meter_invalid_reset_gaps_and_spikes(self):
        meter = SimpleNamespace(state='1234', attributes={'unit_of_measurement':'Wh', 'state_class':'total'},
                                last_updated=START)
        self.assertAlmostEqual(pv.read_meter(meter, START)[0], 1.234)
        self.assertIsNone(pv.read_meter(meter, START+timedelta(hours=2)))
        meter.attributes['unit_of_measurement'] = 'W'
        self.assertIsNone(pv.read_meter(meter, START))
        for a,b,hours in [(8, 1, 1), (10, 20, 1), (10, 11, 2), (10, None, 1)]:
            log = {}
            pv.measure(log, START, a, 4)
            pv.measure(log, START+timedelta(hours=hours), b, 4)
            self.assertFalse(log.get('actual'))

    def test_intermediate_reset_or_unavailable_invalidates_hour(self):
        for mid in (0., None, 1.4):
            history = {}
            pv.measure(history, START, 1., 4)
            pv.measure(history, START + timedelta(minutes=15), 1.5, 4)
            pv.measure(history, START + timedelta(minutes=30), mid, 4)
            pv.measure(history, START + timedelta(hours=1), 2., 4)
            self.assertFalse(history.get('actual'))
            pv.measure(history, START + timedelta(hours=2), 3., 4)
            self.assertEqual(list(history['actual'].values()), [1.])

    def test_upward_learning_and_no_future_samples(self):
        base = pv.combine([(ROOF, weather())])
        history = {}
        issue = START + timedelta(minutes=45)
        pv.freeze(history, pv.predict(base, history, issue, 0), issue, [])
        pv.measure(history, START + timedelta(hours=1), 1., 4)
        pv.measure(history, START + timedelta(hours=2), 3.5, 4)
        self.assertEqual(pv.predict(base, history, START, 0)['factor'], 1.)
        self.assertGreater(pv.predict(base, history, START + timedelta(hours=2), 0)['factor'], 1.)

    def test_same_issue_hour_and_day_evaluation(self):
        base = pv.combine([(ROOF, weather(START-timedelta(days=1), 6))])
        history = {}
        for hour in range(25):
            at = START + timedelta(hours=hour)
            issue = at - timedelta(minutes=15)
            out = pv.predict(base, history, issue, 0)
            other = [(at + timedelta(hours=i), at + timedelta(hours=i+1), 1.5) for i in range(24)]
            pv.freeze(history, out, issue, other)
            pv.measure(history, at, hour*1.8, 4)
        out = pv.predict(base, history, at, 0)
        c = out['comparison']
        self.assertEqual((c['hours'], c['days']), (24, 1))
        self.assertAlmostEqual(c['local_hour'], 0)
        self.assertAlmostEqual(c['local_day'], 0)
        self.assertAlmostEqual(c['solcast_hour'], .3)
        self.assertAlmostEqual(c['solcast_day'], 7.2)

class SourceTest(unittest.IsolatedAsyncioTestCase):
    async def test_day_meter_learns_hourly_without_bridging_dates(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        meter = SimpleNamespace(attributes=dict(unit_of_measurement='Wh', state_class='total_increasing'))
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: meter if key == 'sensor.day' else None))
        source = SolarSource(hass, dict(pv_roofs=[ROOF], solar_daily_energy_sensor='sensor.day',
                                        solar_energy_sensor='sensor.all'))
        self.assertEqual(source.meter, 'sensor.all')
        self.assertFalse(source.daily)
        source = SolarSource(hass, dict(pv_roofs=[ROOF], solar_daily_energy_sensor='sensor.day'))
        source.store = AsyncMock()
        source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather())]))
        for minutes, wh in [(45, 0), (60, 1000), (120, 1900)]:
            meter.last_updated = START + timedelta(minutes=minutes)
            meter.state = str(wh)
            await source.update(meter.last_updated)
        self.assertEqual(source.result['samples'], 1)
        self.assertLess(source.result['factor'], 1.)
        self.assertEqual(list(source.log['actual'].values()), [.9])
        source.log = {}
        for hour, wh in [(23, 100), (24, 200), (25, 500)]:
            meter.last_updated = START + timedelta(hours=hour)
            meter.state = str(wh)
            await source.update(meter.last_updated)
        self.assertEqual(list(source.log['actual'].values()), [.3])


    async def test_pre_midnight_report_cannot_seed_next_day_meter(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        midnight = datetime(2026, 5, 1, tzinfo=ZoneInfo('Europe/Amsterdam'))
        meter = SimpleNamespace(attributes=dict(unit_of_measurement='kWh', state_class='total_increasing'))
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='Europe/Amsterdam'),
                               states=SimpleNamespace(get=lambda key: meter))
        for daily, offset in ((True, -10), (True, 0), (False, -10)):
            with self.subTest(daily=daily, report_seconds=offset):
                source = SolarSource(hass, dict(pv_roofs=[ROOF], solar_energy_sensor=None if daily else 'sensor.all',
                                                solar_daily_energy_sensor='sensor.day' if daily else None))
                source.store = AsyncMock()
                source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather(midnight))]))
                meter.last_reported = (midnight + timedelta(seconds=offset)).astimezone(timezone.utc)
                meter.state = '0.2'
                await source.update(midnight + timedelta(seconds=15))
                baseline = source.log['reading'][1]
                # No visible decrease reveals the daily reset between the two reports.
                meter.last_reported = (midnight + timedelta(hours=1)).astimezone(timezone.utc)
                meter.state = '0.5'
                await source.update(midnight + timedelta(hours=1, seconds=15))
                if daily and offset < 0:
                    self.assertFalse(source.log.get('actual'))
                    self.assertIsNone(baseline)
                else:
                    self.assertEqual(source.log['actual'], {str(int(midnight.timestamp())): .3})

    async def test_expired_restored_history_is_pruned_without_weather(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None))
        source = SolarSource(hass, dict(pv_roofs=[ROOF], solar_energy_sensor='sensor.pv'))
        source.restore({'signature': source.signature, 'history': scored_day(START - timedelta(days=121))})
        source.fetch = AsyncMock(side_effect=TimeoutError)
        source.store = AsyncMock()
        await source.update(START)
        saved = source.store.async_save.call_args.args[0]['history']
        for period in ('hour', 'day', 'actual'):
            self.assertFalse(saved[period])

    async def test_changing_either_solcast_entity_resets_only_paired_scores(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None))
        config = dict(pv_roofs=[ROOF], solar_energy_sensor='sensor.pv',
                      solcast_today_sensor='sensor.today', solcast_tomorrow_sensor='sensor.tomorrow')
        source = SolarSource(hass, config)
        source.log = scored_day(START - timedelta(days=1))
        source.log['hour'] = {t: [*row, .7] for t, row in source.log['hour'].items()}
        source.store = AsyncMock()
        source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather())]))
        await source.update(START)
        saved = json.dumps(source.store.async_save.call_args.args[0])
        for key in (None, 'solcast_today_sensor', 'solcast_tomorrow_sensor'):
            with self.subTest(changed=key):
                restored = SolarSource(hass, {**config, key: 'sensor.other'} if key else config)
                restored.restore(json.loads(saved))
                out = pv.predict(source.base, restored.log, START, 0, source.location)
                self.assertEqual(out['samples'], 1)
                self.assertEqual(out['factor'], source.result['factor'])
                self.assertEqual([row[4] for row in restored.log['hour'].values()], [.7])
                scores = out['comparison']
                self.assertEqual((scores['hours'], scores['days']), (0, 0) if key else (1, 1))

    async def test_source_persistence_cache_and_expiry(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None))
        config = dict(pv_primary=True, pv_limit=1500, pv_roofs=[ROOF], solar_energy_sensor='sensor.pv')
        source = SolarSource(hass, config)
        source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather())]))
        source.store = AsyncMock()
        now = START + timedelta(minutes=45)
        await source.update(now)
        self.assertEqual(source.current(now)['power'], 1500)
        self.assertEqual(len(source.windows(now)), 192)
        self.assertAlmostEqual(sum(w.forecast_kwh for w in source.windows(now)), 72.)
        saved = json.loads(json.dumps(source.store.async_save.call_args.args[0]))
        restored = SolarSource(hass, dict(config, pv_primary=False))
        restored.restore(saved)
        self.assertEqual(restored.log['hour'], source.log['hour'])
        moved = SolarSource(hass, dict(config, pv_roofs=[dict(ROOF, tilt=70)]))
        moved.restore(saved)
        self.assertEqual(moved.log, {})
        await source.update(now + timedelta(minutes=15))
        source.fetch.assert_awaited_once()
        source.fetch.side_effect = TimeoutError
        await source.update(now + timedelta(hours=2))
        self.assertIsNotNone(source.current(now + timedelta(hours=2)))
        await source.update(now + timedelta(hours=3))
        self.assertIsNone(source.current(now + timedelta(hours=3)))
        self.assertEqual(source.windows(now + timedelta(hours=3)), [])

    async def test_midnight_read_before_tick_uses_only_complete_fresh_cache(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None))
        tick = START + timedelta(hours=23, minutes=45, seconds=15)
        midnight = START + timedelta(days=1)
        for days in (3, 4):
            with self.subTest(days=days):
                source = SolarSource(hass, dict(pv_primary=True, pv_roofs=[ROOF], solar_energy_sensor='sensor.pv'))
                source.store = AsyncMock()
                source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather(days=days))]))
                await source.update(tick)
                self.assertIsNotNone(source.current(tick))
                frozen = json.dumps(source.log, sort_keys=True)
                windows = source.windows(midnight + timedelta(seconds=5))
                self.assertEqual(len(windows), 192 if days == 4 else 0)
                if windows:
                    self.assertEqual(windows[0].start, midnight)
                    self.assertIsNone(source.current(tick))
                self.assertEqual(json.dumps(source.log, sort_keys=True), frozen)
                source.fetch.assert_awaited_once()
                self.assertEqual(source.windows(tick + timedelta(hours=3)), [])

    async def test_weather_received_late_is_never_backdated(self):
        from unittest.mock import AsyncMock
        from custom_components.smart_energy_planner.solar_source import SolarSource
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None))
        source = SolarSource(hass, dict(pv_roofs=[ROOF], solar_energy_sensor='sensor.pv'))
        source.store = AsyncMock()
        source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather())]))
        source.clock = lambda: START + timedelta(days=1, seconds=4)
        await source.update(START + timedelta(days=1, seconds=-8))
        self.assertFalse(source.log.get('hour'))
        self.assertFalse(source.log.get('day'))
        self.assertIsNotNone(source.current(source.clock()))

    def test_reference_units_and_missing_values(self):
        from custom_components.smart_energy_planner.solar_source import reference
        rows = [dict(period_start=START.isoformat(), pv_estimate=2),
                dict(period_start=(START + timedelta(minutes=30)).isoformat(), pv_estimate=None)]
        state = SimpleNamespace(state='10', attributes={'detailedForecast': rows})
        self.assertEqual(reference(state), [(START, START + timedelta(minutes=30), 1.)])
        state.state = 'unavailable'
        self.assertEqual(reference(state), [])
