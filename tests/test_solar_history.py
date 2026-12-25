"""Recorder recovery must not manufacture forecasts or bridge meter faults."""
from datetime import datetime, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

from test_local_solar import pv, ROOF, START, weather
from custom_components.smart_energy_planner import solar_source as solar


T = int(START.timestamp())


def state(t, value, reset=None, **extra):
    attrs = dict(state_class='total', unit_of_measurement='Wh', last_reset=reset)
    attrs.update(extra)
    return SimpleNamespace(last_updated=datetime.fromtimestamp(t, timezone.utc),
                           state=str(value), attributes=attrs)


def stats(t=T, step=.1):
    return [dict(start=k, state=10 + (step if k >= t+1800 else 0),
                 sum=3 + (step if k >= t+1800 else 0), last_reset=None)
            for k in range(t-300, t+3600, 300)]


class HistoricalHours(unittest.TestCase):
    def setUp(self):
        self.events = [state(T-600, 10000), state(T+1810, 10100)]

    def recover(self, rows, events):
        return solar.recorded_hours(rows, events, [T], 4)

    def test_sparse_meter_and_confirmed_zero_not_silence(self):
        self.assertEqual(self.recover(stats(), self.events), {str(T): .1})
        self.assertEqual(self.recover(stats(T, 0), [self.events[0]]), {})
        self.assertEqual(self.recover(stats(T, 0), [state(T-7500, 10000), state(T+3900, 10100)]), {})
        for next_value in (0, 'unavailable'):
            self.assertEqual(self.recover(stats(T, 0), [self.events[0], state(T+3900, next_value)]), {})
        self.assertEqual(self.recover(stats(T, 0), [self.events[0], state(T+3900, 10100)]),
                         {str(T): 0})

    def test_hidden_reset_outage_and_missing_evidence(self):
        for bad in [state(T+900, v) for v in ('unavailable', 'unknown', 0, 'nan', 10200)] + [
                state(T+900, 10000, 'changed'), state(T+900, 10000, restored=True)]:
            with self.subTest(bad=bad):
                self.assertEqual(self.recover(stats(), [self.events[0], bad, self.events[1]]), {})
        for events in [[], self.events[1:], self.events[:1]]:
            self.assertEqual(self.recover(stats(), events), {})
        for rows in [stats()[1:], stats()[:-1], stats()+stats()[:1], stats()[:4]+stats()[5:]]:
            self.assertEqual(self.recover(rows, self.events), {})
        for field, value in [('sum', 4), ('sum', None), ('state', float('nan')), ('last_reset', 1)]:
            rows = stats()
            rows[5][field] = value
            self.assertEqual(self.recover(rows, self.events), {})
        self.assertEqual(self.recover(stats(T, 6), [self.events[0], state(T+1810, 16000)]), {})

    def test_do_not_mix_post_boundary_live_steps_with_strict_recorder_hours(self):
        rows = stats()
        for row in rows[1:]:
            row['state'] += .1
            row['sum'] += .1
        events = [state(T-300, 10000), state(T+5, 10100), state(T+1810, 10200)]
        self.assertEqual(self.recover(rows, events), {str(T): .2})
        # The previous live hour may already include the first 100 Wh.
        self.assertEqual(solar.recorded_hours(rows, events, [T], 4, {T}), {})
        # The following live hour may start after a 100 Wh step.
        events = self.events + [state(T+3605, 10200)]
        self.assertEqual(solar.recorded_hours(stats(), events, [T], 4, {T+3600}), {})
        # Repeated reports without a step are safe.
        events = self.events + [state(T+3605, 10100)]
        self.assertEqual(solar.recorded_hours(stats(), events, [T], 4, {T+3600}), {str(T): .1})

    def test_distinct_fall_back_hours(self):
        zone = ZoneInfo('Europe/Amsterdam')
        a, b = [int(datetime(2026, 10, 25, 2, fold=f, tzinfo=zone).timestamp()) for f in (0, 1)]
        rows = stats(a) + [dict(r, state=r['state']+.1, sum=r['sum']+.1) for r in stats(b, .2)[1:]]
        events = [state(a-300, 10000), state(a+1810, 10100), state(b+1810, 10300)]
        self.assertEqual(solar.recorded_hours(rows, events, [a, b], 4), {str(a): .1, str(b): .2})


class RecoveryFlow(unittest.IsolatedAsyncioTestCase):
    def source(self):
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None))
        source = solar.SolarSource(hass, dict(pv_roofs=[ROOF], solar_energy_sensor='sensor.pv'))
        source.fetch = AsyncMock(return_value=pv.combine([(ROOF, weather())]))
        source.store = AsyncMock()
        return source

    async def test_only_completed_frozen_hours_once_and_keep_live_measurements(self):
        source = self.source()
        now = START.replace(hour=3, minute=15)
        issued = {str(T+i*3600): [.2, 20, .15, None] for i in [0, 2, 3]}
        source.log = {'hour': issued.copy(), 'actual': {str(T+7200): .2}}
        with patch.object(solar, 'async_recorded_hours', return_value={str(T): .1}) as load:
            await source.update(now)
            self.assertEqual(list(load.call_args.args[2]), [T])
            self.assertEqual(source.log['hour'], issued)
            self.assertEqual(source.log['actual'], {str(T): .1, str(T+7200): .2})
            self.assertEqual(source.result['samples'], 2)
            self.assertAlmostEqual(source.result['mae'], .05)
            self.assertNotEqual(source.result['factor'], 1)
            self.assertGreater(source.result['reliability'], 0)
            restored = self.source()
            restored.restore(source.store.async_save.call_args.args[0])
            await restored.update(now)
            load.assert_awaited_once()
            self.assertEqual(restored.result['samples'], 2)

    async def test_protect_both_existing_and_still_open_live_boundaries(self):
        source = self.source()
        source.log = {'hour': {str(T): [.2, 20, .15, None]},
                      'actual': {str(T-3600): .1}, 'reading': [T+3600, 10.1]}
        with patch.object(solar, 'async_recorded_hours', return_value={}) as load:
            await source.recover(START.replace(hour=1, minute=15))
            self.assertTrue({T, T+3600}.issubset(load.call_args.args[5]))

    async def test_recorder_contract_and_timing(self):
        import sys
        from unittest.mock import Mock

        source = self.source()
        now = START.replace(hour=1, minute=15)
        source.log = {'hour': {str(T): [.2, 20, .15, None], str(T-8*86400): [.2, 20, .15, None]}}
        meter = 'sensor.pv'
        history = Mock()
        history.get_significant_states.return_value = {meter: [state(T-600, 10000), state(T+1810, 10100)]}
        stats_call = Mock(return_value={meter: stats()})
        executor = AsyncMock(side_effect=lambda job: job())
        recorder = SimpleNamespace(history=history, get_instance=lambda hass:
                                   SimpleNamespace(async_add_executor_job=executor))
        with patch.dict(sys.modules, {
                'homeassistant.components.recorder': recorder,
                'homeassistant.components.recorder.statistics': SimpleNamespace(statistics_during_period=stats_call)}):
            await source.update(now.replace(minute=0))
            executor.assert_not_called()
            await source.update(now)
            executor.assert_awaited_once()
            args = stats_call.call_args.args
            self.assertEqual((args[1].timestamp(), args[2].timestamp()), (T-300, T+3600))
            self.assertLess(history.get_significant_states.call_args.args[1].timestamp(), T-7200)
            self.assertEqual(args[3:], ({meter}, '5minute', {'energy': 'kWh'}, {'state', 'sum', 'last_reset'}))
            self.assertFalse(history.get_significant_states.call_args.kwargs['significant_changes_only'])
            self.assertEqual(source.log['actual'], {str(T): .1})

    async def test_training_hours_sensor(self):
        import test_sensor  # Install the suite's Home Assistant entity stubs.
        from custom_components.smart_energy_planner import household, sensor

        source = self.source()
        source.current = lambda now: {'samples': 7}
        source.hass.data = {sensor.DOMAIN+'_solar': {'entry': source}}
        entities = []
        with patch.object(household, 'async_setup_platform', new=AsyncMock()):
            await sensor.async_setup_entry(source.hass, SimpleNamespace(entry_id='entry'),
                                           lambda group, **kw: entities.extend(group))
        hours, = (entity for entity in entities if entity.key == 'samples')
        self.assertEqual((hours._attr_name, hours.native_value, hours._attr_native_unit_of_measurement),
                         ('Leeruren', 7, 'h'))

    async def test_recorder_failure_retry_and_no_daily_backfill(self):
        now = START.replace(hour=1, minute=15)
        source = self.source()
        source.log = {'hour': {str(T): [.03, 20, .04, None]}}
        with patch.object(solar, 'async_recorded_hours', side_effect=[RuntimeError(), {str(T): .1}]) as load:
            await source.update(now)
            self.assertIsNone(source.result['mae'])
            await source.update(now.replace(hour=2))
            self.assertAlmostEqual(source.result['mae'], .06)
            self.assertEqual(source.result['samples'], 0)
            source.log.pop('actual')
            source.daily = True
            await source.update(now.replace(hour=3))
            self.assertEqual(load.await_count, 2)
