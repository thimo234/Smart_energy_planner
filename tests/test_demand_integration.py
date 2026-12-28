"""The standalone predictor feeds battery planning without learning twice."""
import asyncio
from dataclasses import asdict
from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
import sys
from unittest.mock import patch, AsyncMock, Mock

from test_demand_forecast import fixtures
from test_battery_energy_accounting import replay_full_plan, coordinator
from custom_components.smart_energy_planner.demand_forecast import build_demand_forecast
from custom_components.smart_energy_planner.demand_coordinator import async_demand_result
from custom_components.smart_energy_planner import demand_coordinator
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from visualize_battery import plot_data


def demand_plan(*, inconsistent_meters=False):
    now, histories, prices, devices = fixtures()
    if inconsistent_meters:
        for entity, states in histories.items():
            if entity != 'house':
                for state in states:
                    state.state = str(float(state.state)*2)
    forecast, _, _ = build_demand_forecast(histories, devices, total_entity='house', now=now, prices=prices)
    data = dict(estimated_hourly_home_demand=forecast, upcoming_energy_price_windows=[
        dict(start=p.start.isoformat(), end=p.end.isoformat(), price=p.price, price_known=True) for p in prices],
        estimated_hourly_solar_forecast=[dict(start=p.start.isoformat(), end=p.end.isoformat(), estimated_kwh=0)
                                       for p in prices])
    with patch.object(Path, 'read_text', return_value=json.dumps(data)):
        _, _, result = replay_full_plan(timestamp=now.isoformat(), soc=60, discharging=True,
                                       isolated_cycles=True, external_demand=forecast, demand_margin=20)
    return now, forecast, result


class DemandIntegrationTest(unittest.TestCase):
    def test_price_signals_cache_only_history_for_the_same_household(self):
        from homeassistant.helpers import entity_registry as er
        now = fixtures()[0]
        entity = 'binary_sensor.cheap'
        attrs = dict(planner_kind='price_window', price_window_type='cheapest',
                     start=now.isoformat(), end=(now+timedelta(hours=1)).isoformat())
        sensor = SimpleNamespace(entity_id=entity, attributes=attrs, state='off')
        c = SimpleNamespace(hass=SimpleNamespace(states={entity: sensor}),
                            planner_entry=SimpleNamespace(parent=SimpleNamespace(entry_id='home')))
        async def load(fn):
            return fn()
        entry = SimpleNamespace(platform='smart_energy_planner', entity_id=entity)
        yesterday = now-timedelta(days=1)
        rows = [SimpleNamespace(last_updated=yesterday+timedelta(hours=h), state=v)
                for h, v in [(0, 'off'), (1, 'on'), (2, 'off')]]
        disk = {'binary_sensor.paused': {'2026-10-01': '0'*96}}

        class Store:
            def __init__(self, hass, version, key):
                fixture.assertEqual(key, 'smart_energy_planner.price_signals.home')

            async def async_load(self):
                return json.loads(json.dumps(disk))

            async def async_save(self, data):
                disk.update(data)

        fixture = self
        with (patch.object(demand_coordinator, 'Store', Store, create=True),
              patch.object(er, 'async_entries_for_config_entry', return_value=[entry], create=True) as lookup,
              patch.object(demand_coordinator, 'get_instance', return_value=SimpleNamespace(async_add_executor_job=load)),
              patch.object(demand_coordinator.history, 'get_significant_states', return_value={entity: rows}, create=True) as query):
            first = asyncio.run(demand_coordinator.async_price_signals(c, now))['cheap']
            attrs['start'] = (now+timedelta(minutes=15)).isoformat()
            second = asyncio.run(demand_coordinator.async_price_signals(c, now))['cheap']
            self.assertEqual(lookup.call_args.args[1], 'home')
            query.assert_called_once()
            # After a restart the Recorder may have purged the day; our copy remains.
            rows.clear()
            del c._price_signal_days
            restored = asyncio.run(demand_coordinator.async_price_signals(c, now))['cheap']
            self.assertEqual(restored[yesterday.date()], first[yesterday.date()])
            self.assertIn('binary_sensor.paused', disk)
            # Days older than four weeks disappear; an unreadable copy is not fatal.
            del c._price_signal_days
            later = now+timedelta(days=28)
            self.assertNotIn(yesterday.date(), asyncio.run(demand_coordinator.async_price_signals(c, later))['cheap'])
            disk[entity] = {'broken': '1'*96}
            del c._price_signal_days
            with self.assertLogs(demand_coordinator._LOGGER, 'WARNING'):
                asyncio.run(demand_coordinator.async_price_signals(c, now))
            self.assertEqual(disk[entity], {'broken': '1'*96})
        self.assertEqual(sum(first[yesterday.date()]), 4)
        self.assertEqual(sum(first[now.date()]), 4)
        self.assertEqual(sum(second[now.date()]), 3)

    def setUp(self):
        # A real registry always implements both async_get entry points.
        # Keep this module runnable independently of test_sensor's HA stubs.
        import types
        sys.modules.setdefault('homeassistant.helpers.entity_registry',
                               types.ModuleType('homeassistant.helpers.entity_registry'))
        from homeassistant.helpers import entity_registry
        registry = SimpleNamespace(async_get=lambda entity_id: None)
        lookup = patch.object(entity_registry, 'async_get', return_value=registry, create=True)
        lookup.start()
        self.addCleanup(lookup.stop)

    def test_primary_pv_supplies_battery_and_fails_closed(self):
        from custom_components.smart_energy_planner.battery_models import SolarWindow
        now = fixtures()[0]
        c = coordinator()
        c.config_entry = SimpleNamespace(entry_id='battery', options={}, data=dict(
            planner_kind='battery', demand_forecast_sensor='forecast', price_sensor='prices',
            solar_subentry_id='pv', solcast_today_sensor='sun', battery_soc_sensor='soc'))
        states = {'sun': SimpleNamespace(state='90', attributes={}),
                  'soc': SimpleNamespace(state='65', attributes={})}
        c.hass = SimpleNamespace(states=SimpleNamespace(get=states.get, async_all=lambda: []))
        c._schedule_source_error_retry = Mock()
        c._cancel_source_error_retry = Mock()
        source = SimpleNamespace(primary=True, subentry_id='pv', current=Mock(return_value=None), windows=Mock())
        c.shared_sources = SimpleNamespace(solar=source)
        with patch.object(c._async_update_data.__globals__['dt_util'], 'now', return_value=now):
            result = asyncio.run(c._async_update_data())
            self.assertEqual(result.status, 'waiting_for_solar_forecast', result.source_errors)
            self.assertFalse(result.planned_battery_mode_windows)
            source.current.return_value = dict(today=1.5, tomorrow=2.)
            source.windows.return_value = [SolarWindow(now, now+timedelta(minutes=15), 1.5, None, None)]
            result = asyncio.run(c._async_update_data())
            self.assertEqual(result.source_status['local_solar'], 'ok')
            self.assertNotIn('solcast_today_sensor', result.source_status)
            self.assertAlmostEqual(sum(r['estimated_kwh'] for r in result.estimated_hourly_solar_forecast), 1.5)
            source.subentry_id = 'replacement'
            result = asyncio.run(c._async_update_data())
            self.assertEqual(result.status, 'waiting_for_solar_forecast')
            self.assertFalse(result.planned_battery_mode_windows)

    def test_waiting_forecast_preserves_other_live_sources_without_commands(self):
        now, _, prices, _=fixtures()
        c=coordinator()
        c.config_entry=SimpleNamespace(entry_id='battery',options={},data=dict(
            planner_kind='battery',demand_forecast_sensor='forecast',price_sensor='prices',
            solcast_today_sensor='sun',battery_soc_sensor='soc',battery_capacity_kwh=10,
            battery_min_soc_percent=20))
        states={'forecast':SimpleNamespace(state='unknown',attributes={}),
                'soc':SimpleNamespace(state='65',attributes={}),
                'sun':SimpleNamespace(state='2',attributes={'detailedHourly':[
                    dict(period_start=(now+timedelta(hours=12)).isoformat(),pv_estimate=2)]}),
                'prices':SimpleNamespace(state='.4',attributes={'raw_today':[
                    dict(start=p.start.isoformat(),end=p.end.isoformat(),value=p.price) for p in prices]})}
        c.hass=SimpleNamespace(states=SimpleNamespace(get=states.get,async_all=lambda:[]))
        c._schedule_source_error_retry=Mock()
        c._cancel_source_error_retry=Mock()
        c._async_get_average_daily_usage=AsyncMock(side_effect=AssertionError('must not learn on wait'))
        with patch.object(c._async_update_data.__globals__['dt_util'],'now',return_value=now):
            result=asyncio.run(c._async_update_data())
        self.assertEqual(result.status,'waiting_for_demand_forecast',result.source_errors)
        self.assertEqual(result.battery_soc_percent,65)
        self.assertEqual(result.battery_total_energy_kwh,6.5)
        self.assertEqual(result.current_price,.4)
        self.assertTrue(result.upcoming_energy_price_windows)
        self.assertTrue(result.estimated_hourly_solar_forecast)
        self.assertFalse(result.estimated_hourly_home_demand)
        self.assertFalse(result.planned_battery_mode_windows)
        c._async_get_average_daily_usage.assert_not_called()

    def test_recorder_statistics_query_requests_hourly_reset_adjusted_kwh(self):
        now, _, _, _=fixtures()
        query=Mock(return_value={'sensor.meter':[]})
        with patch.dict(sys.modules, {'homeassistant.components.recorder.statistics':
                                     SimpleNamespace(statistics_during_period=query)}):
            result=demand_coordinator.load_hourly_statistics('hass',['sensor.meter'],now)
        query.assert_called_once_with('hass',now-timedelta(days=28,hours=1),now,
                                      {'sensor.meter'},'hour',{'energy':'kWh'},{'sum'})
        self.assertEqual(result,{'sensor.meter':[]})

    def test_ready_battery_uses_local_quarters_not_solcast(self):
        from custom_components.smart_energy_planner.battery_models import SolarWindow
        now = fixtures()[0]
        windows = [SolarWindow(now + timedelta(minutes=15*i), now + timedelta(minutes=15*(i+1)),
                               .25 if 48 <= i < 52 else 0, None, None) for i in range(192)]
        local = SimpleNamespace(primary=True, subentry_id='pv', current=lambda at: dict(today=1., tomorrow=0.),
                                windows=lambda at: windows)
        result = self._run_external_forecast(local)
        self.assertIn(result.status, ('ready', 'ready_with_warnings'), result.source_errors)
        self.assertEqual(result.source_status['local_solar'], 'ok')
        self.assertAlmostEqual(sum(r['estimated_kwh'] for r in result.estimated_hourly_solar_forecast), 1.)

    def test_comparison_only_does_not_replace_solcast(self):
        local = SimpleNamespace(primary=False, current=Mock(), windows=Mock())
        result = self._run_external_forecast(local)
        self.assertNotIn('local_solar', result.source_status)
        self.assertEqual(result.source_status['solcast_today_sensor'], 'ok')
        local.current.assert_not_called()
        local.windows.assert_not_called()

    def test_selected_forecast_skips_internal_learning_in_coordinator(self):
        self._run_external_forecast()

    def test_strategy_retains_morning_prices_for_both_cards(self):
        midnight = fixtures()[0]
        result = self._run_external_forecast(elapsed_hours=15)
        prices = {p['start']: p['price'] for p in result.upcoming_energy_price_windows if p['price_known']}
        self.assertEqual(prices.get(midnight.isoformat()), .4)
        self.assertEqual(prices.get((midnight + timedelta(hours=11)).isoformat()), .1)
        self.assertEqual(prices.get((midnight + timedelta(hours=16)).isoformat()), .4)

    def test_rolling_card_keeps_only_recent_known_prices_across_midnight(self):
        from custom_components.smart_energy_planner.price_models import PlannerWindow
        midnight, _, prices, _ = fixtures()
        c = coordinator()
        def previous(hour, known=True):
            return PlannerWindow(midnight + timedelta(hours=hour), midnight + timedelta(hours=hour+1), -.08, known)
        prior = c._serialize_card_prices(
            [previous(-25), previous(-2, False), previous(-1), previous(0)],
            now=midnight - timedelta(minutes=15), horizon_end=midnight + timedelta(hours=1))
        rows = c._serialize_card_prices(prices, now=midnight + timedelta(minutes=7),
                                        horizon_end=midnight + timedelta(hours=1))
        self.assertEqual(rows[:-1], [prior[-2]])
        self.assertEqual(rows[-1]['price'], .4)

    def test_midnight_prices_survive_waiting_for_soc_without_replaying_plan(self):
        now, c, states = self._external_forecast_coordinator(elapsed_hours=23.75)
        raw = states['prices'].attributes['raw_today']
        states['prices'].attributes['raw_today'] = raw[:24]

        def refresh(at):
            with patch.object(c._async_update_data.__globals__['dt_util'], 'now', return_value=at):
                c.data = asyncio.run(c._async_update_data())
            return c.data

        ready = refresh(now)
        self.assertIn(ready.status, ('ready', 'ready_with_warnings'), ready.source_errors)
        self.assertTrue(ready.upcoming_energy_price_windows)
        states['prices'].attributes['raw_today'] = raw[24:48]
        states['soc'].state = 'unavailable'
        waiting = refresh(now + timedelta(minutes=16))
        self.assertEqual(waiting.status, 'waiting_for_battery_soc', waiting.source_errors)
        self.assertFalse(waiting.planned_battery_mode_windows)
        self.assertFalse(waiting.estimated_hourly_home_demand)

        states['soc'].state = '60'
        recovered = refresh(now + timedelta(minutes=22))
        self.assertIn(recovered.status, ('ready', 'ready_with_warnings'), recovered.source_errors)
        prices = {p['start']: p['price'] for p in recovered.upcoming_energy_price_windows if p['price_known']}
        self.assertEqual(prices.get(raw[23]['start']), raw[23]['value'])
        self.assertEqual(prices.get(raw[24]['start']), raw[24]['value'])

    def _external_forecast_coordinator(self, local=None, *, elapsed_hours=0):
        now, histories, prices, devices = fixtures()
        now += timedelta(hours=elapsed_hours)
        forecast, _, _ = build_demand_forecast(histories, devices, total_entity='house', now=now, prices=prices)
        c=coordinator()
        c.config_entry=SimpleNamespace(entry_id='battery', options={}, data=dict(
            planner_kind='battery', price_sensor='prices', battery_soc_sensor='soc',
            demand_forecast_sensor='forecast', total_energy_sensor='house', battery_enabled=True))
        states={'forecast':SimpleNamespace(state='13.8',attributes=dict(forecast_version=1,
            forecast_generated_at=now.isoformat(), unit_of_measurement='kWh', estimated_hourly_home_demand=forecast)),
            'soc':SimpleNamespace(state='60',attributes={}),
            'prices':SimpleNamespace(state='.4',attributes={'raw_today':[
                dict(start=p.start.isoformat(),end=p.end.isoformat(),value=p.price) for p in prices]})}
        c.hass=SimpleNamespace(data={},states=SimpleNamespace(get=states.get,async_all=lambda:[]))
        if local:
            c.config_entry.data['solcast_today_sensor'] = 'sun'
            if local.primary:
                c.config_entry.data['solar_subentry_id'] = 'pv'
            states['sun'] = SimpleNamespace(state='90', attributes={})
            c.shared_sources = SimpleNamespace(solar=local)
        c._start_background_battery_search=Mock()
        c._schedule_source_error_retry=Mock()
        c._cancel_source_error_retry=Mock()
        c._async_persist_runtime_state=AsyncMock()
        c._async_get_average_daily_usage=AsyncMock(side_effect=AssertionError('internal learning called'))
        return now, c, states

    def _run_external_forecast(self, local=None, *, elapsed_hours=0):
        now, c, _ = self._external_forecast_coordinator(local, elapsed_hours=elapsed_hours)
        ns=c._async_update_data.__globals__
        with patch.object(ns['dt_util'],'now',return_value=now), patch.dict(ns, {
            'build_hourly_home_demand_forecast':Mock(side_effect=AssertionError('internal forecast called')),
            'align_price_responsive_demand_to_cheap_hours':Mock(side_effect=AssertionError('demand shifted twice'))}):
            result=asyncio.run(c._async_update_data())
        self.assertNotEqual(result.status,'planner_runtime_error',result.source_errors)
        self.assertEqual(result.source_status['demand_forecast_sensor'],'ok')
        c._async_get_average_daily_usage.assert_not_called()
        return result

    def test_external_intervals_ignore_removed_demand_margin(self):
        now, forecast, result = demand_plan()
        self.assertEqual(result.source_status['demand_forecast_sensor'], 'ok')
        for source, actual in zip(forecast, result.estimated_hourly_home_demand):
            self.assertEqual(source['start'], actual['start'])
            self.assertEqual(source['end'], actual['end'])
            self.assertAlmostEqual(actual['estimated_kwh'], source['estimated_kwh'], places=3)
        snapshot = asdict(result)
        snapshot.update(battery_capacity_kwh=10, battery_min_soc_percent=20)
        trace = plot_data(snapshot, 3, 3, 'Independent forecast')['soc']
        self.assertGreaterEqual(min(v for _,v in trace),19.95)
        self.assertLessEqual(max(v for _,v in trace),100.05)

    def test_missing_selected_forecast_waits_instead_of_zero_demand(self):
        c = coordinator()
        c.config_entry = SimpleNamespace(entry_id='battery', data={'demand_forecast_sensor':'sensor.missing'}, options={})
        c.hass = SimpleNamespace(states=SimpleNamespace(get=lambda entity: None, async_all=lambda: []))
        c._schedule_source_error_retry=Mock()
        c._cancel_source_error_retry=Mock()
        stop = Mock()
        c._background_battery_job = stop
        c._background_battery_proposal = ('stale',)
        c._published_battery_recipe = ('stale',)
        now = fixtures()[0]
        c.data = SimpleNamespace(planned_battery_mode_windows=[dict(mode='laden_van_net',
            start=(now + timedelta(hours=1)).isoformat(), end=(now + timedelta(hours=2)).isoformat())])
        with patch.object(c._async_update_data.__globals__['dt_util'],'now',return_value=now), \
                self.assertLogs('custom_components.smart_energy_planner.coordinator', level='INFO') as logs:
            result = asyncio.run(c._async_update_data())
        self.assertTrue(any('changed command laden_van_net' in msg and 'waiting_for_demand_forecast' in msg
                            for msg in logs.output), logs.output)
        self.assertEqual(result.status, 'waiting_for_demand_forecast')
        self.assertFalse(result.planned_battery_mode_windows)
        self.assertTrue(any('forecast_unavailable' in e for e in result.source_errors))
        self.assertIsNone(result.battery_soc_percent)
        stop.set.assert_called_once_with()

        self.assertIsNone(c._background_battery_proposal)
        self.assertIsNone(c._published_battery_recipe)

    def test_device_only_loads_signals_and_runs_replay_off_loop(self):
        now, histories, _, _ = fixtures()
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'demand_devices': [{'entity_id': 'dish'}]}, options={})
        async def load(job):
            return job()
        executor = AsyncMock(side_effect=load)
        c.hass = SimpleNamespace(states=SimpleNamespace(get=lambda entity: histories[entity][-1]),
                                 async_add_executor_job=executor)
        with patch.object(demand_coordinator, 'get_instance', return_value=SimpleNamespace(async_add_executor_job=load)), \
             patch.object(demand_coordinator, 'load_hourly_statistics', return_value={}), \
             patch.object(demand_coordinator.history, 'get_significant_states', return_value=histories, create=True), \
             patch.object(demand_coordinator, 'async_price_signals', return_value={'cheap': {}}) as signals:
            result = asyncio.run(async_demand_result(c, now))
        signals.assert_awaited_once_with(c, now)
        executor.assert_awaited_once()
        info = result.demand_accuracy['dish']['price_response']
        self.assertEqual(info['status'], 'insufficient_signal')

    def test_recorder_refreshes_on_completed_hour_boundary(self):
        now,histories,_,devices=fixtures()
        now=now+timedelta(minutes=50)
        c=coordinator()
        c.config_entry=SimpleNamespace(data={'demand_devices':devices,'total_energy_sensor':'house'},options={})
        c.hass=SimpleNamespace(states=SimpleNamespace(get=lambda entity:histories[entity][-1]))
        async def load(job):
            return job()
        with patch.object(demand_coordinator,'get_instance',return_value=SimpleNamespace(async_add_executor_job=load)), \
             patch.object(demand_coordinator,'load_hourly_statistics',return_value={}), \
             patch.object(demand_coordinator.history,'get_significant_states',return_value=histories,create=True) as query:
            asyncio.run(async_demand_result(c,now))
            asyncio.run(async_demand_result(c,now+timedelta(minutes=15)))
            self.assertEqual(query.call_count,2)

    def test_legacy_temperature_sensor_is_never_read(self):
        now = fixtures()[0]
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'temperature_history_sensor': 'sensor.old'}, options={})
        c.hass = SimpleNamespace(states=Mock(get=Mock(return_value=None)))
        query = Mock(return_value={})

        async def run(job):
            return job()

        with patch.object(demand_coordinator, 'get_instance', return_value=SimpleNamespace(async_add_executor_job=run)), \
             patch.object(demand_coordinator.history, 'get_significant_states', return_value={}, create=True) as recorder, \
             patch.dict(sys.modules, {'homeassistant.components.recorder.statistics':
                 SimpleNamespace(statistics_during_period=query)}):
            for weather in (None, 'weather.test'):
                c.config_entry.data['weather_entity'] = weather
                observed, _, sources = asyncio.run(demand_coordinator.async_weather_inputs(c, now))
                query.assert_not_called()
                self.assertEqual(observed, {})
                self.assertNotIn('temperature_history_sensor', sources)
                self.assertNotIn('temperature_statistics', sources)
        self.assertEqual(recorder.call_args.args[3], ['weather.test'])
        self.assertTrue(all(call.args == ('weather.test',) for call in c.hass.states.get.call_args_list))

    def test_completed_observations_override_overlapping_provider_forecast(self):
        now = fixtures()[0].replace(hour=10, minute=30)
        start = now.replace(hour=0, minute=0)
        observed = {start+timedelta(hours=h): 5 for h in range(10)}
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'weather_entity':'weather.test',
            'outdoor_temperature_sensor':'sensor.temp'}, options={})
        states = {'weather.test':SimpleNamespace(state='sunny', last_updated=now, attributes={
            'supported_features':2, 'temperature_unit':'°C', 'temperature':8}),
            'sensor.temp':SimpleNamespace(state='50', attributes={'unit_of_measurement':'°F'})}
        service = AsyncMock(return_value={'weather.test':{'forecast':[
            {'datetime':(start+timedelta(hours=h)).isoformat(),'temperature':20}
            for h in range(24) if h != 10]}})
        c.hass = SimpleNamespace(states=SimpleNamespace(get=states.get),
                                 services=SimpleNamespace(async_call=service))
        rows = [SimpleNamespace(last_updated=start+h*timedelta(hours=1), state='sunny',
                                attributes={'temperature': 5, 'temperature_unit': '°C'})
                for h in range(11)]

        async def run(job):
            return job()

        self.enterContext(patch.object(demand_coordinator, 'get_instance',
                                       return_value=SimpleNamespace(async_add_executor_job=run)))
        self.enterContext(patch.object(demand_coordinator.history, 'get_significant_states',
                                       return_value={'weather.test': rows}, create=True))
        history, combined, sources = asyncio.run(demand_coordinator.async_weather_inputs(c,now))
        self.assertEqual(history, observed)
        self.assertEqual(combined[start], 5)
        self.assertEqual(combined[start+timedelta(hours=10)], 8)
        self.assertEqual(len(combined), 24)
        self.assertNotIn(start+timedelta(hours=10), history)
        self.assertEqual(sources['current_hour'], 'weather_entity')
        # A missing completed hour must not be fabricated from current weather.
        rows.pop()
        del c._demand_temperature_cache
        _, combined, _ = asyncio.run(demand_coordinator.async_weather_inputs(c,now))
        self.assertNotIn(start+timedelta(hours=9), combined)

    def test_optional_weather_read_only_service_and_failure_fallback(self):
        now,histories,_,devices=fixtures()
        c=coordinator()
        c.config_entry=SimpleNamespace(data={'demand_devices':devices,'total_energy_sensor':'house',
            'weather_entity':'weather.test','outdoor_temperature_sensor':'sensor.temp'},options={})
        states={e:v[-1] for e,v in histories.items()}
        states['weather.test']=SimpleNamespace(state='cloudy',attributes={'temperature_unit':'°F','supported_features':3})
        states['sensor.temp']=SimpleNamespace(state='50',attributes={'unit_of_measurement':'°F'})
        service=AsyncMock(return_value={'weather.test':{'forecast':[{'datetime':now.isoformat(),'temperature':50}]}})
        c.hass=SimpleNamespace(states=SimpleNamespace(get=states.get),services=SimpleNamespace(async_call=service))
        async def load(job):
            return job()
        with patch.object(demand_coordinator,'get_instance',return_value=SimpleNamespace(async_add_executor_job=load)), \
             patch.object(demand_coordinator,'load_hourly_statistics',return_value={}), \
             patch.object(demand_coordinator.history,'get_significant_states',return_value=histories,create=True):
            result=asyncio.run(async_demand_result(c,now))
            service.assert_awaited_once_with('weather','get_forecasts',
                {'entity_id':'weather.test','type':'hourly'},blocking=True,return_response=True)
            self.assertEqual(result.demand_weather_sources['forecast'],'ok')
            self.assertTrue(result.demand_accuracy)
            service.side_effect=RuntimeError('provider down')
            fallback=asyncio.run(async_demand_result(c,now+timedelta(hours=1)))
            self.assertTrue(fallback.estimated_hourly_home_demand)
            self.assertEqual(fallback.demand_weather_sources['forecast'],'unavailable: RuntimeError')

    def test_optional_weather_bad_sources_do_not_block_ready_forecast(self):
        now,histories,_,devices=fixtures()
        for state,attrs,expected in [('unknown',{},'unavailable'),
                ('sunny',{'supported_features':None},'hourly_not_supported'),
                ('sunny',{'supported_features':1},'hourly_not_supported'),
                ('sunny',{'supported_features':2,'temperature_unit':'K'},'invalid_or_empty')]:
            with self.subTest(expected=expected):
                c=coordinator()
                c.config_entry=SimpleNamespace(data={'demand_devices':devices,'total_energy_sensor':'house',
                    'weather_entity':'weather.bad'},options={})
                states={e:v[-1] for e,v in histories.items()}
                states['weather.bad']=SimpleNamespace(state=state,attributes=attrs)
                service=AsyncMock(return_value={'weather.bad':{'forecast':[{'datetime':now.isoformat(),'temperature':10}]}})
                c.hass=SimpleNamespace(states=SimpleNamespace(get=states.get),services=SimpleNamespace(async_call=service))
                async def load(job):
                    return job()
                with patch.object(demand_coordinator,'get_instance',return_value=SimpleNamespace(async_add_executor_job=load)), \
                     patch.object(demand_coordinator,'load_hourly_statistics',return_value={}), \
                     patch.object(demand_coordinator.history,'get_significant_states',return_value=histories,create=True):
                    result=asyncio.run(async_demand_result(c,now))
                self.assertTrue(result.estimated_hourly_home_demand)
                self.assertEqual(result.demand_weather_sources['forecast'],expected)
                self.assertEqual(result.status, 'ready_with_warnings')
                self.assertEqual(result.source_status['weather_entity'], expected)
                self.assertTrue(any('weather_entity' in e for e in result.source_errors))
                if expected != 'invalid_or_empty':
                    service.assert_not_awaited()

    def test_optional_recorder_error_cause_survives_same_hour_cache(self):
        now = fixtures()[0]
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'weather_entity':'weather.test'}, options={})
        c.hass = SimpleNamespace(states=SimpleNamespace(get=lambda entity: None))
        async def load(job):
            return job()
        with patch.object(demand_coordinator, 'get_instance', return_value=SimpleNamespace(async_add_executor_job=load)), \
             patch.object(demand_coordinator.history, 'get_significant_states', side_effect=RuntimeError('private recorder cause'), create=True):
            first = asyncio.run(demand_coordinator.async_weather_inputs(c, now))[2]
            again = asyncio.run(demand_coordinator.async_weather_inputs(c, now+timedelta(minutes=1)))[2]
        self.assertEqual(first['history'], 'unavailable: RuntimeError')
        self.assertEqual(again['history'], first['history'])
        self.assertNotIn('private', json.dumps(again))

    def test_weather_history_uses_recorder_attributes(self):
        now = fixtures()[0].replace(minute=0, second=0, microsecond=0)
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'weather_entity':'weather.test'}, options={})
        state = SimpleNamespace(state='cloudy', attributes={'temperature':50, 'temperature_unit':'°F'})
        c.hass = SimpleNamespace(states=SimpleNamespace(get=lambda entity: state))
        rows = [SimpleNamespace(**vars(state), last_updated=now-timedelta(hours=h))
                for h in range(24, -1, -1)]
        async def load(job):
            return job()
        with patch.object(demand_coordinator,'get_instance',return_value=SimpleNamespace(async_add_executor_job=load)),              patch.object(demand_coordinator.history,'get_significant_states',return_value={'weather.test':rows},create=True) as recorder:
            observed, _, sources = asyncio.run(demand_coordinator.async_weather_inputs(c, now))
        self.assertEqual(recorder.call_args.args[3], ['weather.test'])
        self.assertFalse(recorder.call_args.kwargs['no_attributes'])
        self.assertEqual(sources['history'], 'ok')
        self.assertEqual(len(observed),24)
        self.assertEqual(set(observed.values()), {10})

    def test_predictor_uses_recorder_and_caches_history(self):
        now, histories, prices, devices = fixtures()
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'demand_devices':devices, 'total_energy_sensor':'house'}, options={})
        c.hass = SimpleNamespace(states=SimpleNamespace(get=lambda entity: histories[entity][-1]))
        async def load(job):
            return job()
        with patch.object(demand_coordinator, 'get_instance', return_value=SimpleNamespace(async_add_executor_job=load)), \
             patch.object(demand_coordinator, 'load_hourly_statistics', return_value={}), \
             patch.object(demand_coordinator.history, 'get_significant_states', return_value=histories, create=True) as query:
            first = asyncio.run(async_demand_result(c, now))
            again = asyncio.run(async_demand_result(c, now+timedelta(minutes=15)))
            self.assertEqual(query.call_count,1)
        self.assertEqual(first.status, 'ready')
        self.assertEqual(first.estimated_total_home_demand_kwh,13.8)
        self.assertEqual(len(again.estimated_hourly_home_demand),288)


class HomeUseTest(unittest.TestCase):
    def test_grid_charging_is_not_home_use(self):
        from custom_components.smart_energy_planner.demand_coordinator import home_use_rows
        rows = lambda *sums: [{'start': i * 3600., 'sum': s} for i, s in enumerate(sums)]
        balance = {'in': 1, 'out': -1, 'pv': 1, 'ch': -1, 'dis': 1}
        statistics = {'in': rows(0, 4, 5), 'out': rows(0, 0, 0), 'pv': rows(0, 0, 0), 'ch': rows(0, 3, 3), 'dis': rows(0, 0, 1)}
        self.assertEqual([r['sum'] for r in home_use_rows(statistics, balance)], [0, 1, 3])
        self.assertEqual(home_use_rows({**statistics, 'ch': []}, balance), [])
        self.assertEqual(home_use_rows(statistics, {}), [])
