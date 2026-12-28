"""Execute full flow/lifecycle modules against explicit HA 2026.10-shaped doubles.

These are contract tests, not a replacement for an installed-HA integration run.
"""
import importlib.util
from enum import StrEnum
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, Mock, patch

from test_household import entry, sub
from test_support import install_package_stub
install_package_stub()
from custom_components.smart_energy_planner.const import DOMAIN, SHARED_SOURCE_KEYS
from custom_components.smart_energy_planner.const import RUNTIME_STATE
from custom_components.smart_energy_planner.household import async_setup_platform

ROOT = Path(__file__).resolve().parents[1] / 'custom_components/smart_energy_planner'

class SensorClass(StrEnum):
    ENERGY = 'energy'
    BATTERY = 'battery'

class EnergyUnit(StrEnum):
    KILO_WATT_HOUR = 'kWh'


UNSET = object()


class Marker:
    def __init__(self, schema, default=UNSET, description=None):
        self.schema, self.default, self.description = schema, default, description


class Schema:
    def __init__(self, schema):
        self.schema = schema


class Selector:
    def __init__(self, config=None, **kwargs):
        self.config = config if config is not None else kwargs


class Flow:
    def __init_subclass__(cls, **kwargs):
        pass

    @property
    def _subentry_type(self):
        return self.handler[1]

    def _get_entry(self):
        return self.hass.config_entries.async_get_entry(self.handler[0])

    def _get_reconfigure_subentry(self):
        return self._get_entry().subentries[self.context['subentry_id']]

    def async_show_form(self, **kwargs):
        return {'type': 'form', **kwargs}

    def async_abort(self, **kwargs):
        return {'type': 'abort', **kwargs}

    def async_create_entry(self, **kwargs):
        return {'type': 'create_entry', **kwargs}

    def async_update_and_abort(self, parent, child, **kwargs):
        for key, value in kwargs.items():
            setattr(child, key, value)
        return {'type': 'abort', 'reason': 'reconfigure_successful'}


def module(name, **attrs):
    obj = ModuleType(name)
    obj.__dict__.update(attrs)
    return obj


def load_flow():
    selectors = module('homeassistant.helpers.selector')
    selectors.__getattr__ = lambda name: Selector
    selectors.NumberSelectorMode = NS(BOX='box', SLIDER='slider')
    selectors.SelectSelectorMode = NS(DROPDOWN='dropdown')
    doubles = {
        'voluptuous': module('voluptuous', Schema=Schema, Required=Marker, Optional=Marker),
        'homeassistant.components.sensor': module('sensor', SensorDeviceClass=SensorClass),
        'homeassistant.config_entries': module('entries', ConfigFlow=Flow, OptionsFlow=Flow,
                                                ConfigFlowResult=dict, ConfigSubentryFlow=Flow),
        'homeassistant.const': module('const', UnitOfEnergy=EnergyUnit),
        'homeassistant.core': module('core', HomeAssistant=object),
        'homeassistant.helpers': module('helpers', selector=selectors),
        'homeassistant.helpers.selector': selectors,
    }
    with patch.dict(sys.modules, doubles):
        spec = importlib.util.spec_from_file_location(
            'custom_components.smart_energy_planner._flow_contract_test', ROOT / 'config_flow.py')
        obj = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(obj)
    return obj


class FlowContractTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.module = load_flow()
        self.home = entry(price_sensor='sensor.price', total_energy_sensor='sensor.house',
                          solcast_today_sensor='sensor.sun')
        self.home.add_update_listener = Mock()
        self.old = entry('old', 'battery', price_sensor='sensor.price',
                         total_energy_sensor='sensor.house', solcast_today_sensor='sensor.sun',
                         battery_capacity_kwh=10, battery_soc_sensor='sensor.soc')
        states = [NS(entity_id='sensor.house', state='100', attributes={
            'unit_of_measurement': 'kWh', 'state_class': 'total_increasing', 'device_class': 'energy'}),
            NS(entity_id='sensor.sun', state='10', attributes={'detailedForecast': [
                dict(period_start='2026-05-01T10:00:00+00:00', pv_estimate=2)]})]
        self.hass = NS(states=NS(async_all=lambda *a: states,
            get=lambda key: next((s for s in states if s.entity_id == key), None)),
            config_entries=NS(async_entries=lambda domain: [self.home, self.old],
                async_get_entry=lambda identity: self.home if identity == 'home' else self.old,
                async_update_entry=Mock(),
                async_update_subentry=Mock(side_effect=lambda p, s, **kw: s.__dict__.update(kw))))

    def flow(self, kind='battery'):
        flow = self.module.PlannerSubentryFlow()
        flow.hass, flow.handler, flow.context = self.hass, ('home', kind), {}
        return flow

    async def test_add_labels_and_solar_form(self):
        import json
        for name in ('strings.json', 'translations/en.json', 'translations/nl.json'):
            texts = json.loads((ROOT / name).read_text())
            solar = texts['config_subentries']['solar']
            self.assertTrue(texts['config']['initiate_flow']['user'].strip())
            self.assertTrue(solar['initiate_flow']['user'].strip())
            self.assertTrue(solar['step']['user']['title'].strip())
            fields = solar['step']['configure']['data']
            self.assertTrue(fields['solar_energy_sensor'].strip())
            self.assertNotIn('solar_daily_energy_sensor', fields)
            if name.endswith('nl.json'):
                self.assertEqual(solar['initiate_flow']['user'], 'Zonneprognose toevoegen')
                self.assertIn('dakvlakken', fields['pv_count'].lower())
                self.assertIn('oost', solar['step']['configure']['data_description']['pv_count'])
                self.assertEqual(texts['config_subentries']['energy_forecast']['entry_type'], 'Energievoorspelling')
                self.assertIn('totale zonne', fields['solar_energy_sensor'].lower())
            self.assertNotIn('solcast', json.dumps(solar).lower())
        form = await self.flow('solar').async_step_user()
        keys = {k.schema for k in form['data_schema'].schema}
        self.assertNotIn('solar_daily_energy_sensor', keys)
        self.assertIn('solar_energy_sensor', keys)
        self.assertFalse(any('solcast' in k for k in keys))
        count = next(v for k, v in form['data_schema'].schema.items() if k.schema == 'pv_count')
        self.assertEqual(count.config.config['unit_of_measurement'], 'dakvlakken')

    def add_meter(self, entity, **attributes):
        attrs = dict(self.hass.states.get('sensor.house').attributes, **attributes)
        self.hass.states.async_all('sensor').append(NS(entity_id=entity, state='50', attributes=attrs))

    async def test_solar_picker_and_submit_require_total_production(self):
        from custom_components.smart_energy_planner.household import household_overview
        flow = self.flow('solar')
        self.add_meter('sensor.pv_total')
        self.add_meter('sensor.inverter_1', friendly_name='Totale zonneopbrengst', unit_of_measurement='Wh')
        invalid = ['sensor.house', 'sensor.solar_today', 'sensor.pv_export', 'sensor.pv_verbruik',
                   'sensor.solar_forecast', 'sensor.zonneenergie_dag', 'sensor.pv_battery_charge']
        for entity in invalid[1:]:
            self.add_meter(entity)
        self.add_meter('sensor.pv_output', last_period='40')
        self.add_meter('sensor.solar_power', unit_of_measurement='W')
        self.add_meter('sensor.solar_energy', state_class='measurement')
        form = await flow.async_step_user()
        field = next(v for k, v in form['data_schema'].schema.items() if k.schema == 'solar_energy_sensor')
        self.assertEqual({v.config['value'] for v in field.config.config['options']},
                         {'sensor.pv_total', 'sensor.inverter_1'})
        data = dict(planner_name='Dak', pv_count=1)
        for entity in [None, *invalid, 'sensor.pv_output', 'sensor.solar_power', 'sensor.solar_energy']:
            result = await flow.async_step_configure(dict(data, solar_energy_sensor=entity,
                                                          solar_daily_energy_sensor='sensor.solar_today'))
            self.assertEqual(result['errors'], {'base': 'unsupported_energy_meter'}, entity)
        result = await flow.async_step_configure(dict(data, solar_energy_sensor='sensor.pv_total',
            solar_daily_energy_sensor='sensor.solar_today', solcast_today_sensor='sensor.sun'))
        self.assertEqual(result['step_id'], 'roof')
        result = await flow.async_step_roof(dict(panels=10, wp=400, tilt=30, orientation=180))
        self.assertNotIn('solcast_today_sensor', result['data'])
        self.assertNotIn('solar_daily_energy_sensor', result['data'])
        self.home.subentries['pv'] = sub('pv', 'solar', **result['data'])
        self.assertEqual(household_overview(self.home).data['solar_energy_sensor'], 'sensor.pv_total')

    async def test_solar_compound_names_in_picker_and_submit(self):
        valid = ['sensor.solaredge_lifetime_energy', 'sensor.solarnet_total', 'sensor.zonneopbrengst_totaal']
        invalid = ['sensor.pv_zelfverbruik', 'sensor.pv_netteruglevering', 'sensor.pv_netexport',
                   'sensor.solar_energy_last_24h', 'sensor.solartoday', 'sensor.pv_etmaal',
                   'sensor.zonneopbrengstvandaag', 'sensor.solar_selfconsumption']
        for entity in valid + invalid:
            self.add_meter(entity)
        self.add_meter('sensor.pv_2', friendly_name='Solar energy last 24 hours')
        invalid.append('sensor.pv_2')
        form = await self.flow('solar').async_step_user()
        field = next(v for k, v in form['data_schema'].schema.items() if k.schema == 'solar_energy_sensor')
        with self.subTest(step='picker'):
            self.assertEqual({v.config['value'] for v in field.config.config['options']}, set(valid))
        for entity in valid + invalid:
            with self.subTest(step='submit', entity=entity):
                result = await self.flow('solar').async_step_configure(
                    dict(planner_name='Dak', pv_count=1, solar_energy_sensor=entity))
                if entity in valid:
                    self.assertEqual(result['step_id'], 'roof')
                else:
                    self.assertEqual(result.get('errors'), {'base': 'unsupported_energy_meter'})

    async def test_optional_tomorrow_can_be_cleared(self):
        for submitted in ({}, {'solcast_tomorrow_sensor': ''}):
            battery = sub('a', 'battery', solcast_today_sensor='sensor.sun', solcast_tomorrow_sensor='sensor.sun')
            self.home.subentries['a'] = battery
            flow = self.flow()
            flow.context = {'subentry_id': 'a'}
            form = await flow.async_step_reconfigure()
            key = next(k for k in form['data_schema'].schema if k.schema == 'solcast_tomorrow_sensor')
            self.assertIs(key.default, UNSET)
            self.assertEqual(key.description['suggested_value'], 'sensor.sun')
            await flow.async_step_configure(dict(planner_name='Battery', total_energy_sensor='sensor.house',
                                                 solar_forecast='sensor.sun', **submitted))
            self.assertNotIn('solcast_tomorrow_sensor', battery.data)

    async def test_device_meter_only_allows_its_own_offline_selection(self):
        data = dict(planner_name='Dak', solar_energy_sensor='sensor.pv', pv_count=1)
        self.home.subentries['pv'] = sub('pv', 'solar', **data)
        self.hass.states.async_all('sensor').append(NS(entity_id='sensor.pv', state='unavailable',
            attributes=dict(unit_of_measurement='kWh', state_class='total')))
        flow = self.flow('solar')
        flow.context = {'subentry_id':'pv'}
        form = await flow.async_step_reconfigure()
        fields = form['data_schema'].schema
        field = next(v for k, v in fields.items() if k.schema == 'solar_energy_sensor')
        self.assertIn('sensor.pv', [v.config['value'] for v in field.config.config['options']])
        for invalid in ('sensor.missing', 'sensor.sun', None):
            result = await flow.async_step_configure(dict(data, solar_energy_sensor=invalid))
            self.assertTrue(result['errors'])
        self.assertEqual((await flow.async_step_configure(data))['step_id'], 'roof')
        await flow.async_step_roof(dict(panels=10, wp=400, tilt=90, orientation=180))
        self.assertEqual(self.home.subentries['pv'].data['solar_energy_sensor'], 'sensor.pv')
        self.assertEqual((await self.flow('solar').async_step_user())['type'], 'abort')

    async def test_pv_meter_selector_closed_without_cumulative_meters(self):
        self.hass.states.get('sensor.house').attributes['state_class'] = 'measurement'
        flow = self.flow('solar')
        form = await flow.async_step_user()
        field = next(v for k, v in form['data_schema'].schema.items() if k.schema == 'solar_energy_sensor')
        self.assertEqual(field.config.config.get('options'), [])
        self.assertIs(field.config.config.get('custom_value'), False)
        result = await flow.async_step_configure(dict(planner_name='Dak', solar_energy_sensor='sensor.house', pv_count=1))
        self.assertEqual(result['errors']['base'], 'unsupported_energy_meter')

    async def test_closed_picker_rejects_missing_or_invalid_replacement(self):
        states = self.hass.states.async_all('sensor')
        states.pop()
        states.extend([NS(entity_id='sensor.renamed', state='10', attributes={'quarters': []}),
                       NS(entity_id='sensor.estimate', state='10', attributes={'estimate': -1}),
                       NS(entity_id='sensor.empty', state='10', attributes={'detailedHourly': [{}]})])
        flow = self.flow()
        form = await flow.async_step_configure()
        field = next(v for k, v in form['data_schema'].schema.items() if k.schema == 'solar_forecast')
        self.assertEqual(field.config.config.get('options'), [])
        self.assertIs(field.config.config.get('custom_value'), False)
        for entity in ('local:deleted', 'sensor.renamed', 'sensor.estimate', 'sensor.empty', 'sensor.sun', None):
            result = await flow.async_step_configure(dict(total_energy_sensor='sensor.house', solar_forecast=entity))
            self.assertEqual(result['errors'], {'base': 'solar_source_required'})

    async def test_new_battery_checks_forecast_but_unrelated_edits_keep_existing_source(self):
        data = dict(planner_name='Battery', total_energy_sensor='sensor.house', solar_forecast='sensor.sun')
        sun = self.hass.states.get('sensor.sun')
        sun.attributes['detailedHourly'] = sun.attributes.pop('detailedForecast')
        self.assertEqual((await self.flow().async_step_configure(data))['type'], 'create_entry')
        sun.state = 'unavailable'
        self.assertIn('errors', await self.flow().async_step_configure(data))
        self.home.subentries['a'] = sub('a', 'battery', solcast_today_sensor='sensor.sun')
        flow = self.flow()
        flow.context = {'subentry_id':'a'}
        result = await flow.async_step_reconfigure(data)
        self.assertEqual(result['reason'], 'reconfigure_successful')
    async def test_daily_estimate_is_for_planning_not_hourly_comparison(self):
        from custom_components.smart_energy_planner.solar_source import reference
        sun = self.hass.states.get('sensor.sun')
        sun.attributes.clear()
        for value in (0, '10.5', -1, 'nan', 'inf', None, 'broken', True):
            with self.subTest(value=value):
                sun.attributes['estimate'] = value
                self.assertEqual(reference(sun), [])
                self.assertEqual('sensor.sun' in self.module._filter_solcast_sensors(self.hass),
                                 value in (0, '10.5'))
        sun.attributes['estimate'] = '10.5'
        result = await self.flow().async_step_configure(dict(
            planner_name='Battery', total_energy_sensor='sensor.house', solar_forecast='sensor.sun'))
        self.assertEqual(result['type'], 'create_entry')
        sun.state = 'unavailable'
        self.assertNotIn('sensor.sun', self.module._filter_solcast_sensors(self.hass))

    async def test_new_adoption_without_a_solar_source_still_requires_one(self):
        self.home.options = self.old.options = dict(solcast_today_sensor=None)
        flow = self.flow()
        await flow.async_step_user({'legacy_entry_id': 'old'})
        result = await flow.async_step_adopt({'confirm': True})
        self.assertEqual(result.get('errors'), {'base': 'solar_source_required'})

    async def test_adopting_battery_cannot_bypass_solar_validation(self):
        self.home.options = self.old.options = dict(solcast_today_sensor='sensor.house')
        flow = self.flow()
        await flow.async_step_user({'legacy_entry_id': 'old'})
        result = await flow.async_step_adopt({'confirm': True})
        self.assertEqual(result.get('errors'), {'base': 'solar_source_required'})

    async def test_solcast_edit_keeps_migrated_generation_meter(self):
        battery = sub('b', planner_name='B', total_energy_sensor='sensor.house',
                      solar_energy_sensor='sensor.pv', solcast_today_sensor='sensor.sun')
        self.home.subentries['b'] = battery
        flow = self.flow()
        flow.context = {'subentry_id': 'b'}
        await flow.async_step_reconfigure()
        result = await flow.async_step_configure(dict(planner_name='B', total_energy_sensor='sensor.house',
                                                      solar_forecast='sensor.sun'))
        self.assertEqual(result['reason'], 'reconfigure_successful')
        self.assertEqual(battery.data.get('solar_energy_sensor'), 'sensor.pv')

    async def test_two_roofs_and_independent_battery_choices(self):
        flow = self.flow('solar')
        self.add_meter('sensor.pv_total')
        result = await flow.async_step_configure(dict(planner_name='Dak', solar_energy_sensor='sensor.pv_total',
                                                       pv_count=2, pv_limit=3000))
        for angle in (90, 270):
            self.assertEqual(result['step_id'], 'roof')
            result = await flow.async_step_roof(dict(panels=10, wp=400, tilt=30, orientation=angle))
        self.assertEqual([r['orientation'] for r in result['data']['pv_roofs']], [90, 270])
        device = sub('pv', 'solar', **result['data'])
        device.title = result['title']
        self.home.subentries['pv'] = device
        form = await self.flow().async_step_configure()
        field = next(v for k, v in form['data_schema'].schema.items() if k.schema == 'solar_forecast')
        self.assertEqual({v.config['value'] for v in field.config.config['options']}, {'local:pv', 'sensor.sun'})
        for key, choice in [('a', 'local:pv'), ('b', 'sensor.sun')]:
            result = await self.flow().async_step_configure(dict(planner_name=key, total_energy_sensor='sensor.house',
                solar_forecast=choice, solcast_tomorrow_sensor='sensor.sun'))
            self.home.subentries[key] = sub(key, **result['data'])
        from custom_components.smart_energy_planner.household import planner_bindings
        a, b = planner_bindings(self.home)
        self.assertEqual(a.data['solar_subentry_id'], 'pv')
        self.assertNotIn('solcast_tomorrow_sensor', a.data)
        self.assertNotIn('solcast_today_sensor', a.data)
        self.assertEqual(a.data['solar_energy_sensor'], 'sensor.pv_total')
        self.assertEqual(b.data['solcast_today_sensor'], 'sensor.sun')
        self.assertNotIn('solar_subentry_id', b.data)
        self.assertEqual(b.data.get('solar_energy_sensor'), 'sensor.pv_total')
        self.home.subentries.pop('pv')
        self.assertEqual(a.data['solar_subentry_id'], 'pv')
        self.assertNotIn('solcast_today_sensor', a.data)

    async def test_meter_only_creation_and_edit_preserve_unavailable_devices(self):
        flow = self.module.SmartEnergyPlannerConfigFlow()
        flow.hass = self.hass
        self.add_meter('sensor.dish')
        self.add_meter('sensor.pump')
        meters = ['sensor.dish', 'sensor.pump']
        data = dict(planner_name='House', home_consumption_energy_sensor='sensor.house',
                    demand_energy_sensors=meters)
        result = await flow.async_step_user(data)
        self.assertEqual(result['type'], 'create_entry')
        self.assertEqual(result['data']['demand_devices'], [dict(entity_id=m) for m in meters])
        self.home.data.update(demand_devices=[dict(entity_id='sensor.missing', timing='fixed',
                                                   start_time='04:00')], temperature_history_sensor='sensor.temp')
        options = self.module.SmartEnergyPlannerOptionsFlow()
        options.hass, options.config_entry = self.hass, self.home
        form = await options.async_step_init()
        meter = next(k for k in form['data_schema'].schema if k.schema == 'demand_energy_sensors')
        self.assertEqual(meter.default, ['sensor.missing'])
        updated = ['sensor.missing', 'sensor.pump']
        saved = await options.async_step_init({**data, 'demand_energy_sensors': updated})
        self.assertEqual(saved['data']['demand_devices'], [dict(entity_id=m) for m in updated])
        self.assertNotIn('temperature_history_sensor', saved['data'])

    def test_translations_have_no_manual_device_steps_or_temperature_sensor(self):
        import json
        for name in ('strings.json', 'translations/en.json', 'translations/nl.json'):
            texts = json.loads((ROOT / name).read_text())
            for field in ('device_schedule', 'timing', 'weekdays', 'shiftable_fraction',
                          'offset_hours', 'temperature_history_sensor'):
                self.assertFalse(f'"{field}":' in json.dumps(texts), (name, field))

    async def test_household_create_and_options_share_the_same_source_schema(self):
        flow = self.module.SmartEnergyPlannerConfigFlow()
        flow.hass = self.hass
        form = await flow.async_step_user()
        keys = {key.schema for key in form['data_schema'].schema}
        self.assertEqual(keys, (set(SHARED_SOURCE_KEYS) - {'total_energy_sensor'}) | {'planner_name', 'demand_energy_sensors', 'home_consumption_energy_sensor',
            'price_window_duration_hours', 'price_window_whole_hour_start'})
        result = await flow.async_step_user({'planner_name': 'House', 'price_sensor': 'sensor.price',
                                            'home_consumption_energy_sensor': 'sensor.house'})
        self.assertEqual(result['data']['total_energy_sensor'], 'sensor.house')
        self.assertEqual(result['data']['planner_kind'], 'household')
        self.assertEqual(set(flow.async_get_supported_subentry_types(self.home)), {'battery','price_window','solar'})
        self.assertEqual(flow.async_get_supported_subentry_types(self.old), {})
        options = self.module.SmartEnergyPlannerOptionsFlow()
        options.hass, options.config_entry = self.hass, self.home
        form = await options.async_step_init()
        self.assertEqual(keys, {key.schema for key in form['data_schema'].schema})
        saved = await options.async_step_init({'planner_name': 'Renamed', 'price_sensor': 'sensor.other',
                                                'home_consumption_energy_sensor': 'sensor.house'})
        self.hass.config_entries.async_update_entry.assert_called_once_with(
            self.home, title='Renamed', options=saved['data'])
        self.assertEqual(saved['data']['total_energy_sensor'], 'sensor.house')
        self.assertEqual(saved['data']['price_sensor'], 'sensor.other')

    async def test_household_options_can_clear_optional_sources_from_initial_data(self):
        self.home.data['export_price_sensor'] = 'sensor.export'
        self.home.data.update(total_energy_sensor='sensor.house', home_consumption_energy_sensor=None)
        options = self.module.SmartEnergyPlannerOptionsFlow()
        options.hass, options.config_entry = self.hass, self.home
        form = await options.async_step_init()
        meter = next(k for k in form['data_schema'].schema if k.schema == 'home_consumption_energy_sensor')
        self.assertEqual(meter.description['suggested_value'], 'sensor.house')
        result = await options.async_step_init({'planner_name': 'House', 'price_sensor': 'sensor.price'})
        self.assertIsNone(result['data']['total_energy_sensor'])
        self.assertIsNone(result['data']['home_consumption_energy_sensor'])
        self.home.options = result['data']
        from custom_components.smart_energy_planner.household import merged_data
        self.assertIsNone(merged_data(self.home)['export_price_sensor'])

    async def test_battery_forms_do_not_require_inverter_feedback_or_dc_settings(self):
        retired = {'battery_grid_cutoff_mode', 'battery_home_cutoff_mode',
                   'battery_running_status_sensor', 'battery_dc_charge_limit_kw',
                   'battery_dc_discharge_limit_kw', 'battery_fault_sensor'}
        flow = self.flow()
        new = await flow.async_step_user({'legacy_entry_id': 'new'})
        self.old.options = dict.fromkeys(retired, 'legacy')
        opts = self.module.SmartEnergyPlannerOptionsFlow()
        opts.hass, opts.config_entry = self.hass, self.old
        existing = await opts.async_step_init()
        for form in (new, existing):
            fields = {m.schema for m in form['data_schema'].schema}
            self.assertFalse(fields & retired, fields & retired)
            self.assertIn('battery_soc_sensor', fields)
            self.assertIn('battery_apx_control', fields)

    def test_household_retains_control_choice_until_form_save(self):
        from custom_components.smart_energy_planner.household import child_data
        from custom_components.smart_energy_planner.const import battery_control_limits
        for charge, expected in ((4., (4., 6.)), (0., None)):
            with self.subTest(charge=charge):
                legacy = dict(battery_dc_charge_limit_kw=charge, battery_dc_discharge_limit_kw=6.,
                              battery_fault_sensor='sensor.fault', battery_home_cutoff_mode='select.mode')
                child = child_data(legacy)
                self.assertEqual(battery_control_limits(child), expected)
                self.assertNotIn('battery_fault_sensor', child)
                saved = self.module._merge_options_data(child, {'battery_apx_control': bool(expected)},
                                                       planner_kind='battery')
                self.assertFalse(set(legacy) & set(saved))
                self.assertEqual(battery_control_limits(saved), (6., 6.) if expected else None)
    async def test_all_child_forms_exclude_shared_sources(self):
        for kind in ('battery','price_window','demand'):
            flow = self.flow(kind)
            result = await flow.async_step_user({'legacy_entry_id': 'new'})
            keys = {key.schema for key in result['data_schema'].schema}
            self.assertFalse(keys & SHARED_SOURCE_KEYS, keys)
            self.assertIn('planner_name', keys)

    async def test_new_price_child_and_edit_preserve_policy_without_shared_copies(self):
        flow = self.flow('price_window')
        result = await flow.async_step_configure({'planner_name': 'Five hours',
            'price_window_duration_hours': 5, 'price_sensor': 'stale'})
        self.assertEqual(result['type'], 'create_entry')
        self.assertEqual(result['data']['price_window_duration_hours'], 5)
        self.assertNotIn('price_sensor', result['data'])
        self.home.subentries['a'] = sub('a', 'price_window', **result['data'])
        flow = self.flow('price_window')
        flow.context = {'subentry_id': 'a'}
        await flow.async_step_reconfigure()
        await flow.async_step_members({'member_id': 'a', 'action': 'edit'})
        result = await flow.async_step_configure({'planner_name': 'Three hours', 'price_window_duration_hours': 3})
        self.assertEqual(result['reason'], 'reconfigure_successful')
        self.assertEqual(self.home.subentries['a'].data['_price_window_planners']['a']['price_window_duration_hours'], 3)

    async def test_adoption_requires_explicit_confirmation_and_blocks_source_conflicts(self):
        flow = self.flow()
        result = await flow.async_step_user({'legacy_entry_id': 'old'})
        self.assertEqual(result['step_id'], 'adopt')
        self.assertEqual((await flow.async_step_adopt({'confirm': False}))['type'], 'form')
        self.old.options['price_sensor'] = 'sensor.other'
        result = await flow.async_step_adopt({'confirm': True})
        self.assertEqual(result['reason'], 'shared_source_conflict')
        self.assertIn('price_sensor', result['description_placeholders']['sources'])
        self.old.options.clear()
        result = await flow.async_step_adopt({'confirm': True})
        self.assertEqual(result['data']['_legacy_entry_id'], 'old')
        self.assertNotIn('price_sensor', result['data'])
        self.hass.config_entries.async_update_entry.assert_not_called()

    async def test_reconfigure_pre_selector_demand_child_keeps_its_meter(self):
        self.add_meter('sensor.pump')
        child = sub('a', 'demand', demand_devices=[dict(entity_id='sensor.pump', timing='fixed')])
        self.home.subentries['a'] = child
        flow = self.flow('demand')
        flow.context = {'subentry_id': 'a'}
        form = await flow.async_step_reconfigure()
        meter = next(k for k in form['data_schema'].schema if k.schema == 'demand_energy_sensors')
        self.assertEqual(meter.default, ['sensor.pump'])
        result = await flow.async_step_configure(dict(planner_name='Test', demand_energy_sensors=meter.default))
        self.assertEqual(result['reason'], 'reconfigure_successful')
        self.assertEqual(child.data['demand_devices'], [dict(entity_id='sensor.pump')])

    async def test_demand_child_uses_shared_total_without_a_device_wizard(self):
        flow = self.flow('demand')
        result = await flow.async_step_configure({'planner_name': 'Consumption', 'demand_energy_sensors': []})
        self.assertEqual(result['type'], 'create_entry')
        self.assertEqual(result['data']['demand_devices'], [])
        self.assertNotIn('total_energy_sensor', result['data'])

    async def test_edited_battery_keeps_adoption_identity_and_rejects_self_forecast(self):
        child = sub('a', _legacy_entry_id='old', battery_capacity_kwh=10)
        self.home.subentries['a'] = child
        flow = self.flow()
        flow.context = {'subentry_id': 'a'}
        await flow.async_step_reconfigure()
        record = NS(unique_id='old_battery_strategy')
        registry = module('homeassistant.helpers.entity_registry', async_get=lambda hass: NS(async_get=lambda entity: record))
        helpers = module('homeassistant.helpers', entity_registry=registry)
        with patch.dict(sys.modules, {'homeassistant.helpers': helpers, 'homeassistant.helpers.entity_registry': registry}):
            rejected = await flow.async_step_configure({'planner_name': 'Battery', 'demand_forecast_sensor': 'sensor.own'})
        self.assertEqual(rejected['errors']['base'], 'self_forecast')
        result = await flow.async_step_configure({'planner_name': 'Battery', 'battery_capacity_kwh': 12, 'solar_forecast': 'sensor.sun'})
        self.assertEqual(result['reason'], 'reconfigure_successful')
        self.assertEqual(child.data['_legacy_entry_id'], 'old')
        self.assertEqual(child.data['battery_capacity_kwh'], 12)


FEEDBACK_MODULE = 'custom_components.smart_energy_planner.plan_feedback'


def load_feedback():
    storage = {}

    class Store:
        def __init__(self, hass, version, key):
            self.key = key

        async def async_load(self):
            return storage.get(self.key)

        async def async_save(self, data):
            storage[self.key] = data

    spec = importlib.util.spec_from_file_location(FEEDBACK_MODULE, ROOT / 'plan_feedback.py')
    assert spec is not None and spec.loader is not None
    feedback = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {'homeassistant.helpers.storage': module('storage', Store=Store)}):
        spec.loader.exec_module(feedback)
    return feedback, storage


class PlatformContractTest(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def load_buttons(feedback):

        class CoordinatorEntity:
            def __init__(self, coordinator):
                self.coordinator = coordinator

        doubles = {
            'homeassistant.components.button': module('button', ButtonEntity=object),
            FEEDBACK_MODULE: feedback,
            'homeassistant.helpers.update_coordinator': module('update_coordinator', CoordinatorEntity=CoordinatorEntity),
            'homeassistant.exceptions': module('exceptions', HomeAssistantError=RuntimeError),
        }
        spec = importlib.util.spec_from_file_location(
            'custom_components.smart_energy_planner.button', ROOT / 'button.py')
        assert spec is not None and spec.loader is not None
        obj = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, doubles):
            spec.loader.exec_module(obj)
        return obj

    async def test_approval_is_saved_and_next_plan_refreshes_without_rejecting(self):
        feedback, storage = load_feedback()
        buttons = self.load_buttons(feedback)
        home = entry()
        home.subentries = {'hour': sub('hour'), 'quarter': sub('quarter'),
                           'price': sub('price', 'price_window')}
        def coordinator(resolution, kind='battery'):
            return NS(_config={'planner_kind': kind}, async_request_refresh=AsyncMock(),
                      data=NS(price_resolution=resolution, battery_soc_percent=20,
                              planned_battery_mode_windows=[{'mode': 'idle'}],
                              upcoming_energy_price_windows=[{'price': 0.38}],
                              battery_planner_engine='v2', battery_planner_engine_reason='ok'))
        hour, quarter = coordinator('hourly'), coordinator('quarterly')
        children = {'hour': hour, 'quarter': quarter, 'price': coordinator('hourly', 'price_window')}
        hass = NS(data={DOMAIN: {'home': children, **children}})
        for identity in ('hour', 'quarter'):
            child = children[identity]
            child._plan_feedback = feedback.PlanFeedback(hass, identity, child)
            await child._plan_feedback.async_load()
        add = Mock()
        await buttons.async_setup_entry(hass, home, add)
        self.assertEqual({c.kwargs['config_subentry_id'] for c in add.call_args_list}, {'hour', 'quarter'})
        self.assertEqual(add.call_count, 2)
        good, bad, release = next(c.args[0] for c in add.call_args_list if c.kwargs['config_subentry_id'] == 'hour')
        self.assertEqual([good._attr_translation_key, bad._attr_translation_key], ['approve_plan', 'reject_plan'])
        hour.confirm_home_remainder = Mock(return_value=False)
        with self.assertRaises(RuntimeError):
            await release.async_press()
        self.assertEqual(release._attr_translation_key, 'release_remainder')
        await good.async_press()
        hour.async_request_refresh.assert_not_awaited()
        self.assertFalse(getattr(hour, '_manual_battery_refresh_pending', False))
        def refresh():
            records = next(iter(storage.values()))['records']
            self.assertEqual([r['vote'] for r in records], ['approved'])
            self.assertTrue(hour._manual_battery_refresh_pending)
            hour.data.planned_battery_mode_windows[0]['mode'] = 'grid_charge'
        hour.async_request_refresh.side_effect = refresh
        await bad.async_press()
        hour.async_request_refresh.assert_awaited_once()
        quarter.async_request_refresh.assert_not_awaited()
        self.assertFalse(getattr(quarter, '_manual_battery_refresh_pending', False))
        records = next(iter(storage.values()))['records']
        self.assertEqual(records[-1]['plan']['planned_battery_mode_windows'], [{'mode': 'idle'}])
        self.assertEqual(records[-1]['plan']['price_resolution'], 'hourly')

    async def test_feedback_survives_entity_reload_and_keeps_bounded_history(self):
        feedback, storage = load_feedback()
        buttons = self.load_buttons(feedback)
        planner = entry('legacy', 'battery')
        coordinator = NS(_config={}, data=NS(battery_planner_engine='v2'), async_request_refresh=AsyncMock())
        hass = NS(data={DOMAIN: {'legacy': coordinator}})
        coordinator._plan_feedback = feedback.PlanFeedback(hass, 'legacy', coordinator)
        await coordinator._plan_feedback.async_load()
        add = Mock()
        await buttons.async_setup_entry(hass, planner, add)
        good, _, release = add.call_args.args[0]
        await good.async_press()
        await buttons.async_setup_entry(hass, planner, add)
        new_good, _, _ = add.call_args.args[0]
        self.assertEqual(good._attr_unique_id, new_good._attr_unique_id)
        for _ in range(feedback.FEEDBACK_LIMIT + 1):
            await new_good.async_press()
        records = next(iter(storage.values()))['records']
        self.assertEqual(len(records), feedback.FEEDBACK_LIMIT)
        self.assertTrue(all(r['vote'] == 'approved' for r in records))
        coordinator.async_request_refresh.assert_not_awaited()
        coordinator.confirm_home_remainder = Mock(return_value=True)
        await release.async_press()
        coordinator.async_request_refresh.assert_awaited_once()

    async def test_no_vote_or_refresh_without_a_published_plan(self):
        store_module, storage = load_feedback()
        coordinator = NS(data=None, async_request_refresh=AsyncMock())
        feedback = store_module.PlanFeedback(NS(), 'hour', coordinator)
        with self.assertRaisesRegex(RuntimeError, 'No battery plan'):
            await feedback.async_vote(reject=True)
        self.assertEqual(storage, {})
        coordinator.async_request_refresh.assert_not_awaited()

    async def test_parent_cannot_register_another_coordinators_identity(self):
        home = entry()
        home.subentries = {'a': sub('a')}
        hass = NS(data={DOMAIN: {'home': {'a': object()}, 'a': object()}})
        setup, add = AsyncMock(), Mock()
        await async_setup_platform(hass, home, add, setup)
        setup.assert_not_awaited()
        add.assert_not_called()

    async def test_one_child_platform_failure_does_not_skip_other_children(self):
        home = entry()
        home.subentries = {'a': sub('a'), 'b': sub('b')}
        children = {'a': object(), 'b': object()}
        hass = NS(data={DOMAIN: {'home': children, **children}})
        add = Mock()
        async def setup(hass, binding, add):
            if binding.entry_id == 'a':
                raise ValueError('invalid entity')
            add(['b'])
        with self.assertLogs('custom_components.smart_energy_planner.household', 'ERROR'):
            await async_setup_platform(hass, home, add, setup)
        add.assert_called_once_with(['b'], config_subentry_id='b')

    async def test_add_registration_and_remove_keep_subentry_ownership(self):
        home = entry()
        home.subentries = {'a': sub('a'), 'b': sub('b', 'price_window'), 'bad': sub('bad')}
        children = {'a': object(), 'b': object()}
        hass = NS(data={DOMAIN: {'home': children, **children}})
        add = Mock()
        async def setup(hass, binding, register):
            register([binding.entry_id])
        await async_setup_platform(hass, home, add, setup)
        self.assertEqual([c.kwargs for c in add.call_args_list],
                         [{'config_subentry_id': 'a'}, {'config_subentry_id': 'b'}])
        del home.subentries['a']
        add.reset_mock()
        await async_setup_platform(hass, home, add, setup)
        add.assert_called_once_with(['b'], config_subentry_id='b')


class CoordinatorDouble:
    def __init__(self, hass, binding):
        if binding.entry_id == 'broken':
            raise ValueError('one child has invalid configuration')
        self.config_entry = getattr(binding, 'parent', binding)
        self.planner_entry = binding
        self.data = None
        self.source_entities = set()
        self.async_request_refresh = AsyncMock()
        self._cancel_source_error_retry = Mock(return_value=None)
        self._cancel_background_battery_search = Mock(return_value=None)
        self.async_shutdown = AsyncMock()

    async def async_refresh(self):
        if self.planner_entry.entry_id != 'unready':
            self.data = NS(source_errors=[])


def load_runtime(feedback=None):
    if feedback is None:
        feedback, _ = load_feedback()
    events = module('events', async_call_later=Mock(return_value=Mock(return_value=None)),
        async_track_state_change_event=Mock(return_value=Mock(return_value=None)),
        async_track_time_interval=Mock(return_value=Mock(return_value=None)))
    dr = module('dr', async_get=lambda hass: NS(devices={}, async_get_or_create=Mock()))
    er = module('er', async_get=lambda hass: NS(entities={}))
    helpers = module('helpers', device_registry=dr, entity_registry=er)
    doubles = {
        'homeassistant.components.http': module('http', StaticPathConfig=Mock()),
        'homeassistant.config_entries': module('entries', ConfigEntry=object, ConfigEntryNotReady=RuntimeError,
            ConfigSubentry=lambda **kw: NS(subentry_id='overview', **kw)),
        'homeassistant.const': module('const', EVENT_HOMEASSISTANT_STARTED='started',
                                     STATE_UNKNOWN='unknown', STATE_UNAVAILABLE='unavailable',
                                     Platform=NS(SENSOR='sensor', BINARY_SENSOR='binary_sensor', BUTTON='button')),
        'homeassistant.core': module('core', CoreState=NS(running='running'), Event=object,
            EventStateChangedData=object, HomeAssistant=object, callback=lambda func: func),
        'homeassistant.helpers': helpers,
        'homeassistant.helpers.event': events,
        'homeassistant.helpers.storage': module('storage',
            Store=Mock(return_value=Mock(async_load=AsyncMock(return_value=None)))),
        'custom_components.smart_energy_planner.button': None,  # platform is not loaded during setup
        FEEDBACK_MODULE: feedback,
        'custom_components.smart_energy_planner.coordinator': module('coordinator',
            SmartEnergyPlannerCoordinator=CoordinatorDouble),
    }
    spec = importlib.util.spec_from_file_location(
        'custom_components.smart_energy_planner._runtime_contract_test', ROOT / '__init__.py', submodule_search_locations=None)
    spec.submodule_search_locations = None
    obj = importlib.util.module_from_spec(spec)
    obj.__package__ = 'custom_components.smart_energy_planner'
    with patch.dict(sys.modules, doubles):
        spec.loader.exec_module(obj)
    obj._async_register_frontend = AsyncMock()
    obj._async_load_runtime_state = AsyncMock(return_value={
        'battery_profit_total_eur': 44, 'battery_cycle_state': {'cycles': 7},
        'expected_hourly_demand_stats': {'00': {'count': 11}}, 'demand_devices_state': {'meter': 123}})
    return obj, doubles, events


def add_subentry(parent, child):
    parent.subentries[child.subentry_id] = child


class RuntimeContractTest(unittest.IsolatedAsyncioTestCase):
    async def test_forecast_device_resumes_interrupted_transfer(self):
        _, doubles, _ = load_runtime()
        from custom_components.smart_energy_planner.household import (
            ensure_forecast_device, household_overview, link_forecast_entities,
        )
        home = entry()
        hass = NS(config_entries=NS(async_add_subentry=Mock(side_effect=add_subentry)))
        root = NS(id='root', identifiers={(DOMAIN, 'home')}, config_entry_id='home',
                  config_subentry_id=None)
        devices = NS(devices={'root': root}, async_get_or_create=Mock(return_value=root),
                     async_update_device=Mock(side_effect=lambda identity, **kw:
                         setattr(root, 'config_subentry_id', kw['new_config_subentry_id'])))
        registry = NS(entities={key: NS(entity_id=key, device_id=device,
                                         config_entry_id='home', config_subentry_id=child)
            for key, device, child in [('demand', 'root', None), ('overview', 'root', None),
                                       ('other', 'abc', None), ('pv', 'root', 'solar')]})

        def transfer(identity, **kw):
            if registry.async_update_entity.call_count == 2:
                raise RuntimeError('interrupted')
            vars(registry.entities[identity]).update(kw)

        registry.async_update_entity = Mock(side_effect=transfer)
        with patch.dict(sys.modules, doubles):
            ensure_forecast_device(hass, home, devices)
            with self.assertRaises(RuntimeError):
                link_forecast_entities(household_overview(home), registry, root)
            ensure_forecast_device(hass, home, devices)
            link_forecast_entities(household_overview(home), registry, root)
        hass.config_entries.async_add_subentry.assert_called_once()
        devices.async_update_device.assert_called_once()
        self.assertEqual([e.config_subentry_id for e in registry.entities.values()],
                         [root.config_subentry_id, root.config_subentry_id, None, 'solar'])
        self.assertIsNotNone(root.config_subentry_id)

    async def test_solar_reload(self):
        import asyncio
        runtime, doubles, _ = load_runtime()
        home = entry(price_sensor='sensor.price', total_energy_sensor='sensor.house')
        home.subentries = {'pv': sub('pv', 'solar', solar_energy_sensor='sensor.pv', pv_count=1)}
        cleanups = []
        home.async_on_unload = cleanups.append
        home.add_update_listener = Mock(return_value=lambda: None)
        hass = NS(data={}, state='running', async_create_task=asyncio.create_task, config_entries=NS(
            async_get_entry=lambda identity: None, async_entries=lambda domain: [home],
            async_update_entry=Mock(side_effect=lambda e, **kw: e.__dict__.update(kw)),
            async_add_subentry=add_subentry, async_forward_entry_setups=AsyncMock(),
            async_unload_platforms=AsyncMock(return_value=True)))
        doubles['custom_components.smart_energy_planner.solar_source'] = module(
            'solar_source', SolarSource=lambda hass, config: NS(config=config, start=AsyncMock()))

        async def reload(identity):
            self.assertTrue(await runtime.async_unload_entry(hass, home))
            while cleanups:
                result = cleanups.pop()()
                if result:
                    await asyncio.create_task(result)  # HA schedules truthy callback results
            self.assertNotIn(identity, hass.data[f'{DOMAIN}_solar'])
            return await runtime.async_setup_entry(hass, home)

        hass.config_entries.async_reload = AsyncMock(side_effect=reload)
        with patch.dict(sys.modules, doubles):
            await runtime.async_setup_entry(hass, home)
            home.subentries['pv'].data['solar_energy_sensor'] = 'sensor.new'
            await home.add_update_listener.call_args.args[0](hass, home)
            self.assertEqual(hass.data[f'{DOMAIN}_solar']['home'].config['solar_energy_sensor'], 'sensor.new')
            self.assertEqual([s.title for s in home.subentries.values()
                              if s.subentry_type == 'energy_forecast'], ['Energievoorspelling'])

            async def setup(hass, binding, register):
                register([binding.entry_id])

            add = Mock()
            await async_setup_platform(hass, home, add, setup)
            add.assert_called_once_with(['home_home'], config_subentry_id='overview')

    async def test_failed_first_refresh_stops_background_battery_search(self):
        runtime, _, _ = load_runtime()
        planner = entry('battery', 'battery')
        hass = NS(data={})
        coordinator = CoordinatorDouble(hass, planner)
        coordinator.async_refresh = AsyncMock(side_effect=RuntimeError('first refresh failed'))
        with patch.object(runtime, 'SmartEnergyPlannerCoordinator', return_value=coordinator):
            with self.assertRaisesRegex(RuntimeError, 'first refresh failed'):
                await runtime._async_setup_planner(hass, planner)
        coordinator._cancel_background_battery_search.assert_called_once_with()
        coordinator.async_shutdown.assert_awaited_once_with()

    async def test_saved_approval_is_visible_on_first_refresh_and_buttons_reuse_store(self):
        for household in (False, True):
            with self.subTest(household=household):
                feedback, storage = load_feedback()
                runtime, doubles, _ = load_runtime(feedback)
                planner = entry('battery', 'battery') if not household else entry()
                if household:
                    planner.subentries = {'battery': sub('battery')}
                planner.async_on_unload = Mock()
                planner.add_update_listener = Mock()
                record = {'vote': 'approved', 'plan': {'planned_battery_mode_windows': []}}
                storage[f'{DOMAIN}.plan_feedback.battery'] = {'records': [record]}
                seen, added = [], Mock()
                hass = NS(data={}, state='starting', bus=NS(async_listen_once=Mock()),
                          config_entries=NS(async_add_subentry=add_subentry, async_entries=lambda domain: [planner]))
                original_refresh = CoordinatorDouble.async_refresh

                async def first_refresh(coordinator):
                    if coordinator.planner_entry.entry_id == 'battery':
                        seen.append(getattr(coordinator, '_battery_plan_feedback', ()))
                    await original_refresh(coordinator)

                async def setup_platforms(entry, _):
                    buttons = PlatformContractTest.load_buttons(feedback)
                    await buttons.async_setup_entry(hass, entry, added)

                hass.config_entries.async_forward_entry_setups = setup_platforms
                with patch.dict(sys.modules, doubles), \
                        patch.object(CoordinatorDouble, 'async_refresh', first_refresh), \
                        patch.object(feedback, 'Store', wraps=feedback.Store) as store:
                    self.assertTrue(await runtime.async_setup_entry(hass, planner))
                self.assertEqual(seen, [(record,)])
                store.assert_called_once_with(hass, 1, f'{DOMAIN}.plan_feedback.battery')
                self.assertIs(added.call_args.args[0][0]._feedback,
                              hass.data[DOMAIN]['battery']._plan_feedback)

    async def test_retired_home_selector_is_not_tracked(self):
        runtime, _, events = load_runtime()
        battery = entry('battery', 'battery', price_sensor='sensor.price',
                        battery_home_cutoff_mode='select.home', battery_soc_sensor='sensor.soc')
        battery.async_on_unload = Mock()
        tasks = []
        hass = NS(data={}, state='starting', bus=NS(async_listen_once=Mock()),
                  async_create_task=tasks.append)
        await runtime._async_setup_planner(hass, battery)
        tracked, changed = events.async_track_state_change_event.call_args.args[1:3]
        self.assertNotIn('select.home', tracked)
        self.assertIn('sensor.soc', tracked)

    async def test_battery_source_ticks_wait_but_safety_and_recovery_refresh(self):
        runtime, _, events = load_runtime()
        battery = entry('battery', 'battery', price_sensor='sensor.price',
                        battery_fault_sensor='sensor.fault',
                        battery_grid_cutoff_mode='select.grid',
                        battery_discharge_power_sensor='sensor.watts',
                        battery_discharged_energy_sensor='sensor.discharged',
                        battery_running_status_sensor='sensor.running',
                        battery_soc_sensor='sensor.soc', battery_min_soc_percent=20,
                        battery_no_charge_min_soc_percent=60,
                        solcast_today_sensor='sensor.sun')
        battery.async_on_unload = Mock()
        tasks = []
        hass = NS(data={}, state='starting', bus=NS(async_listen_once=Mock()),
                  async_create_task=tasks.append)
        coordinator = await runtime._async_setup_planner(hass, battery)
        changed = events.async_track_state_change_event.call_args.args[2]

        def emit(entity, old, new):
            changed(NS(data={'entity_id': entity, 'old_state': NS(state=old),
                             'new_state': None if new is None else NS(state=new)}))

        timer = events.async_track_time_interval.call_args.args[1]
        coordinator.data.battery_strategy = 'ontladen'
        timer(None)
        self.assertEqual(len(tasks), 1)
        await tasks.pop()
        coordinator.data.battery_strategy = 'accu_uit'
        timer(None)
        emit('sensor.watts', '201', '200')
        emit('sensor.price', '0.20', '0.22')
        emit('sensor.sun', '4', '3')
        regular_count = len(tasks)
        while tasks:
            await tasks.pop()
        self.assertEqual(regular_count, 0)
        emit('sensor.soc', '70', '69')
        self.assertEqual(len(tasks), 1)
        await tasks.pop()
        coordinator.data.battery_planner_engine_reason = 'waiting_for_battery_soc'
        emit('sensor.soc', '99', '99.0')
        self.assertFalse(tasks)
        emit('sensor.soc', '99', '98')
        self.assertEqual(len(tasks), 1)
        await tasks.pop()
        coordinator.data.battery_planner_engine_reason = 'forecast_cost'


        tracked = events.async_track_state_change_event.call_args.args[1]
        self.assertTrue({'sensor.fault', 'select.grid', 'sensor.running'}.isdisjoint(tracked))
        for entity, old, new in [('sensor.watts', '201', 'unavailable'),
                                 ('sensor.soc', '61', '60'), ('sensor.soc', '21', '20'),
                                 ('sensor.soc', '99', '100'), ('sensor.price', '0.22', None),
                                 ('sensor.sun', 'unavailable', '3')]:
            with self.subTest(entity=entity, old=old, new=new):
                emit(entity, old, new)
                count = len(tasks)
                while tasks:
                    await tasks.pop()
                self.assertEqual(count, 1)

        coordinator.data.source_errors = ['forecast missing']
        events.async_track_time_interval.call_args.args[1](None)
        self.assertEqual(len(tasks), 1)
        await tasks.pop()

    async def test_failed_adoption_preserves_live_legacy_identity_and_runtime(self):
        for reason in ('source_conflict', 'unload_failed'):
            with self.subTest(reason=reason):
                runtime, doubles, _ = load_runtime()
                home = entry(price_sensor='sensor.price')
                home.subentries = {'a': sub('a', _legacy_entry_id='old')}
                home.async_on_unload = Mock()
                home.add_update_listener = Mock()
                old = entry('old', 'battery', price_sensor=(
                    'sensor.other' if reason == 'source_conflict' else 'sensor.price'))
                old_data = dict(old.data)
                live = NS(data=NS(source_errors=[]),
                          _cancel_source_error_retry=Mock(), async_shutdown=AsyncMock())
                state = {'battery_profit_total_eur': 44, 'battery_cycle_state': {'cycles': 7}}
                hass = NS(data={DOMAIN: {'old': live}, RUNTIME_STATE: {'old': state}},
                    state='starting', bus=NS(async_listen_once=Mock(return_value=Mock())),
                    config_entries=NS(async_get_entry=lambda identity: old,
                        async_add_subentry=add_subentry, async_entries=lambda domain: [home, old],
                        async_unload=AsyncMock(return_value=False), async_update_entry=Mock(),
                        async_forward_entry_setups=AsyncMock()))
                with patch.dict(sys.modules, doubles), self.assertLogs(runtime._LOGGER, 'ERROR'):
                    self.assertTrue(await runtime.async_setup_entry(hass, home))
                self.assertIs(hass.data[DOMAIN].get('old'), live)
                self.assertIs(hass.data[RUNTIME_STATE].get('old'), state)
                self.assertEqual(state, {'battery_profit_total_eur': 44,
                                         'battery_cycle_state': {'cycles': 7}})
                self.assertEqual(old.data, old_data)
                self.assertEqual(set(hass.data[DOMAIN]['home']), {'_home_consumption'})
                live._cancel_source_error_retry.assert_not_called()
                live.async_shutdown.assert_not_awaited()
                runtime._async_load_runtime_state.assert_awaited_once_with(hass, 'home_home')
                hass.config_entries.async_update_entry.assert_not_called()
                # Both entity platforms must skip the unadopted live identity.
                for platform in ('sensor', 'binary_sensor'):
                    with self.subTest(platform=platform):
                        setup, add = AsyncMock(), Mock()
                        await async_setup_platform(hass, home, add, setup)
                        setup.assert_awaited_once()
                        self.assertEqual(setup.await_args.args[1].entry_id, 'home_home')
                        add.assert_not_called()
                if reason == 'source_conflict':
                    hass.config_entries.async_unload.assert_not_awaited()
                else:
                    hass.config_entries.async_unload.assert_awaited_once_with('old')

    async def test_late_child_setup_failure_cleans_only_new_child(self):
        runtime, doubles, events = load_runtime()
        home = entry()
        home.subentries = {'a': sub('a')}
        home.async_on_unload = Mock()
        home.add_update_listener = Mock()
        live = NS(_cancel_source_error_retry=Mock(), async_shutdown=AsyncMock())
        state = {'battery_profit_total_eur': 99}
        hass = NS(data={DOMAIN: {'standalone': live}, RUNTIME_STATE: {'standalone': state}},
            state='starting', bus=NS(async_listen_once=Mock(return_value=Mock())),
            config_entries=NS(async_add_subentry=add_subentry, async_entries=lambda domain: [home], async_forward_entry_setups=AsyncMock()))
        failed = CoordinatorDouble(hass, self.module_binding(home))
        overview = CoordinatorDouble(hass, NS(entry_id='home_home'))
        events.async_track_time_interval.side_effect = [ValueError('late setup failure'), Mock()]
        with patch.dict(sys.modules, doubles), \
             patch.object(runtime, 'SmartEnergyPlannerCoordinator', side_effect=[failed, overview]), \
             self.assertLogs(runtime._LOGGER, 'ERROR'):
            self.assertTrue(await runtime.async_setup_entry(hass, home))
        self.assertNotIn('a', hass.data[DOMAIN])
        self.assertNotIn('a', hass.data[RUNTIME_STATE])
        self.assertEqual(hass.data[DOMAIN]['home'], {'_home_consumption': overview})
        failed._cancel_source_error_retry.assert_called_once_with()
        failed.async_shutdown.assert_awaited_once_with()
        self.assertIs(hass.data[DOMAIN]['standalone'], live)
        self.assertIs(hass.data[RUNTIME_STATE]['standalone'], state)
        live._cancel_source_error_retry.assert_not_called()
        live.async_shutdown.assert_not_awaited()

    async def test_failed_initial_refresh_shuts_down_only_that_coordinator(self):
        runtime, _, _ = load_runtime()
        home = entry()
        binding = self.module_binding(home)
        failed = NS(async_refresh=AsyncMock(side_effect=ValueError('refresh failed')),
                    _cancel_background_battery_search=Mock(), async_shutdown=AsyncMock())
        hass = NS(data={})
        with patch.object(runtime, 'SmartEnergyPlannerCoordinator', return_value=failed):
            with self.assertRaisesRegex(ValueError, 'refresh failed'):
                await runtime._async_setup_planner(hass, binding, object())
        failed.async_shutdown.assert_awaited_once()
        failed._cancel_background_battery_search.assert_called_once_with()
        self.assertNotIn('a', hass.data.get(DOMAIN, {}))

    @staticmethod
    def module_binding(home):
        from custom_components.smart_energy_planner.household import PlannerBinding
        return PlannerBinding(home, sub('a'))

    async def test_unloading_archive_does_not_remove_active_adopted_child(self):
        runtime, _, _ = load_runtime()
        archive = entry('old', 'battery', _adopted_by={'entry_id': 'home', 'subentry_id': 'a'})
        child = object()
        hass = NS(data={DOMAIN: {'old': child}, RUNTIME_STATE: {'old': {'profit': 44}}},
                  config_entries=NS(async_unload_platforms=AsyncMock(return_value=True)))
        self.assertTrue(await runtime.async_unload_entry(hass, archive))
        self.assertIs(hass.data[DOMAIN]['old'], child)
        self.assertEqual(hass.data[RUNTIME_STATE]['old'], {'profit': 44})
        hass.config_entries.async_unload_platforms.assert_not_awaited()

    async def test_six_children_isolate_unready_source_and_setup_failure_then_reload_remove(self):
        runtime, doubles, events = load_runtime()
        home = entry(price_sensor='sensor.price', total_energy_sensor='sensor.house')
        home.subentries = {'battery': sub('battery', battery_soc_sensor='sensor.soc'),
            'three': sub('three','price_window', price_window_duration_hours=3),
            'one': sub('one','price_window', price_window_duration_hours=1),
            'expensive': sub('expensive','price_window', price_window_mode='expensive'),
            'unready': sub('unready','price_window', price_window_duration_hours=5),
            'demand': sub('demand','demand'), 'broken': sub('broken','battery')}
        cleanups = []
        home.async_on_unload = cleanups.append
        home.add_update_listener = Mock(return_value=Mock())
        tasks = []
        hass = NS(data={}, state='starting', bus=NS(async_listen_once=Mock(return_value=Mock())),
            async_create_task=tasks.append, config_entries=NS(
                async_get_entry=lambda identity: None,
                async_add_subentry=add_subentry, async_entries=lambda domain: [home],
                async_update_entry=Mock(side_effect=lambda e, **kw: e.__dict__.update(kw)),
                async_update_subentry=Mock(side_effect=lambda p, s, **kw: s.__dict__.update(kw)),
                async_remove_subentry=Mock(side_effect=lambda p, identity: p.subentries.pop(identity)),
                async_forward_entry_setups=AsyncMock(), async_unload_platforms=AsyncMock(return_value=True),
                async_reload=AsyncMock()))
        with patch.dict(sys.modules, doubles), self.assertLogs(runtime._LOGGER, 'ERROR'):
            self.assertTrue(await runtime.async_setup_entry(hass, home))
        self.assertEqual(set(hass.data[DOMAIN]['home']), {'battery', 'three', 'one', 'expensive', 'unready', '_home_consumption'})
        self.assertEqual(set(home.subentries), {'battery', 'three', 'broken', 'overview'})
        self.assertIsNone(hass.data[DOMAIN]['unready'].data)
        self.assertEqual(hass.data[RUNTIME_STATE]['battery']['battery_profit_total_eur'], 44)
        self.assertEqual(hass.data[RUNTIME_STATE]['demand']['demand_devices_state'], {'meter': 123})
        self.assertEqual(runtime._async_load_runtime_state.await_count, 7)
        # A single parent subscription dispatches only to interested children.
        self.assertEqual(events.async_track_state_change_event.call_count, 1)
        source_changed = events.async_track_state_change_event.call_args.args[2]
        source_changed(NS(data={'entity_id': 'sensor.soc', 'old_state': NS(state='49'),
                                'new_state': NS(state='48')}))
        self.assertEqual(len(tasks), 1)
        await tasks.pop()
        source_changed(NS(data={'entity_id': 'sensor.soc', 'old_state': NS(state='21'),
                                'new_state': NS(state='20')}))
        self.assertEqual(len(tasks), 1)
        await tasks.pop()
        source_changed(NS(data={'entity_id': 'sensor.price', 'old_state': NS(state='0.2'),
                                'new_state': NS(state='0.3')}))
        self.assertEqual(len(tasks), 5)
        for task in tasks:
            await task
        tasks.clear()
        await home.add_update_listener.call_args.args[0](hass, home)
        hass.config_entries.async_reload.assert_awaited_once_with('home')
        self.assertTrue(await runtime.async_unload_entry(hass, home))
        self.assertEqual(hass.data[DOMAIN], {})
        self.assertEqual(hass.data[RUNTIME_STATE], {})
        # Actual reload after removing a child and changing shared sources.
        del home.subentries['three'].data['_price_window_planners']['three']
        del home.subentries['broken']
        home.options.update(price_sensor='sensor.new_price', total_energy_sensor='sensor.new_total',
                            home_consumption_energy_sensor='sensor.new_total')
        hass.state = doubles['homeassistant.core'].CoreState.running
        with patch.dict(sys.modules, doubles):
            self.assertTrue(await runtime.async_setup_entry(hass, home))
        for task in tasks:
            await task
        demand = hass.data[DOMAIN]['home']['_home_consumption']
        self.assertEqual(demand.planner_entry.data['total_energy_sensor'], 'sensor.new_total')
        self.assertNotIn('three', hass.data[DOMAIN])
        for coordinator in hass.data[DOMAIN]['home'].values():
            self.assertIn('sensor.new_price', coordinator.source_entities)
            self.assertNotIn('sensor.price', coordinator.source_entities)
        self.assertTrue(cleanups)

    async def test_archived_entry_sets_up_inert_without_duplicate_coordinator(self):
        runtime, _, _ = load_runtime()
        archive = entry('old', 'battery', _adopted_by='home')
        hass = NS(data={})
        self.assertTrue(await runtime.async_setup_entry(hass, archive))
        self.assertEqual(hass.data, {})
        runtime._async_load_runtime_state.assert_not_awaited()
