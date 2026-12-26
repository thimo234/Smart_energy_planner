"""Device configuration steps preserve selections and reject double counting."""
from types import SimpleNamespace
from unittest.mock import AsyncMock
import unittest
import math
from test_planner_types import load_function


class DemandConfigTest(unittest.IsolatedAsyncioTestCase):
    def make_flow(self, data):
        marker = lambda key, **kw: key
        factory = lambda *args, **kw: args[0] if args else kw
        vol = SimpleNamespace(Required=marker, Schema=lambda obj: obj)
        selector = SimpleNamespace(SelectSelector=factory, SelectSelectorConfig=factory,
            SelectOptionDict=factory, SelectSelectorMode=SimpleNamespace(DROPDOWN='dropdown'),
            TimeSelector=factory, NumberSelector=factory, NumberSelectorConfig=factory,
            NumberSelectorMode=SimpleNamespace(BOX='box'))
        flow = SimpleNamespace(hass=None, async_show_form=lambda **kwargs: kwargs,
                               async_step_configure=AsyncMock(side_effect=lambda d: d))
        step = load_function('config_flow.py','async_step_device',vol=vol,selector=selector)
        start = load_function('config_flow.py','_start_demand_devices',
                              _build_demand_schema=lambda hass,data: data,
                              _demand_meter_ids=lambda hass: ['house','dish','pump','cook'])
        save = load_function('config_flow.py', '_save_demand_device')
        schedule = load_function('config_flow.py', 'async_step_device_schedule', vol=vol, selector=selector)
        flow._save_demand_device = lambda rule: save(flow, rule)
        flow.async_step_device_schedule = lambda value=None: schedule(flow, value)
        flow.async_step_device = lambda value=None: step(flow,value)
        return flow, lambda: start(flow,data,'configure')

    async def test_multiple_devices_keep_independent_rules(self):
        flow, start = self.make_flow(dict(total_energy_sensor='house', demand_energy_sensors=['dish','pump'],price_sensor='prices'))
        form = await start()
        self.assertEqual(form['description_placeholders']['entity'],'dish')
        self.assertEqual(set(form['data_schema']), {'timing'})
        form = await flow.async_step_device(dict(timing='cheap'))
        self.assertEqual(set(form['data_schema']), {'offset_hours', 'shiftable_fraction'})
        form = await flow.async_step_device_schedule(dict(offset_hours=0))
        self.assertEqual(form['description_placeholders']['entity'],'pump')
        await flow.async_step_device(dict(timing='cheap'))
        saved = await flow.async_step_device_schedule(dict(offset_hours=2))
        self.assertEqual([r['offset_hours'] for r in saved['demand_devices']],[0,2])
        self.assertNotIn('weekdays', saved['demand_devices'][1])

    async def test_partial_price_response_is_saved_per_device_and_preserved_as_default(self):
        flow, start = self.make_flow(dict(demand_energy_sensors=['pump'], price_sensor='prices',
            demand_devices=[dict(entity_id='pump', timing='cheap', shiftable_fraction=.3)]))
        await start()
        form = await flow.async_step_device(dict(timing='cheap'))
        self.assertEqual(form['data_schema']['shiftable_fraction']['min'], 0)
        self.assertEqual(form['data_schema']['shiftable_fraction']['max'], 1)
        saved = await flow.async_step_device_schedule(dict(offset_hours=2, shiftable_fraction=.3))
        self.assertEqual(saved['demand_devices'][0]['shiftable_fraction'], .3)
        self.assertEqual(saved['demand_devices'][0]['entity_id'], 'pump')

    async def test_fixed_fields_and_switch_to_learned_remove_stale_rules(self):
        flow, start = self.make_flow(dict(demand_energy_sensors=['cook'],
            demand_devices=[dict(entity_id='cook',timing='cheap',offset_hours=2)]))
        await start()
        form = await flow.async_step_device(dict(timing='fixed'))
        self.assertEqual(set(form['data_schema']), {'start_time','weekdays'})
        saved = await flow.async_step_device_schedule(dict(start_time='17:30:00',weekdays=['1']))
        self.assertEqual(saved['demand_devices'], [dict(entity_id='cook',timing='fixed',start_time='17:30:00',weekdays=[1])])
        flow, start = self.make_flow(saved)
        await start()
        saved = await flow.async_step_device(dict(timing='learned'))
        self.assertEqual(saved['demand_devices'], [dict(entity_id='cook',timing='learned')])

    async def test_total_and_appliance_cannot_be_same_meter(self):
        _, start = self.make_flow(dict(total_energy_sensor='house',demand_energy_sensors=['house']))
        result = await start()
        self.assertEqual(result['errors']['base'],'duplicate_energy_source')

    async def test_removing_devices_keeps_total_only_forecast(self):
        _, start = self.make_flow(dict(total_energy_sensor='house', demand_energy_sensors=[],
                                       demand_devices=[dict(entity_id='old')]))
        result = await start()
        self.assertEqual(result['demand_devices'],[])

    async def test_price_schedule_requires_price_source(self):
        flow,start = self.make_flow(dict(demand_energy_sensors=['pump']))
        await start()
        result = await flow.async_step_device(dict(timing='cheap',offset_hours=2,start_time='17:30:00',weekdays=['1']))
        self.assertEqual(result['errors']['base'],'price_sensor_required')
        self.assertEqual(flow._demand_queue,['pump'])

    async def test_invalid_saved_or_submitted_meter_is_rejected(self):
        for finish in ('configure', 'init'):
            for data in (dict(demand_energy_sensors=['power']),
                         dict(total_energy_sensor='power', demand_energy_sensors=[])):
                flow, _ = self.make_flow(data)
                start = load_function('config_flow.py','_start_demand_devices',
                    _build_demand_schema=lambda hass,data: data,
                    _demand_meter_ids=lambda hass: ['house','pump'])
                result = await start(flow,data,finish)
                self.assertEqual(result['errors']['base'],'unsupported_energy_meter')
                self.assertEqual(result['step_id'],finish)

    def test_household_optional_weather_selectors_without_global_defaults(self):
        from test_support import install_package_stub
        install_package_stub()
        from custom_components.smart_energy_planner.const import SHARED_SOURCE_KEYS
        self.assertTrue({'weather_entity','temperature_history_sensor','price_resolution'} <= SHARED_SOURCE_KEYS)
        self.assertFalse({'solar_energy_sensor', 'solcast_today_sensor', 'solcast_tomorrow_sensor'} & SHARED_SOURCE_KEYS)
        self.assertNotIn('outdoor_temperature_sensor', SHARED_SOURCE_KEYS)
        class Marker:
            def __init__(self,key,**kwargs):
                self.schema,self.kwargs=key,kwargs
        vol=SimpleNamespace(Optional=Marker,Schema=lambda fields:SimpleNamespace(schema=fields))
        selector=SimpleNamespace(EntitySelector=lambda config:config,EntitySelectorConfig=lambda **kwargs:kwargs,
            NumberSelector=lambda config:config, NumberSelectorConfig=lambda **kwargs:kwargs,
            NumberSelectorMode=SimpleNamespace(BOX='box'), BooleanSelector=lambda: 'boolean')
        build=load_function('config_flow.py','_build_household_schema',vol=vol,selector=selector,
            _build_battery_schema=lambda hass,data:SimpleNamespace(schema={Marker('price_resolution', default='hourly'): 'contract'}),
            _optional_sensor=lambda key, current: Marker(key),
            CONF_TOTAL_ENERGY_SENSOR='total_energy_sensor',
            _demand_meter_ids=lambda hass:['sensor.pv_total'],
            _demand_meter_selector=lambda hass, **kw: kw,
            CONF_HOME_CONSUMPTION_ENERGY_SENSOR='home_consumption_energy_sensor',
            CONF_WEATHER_ENTITY='weather_entity', CONF_TEMPERATURE_HISTORY_SENSOR='temperature_history_sensor',
            CONF_SOLAR_ENERGY_SENSOR='solar_energy_sensor')
        result=build(None).schema
        self.assertEqual({m.schema:v for m,v in result.items()},
            {'weather_entity':{'domain':'weather'},
             'temperature_history_sensor':{'domain':'sensor','device_class':'temperature'},
             'price_resolution':'contract', 'home_consumption_energy_sensor':{'current': []},
             'demand_energy_sensors':{'multiple': True, 'current': []},
             'price_window_duration_hours':{'min': 1, 'max': 24, 'step': 1, 'mode': 'box'},
             'price_window_whole_hour_start':'boolean'})
        optional_sources = {'weather_entity', 'temperature_history_sensor', 'home_consumption_energy_sensor'}
        self.assertTrue(all('default' not in m.kwargs for m in result if m.schema in optional_sources))

    def test_meter_filter_accepts_supplied_meters_and_rejects_wrong_semantics(self):
        states=[]
        for entity,unit,kind,value in [
            ('sensor.example_outdoor_lights_energy','kWh','total_increasing','70'),
            ('sensor.example_heat_pump_energy','kWh','total_increasing','2700'),
            ('sensor.wh','Wh','total','123'),
            ('sensor.power','W','measurement','100'),
            ('sensor.forecast','kWh',None,'10'),
            ('sensor.measurement','kWh','measurement','10'),
            ('sensor.mwh','MWh','total','1'),
            ('sensor.missing','kWh','total','unavailable'),
            ('sensor.nan','kWh','total','NaN')]:
            states.append(SimpleNamespace(entity_id=entity,state=value,
                attributes=dict(unit_of_measurement=unit,state_class=kind)))
        filter_ids=load_function('config_flow.py','_demand_meter_ids',
                                math=math,_sensor_options=lambda hass: states)
        self.assertEqual(filter_ids(None),[s.entity_id for s in states[:3]])

    def test_empty_meter_selector_cannot_fall_back_to_all_entities(self):
        factory=lambda **kwargs:kwargs
        selectors=SimpleNamespace(SelectSelector=lambda config:config,SelectSelectorConfig=factory,
            SelectOptionDict=factory,SelectSelectorMode=SimpleNamespace(DROPDOWN='dropdown'))
        build=load_function('config_flow.py','_demand_meter_selector',selector=selectors,
                            _demand_meter_ids=lambda hass:[])
        for multiple in (True,False):
            result=build(None,multiple=multiple)
            self.assertEqual(result['options'],[])
            self.assertFalse(result['custom_value'])
            self.assertEqual(result['multiple'],multiple)
