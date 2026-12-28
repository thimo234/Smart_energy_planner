"""Device configuration steps preserve selections and reject double counting."""
from types import SimpleNamespace
import unittest
import math
from test_planner_types import load_function


class DemandConfigTest(unittest.TestCase):
    def test_validate_selected_meters(self):
        prepare = load_function('config_flow.py', '_prepare_demand_meters',
            _demand_meter_ids=lambda hass: ['house', 'pump', 'dish'],
            CONF_HOME_CONSUMPTION_ENERGY_SENSOR='home_consumption_energy_sensor')
        for total, meters, expected in (
                ('house', ['house'], 'duplicate_energy_source'),
                (None, ['pump', 'pump'], 'duplicate_energy_source'),
                ('house', [], None), (None, [], 'no_energy_sources'),
                ('power', [], 'unsupported_energy_meter'),
                (None, ['power'], 'unsupported_energy_meter'),
                (None, ['dish', 'pump'], None)):
            with self.subTest(total=total, meters=meters):
                data = dict(total_energy_sensor=total, demand_energy_sensors=meters,
                            demand_devices=[dict(entity_id='old', timing='fixed')])
                self.assertEqual(prepare(None, data), expected)
                if not expected:
                    self.assertEqual(data['demand_devices'], [dict(entity_id=m) for m in meters])

    def test_reloaded_meter_records_ignore_overrides_and_allow_removal(self):
        from test_support import install_package_stub
        install_package_stub()
        from custom_components.smart_energy_planner.household import household_overview, merged_data, child_data
        old = dict(demand_devices=[dict(entity_id='dish', timing='cheap', offset_hours=2,
                                        weekdays=[0], shiftable_fraction=.3)],
                   temperature_history_sensor='sensor.temp')
        entry = SimpleNamespace(data=old, options={}, subentries={}, entry_id='home')
        for snapshot in (merged_data(entry), child_data(old)):
            self.assertEqual(snapshot['demand_devices'], [dict(entity_id='dish')])
            self.assertEqual(snapshot['demand_energy_sensors'], ['dish'])
            self.assertNotIn('temperature_history_sensor', snapshot)
        entry.data = {'_home_consumption': {'settings': old}}
        self.assertEqual(household_overview(entry).data['demand_devices'], [dict(entity_id='dish')])
        self.assertNotIn('temperature_history_sensor', household_overview(entry).data)
        for meters in (['pump', 'dish'], []):
            entry.options = dict(demand_energy_sensors=meters)
            self.assertEqual(household_overview(entry).data['demand_devices'],
                             [dict(entity_id=m) for m in meters])
        self.assertEqual(old['demand_devices'][0]['timing'], 'cheap')

    def test_household_optional_weather_selectors_without_global_defaults(self):
        from test_support import install_package_stub
        install_package_stub()
        from custom_components.smart_energy_planner.const import SHARED_SOURCE_KEYS
        self.assertTrue({'weather_entity','price_resolution'} <= SHARED_SOURCE_KEYS)
        self.assertFalse({'solar_energy_sensor', 'solcast_today_sensor', 'solcast_tomorrow_sensor'} & SHARED_SOURCE_KEYS)
        self.assertNotIn('outdoor_temperature_sensor', SHARED_SOURCE_KEYS)
        self.assertNotIn('temperature_history_sensor', SHARED_SOURCE_KEYS)
        class Marker:
            def __init__(self,key,**kwargs):
                self.schema,self.kwargs=key,kwargs
        vol=SimpleNamespace(Optional=Marker,Schema=lambda fields:SimpleNamespace(schema=fields))
        selector=SimpleNamespace(EntitySelector=lambda config:config,EntitySelectorConfig=lambda **kwargs:kwargs,
            NumberSelector=lambda config:config, NumberSelectorConfig=lambda **kwargs:kwargs,
            NumberSelectorMode=SimpleNamespace(BOX='box'), BooleanSelector=lambda: 'boolean')
        build=load_function('config_flow.py','_build_household_schema',PRICE_SOURCE_KEYS=frozenset({'price_sensor','export_price_sensor','export_price_tax_deduction'}),vol=vol,selector=selector,
            _build_battery_schema=lambda hass,data:SimpleNamespace(schema={Marker('price_resolution', default='hourly'): 'contract'}),
            _optional_sensor=lambda key, current: Marker(key),
            CONF_TOTAL_ENERGY_SENSOR='total_energy_sensor',
            _demand_meter_ids=lambda hass:['sensor.pv_total'],
            _demand_meter_selector=lambda hass, **kw: kw,
            CONF_HOME_CONSUMPTION_ENERGY_SENSOR='home_consumption_energy_sensor',
            CONF_WEATHER_ENTITY='weather_entity',
            CONF_SOLAR_ENERGY_SENSOR='solar_energy_sensor')
        result=build(None).schema
        self.assertEqual({m.schema:v for m,v in result.items()},
            {'weather_entity':{'domain':'weather'},
             'price_resolution':'contract', 'home_consumption_energy_sensor':{'current': []},
             'demand_energy_sensors':{'multiple': True, 'current': []},
             'price_window_duration_hours':{'min': 1, 'max': 24, 'step': 1, 'mode': 'box'},
             'price_window_whole_hour_start':'boolean'})
        optional_sources = {'weather_entity', 'home_consumption_energy_sensor'}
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
