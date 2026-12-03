"""Overview price, energy and device identity regressions."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from zoneinfo import ZoneInfo

from test_support import install_package_stub
install_package_stub()
from custom_components.smart_energy_planner.household import (
    async_migrate_home_consumption, household_overview, planner_bindings,
)
from custom_components.smart_energy_planner.price_models import PlannerWindow
from custom_components.smart_energy_planner.smart_overview import (
    day_bounds, day_price_metrics, remaining_grid, update_week,
)


class OverviewTests(unittest.TestCase):
    def test_quarter_extremes_differ_from_hour_extremes(self):
        start = datetime(2026, 12, 3, tzinfo=timezone.utc)
        q = timedelta(minutes=15)
        values = [-1, 1, 1, 1] + [0.2] * 4 + [0.3] * 84 + [0.6] * 4
        windows = [PlannerWindow(start+i*q, start+(i+1)*q, value)
                   for i, value in enumerate(values)]
        result = day_price_metrics(windows, start)
        self.assertEqual(result['cheapest_hour'], start+4*q)
        self.assertEqual(result['most_expensive_hour'], start+92*q)
        self.assertEqual(result['lowest_price'], -1)
        self.assertEqual(result['highest_price'], 1)
        self.assertAlmostEqual(result['average_price'], sum(values)/96)
        self.assertEqual(day_price_metrics(windows[1:], start), {})

    def test_dst_counts_two_distinct_repeated_hours(self):
        day = datetime(2026, 10, 25, tzinfo=ZoneInfo('Europe/Amsterdam'))
        start, end = day_bounds(day)
        hour = timedelta(hours=1)
        self.assertEqual(end-start, 25*hour)
        values = [0.3]*25
        values[2], values[3] = 0, 1
        windows = [PlannerWindow(start+i*hour, start+(i+1)*hour, value)
                   for i, value in enumerate(values)]
        result = day_price_metrics(windows, day)
        self.assertEqual(result['cheapest_hour'], start+2*hour)
        self.assertEqual(result['most_expensive_hour'], start+3*hour)

    def test_week_only_when_complete_and_does_not_mix_sources(self):
        day = datetime(2026, 12, 3, tzinfo=timezone.utc)
        state = {}
        for i in range(7):
            value = update_week(state, 'test', day+timedelta(days=i), i/10)
            if i < 6:
                self.assertIsNone(value)
        self.assertAlmostEqual(value, .3)
        self.assertIsNone(update_week(state, 'changed', day+timedelta(days=6), .6))

    def test_net_cost_integrates_partial_slot_and_export_separately(self):
        start = datetime(2026, 12, 3, 22, tzinfo=timezone.utc)
        hour = timedelta(hours=1)
        middle, end = start+hour, start+2*hour
        buy = [PlannerWindow(start, end, .30)]
        sell = [PlannerWindow(start, end, .10)]
        demand = [(start,middle,2.), (middle,end,1.)]
        solar = [(start,middle,0.), (middle,end,3.)]
        self.assertEqual(remaining_grid(start+hour/2, end, demand, solar, buy, sell), (1., .1))
        self.assertEqual(remaining_grid(start+hour/2, end, demand, solar, [], []), (1., None))
        self.assertEqual(remaining_grid(start+hour/2, end, demand[:1], solar, buy, sell), (None, None))
        self.assertEqual(remaining_grid(start+hour/2, end, demand, solar[:1], buy, sell), (None, None))

    def test_main_binding_reuses_migrated_identity_but_not_subentry_ownership(self):
        entry = SimpleNamespace(entry_id='main', title='Home',
            data={'_home_consumption': {'identity': 'old', 'settings': {'demand_devices': []}},
                  'planner_kind': 'household', 'price_sensor': 'sensor.house'}, options={})
        binding = household_overview(entry)
        self.assertEqual(binding.entry_id, 'old')
        self.assertEqual(binding.data['price_sensor'], 'sensor.house')
        self.assertFalse(hasattr(binding, 'subentry_id'))


def entry(identity, kind, **settings):
    return SimpleNamespace(entry_id=identity, title=identity, options={}, subentries={},
                           state='not_loaded', data={'planner_kind': kind, **settings})


class OverviewMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_of_multiple_standalone_forecasts_moves_without_touching_battery(self):
        home = entry('home', 'household', total_energy_sensor='sensor.battery_meter')
        home.options.update(home_consumption_energy_sensor=None, demand_energy_sensors=[])
        home.subentries['battery'] = SimpleNamespace(subentry_id='battery', subentry_type='battery',
                                                      title='Battery', data={})
        primary = entry('primary', 'demand', total_energy_sensor='sensor.demand_meter')
        other = entry('other', 'demand', total_energy_sensor='sensor.other_meter')
        entries = {e.entry_id: e for e in (home, primary, other)}
        records = {e.entry_id: SimpleNamespace(entity_id=f'sensor.{e.entry_id}',
            unique_id=f'{e.entry_id}_demand_forecast', config_entry_id=e.entry_id,
            config_subentry_id=None, device_id=e.entry_id) for e in (primary, other)}
        manager = SimpleNamespace(async_entries=lambda _: list(entries.values()),
            async_get_entry=entries.get, async_update_entry=lambda e, **kw: vars(e).update(kw))
        registry = SimpleNamespace(entities={r.entity_id: r for r in records.values()})
        registry.async_update_entity = lambda eid, **kw: vars(registry.entities[eid]).update(kw)
        hass = SimpleNamespace(config_entries=manager, data={})
        for _ in range(2):
            await async_migrate_home_consumption(hass, home, registry, SimpleNamespace(id='root'))
        self.assertEqual(household_overview(home).entry_id, 'primary')
        self.assertEqual(household_overview(home).data['total_energy_sensor'], 'sensor.demand_meter')
        self.assertEqual(records['primary'].entity_id, 'sensor.primary')
        self.assertEqual(records['primary'].unique_id, 'primary_demand_forecast')
        self.assertEqual((records['primary'].config_entry_id, records['primary'].device_id), ('home', 'root'))
        self.assertEqual(records['other'].config_entry_id, 'other')
        self.assertNotIn('_adopted_by', other.data)
        battery, = planner_bindings(home)
        self.assertEqual((battery.entry_id, battery.subentry_id), ('battery', 'battery'))
        self.assertEqual(battery.data['total_energy_sensor'], 'sensor.battery_meter')
        home.options['home_consumption_energy_sensor'] = 'sensor.new_demand_meter'
        self.assertEqual(household_overview(home).data['total_energy_sensor'], 'sensor.new_demand_meter')
        self.assertEqual(battery.data['total_energy_sensor'], 'sensor.battery_meter')

    async def test_registry_interruption_then_retry_or_delete(self):
        for remove in (False, True):
            with self.subTest(remove=remove):
                await self._registry_interruption(remove)

    async def _registry_interruption(self, remove):
        home = entry('home', 'household')
        legacy = entry('old', 'demand', total_energy_sensor='sensor.meter')
        entries = {'home': home, 'old': legacy}
        records = {f'sensor.custom_{i}': SimpleNamespace(entity_id=f'sensor.custom_{i}',
            config_entry_id='old', config_subentry_id=None, device_id='old_device') for i in (0, 1)}
        manager = SimpleNamespace(async_entries=lambda _: list(entries.values()),
            async_get_entry=entries.get, async_update_entry=lambda e, **kw: vars(e).update(kw))
        hass = SimpleNamespace(config_entries=manager, data={})
        def fail_second(eid, **changes):
            if eid == 'sensor.custom_1' and changes['config_entry_id'] == 'home':
                raise RuntimeError('interrupted registry write')
            vars(records[eid]).update(changes)
        registry = SimpleNamespace(entities=records, async_update_entity=fail_second)
        root = SimpleNamespace(id='root')
        with self.assertRaises(RuntimeError):
            await async_migrate_home_consumption(hass, home, registry, root)
        self.assertNotIn('_adopted_by', legacy.data)
        self.assertTrue(all(r.config_entry_id == 'old' for r in records.values()))
        registry.async_update_entity = lambda eid, **kw: vars(records[eid]).update(kw)
        if remove:
            entries.pop('old')
            records.clear()  # Home Assistant removes the intentionally deleted entry's entities.
            await async_migrate_home_consumption(hass, home, registry, root)
            self.assertEqual(household_overview(home).entry_id, 'home_home')
            self.assertNotIn('_home_consumption', home.data)
            return
        await async_migrate_home_consumption(hass, home, registry, root)
        self.assertEqual(legacy.data['_adopted_by']['entry_id'], 'home')
        self.assertTrue(all(r.config_entry_id == 'home' and r.device_id == 'root' for r in records.values()))
