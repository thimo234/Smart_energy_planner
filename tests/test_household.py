"""Household composition and adoption contracts, without a Home Assistant install."""
import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, Mock, patch

from test_support import install_package_stub
install_package_stub()
from custom_components.smart_energy_planner.household import (
    PlannerBinding, SharedSources, adoption_conflicts, async_adopt_legacy,
    PRICE_WINDOW_MEMBERS, child_data, migrate_household_price_resolution, planner_bindings,
)
from custom_components.smart_energy_planner.const import DOMAIN, SHARED_SOURCE_KEYS


def entry(identity='home', kind='household', **data):
    return NS(entry_id=identity, title=identity, data={'planner_kind': kind, **data},
              options={}, subentries={}, async_on_unload=Mock(), disabled_by=None)


def sub(identity='child', kind='battery', **data):
    return NS(subentry_id=identity, subentry_type=kind, title=identity, data=data)


def interrupt_solar_cleanup(parent, *, data, options=None):
    if options is not None:
        raise RuntimeError('interrupted')
    parent.data = data


class OwnPricesTest(unittest.TestCase):
    def test_price_device_always_supplies_both_prices(self):
        from custom_components.smart_energy_planner.household import merged_data, use_own_prices
        home = entry(price_sensor='sensor.nordpool', export_price_tax_deduction=.12)
        home.options = {'price_sensor': 'sensor.other', 'weather_entity': 'weather.home'}
        update = Mock(side_effect=lambda p, **kw: vars(p).update(kw))
        hass = NS(config_entries=NS(async_update_entry=update))
        ids = {}

        def create(domain, platform, identity, *, suggested_object_id, **kw):
            ids[identity] = domain + '.' + suggested_object_id.lower().replace(' ', '_')
            return NS(entity_id=ids[identity])
        registry = NS(async_get_entity_id=lambda d, p, identity: ids.get(identity), async_get_or_create=create)
        use_own_prices(hass, home, registry)
        update.assert_not_called()
        home.subentries['p'] = sub('p', 'prices')
        home.subentries['p'].title = 'Stroomprijzen'
        home.subentries['b'] = sub('b')
        use_own_prices(hass, home, registry)
        data = PlannerBinding(home, home.subentries['b']).data
        self.assertEqual(data['price_sensor'], 'sensor.stroomprijzen_inkoopprijs')
        self.assertEqual(data['export_price_sensor'], 'sensor.stroomprijzen_terugleverprijs')
        self.assertEqual(merged_data(home)['weather_entity'], 'weather.home')
        use_own_prices(hass, home, registry)
        update.assert_called_once()
        ids['home_prices_buy'] = 'sensor.renamed'
        use_own_prices(hass, home, registry)
        self.assertEqual(merged_data(home)['price_sensor'], 'sensor.renamed')
        old = entry('legacy', 'battery', price_sensor='sensor.nordpool', export_price_tax_deduction=0)
        self.assertEqual(adoption_conflicts(home, old), {})


class SolarMigrationTest(unittest.TestCase):
    def setUp(self):
        self.home = entry(pv_count=1, pv_primary=False, pv_roofs=[dict(panels=10)], total_energy_sensor='sensor.house',
                          solar_energy_sensor='sensor.a', solcast_today_sensor='sensor.sun')
        self.home.subentries['b'] = sub('b', total_energy_sensor='sensor.house')
        self.api = NS(async_get_entry=lambda _: self.home,
                      async_add_subentry=Mock(side_effect=lambda p, s: p.subentries.update({s.subentry_id: s})),
                      async_update_subentry=Mock(side_effect=lambda p, s, data, title=None: setattr(s, 'data', data)),
                      async_update_entry=Mock(side_effect=lambda p, **kw: vars(p).update(kw)))
        sun = NS(entity_id='sensor.new', state='8', attributes={'estimate': 8})
        self.hass = NS(config_entries=self.api, states=NS(async_all=lambda *_: [sun],
                       get=lambda key: sun if key == sun.entity_id else None))
        self.registry = NS(entities={})
        self.devices = NS(devices={})
        factory = NS(ConfigSubentry=lambda **kwargs: NS(subentry_id='pv', **kwargs))
        modules = patch.dict('sys.modules', {'homeassistant.config_entries': factory})
        modules.start()
        self.addCleanup(modules.stop)

    def migrate(self):
        from custom_components.smart_energy_planner.household import migrate_household_solar
        migrate_household_solar(self.hass, self.home, self.registry, self.devices)

    def restart(self):
        for item in (self.home, *self.home.subentries.values()):
            item.data = json.loads(json.dumps(dict(item.data)))
        self.migrate()

    def edit_battery(self):
        from test_household_flows import load_flow
        flow = load_flow().SmartEnergyPlannerOptionsFlow()
        flow.hass, flow.config_entry = self.hass, self.home
        asyncio.run(flow.async_step_battery())
        calls = self.api.async_update_subentry.call_count
        result = asyncio.run(flow.async_step_battery(dict(solar_forecast='sensor.new',
                                                        total_energy_sensor='sensor.house')))
        self.assertEqual(result['type'], 'create_entry')
        self.edits = self.api.async_update_subentry.call_count - calls

    def test_demand_only_keeps_independent_overview_after_cleanup(self):
        from custom_components.smart_energy_planner.household import household_overview, SOLAR_FIELDS
        self.home = entry(solcast_today_sensor='sensor.sun', solar_energy_sensor='sensor.a')
        self.home.options = dict(solcast_tomorrow_sensor='sensor.next')
        self.migrate()
        self.restart()
        self.assertFalse(SOLAR_FIELDS.intersection({**self.home.data, **self.home.options}))
        self.assertFalse(self.home.subentries)
        self.home.subentries['other'] = sub('other', solcast_today_sensor='sensor.different')
        overview = household_overview(self.home).data
        self.assertEqual(overview.get('solcast_today_sensor'), 'sensor.sun')
        self.assertEqual(overview.get('solcast_tomorrow_sensor'), 'sensor.next')
        self.assertEqual(overview.get('solar_energy_sensor'), 'sensor.a')

    def interrupt_after_first_battery_and_delete_solar(self):
        self.home.data['pv_primary'] = True
        self.home.subentries['second'] = sub('second')
        update = self.api.async_update_subentry.side_effect

        def interrupt(parent, child, data):
            update(parent, child, data)
            raise RuntimeError('interrupted')

        self.api.async_update_subentry.side_effect = interrupt
        with self.assertRaises(RuntimeError):
            self.migrate()
        self.api.async_update_subentry.side_effect = update
        self.assertEqual(self.home.subentries['b'].data['solar_subentry_id'], 'pv')
        self.assertNotIn('solar_subentry_id', self.home.subentries['second'].data)
        del self.home.subentries['pv']

    def assert_original_selection(self):
        from custom_components.smart_energy_planner.household import household_overview
        self.assertEqual(self.home.data, dict(planner_kind='household', total_energy_sensor='sensor.house',
                                              _overview_solar={'solar_subentry_id': 'pv'}))
        bindings = planner_bindings(self.home)
        self.assertEqual(len(bindings), 2)
        for binding in [*bindings, household_overview(self.home)]:
            self.assertEqual(binding.data['solar_subentry_id'], 'pv')
            self.assertNotIn('solar_energy_sensor', binding.data)
            self.assertNotIn('solcast_today_sensor', binding.data)

    def test_retry_after_first_battery_does_not_recreate_deleted_solar(self):
        self.interrupt_after_first_battery_and_delete_solar()
        self.restart()
        self.api.async_add_subentry.assert_called_once()
        self.assertNotIn('pv', self.home.subentries)
        self.assert_original_selection()

    def test_retry_after_first_battery_does_not_select_replacement(self):
        self.interrupt_after_first_battery_and_delete_solar()
        self.home.subentries['new'] = sub('new', 'solar', solar_energy_sensor='sensor.other')
        self.restart()
        self.assert_original_selection()

    def test_retry_during_ownership_move_does_not_bind_replacement(self):
        entity = NS(config_entry_id='home', config_subentry_id=None,
                    unique_id='home_solar_today', entity_id='sensor.renamed')
        device = NS(id='d', identifiers={(DOMAIN, 'home_solar')}, config_entries_subentries={'home': {None}})
        self.registry = NS(entities={'e': entity}, async_update_entity=Mock(side_effect=RuntimeError('stop')))
        self.devices = NS(devices={'d': device}, async_update_device=Mock())
        with self.assertRaises(RuntimeError):
            self.migrate()
        del self.home.subentries['pv']
        self.home.subentries['new'] = sub('new', 'solar', solar_energy_sensor='sensor.other')
        self.registry.async_update_entity = Mock()
        self.restart()
        self.registry.async_update_entity.assert_not_called()
        self.devices.async_update_device.assert_not_called()
        self.assertEqual(self.home.data['_overview_solar'], {'solcast_today_sensor': 'sensor.sun'})
        self.assertNotIn('solar_energy_sensor', self.home.subentries['b'].data)

    def test_retry_respects_explicit_solcast_edit_after_local_assignment(self):
        self.home.data['pv_primary'] = True
        finish = self.api.async_update_entry.side_effect
        self.api.async_update_entry.side_effect = interrupt_solar_cleanup
        with self.assertRaises(RuntimeError):
            self.migrate()
        self.assertEqual(self.home.subentries['b'].data['solar_subentry_id'], 'pv')
        self.edit_battery()
        self.api.async_update_entry.side_effect = finish
        self.restart()
        battery = planner_bindings(self.home)[0].data
        self.assertNotIn('solar_subentry_id', battery)
        self.assertEqual(battery.get('solcast_today_sensor'), 'sensor.new')
        self.assertEqual(self.overview_total(), 3)

    def test_reload_during_a_refresh_does_not_fail_or_revive_removed_state(self):
        self.migrate()
        self.assertEqual(self.overview_total(states={}), 8)
        self.saved.assert_not_awaited()

    def overview_total(self, states=None):
        from datetime import datetime, timezone
        from custom_components.smart_energy_planner.household import household_overview
        from custom_components.smart_energy_planner.smart_overview import async_overview_metrics, RUNTIME_STATE
        overview = household_overview(self.home)
        config = overview.data
        local = NS(subentry_id='pv', primary=False, current=lambda _: dict(today=3), windows=lambda _: [NS(start=0, end=1, forecast_kwh=3)])
        hass = NS(states={'sensor.sun': NS(state='8', attributes={'detailedHourly': [
            {'period_start': f'2026-01-01T{hour}:00:00+00:00', 'pv_estimate': 4} for hour in (11, 12)]})}, data={RUNTIME_STATE: {overview.entry_id: {}} if states is None else states})
        self.saved = AsyncMock()
        coordinator = NS(hass=hass, planner_entry=overview, _config=config, _config_entity_id=config.get,
                         shared_sources=NS(solar=local), _async_persist_runtime_state=self.saved)
        result = NS(status='unavailable', estimated_hourly_home_demand=[])
        with patch('custom_components.smart_energy_planner.smart_overview.remaining_grid', return_value=(1, 1)) as grid:
            asyncio.run(async_overview_metrics(coordinator, datetime(2026, 1, 1, tzinfo=timezone.utc), result))
        return sum(row[2] for row in grid.call_args.args[3])

    def test_comparison_device_does_not_replace_primary_solcast(self):
        self.migrate()
        self.home.subentries.pop('b')
        self.restart()
        self.assertEqual(self.overview_total(), 8)

    def test_generation_meter_follows_device_and_not_stale_battery_copy(self):
        from custom_components.smart_energy_planner.household import household_overview
        self.migrate()
        self.assertNotIn('solar_energy_sensor', self.home.subentries['b'].data)
        self.home.subentries['pv'].data = dict(self.home.subentries['pv'].data, solar_energy_sensor='sensor.b')
        self.home.subentries['b'].data['solar_energy_sensor'] = 'sensor.a'  # already migrated copy
        self.restart()
        self.assertEqual(planner_bindings(self.home)[0].data['solar_energy_sensor'], 'sensor.b')
        self.assertEqual(household_overview(self.home).data['solar_energy_sensor'], 'sensor.b')
        self.edit_battery()
        self.assertNotIn('solar_energy_sensor', self.home.subentries['b'].data)
        self.assertEqual(planner_bindings(self.home)[0].data['solar_energy_sensor'], 'sensor.b')

    def test_dict_entity_selectors_normalized_on_migration_and_reconfigure(self):
        from custom_components.smart_energy_planner.household import household_overview
        self.home.data.update(solcast_today_sensor={'entity_id': 'sensor.sun'},
                              solar_energy_sensor={'entity_id': 'sensor.a'})
        self.migrate()
        self.restart()
        self.assertEqual(household_overview(self.home).data['solcast_today_sensor'], 'sensor.sun')
        self.assertEqual(self.home.subentries['pv'].data['solar_energy_sensor'], 'sensor.a')
        self.assertEqual(planner_bindings(self.home)[0].data['solcast_today_sensor'], 'sensor.sun')
        self.home.subentries['b'].data['solcast_today_sensor'] = {'entity_id': 'sensor.sun'}
        self.edit_battery()

    def test_standalone_meter_and_solcast_edit_survive_interrupted_cleanup(self):
        self.home = entry(total_energy_sensor='sensor.house', solcast_today_sensor='sensor.sun',
                          solar_energy_sensor={'entity_id': 'sensor.a'})
        self.home.subentries['b'] = sub('b')
        finish = self.api.async_update_entry.side_effect
        self.api.async_update_entry.side_effect = RuntimeError('interrupted')
        with self.assertRaises(RuntimeError):
            self.migrate()
        self.edit_battery()
        self.api.async_update_entry.side_effect = finish
        self.restart()
        self.assertEqual(self.api.async_update_subentry.call_count, 1 + self.edits, 'migrated only once')
        battery = planner_bindings(self.home)[0].data
        self.assertEqual(battery['solcast_today_sensor'], 'sensor.new')
        self.assertEqual(battery['solar_energy_sensor'], 'sensor.a')

    def test_dict_entity_selectors_already_on_battery(self):
        from custom_components.smart_energy_planner.household import household_overview
        home = entry()
        home.subentries['b'] = sub('b', solcast_today_sensor={'entity_id': 'sensor.sun'})
        self.assertEqual(household_overview(home).data['solcast_today_sensor'], 'sensor.sun')

    def test_interrupted_ownership_move_resumes_without_rebinding_deleted_source(self):
        for mapped in (False, True):
            with self.subTest(mapped=mapped):
                self.home = entry(pv_count=1, pv_primary=True, pv_roofs=[dict(panels=10)],
                                  solcast_today_sensor='sensor.sun')
                self.home.subentries['b'] = sub('b')
                entity = NS(config_entry_id='home', config_subentry_id=None,
                            unique_id='home_solar_today', entity_id='sensor.renamed')
                device = NS(id='d', identifiers={(DOMAIN, 'home_solar')})
                if mapped:
                    device.config_entries_subentries = {'home': {None}, 'other': {'foreign'}}
                else:
                    device.config_entry_id, device.config_subentry_id = 'home', None
                self.registry = NS(entities={'e': entity}, async_update_entity=Mock(
                    side_effect=lambda identity, **kw: vars(entity).update(kw)))
                self.devices = NS(devices={'d': device}, async_update_device=Mock(side_effect=RuntimeError('stop')))
                with self.assertRaises(RuntimeError):
                    self.migrate()
                self.assertEqual(entity.config_subentry_id, 'pv')
                def transfer(identity, *, new_config_entry_id, new_config_subentry_id):
                    self.assertEqual((identity, new_config_entry_id, new_config_subentry_id), ('d', 'home', 'pv'))
                    if mapped:
                        device.config_entries_subentries['home'] = {new_config_subentry_id}
                    else:
                        device.config_subentry_id = new_config_subentry_id
                self.devices.async_update_device.side_effect = transfer
                self.restart()
                self.restart()
                self.registry.async_update_entity.assert_called_once_with('sensor.renamed',
                    config_entry_id='home', config_subentry_id='pv')
                self.assertEqual(self.devices.async_update_device.call_count, 2)
                if mapped:
                    self.assertEqual(device.config_entries_subentries, {'home': {'pv'}, 'other': {'foreign'}})
                else:
                    self.assertEqual(device.config_subentry_id, 'pv')
                del self.home.subentries['pv']
                self.home.subentries['new'] = sub('new', 'solar', solar_energy_sensor='sensor.other')
                self.restart()
                battery = planner_bindings(self.home)[0].data
                self.assertEqual(battery['solar_subentry_id'], 'pv')
                self.assertNotIn('solcast_today_sensor', battery)
                self.assertNotIn('solar_energy_sensor', battery)


class CompositionTest(unittest.TestCase):
    def test_daily_solar_meter_is_not_published_as_lifetime_history(self):
        from custom_components.smart_energy_planner.household import household_overview
        home = entry()
        home.subentries = {'b': sub('b', solar_subentry_id='pv'),
                           'pv': sub('pv', 'solar', solar_daily_energy_sensor='sensor.day')}
        battery, = planner_bindings(home)
        overview = household_overview(home)
        for binding in (battery, overview):
            with self.subTest(binding=binding.entry_id):
                self.assertIsNone(binding.data.get('solar_energy_sensor'))
        home.subentries['pv'].data['solar_energy_sensor'] = 'sensor.lifetime'
        for binding in (battery, overview):
            self.assertEqual(binding.data['solar_energy_sensor'], 'sensor.lifetime')

    def test_move_solar_to_subentry_resumes_after_partial_migration(self):
        from custom_components.smart_energy_planner.household import migrate_household_solar
        home = entry(pv_count=1, pv_primary=False, solar_energy_sensor='sensor.pv',
                     pv_roofs=[dict(panels=10, wp=400, tilt=90, orientation=180)],
                     solcast_today_sensor='sensor.sun', price_sensor='sensor.price')
        home.options = dict(pv_primary=True, pv_limit=3500)
        home.subentries = {'a': sub('a'), 'b': sub('b', solcast_today_sensor='sensor.stale')}
        def add(parent, child):
            parent.subentries[child.subentry_id] = child
        def update(parent, child, data):
            child.data = data
        def finish(parent, data, options):
            parent.data, parent.options = data, options
        api = NS(async_add_subentry=Mock(side_effect=add), async_update_subentry=Mock(side_effect=update),
                 async_update_entry=Mock(side_effect=interrupt_solar_cleanup))
        registry = NS(entities={'pv': NS(config_entry_id='home', config_subentry_id=None,
            unique_id='home_solar_today', entity_id='sensor.custom')}, async_update_entity=Mock())
        devices = NS(devices={}, async_update_device=Mock())
        with patch.dict('sys.modules', {'homeassistant.config_entries': NS(
                ConfigSubentry=lambda **kwargs: NS(subentry_id='pv', **kwargs))}):
            with self.assertRaises(RuntimeError):
                migrate_household_solar(NS(config_entries=api), home, registry, devices)
            api.async_update_entry.side_effect = finish
            for child in home.subentries.values():
                child.data = json.loads(json.dumps(dict(child.data)))
            for _ in range(2):
                migrate_household_solar(NS(config_entries=api), home, registry, devices)
        api.async_add_subentry.assert_called_once()
        self.assertEqual(home.options, {})
        self.assertEqual(home.data, dict(planner_kind='household', price_sensor='sensor.price',
                                         _overview_solar={'solar_subentry_id': 'pv'}))
        self.assertEqual(home.subentries['pv'].data['pv_limit'], 3500)
        self.assertEqual(home.subentries['pv'].data['pv_roofs'][0]['tilt'], 90)
        self.assertEqual(len(planner_bindings(home)), 2)
        for binding in planner_bindings(home):
            self.assertEqual(binding.data['solar_subentry_id'], 'pv')
            self.assertNotIn('solcast_today_sensor', binding.data)
        registry.async_update_entity.assert_called_with('sensor.custom', config_entry_id='home', config_subentry_id='pv')

    def test_external_source_survives_household_migration(self):
        from custom_components.smart_energy_planner.household import migrate_household_solar
        home = entry(solcast_today_sensor='sensor.sun', solcast_tomorrow_sensor='sensor.next')
        home.subentries = {'a': sub('a'), 'b': sub('b', 'price_window')}
        api = NS(async_update_subentry=lambda p, s, data, title=None: setattr(s, 'data', data), async_update_entry=Mock())
        migrate_household_solar(NS(config_entries=api), home, None, None)
        self.assertEqual(home.subentries['a'].data['solcast_tomorrow_sensor'], 'sensor.next')
        self.assertNotIn('solcast_today_sensor', home.subentries['b'].data)

    def test_contract_migration_preserves_quarterly_for_all_household_children(self):
        home = entry(solar_energy_sensor='sensor.pv_total')
        home.subentries = {
            'a': sub('a', price_resolution='quarter_hourly', battery_enabled=False),
            'b': sub('b', 'price_window', **{PRICE_WINDOW_MEMBERS: {'p': {'price_resolution':'quarter_hourly'}}}),
            'c': sub('c', 'demand'),
        }
        update = Mock(side_effect=lambda target, *, data: setattr(target, 'data', data))
        hass = NS(config_entries=NS(async_update_entry=update))
        migrate_household_price_resolution(hass, home)
        self.assertEqual(home.data['price_resolution'], 'quarter_hourly')
        self.assertEqual(len(planner_bindings(home)), 3)
        for binding in planner_bindings(home):
            self.assertEqual(binding.data['price_resolution'], 'quarter_hourly')
            self.assertNotIn('solar_energy_sensor', binding.data)
            self.assertNotIn('battery_enabled', binding.data)
        home.options = {'price_resolution':'hourly'}
        migrate_household_price_resolution(hass, home)
        update.assert_called_once()
        self.assertTrue(all(b.data['price_resolution'] == 'hourly' for b in planner_bindings(home)))

    def test_adoption_compares_saved_contract_to_household_default(self):
        home = entry()
        self.assertNotIn('price_resolution', adoption_conflicts(home, entry('old', 'battery', price_resolution='hourly')))
        conflicts = adoption_conflicts(home, entry('old', 'battery', price_resolution='quarter_hourly'))
        self.assertEqual(conflicts['price_resolution'], ('quarter_hourly', 'hourly'))

    def test_explicit_zero_tax_and_untyped_legacy_battery_are_not_erased(self):
        home = entry(export_price_tax_deduction=.11)
        old = entry('legacy', 'battery', export_price_tax_deduction=0)
        self.assertIn('export_price_tax_deduction', adoption_conflicts(home, old))
        old.data.pop('planner_kind')
        self.assertIn('export_price_tax_deduction', adoption_conflicts(home, old))

    def test_parent_sources_authoritative_and_child_policy_independent(self):
        home = entry(price_sensor='sensor.price', total_energy_sensor='sensor.house')
        home.options = {'price_sensor': 'sensor.changed'}
        home.subentries = {'a': sub('a', battery_capacity_kwh=10, price_sensor='stale'),
                           'b': sub('b', 'price_window', price_window_duration_hours=5)}
        a, b = planner_bindings(home)
        self.assertEqual(a.data['price_sensor'], 'sensor.changed')
        self.assertEqual(b.data['price_sensor'], 'sensor.changed')
        self.assertEqual(a.data['battery_capacity_kwh'], 10)
        self.assertEqual(b.data['price_window_duration_hours'], 5)
        self.assertNotIn('price_sensor', child_data(a.data))
        self.assertEqual(a.parent, home)

    def test_legacy_identity_survives_json_restart_and_removal(self):
        home = entry(price_sensor='sensor.price')
        payload = json.loads(json.dumps({'_legacy_entry_id': 'old-battery', 'battery_capacity_kwh': 10}))
        home.subentries = {'a': sub('a', **payload), 'b': sub('b', 'demand')}
        a, b = planner_bindings(home)
        self.assertEqual(a.entry_id, 'old-battery')
        self.assertEqual(a.subentry_id, 'a')
        self.assertEqual(b.entry_id, 'b')
        del home.subentries['a']
        self.assertEqual([p.entry_id for p in planner_bindings(home)], ['b'])
        self.assertEqual(home.data['price_sensor'], 'sensor.price')

    def test_adoption_reports_conflicts_instead_of_overwriting_sources(self):
        home = entry(price_sensor='sensor.a', total_energy_sensor='sensor.house')
        old = entry('legacy', 'battery', price_sensor={'entity_id': 'sensor.a'},
                    total_energy_sensor='sensor.other', solcast_today_sensor='sensor.sun')
        self.assertEqual(set(adoption_conflicts(home, old)), {'total_energy_sensor'})
        self.assertEqual(old.data['total_energy_sensor'], 'sensor.other')

    def test_conflict_defaults_match_runtime_export_tariff(self):
        home = entry(price_sensor='sensor.a', export_price_tax_deduction=.11)
        old = entry('legacy', 'price_window', price_sensor='sensor.a')
        self.assertEqual(adoption_conflicts(home, old), {})


class SharedSourcesTest(unittest.IsolatedAsyncioTestCase):
    async def test_identical_source_work_is_coalesced_and_errors_not_cached(self):
        shared = SharedSources()
        calls = []
        async def load():
            calls.append(1)
            await asyncio.sleep(0)
            return {'energy': [1]}
        first, second = await asyncio.gather(shared.async_cached('history', load),
                                             shared.async_cached('history', load))
        first['energy'].append(2)
        self.assertEqual(second, {'energy': [1]})
        self.assertEqual(len(calls), 1)
        shared.invalidate()
        await shared.async_cached('history', load)
        self.assertEqual(len(calls), 2)
        bad = AsyncMock(side_effect=ValueError('broken'))
        for _ in range(2):
            with self.assertRaises(ValueError):
                await shared.async_cached('bad', bad)
        self.assertEqual(bad.await_count, 2)


class AdoptionTest(unittest.IsolatedAsyncioTestCase):
    async def test_interrupted_registry_move_resumes_without_unloading_twice(self):
        hass, home, old, child, registry = self.fixture()
        update = registry.async_update_entity.side_effect
        registry.async_update_entity.side_effect = RuntimeError('interrupted')
        with self.assertRaises(RuntimeError):
            await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        self.assertIn('_adopted_by', old.data)
        self.assertEqual(registry.entities['sensor.strategy'].config_entry_id, 'legacy')
        registry.async_update_entity.side_effect = update
        await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        hass.config_entries.async_unload.assert_awaited_once_with('legacy')
        self.assertEqual(registry.entities['sensor.strategy'].config_entry_id, 'home')

    def fixture(self):
        home = entry(price_sensor='sensor.price')
        old = entry('legacy', 'battery', price_sensor='sensor.price')
        child = sub('child', _legacy_entry_id='legacy')
        home.subentries = {'child': child}
        entities = {'sensor.strategy': NS(entity_id='sensor.strategy', config_entry_id='legacy',
                         config_subentry_id=None, unique_id='legacy_battery_strategy')}
        def update(entity_id, **kwargs):
            for key, value in kwargs.items():
                setattr(entities[entity_id], key, value)
        registry = NS(entities=entities, async_update_entity=Mock(side_effect=update))
        def update_entry(target, **kwargs):
            for key, value in kwargs.items():
                setattr(target, key, value)
        manager = NS(async_get_entry=lambda identity: old if identity == 'legacy' else home,
                     async_entries=lambda domain: [home, old],
                     async_unload=AsyncMock(return_value=True),
                     async_update_entry=Mock(side_effect=update_entry))
        hass = NS(config_entries=manager, data={})
        return hass, home, old, child, registry

    async def test_adoption_moves_registry_not_unique_ids_or_persistent_state(self):
        hass, home, old, child, registry = self.fixture()
        await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        record = registry.entities['sensor.strategy']
        self.assertEqual(record.config_entry_id, 'home')
        self.assertEqual(record.config_subentry_id, 'child')
        self.assertEqual(record.unique_id, 'legacy_battery_strategy')
        self.assertEqual(old.data['_adopted_by'], {'entry_id': 'home', 'subentry_id': 'child'})
        self.assertEqual(old.data['price_sensor'], 'sensor.price')
        self.assertEqual(PlannerBinding(home, child).entry_id, 'legacy')
        await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        self.assertEqual(registry.async_update_entity.call_count, 1)

    async def test_failed_unload_does_not_move_or_mark_legacy(self):
        hass, home, old, child, registry = self.fixture()
        hass.config_entries.async_unload.return_value = False
        with self.assertRaises(ValueError):
            await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        registry.async_update_entity.assert_not_called()
        self.assertNotIn('_adopted_by', old.data)

    async def test_sources_changed_after_confirmation_are_rechecked(self):
        hass, home, old, child, registry = self.fixture()
        home.options = {'price_sensor': 'different'}
        with self.assertRaises(ValueError):
            await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        hass.config_entries.async_unload.assert_not_called()

    async def test_adopted_source_changes_and_serialized_restart_are_idempotent(self):
        hass, home, old, child, registry = self.fixture()
        await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        old.data = json.loads(json.dumps(old.data))
        home.options = {'price_sensor': 'new-price'}
        await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        self.assertEqual(PlannerBinding(home, child).data['price_sensor'], 'new-price')

    async def test_same_legacy_cannot_be_claimed_by_another_household(self):
        hass, home, old, child, registry = self.fixture()
        other = entry('other')
        other.subentries = {'different': sub('different')}
        entries = {'home': home, 'legacy': old, 'other': other}
        hass.config_entries.async_get_entry = entries.get
        hass.config_entries.async_entries = lambda domain: list(entries.values())
        old.data['_adopted_by'] = {'entry_id': 'other', 'subentry_id': 'different'}
        with self.assertRaises(ValueError):
            await async_adopt_legacy(hass, home, child, registry, NS(devices={}))
        registry.async_update_entity.assert_not_called()
