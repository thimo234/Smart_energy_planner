"""Synthetic Dec 11 regression; the live quarter-hour forecasts are not a fixture."""
import asyncio
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from partial_solar_assertions import assert_executable_plan
from test_battery_energy_accounting import coordinator, replay_full_plan

PV = 'laden_met_zonne_energie'


def run_plan(*, deadline=False, available=3.1, sale=.06, peak=.45, demand=2., known=True, concentrated=False,
             instance=None, elapsed=0, soc=61., source_boundary=1.):
    now = datetime.fromisoformat('2026-12-11T12:00:00+01:00')
    def rows(values, key, prices=False):
        return [dict(start=(now+timedelta(hours=i)).isoformat(),
                     end=(now+timedelta(hours=i+1)).isoformat(), **{key: v},
                     **({'price_known': known or i < 3} if prices else {})) for i, v in enumerate(values)]
    pv = [available+.2, .2] if concentrated else [available/2+.2]*2
    charge_rates = list(sale) if isinstance(sale, tuple) else [sale]*2
    data = dict(upcoming_energy_price_windows=rows([.44]*3+[peak]*4, 'price', True),
        upcoming_export_price_windows=rows(charge_rates+[.06]+[.01]*4, 'price', True),
        estimated_hourly_solar_forecast=rows(pv+[0.]*5, 'estimated_kwh'),
        estimated_hourly_home_demand=rows([.2,.2,0.]+[demand]*4, 'estimated_kwh'))
    boundary = (now + timedelta(hours=source_boundary)).isoformat()
    data['upcoming_export_price_windows'][0]['end'] = boundary
    data['upcoming_export_price_windows'][1]['start'] = boundary
    c = instance if instance is not None else coordinator()
    if not elapsed:
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_cycle_discharge_floor_kwh = 4.  # usable, above the 20% hard minimum
    namespace = c._build_plan_for_horizon.__globals__
    optimizer = namespace['optimize_battery_plan']
    trials = []
    def search(**kwargs):
        simulate = kwargs['simulate']
        def traced(candidate):
            trials.append(candidate[0])
            return simulate(candidate)
        kwargs['simulate'] = traced
        if deadline:
            # Deadline reached after the first real simulation (assessment still runs).
            kwargs['clock'] = lambda: 60. if trials else 0.
        return optimizer(**kwargs)
    with patch.dict(namespace, optimize_battery_plan=search):
        _, slots, result = replay_full_plan(timestamp=(now+timedelta(hours=elapsed)).isoformat(), fixture_data=data,
            live_battery_replan=bool(elapsed), soc=soc, reserve=60., profit=.08, isolated_cycles=True, snapshot_exports=True,
            optimizer_v2=True, instance=c)
    for slot in slots:
        slot['export_price'] = next(w['price'] for w in data['upcoming_export_price_windows']
            if datetime.fromisoformat(w['start']) <= slot['start'] < datetime.fromisoformat(w['end']))
    return result, slots, trials


class PartialPVPublicationTest(unittest.TestCase):
    def test_normal_publication_and_first_trial_deadline(self):
        for deadline in (False, True):
            with self.subTest(deadline=deadline):
                plan, slots, trials = run_plan(deadline=deadline)
                self.assertEqual(plan.battery_planner_engine, 'v2')
                windows = plan.planned_battery_mode_windows
                self.assertIn(PV, [w['mode'] for w in windows], (trials, plan.battery_planner_engine_reason))
                self.assertTrue(plan.planned_solar_charge_windows)
                self.assertFalse(plan.planned_grid_charge_windows)
                self.assertTrue(all(w['mode'] != 'ontladen_naar_net' for w in windows))
                self.assertTrue(all(w['start'] >= '2026-12-11T15:00' for w in windows
                                    if w['mode'] == 'ontladen' and not w.get('standby')))
                checked = assert_executable_plan(self, slots, windows, initial=6.1,
                    reserve=6., require_new_pv_profit=True)
                self.assertAlmostEqual(checked['energy'], 6.)
                self.assertAlmostEqual(checked['sold'], 3.2)
                self.assertAlmostEqual(checked['pv_sold'], 3.1)
                self.assertAlmostEqual(checked['pv_basis_cost'], .186)
                self.assertAlmostEqual(checked['pv_sold'] * .45 - checked['pv_basis_cost'], 1.209)
                self.assertAlmostEqual(checked['sold'] * .45 - checked['pv_basis_cost'], 1.254)
                self.assertFalse(checked['saw_full'])
                if deadline:
                    self.assertEqual(plan.battery_planner_engine_reason, 'time_budget')
                    self.assertEqual(trials, ['partial_solar'])

    def test_concentrated_surplus_reproduces_original_idle_timeout(self):
        # Same 3.1 kWh forecast, but the inverter can harvest only 3.0 in one hour.
        for deadline in (False, True):
            plan, slots, _ = run_plan(deadline=deadline, concentrated=True)
            self.assertTrue(plan.planned_solar_charge_windows)
            self.assertFalse(plan.planned_grid_charge_windows)
            trace = assert_executable_plan(self, slots, plan.planned_battery_mode_windows,
                initial=6.1, reserve=6., require_new_pv_profit=True)
            self.assertAlmostEqual(trace['pv_sold'], 3.)
            self.assertAlmostEqual(trace['sold']*.45 - trace['pv_basis_cost'], 1.215)
            self.assertAlmostEqual(trace['energy'], 6.)
            if deadline:
                self.assertEqual(plan.battery_planner_engine_reason, 'time_budget')

    def test_partial_solar_weighted_charge_cost_at_publication(self):
        for peak, accepted in ((.20, True), (.18, True), (.179, False)):
            with self.subTest(peak=peak):
                plan, slots, _ = run_plan(deadline=True, sale=(.01, .19), peak=peak)
                self.assertEqual(bool(plan.planned_solar_charge_windows), accepted)
                if accepted:
                    trace = assert_executable_plan(self, slots, plan.planned_battery_mode_windows,
                        initial=6.1, reserve=6., require_new_pv_profit=True)
                    self.assertAlmostEqual(trace['pv_basis_cost'], .31)

    def test_mid_charge_refresh_keeps_valid_partial_source(self):
        for deadline in (False, True):
            with self.subTest(deadline=deadline):
                c = coordinator()
                first, _, _ = run_plan(instance=c, deadline=deadline)
                c.data = first
                c._start_background_battery_search = lambda *args: None
                middle, slots, _ = run_plan(instance=c, elapsed=1, soc=76.5, deadline=deadline)
                windows = middle.planned_battery_mode_windows
                self.assertEqual([(w['start'], w['end']) for w in windows if w['mode'] == PV],
                                 [('2026-12-11T13:00:00+01:00', '2026-12-11T14:00:00+01:00')])
                trace = assert_executable_plan(self, slots, windows, initial=7.65, reserve=6.,
                                               require_new_pv_profit=True)
                self.assertAlmostEqual(trace['pv_sold'], 1.55)
                self.assertAlmostEqual(trace['energy'], 6.)
                self.assertFalse(trace['saw_full'])
                self.assertFalse(middle.planned_grid_charge_windows)

    def test_resized_home_outlet_obeys_acquired_pv_margin_after_idle_and_restart(self):
        for deadline in (False, True):
            for peak in (.04, .139):
                with self.subTest(deadline=deadline, peak=peak):
                    c = coordinator()
                    first, _, _ = run_plan(instance=c, deadline=deadline)
                    self.assertTrue(first.planned_solar_charge_windows)
                    c.data = first
                    c._start_background_battery_search = lambda *args: None
                    idle, _, _ = run_plan(instance=c, elapsed=2, soc=92., peak=peak,
                                          demand=1.9, deadline=deadline)
                    self.assertFalse(any(w['mode'].startswith('ontladen') for w in
                                         idle.planned_battery_mode_windows), idle.planned_battery_mode_windows)
                    now = datetime.fromisoformat('2026-12-11T14:00:00+01:00')
                    c.hass = SimpleNamespace(data={})
                    c._store_battery_cycle_state_snapshot(now)
                    restored = coordinator()
                    restored.hass = SimpleNamespace(data=json.loads(json.dumps(c.hass.data)))
                    restored.config_entry = c.config_entry
                    with patch.object(c._restore_recent_battery_cycle_state.__globals__['dt_util'],
                                      'now', return_value=now+timedelta(hours=1)):
                        restored._restore_recent_battery_cycle_state()
                    restored._start_background_battery_search = lambda *args: None
                    later, _, _ = run_plan(instance=restored, elapsed=3, soc=92., peak=peak,
                                           demand=1.9, deadline=False)
                    self.assertFalse(any(w['mode'].startswith('ontladen') for w in
                                         later.planned_battery_mode_windows), later.planned_battery_mode_windows)
                    restored.data = later
                    recovered, slots, _ = run_plan(instance=restored, elapsed=3, soc=92.,
                                                    peak=.14, demand=1.9)
                    self.assertTrue(any(w['mode'] == 'ontladen' for w in recovered.planned_battery_mode_windows))
                    trace = assert_executable_plan(self, slots, recovered.planned_battery_mode_windows,
                                                   initial=9.2, reserve=6.)
                    self.assertAlmostEqual(trace['energy'], 6.)

    def test_cancelled_source_is_cut_at_publication_and_persisted_without_soc(self):
        start = datetime.fromisoformat('2026-12-11T12:00:00+01:00')
        for elapsed, cause in ((1, 'battery_soc'), (.75, 'battery_soc'), (.75, 'demand_forecast')):
            with self.subTest(elapsed=elapsed, cause=cause):
                c = coordinator()
                c.hass = SimpleNamespace(data={}, states=SimpleNamespace(get=lambda _: None, async_all=lambda: []))
                c.data, _, _ = run_plan(instance=c, sale=(.19, .01))
                self.assertTrue(c.data.planned_solar_charge_windows)
                now = start + timedelta(hours=elapsed)
                ns = c._async_update_data.__globals__
                saved = []
                store = SimpleNamespace(async_load=AsyncMock(return_value={}),
                    async_save=AsyncMock(side_effect=lambda data: saved.append(json.dumps(data))))
                storage = MagicMock()
                storage.__getitem__.return_value.return_value = store
                c._schedule_source_error_retry = c._cancel_source_error_retry = Mock()
                if cause == 'demand_forecast':
                    c.config_entry.data['demand_forecast_sensor'] = 'sensor.missing'
                with patch.dict(ns, Store=storage), patch.object(ns['dt_util'], 'now', return_value=now), patch(
                        'custom_components.smart_energy_planner.household.is_self_forecast', return_value=False):
                    c.data = asyncio.run(c._async_update_data())
                self.assertEqual(c.data.status, 'waiting_for_' + cause)
                self.assertFalse(c.data.planned_battery_mode_windows)
                self.assertTrue(saved, 'cutoff must reach persistent storage in the cancelling refresh')
                c = coordinator()
                c.config_entry = SimpleNamespace(entry_id='battery', data={}, options={})
                c.hass = SimpleNamespace(data={ns['RUNTIME_STATE']: json.loads(saved[-1])})
                with patch.object(ns['dt_util'], 'now', return_value=now):
                    c._restore_recent_battery_cycle_state()
                self.assertEqual([(datetime.fromisoformat(a), datetime.fromisoformat(b), price)
                                  for a, b, _, price in c._partial_pv_stock['pending']], [(start, now, .19)])
                self.check_uncertain_source_outlets(c, 76.5, 1.55)

    def check_uncertain_source_outlets(self, c, soc, gain):
        c._start_background_battery_search = lambda *args: None
        idle, _, _ = run_plan(instance=c, elapsed=2, soc=soc, peak=.20, demand=1.9)
        self.assertFalse(any(w['mode'].startswith('ontladen') for w in idle.planned_battery_mode_windows),
                         idle.planned_battery_mode_windows)
        self.assertAlmostEqual(c._partial_pv_stock['quantity'], gain)
        self.assertAlmostEqual(c._partial_pv_stock['basis'], .19)
        c.data = idle
        # Restart during idle and recheck both sides of the actual margin.
        restored = coordinator()
        restored.config_entry = c.config_entry
        restored.hass = SimpleNamespace(data=json.loads(json.dumps(c.hass.data)))
        with patch.object(c._restore_recent_battery_cycle_state.__globals__['dt_util'], 'now',
                          return_value=datetime.fromisoformat('2026-12-11T15:00:00+01:00')):
            restored._restore_recent_battery_cycle_state()
        restored._start_background_battery_search = lambda *args: None
        restored.data, _, _ = run_plan(instance=restored, elapsed=3, soc=soc, peak=.269, demand=1.9)
        self.assertFalse(any(w['mode'].startswith('ontladen') for w in restored.data.planned_battery_mode_windows))
        valid, slots, _ = run_plan(instance=restored, elapsed=3, soc=soc, peak=.27, demand=1.9)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in valid.planned_battery_mode_windows))
        trace = assert_executable_plan(self, slots, valid.planned_battery_mode_windows, initial=soc/10, reserve=6.)
        self.assertAlmostEqual(trace['energy'], 6.)

    def test_unmetered_tariff_split_never_uses_forecast_as_measured_allocation(self):
        for soc, gain, restart in ((76.5, 1.55, False), (76.5, 1.55, True),
                                   (92., 3.10, False), (94., 3.30, True)):
            with self.subTest(soc=soc, restart=restart):
                c = coordinator()
                c.hass = SimpleNamespace(data={})
                c.data, _, _ = run_plan(instance=c, sale=(.19, .01))
                self.assertTrue(c.data.planned_solar_charge_windows)
                if restart:
                    restored = coordinator()
                    restored.config_entry = c.config_entry
                    restored.hass = SimpleNamespace(data=json.loads(json.dumps(c.hass.data)))
                    with patch.object(c._restore_recent_battery_cycle_state.__globals__['dt_util'], 'now',
                                      return_value=datetime.fromisoformat('2026-12-11T14:00:00+01:00')):
                        restored._restore_recent_battery_cycle_state()
                    c = restored
                self.check_uncertain_source_outlets(c, soc, gain)

    def test_native_export_boundary_inside_hour_is_preserved_in_receipt(self):
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.data, _, _ = run_plan(instance=c, sale=(.19, .01), source_boundary=.75)
        self.assertTrue(c.data.planned_solar_charge_windows)
        pending = c._partial_pv_stock['pending']
        self.assertEqual(pending[0][1], '2026-12-11T12:45:00+01:00')
        self.assertEqual(pending[0][3], .19)
        self.check_uncertain_source_outlets(c, 76.5, 1.55)

    def test_measured_refresh_replaces_unexecuted_source_mid_slot(self):
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c._start_background_battery_search = lambda *args: None
        c.data, _, _ = run_plan(instance=c, sale=(.19, .01))
        c.data, _, _ = run_plan(instance=c, elapsed=.75, soc=61., available=0., demand=0.)
        self.assertFalse(c.data.planned_solar_charge_windows)
        self.assertEqual(c._partial_pv_stock['pending'][-1][1], '2026-12-11T12:45:00+01:00')
        self.check_uncertain_source_outlets(c, 76.5, 1.55)

    def test_mid_charge_revalidates_weighted_source_across_both_hours(self):
        for deadline in (False, True):
            c = coordinator()
            c._start_background_battery_search = lambda *args: None
            c.data, _, _ = run_plan(instance=c, deadline=deadline, sale=(.19, .01), peak=.21)
            self.assertTrue(c.data.planned_solar_charge_windows)
            middle, _, _ = run_plan(instance=c, deadline=deadline, elapsed=1, soc=76.5,
                                     sale=(.19, .01), peak=.21)
            self.assertTrue(middle.planned_solar_charge_windows)

    def test_delayed_soc_does_not_reprice_elapsed_partial_pv(self):
        for deadline in (False, True):
            with self.subTest(deadline=deadline):
                c = coordinator()
                c._start_background_battery_search = lambda *args: None
                c.data, _, _ = run_plan(instance=c, deadline=deadline, sale=(.19, .01))
                # SOC has not updated at the first refresh. Its next increase
                # confirms energy spanning two different published tariffs.
                c.data, _, _ = run_plan(instance=c, elapsed=1, soc=61.,
                                        sale=(.001, .01))
                self.assertTrue(c.data.planned_solar_charge_windows)
                after, _, _ = run_plan(instance=c, deadline=deadline, elapsed=2, soc=92.,
                                       demand=1.9, peak=.139)
                self.assertFalse(any(w['mode'].startswith('ontladen') for w in
                                     after.planned_battery_mode_windows))

    def test_elapsed_partial_solar_revalidates_exact_tail_on_timeout(self):
        for label, soc, peak, known, historic, retained in (
                ('valid', 92., .45, True, None, True),
                ('still profitable', 92., .14, True, None, True),
                ('json restart', 92., .14, True, None, True),
                ('weighted PV receipt', 92., .18, True, None, True),
                ('weighted PV short of margin', 92., .179, True, None, False),
                ('insufficient measured stock', 90., .45, True, None, False),
                ('changed outlet below PV margin', 92., .139, True, None, False),
                ('missing outlet tariff', 92., .45, False, None, False),
                ('no household outlet', 92., .45, True, None, False),
                ('recorded acquisition margin', 92., .45, True, .38, False)):
            with self.subTest(label=label):
                c = coordinator()
                weighted = label.startswith('weighted')
                first, _, _ = run_plan(instance=c, deadline=True, sale=(.01, .19) if weighted else .06)
                c.data = first
                if label == 'json restart':
                    start = datetime.fromisoformat(first.planned_battery_mode_windows[0]['start'])
                    c.hass = SimpleNamespace(data={})
                    c._store_battery_cycle_state_snapshot(start)
                    restored = coordinator()
                    restored.hass = SimpleNamespace(data=json.loads(json.dumps(c.hass.data)))
                    restored.config_entry = c.config_entry
                    with patch.object(c._restore_recent_battery_cycle_state.__globals__['dt_util'],
                                      'now', return_value=start+timedelta(hours=2)):
                        restored._restore_recent_battery_cycle_state()
                    c = restored
                c._start_background_battery_search = lambda *args: None
                if weighted:
                    # A boundary SOC measurement, not a forecast, supports the .10 average.
                    c.data, _, _ = run_plan(instance=c, elapsed=1, soc=76.5, deadline=True, sale=(.01, .19))
                    self.assertTrue(c.data.planned_solar_charge_windows)
                c._battery_grid_charge_price = historic
                tail, _, _ = run_plan(instance=c, elapsed=2, soc=soc, deadline=True, peak=peak, known=known,
                                      demand=0. if label == 'no household outlet' else 2.,
                                      sale=.001 if weighted else .06)  # Do not reprice elapsed charges.
                actions = [(w['start'], w['end'], w['mode']) for w in tail.planned_battery_mode_windows]
                if retained:
                    self.assertEqual(actions, [(w['start'], w['end'], w['mode']) for w in
                                              first.planned_battery_mode_windows[1:]])
                    self.assertEqual(actions[-1], ('2026-12-11T15:00:00+01:00',
                                                   '2026-12-11T16:36:00+01:00', 'ontladen'))
                    self.assertEqual(tail.battery_planner_engine_reason, 'plan_retained')
                    self.assertIsNone(c._battery_grid_charge_price)
                    self.assertFalse(any(price is not None for _, price in c._battery_margin_state['lots']))
                else:
                    self.assertFalse(any(mode.startswith(('laden', 'ontladen')) for _, _, mode in actions))

    def test_weighted_partial_solar_uses_delivered_kwh_and_both_outlet_tariffs(self):
        from custom_components.smart_energy_planner.battery_optimizer import evaluate_battery_plan
        now = datetime.fromisoformat('2026-12-11T12:00:00+01:00')
        # Inverter clips 5 kWh at 2; 2 cheap kWh plus 1 expensive kWh cost .07/kWh, not .10.
        for home, sale, missing, accepted in ((.15, .15, None, True), (.149, .60, None, False),
                (.60, .149, None, False), (.60, .60, 0, False), (.60, .60, 2, False),
                (.60, None, 2, False)):
            with self.subTest(home=home, sale=sale, missing=missing):
                slots, windows = [], []
                for i, (production, demand, tariff) in enumerate(((5., 0., .01), (1., 0., .19), (0., 1., sale))):
                    start, end = now+timedelta(hours=i), now+timedelta(hours=i+1)
                    slots.append(dict(start=start, end=end, hours=1., price_known=True, import_price=home,
                        export_price=tariff, export_price_floor=None if i == missing else tariff,
                        solar_kwh=production, demand_kwh=demand, net_solar_kwh=production-demand))
                    windows.append(dict(start=start.isoformat(), end=end.isoformat(), mode=PV if i < 2 else 'ontladen_naar_net'))
                score = evaluate_battery_plan(slots, windows, now=now, initial=1., capacity=8., max_charge=2.,
                    max_discharge=3., discharge_floor=1., minimum_profit=.08, partial_solar=True)
                self.assertEqual(score is not None, accepted)

    def test_elapsed_partial_solar_without_proof_refuses_timeout_tail(self):
        for recipe in (None, ('partial_solar',), ('partial_solar', 'bad-end', .06, 4., 'bad-start')):
            c = coordinator()
            first, _, _ = run_plan(instance=c, deadline=True)
            c.data = first
            c._start_background_battery_search = lambda *args: None
            c._published_battery_recipe = recipe
            tail, _, _ = run_plan(instance=c, elapsed=2, soc=92., deadline=True)
            self.assertFalse(any(w['mode'].startswith(('ontladen', 'laden')) for w in tail.planned_battery_mode_windows))

    def test_existing_stock_cannot_finance_a_different_solar_recipe(self):
        # Only .08 kWh of demand versus .10 kWh already above reserve.
        for deadline in (False, True):
            plan, _, _ = run_plan(deadline=deadline, demand=.02)
            self.assertNotIn(PV, [w['mode'] for w in plan.planned_battery_mode_windows])

    def test_margin_boundary_uses_foregone_export(self):
        for price, expected in ((.139, False), (.14, True)):
            with self.subTest(price=price):
                plan, _, _ = run_plan(deadline=True, peak=price)
                self.assertEqual(PV in [w['mode'] for w in plan.planned_battery_mode_windows], expected)

    def test_invalid_partial_source_is_not_published(self):
        for deadline in (False, True):
            for invalid in [dict(available=0.), dict(peak=.13), dict(demand=0.), dict(known=False)]:
                with self.subTest(deadline=deadline, invalid=invalid):
                    plan, _, _ = run_plan(deadline=deadline, **invalid)
                    self.assertFalse(any(w['mode'].startswith('laden')
                                         for w in plan.planned_battery_mode_windows))
