"""Replay sensor feedback and independently integrate the emitted commands."""

import json
from datetime import datetime, timedelta
from pathlib import Path
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from test_battery_planner import SmartEnergyPlannerCoordinator
from custom_components.smart_energy_planner.battery_forecast import build_energy_balance_slots
from custom_components.smart_energy_planner.battery_models import SolarWindow
from custom_components.smart_energy_planner.price_models import PlannerWindow
from custom_components.smart_energy_planner.price_helpers import extend_price_window_tail


def feedback_slots(snapshot="2026_09_17", timestamp="2026-09-17T12:33:32+02:00", *, data=None):
    if data is None:
        data = json.loads((Path(__file__).parent / f"fixtures/battery_{snapshot}.json").read_text())
    parse = datetime.fromisoformat
    now = parse(timestamp)
    prices = [PlannerWindow(parse(w["start"]), parse(w["end"]), w["price"], w["price_known"])
              for w in data["upcoming_energy_price_windows"]]
    solar = [SolarWindow(parse(w["start"]), parse(w["end"]), w["estimated_kwh"], None, None)
             for w in data["estimated_hourly_solar_forecast"]]
    # Export tariff is absent from the supplied snapshot. Use import minus 0.10
    # as an explicit replay assumption; it does not affect today's net deficit.
    exports = [PlannerWindow(w.start, w.end, w.price - 0.10, w.price_known) for w in prices]
    slots = build_energy_balance_slots(
        price_windows=prices, export_price_windows=exports, solar_windows=solar,
        hourly_demand=data["estimated_hourly_home_demand"], horizon_start=now, demand_safety_margin=0,
    )
    return now, slots


def coordinator():
    c = SmartEnergyPlannerCoordinator.__new__(SmartEnergyPlannerCoordinator)
    c._active_charge_phase_end = None
    c._active_charge_phase_mode = "accu_uit"
    c._charge_session_started = True
    c._discharge_session_started = False
    c._battery_cycle_state_initialized = True
    return c


def replay():
    now, slots = feedback_slots()
    c = coordinator()
    solar, grid = c._plan_charge_windows_for_horizon(
        slots=slots, now=now, usable_capacity_kwh=8, current_remaining_capacity_kwh=3.2,
        max_charge_kw=3, max_discharge_kw=3, battery_min_profit=.08,
    )
    windows, mode = c._build_mode_windows_from_hourly_plan(
        slots=slots, now=now, planned_solar_charge_windows=solar, planned_grid_charge_windows=grid,
        initial_usable_energy_kwh=4.8, usable_capacity_kwh=8, battery_soc_percent=68,
        average_price=.30, average_export_price=.20, max_charge_kw=3, max_discharge_kw=3,
    )
    return now, slots, solar, grid, windows, mode


def replay_full_plan(snapshot="2026_09_17", timestamp="2026-09-17T12:33:32+02:00", soc=68,
                     discharging=False, reserve=20, max_charge=3, profit=.08, instance=None,
                     solar_margin=0, tax_deduction=.10, estimate_tomorrow=False, isolated_cycles=False,
                     snapshot_exports=False, external_demand=None, demand_margin=0,
                     optimizer_v2=False, optimizer_solar_only=False, fixture_data=None, legacy_options=None,
                     live_battery_replan=False, sample_at=None, soc_step=None):
    """Exercise final sensor scheduling with the already computed demand input."""
    data = fixture_data if fixture_data is not None else json.loads(
        (Path(__file__).parent / f"fixtures/battery_{snapshot}.json").read_text())
    now, slots = feedback_slots(snapshot, timestamp, data=data)
    prices = [PlannerWindow(s["start"], s["end"], s["import_price"], s["price_known"]) for s in slots]
    if estimate_tomorrow:
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        # Include the full known day, including prices before the replay time.
        prices = [PlannerWindow(datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']),
                                w['price'], w['price_known']) for w in data['upcoming_energy_price_windows']
                  if datetime.fromisoformat(w['start']) < midnight]
        prices = extend_price_window_tail(windows=prices, horizon_end=midnight+timedelta(days=1), fallback_price=None)
    exports = [PlannerWindow(w.start, w.end, w.price-tax_deduction, w.price_known) for w in prices]
    if snapshot_exports:
        exports = [PlannerWindow(datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']),
                                 w['price'], w['price_known']) for w in data['upcoming_export_price_windows']]
    solar = [SolarWindow(datetime.fromisoformat(w["start"]), datetime.fromisoformat(w["end"]),
                         w["estimated_kwh"], None, None) for w in data["estimated_hourly_solar_forecast"]]
    if estimate_tomorrow:
        slots = build_energy_balance_slots(price_windows=prices, export_price_windows=exports,
                                          solar_windows=solar, hourly_demand=data['estimated_hourly_home_demand'],
                                          horizon_start=now, demand_safety_margin=0)
    c = instance if instance is not None else coordinator()
    if instance is None:
        c._charge_session_started = not discharging
        c._discharge_session_started = discharging
    c.config_entry = SimpleNamespace(entry_id='battery', data={"battery_enabled": True, "battery_capacity_kwh": 10, "battery_min_soc_percent": 20,
                                          "battery_max_charge_kw": max_charge, "battery_max_discharge_kw": 3,
                                          "battery_min_profit_per_kwh": profit,
                                          "battery_demand_safety_margin": demand_margin,
                                          "battery_charge_safety_margin": solar_margin,
                                          "battery_optimizer_v2_full": optimizer_v2,
                                          "battery_optimizer_v2": optimizer_solar_only,
                                          "battery_no_charge_min_soc_percent": reserve}, options=legacy_options or {})
    namespace = c._build_plan_for_horizon.__globals__
    with patch.object(namespace["dt_util"], "now", return_value=now), patch.dict(namespace, {
        "build_hourly_home_demand_forecast": lambda **kwargs: data["estimated_hourly_home_demand"],
        "align_price_responsive_demand_to_cheap_hours": lambda demand, prices, **kwargs: demand,
    }):
        # Existing tests exercise the horizon algorithm; isolation is tested
        # separately through the production entry point.
        build = c._build_plan if isolated_cycles else c._build_plan_for_horizon
        result = build(
            external_hourly_demand=external_demand,
            planner_kind="battery", windows=[p for p in prices if p.price_known], all_windows=prices,
            export_windows=exports, all_export_windows=exports, battery_switch_windows=prices,
            price_average=None, export_price_average=None, current_price=prices[0].price,
            solar_forecast_kwh=sum(w.forecast_kwh for w in solar if w.start.date() == now.date()),
            solar_windows=solar, all_solar_windows=solar, solcast_confidence=None,
            lookback_average_kwh=20, total_energy_daily_average_kwh=20,
            non_heating_daily_average_kwh=20, hourly_demand_table={}, demand_adjustment_factor=1,
            battery_soc_percent=soc,
            price_resolution="quarter_hourly", source_status={"price_sensor": "ok"}, source_errors=[],
            **({"window_sample_at": sample_at} if sample_at is not None else {}),
            **({"window_soc_step": soc_step} if soc_step is not None else {}),
            **({"live_battery_replan": True} if live_battery_replan else {}),
        )
    return now, slots, result


def energy_trace(now, slots, windows, initial=6.8, max_charge=3, max_discharge=3):
    """Integrate mode duration and forecast power without clamping to capacity."""
    energy = initial
    trace = []
    for window in windows:
        for slot in slots:
            start = max(now, datetime.fromisoformat(window["start"]), slot["start"])
            end = min(datetime.fromisoformat(window["end"]), slot["end"])
            hours = max(0, (end - start).total_seconds() / 3600)
            net_kw = slot["net_solar_kwh"] / slot["hours"]
            rate = {"laden_van_net": max_charge, "laden_met_zonne_energie": min(max_charge, max(0, net_kw)),
                    "ontladen": -min(max_discharge, max(0, -net_kw)), "ontladen_naar_net": -max_discharge,
                    "accu_uit": 0}[window["mode"]]
            energy += hours * rate
            if hours:
                trace.append((end.isoformat(), energy, window["mode"]))
    return trace


def first_trial_deadline(instance, count=1):
    """Expire after a fixed number of real simulations, without changing production budgets."""
    namespace = instance._build_plan_for_horizon.__globals__
    optimize = namespace['optimize_battery_plan']

    def bounded(**kwargs):
        simulate = kwargs['simulate']
        finished = 0

        def simulate_first(candidate):
            nonlocal finished
            windows = simulate(candidate)
            finished += 1
            return windows

        return optimize(**{**kwargs, 'simulate': simulate_first, 'clock': lambda: 60. if finished >= count else 0.})

    return patch.dict(namespace, optimize_battery_plan=bounded)


class EnergyAccountingTest(unittest.TestCase):
    def test_removed_battery_controls_do_not_change_forecast_or_dispatch(self):
        options = dict(battery_enabled=False, battery_charge_safety_margin=50,
                       battery_demand_safety_margin=100, battery_solar_transition_buffer_minutes=30)
        _, _, expected = replay_full_plan(isolated_cycles=True)
        _, _, actual = replay_full_plan(isolated_cycles=True, legacy_options=options)
        self.assertTrue(expected.estimated_hourly_solar_forecast)
        self.assertTrue(expected.estimated_hourly_home_demand)
        self.assertTrue(expected.planned_battery_mode_windows)
        self.assertEqual(actual.estimated_hourly_solar_forecast, expected.estimated_hourly_solar_forecast)
        self.assertEqual(actual.estimated_hourly_home_demand, expected.estimated_hourly_home_demand)
        self.assertEqual(actual.planned_battery_mode_windows, expected.planned_battery_mode_windows)

    def test_solar_keeps_unpriced_opening_reserve_before_refill(self):
        with first_trial_deadline(coordinator()):
            now, slots, result = replay_full_plan(
                "2026_09_24_cheap_solar", "2026-09-24T20:04:29.361358+02:00",
                soc=28, discharging=True, reserve=60, max_charge=2.5,
            )
        self.assertEqual(result.planned_grid_charge_windows, [])
        solar = result.planned_solar_charge_windows
        self.assertAlmostEqual(sum(w['charge_kwh'] for w in solar), 7.2, places=4)
        commands = result.planned_battery_mode_windows
        pv = [w for w in commands if w['mode'] == 'laden_met_zonne_energie']
        self.assertEqual(len(pv), 1)
        trace = energy_trace(now, slots, commands, initial=2.8, max_charge=2.5)
        before = [e for end, e, _ in trace if end <= pv[0]['start']]
        self.assertAlmostEqual(min(before), 2.8, delta=.005)
        self.assertAlmostEqual(max(e for _, e, _ in trace), 10., delta=.005)

    def test_solar_moves_to_cheapest_sufficient_daytime_slots(self):
        # The snapshot has no opening price. Assume 14 ct/kWh explicitly:
        # using the 0.8 kWh below reserve requires proof of cost recovery.
        c = coordinator()
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_grid_charge_price = .14
        with first_trial_deadline(c):
            now, slots, result = replay_full_plan(
                "2026_09_24_cheap_solar", "2026-09-24T20:04:29.361358+02:00",
                soc=28, instance=c, reserve=60, max_charge=2.5,
            )
        self.assertEqual(result.planned_grid_charge_windows, [])
        solar = result.planned_solar_charge_windows
        self.assertTrue(solar, result.battery_planner_engine_reason)
        self.assertAlmostEqual(sum(w['charge_kwh'] for w in solar), 8., places=4)
        commands = result.planned_battery_mode_windows
        pv = [w for w in commands if w['mode'] == 'laden_met_zonne_energie']
        self.assertEqual(len(pv), 1, 'reserve release requires one uninterrupted refill')
        self.assertEqual(pv[0]['start'], '2026-09-25T12:15:00+02:00')
        trace = energy_trace(now, slots, commands, initial=2.8, max_charge=2.5)
        before = [e for end, e, _ in trace if end <= pv[0]['start']]
        self.assertAlmostEqual(before[-1], 2., delta=.005)
        self.assertGreaterEqual(min(e for _, e, _ in trace), 1.995)
        self.assertAlmostEqual(max(e for _, e, _ in trace), 10., delta=.005)

        # At <=22 ct/import the longest uninterrupted run has only 7.5 kWh.
        # Compare actual foregone export for every sufficient contiguous run,
        # rather than imposing a per-slot ceiling that requires a broken refill.
        costs = []
        cheap = longest = 0.
        for i, slot in enumerate(slots):
            available = min(2.5 * slot['hours'], max(0., slot['net_solar_kwh']))
            cheap = cheap + available if available and slot['import_price'] <= .22 else 0.
            longest = max(longest, cheap)
            remaining, cost = 8., 0.
            for later in slots[i:]:
                take = min(remaining, 2.5 * later['hours'], later['net_solar_kwh'])
                if take <= 0.:
                    break
                cost += take * later['export_price']
                remaining -= take
                if remaining < 1e-9:
                    costs.append(cost)
                    break
        self.assertAlmostEqual(longest, 7.5)
        spent = 0.
        start, end = (datetime.fromisoformat(pv[0][key]) for key in ('start', 'end'))
        for slot in slots:
            hours = max(0., (min(end, slot['end']) - max(start, slot['start'])).total_seconds() / 3600)
            spent += hours * min(2.5, max(0., slot['net_solar_kwh']) / slot['hours']) * slot['export_price']
        self.assertAlmostEqual(spent, min(costs), places=5)

    def test_solar_reserve_release_requires_at_cost_home_then_one_full_pv_block(self):
        from custom_components.smart_energy_planner.battery_optimizer import evaluate_battery_plan

        now = datetime.fromisoformat('2026-09-25T10:00:00+02:00')
        slots = [dict(start=now+timedelta(hours=i), end=now+timedelta(hours=i+1), hours=1.,
                      solar_kwh=pv, demand_kwh=demand, net_solar_kwh=pv-demand,
                      import_price=.30, export_price=.05, price_known=True)
                 for i, (pv, demand) in enumerate(((0., .5), (1., 0.), (1., 0.), (1., 0.)))]
        def command(i, mode):
            return dict(start=slots[i]['start'].isoformat(), end=slots[i]['end'].isoformat(), mode=mode)

        home = command(0, 'ontladen')
        first, second, late = (command(i, 'laden_met_zonne_energie') for i in (1, 2, 3))
        def score(commands, **changes):
            settings = dict(now=now, initial=.5, capacity=2., max_charge=1., max_discharge=1.,
                            fallback_reserve=1., allow_refill_backed_discharge=True, pv_reserve_cost=.30)
            return evaluate_battery_plan(slots, commands, **{**settings, **changes})

        valid = [home, first, second]
        self.assertTrue(score(valid).completed_solar_fill)
        self.assertAlmostEqual(score(valid, solar_factor=.75).end, 1.5)
        for commands, changes in ((valid, {'pv_reserve_cost': .31}), (valid, {'initial': .6}),
                ([home, first], {}), ([home, first, late], {}),
                ([home, first, dict(second, mode='laden_van_net')], {}),
                ([dict(home, mode='ontladen_naar_net'), first, second], {})):
            with self.subTest(commands=commands, changes=changes):
                self.assertIsNone(score(commands, **changes))

    def test_cheap_solar_waits_in_morning_then_completes_across_updates(self):
        _, _, result = replay_full_plan(
            "2026_09_24_cheap_solar", "2026-09-25T08:00:00+02:00",
            soc=20, reserve=60, max_charge=2.5,
        )
        self.assertEqual(result.battery_strategy, "accu_uit")
        _, history = self.run_feedback_updates(
            # Include the evening outlet; the battery is still full at 15:45.
            "2026_09_24_cheap_solar", "2026-09-25T11:45:00+02:00", 20, 94,
        )
        self.assertEqual(history[0][1].battery_strategy, "laden_met_zonne_energie")
        # Partial-PV discharge no longer has to wait for full; the sequential
        # oracle retains physical and strict grid completion checks.
        self.assertGreaterEqual(max(energy for _, _, energy in history), 6.)
        self.assertTrue(any(result.battery_strategy == 'laden_met_zonne_energie'
                            for _, result, _ in history))
        self.assertTrue(any(result.battery_strategy.startswith('ontladen') and energy < 9.95
                            for _, result, energy in history))

    def run_feedback_updates(self, snapshot, timestamp, soc, count, minutes=5, reserve=60):
        """Execute successive commands, update SOC, and reuse persisted state."""
        c = coordinator()
        now = datetime.fromisoformat(timestamp)
        energy = soc / 10
        history = []
        direction = 'charge'
        charge_source = None
        for _ in range(count):
            _, slots, result = replay_full_plan(
                snapshot, now.isoformat(), soc=energy * 10, reserve=reserve,
                max_charge=2.5, instance=c, isolated_cycles=True,
            )
            until = now + timedelta(minutes=minutes)
            executed = [{**w, "end": min(datetime.fromisoformat(w["end"]), until).isoformat()}
                        for w in result.planned_battery_mode_windows
                        if datetime.fromisoformat(w["start"]) < until]
            from bound_cycle_assertions import assert_bound_plan
            assert_bound_plan(self, now, slots, executed, initial=energy,
                              floor=2 + (getattr(c, '_battery_cycle_discharge_floor_kwh', None) or 0),
                              charging=direction == 'charge', solar_partial=True,
                              charge_source=charge_source)
            for w in executed:
                if w['mode'].startswith('laden_'):
                    if direction != 'charge' or charge_source != 'laden_van_net':
                        charge_source = w['mode']
                    direction = 'charge'
                elif w['mode'].startswith('ontladen'):
                    direction = 'discharge'
                    charge_source = None
            trace = energy_trace(now, slots, executed, initial=energy, max_charge=2.5)
            self.assertTrue(trace)
            self.assertGreaterEqual(min(row[1] for row in trace), 2 - .005)
            self.assertLessEqual(max(row[1] for row in trace), 10 + .005)
            energy = trace[-1][1]
            history.append((now, result, energy))
            now = until
        return c, history

    def test_september_23_cheap_charging_runs_across_updates(self):
        _, history = self.run_feedback_updates(
            "2026_09_23", "2026-09-23T13:55:04.999681+02:00", 81, 24,
        )
        self.assertTrue(all(r.battery_strategy in ("laden_met_zonne_energie", "laden_van_net") for _, r, _ in history))
        self.assertGreater(history[-1][2], 8.4)
        _, first, _ = history[0]
        self.assertTrue(any(w["mode"] == "ontladen" and w["start"].startswith("2026-09-23")
                            for w in first.planned_battery_mode_windows))
        self.assertTrue(first.planned_grid_charge_windows)
        self.assertTrue(all(w["price"] <= .186 for w in first.planned_grid_charge_windows))

    def test_september_24_incomplete_charge_waits_for_full_before_discharge(self):
        c, history = self.run_feedback_updates(
            "2026_09_24", "2026-09-24T19:53:04.854187+02:00", 30, 12,
        )
        self.assertTrue(all(r.battery_strategy == "accu_uit" for _, r, _ in history))
        self.assertFalse(c._discharge_session_started)
        self.assertAlmostEqual(history[-1][2], 3., delta=.005)

    def test_elapsed_fill_completion_requires_measurement_and_accepted_discharge(self):
        import copy
        now = datetime.fromisoformat('2026-10-26T04:15:00+01:00')
        c = coordinator()
        c.config_entry = SimpleNamespace(data={'battery_capacity_kwh': 10,
            'battery_min_soc_percent': 20}, options={})
        previous = dict(at=(now-timedelta(minutes=15)).isoformat(), energy=7.75,
            reserve=0., lots=[[7.75, .1]], credit=-.25, actions=[
                dict(start=(now-timedelta(minutes=15)).isoformat(),
                     end=(now-timedelta(minutes=9)).isoformat(), mode='laden_van_net',
                     solar_kw=0., grid_kw=2.5, power=0.),
                dict(start=(now-timedelta(minutes=9)).isoformat(), end=now.isoformat(),
                     mode='ontladen', solar_kw=0., grid_kw=0., power=1.)])
        original = copy.deepcopy(previous)
        # The accepted fill reached full, then used .15 kWh before sampling.
        c._reconcile_elapsed_battery_phase(previous, now, 98.5)
        self.assertFalse(c._charge_session_started)
        self.assertTrue(c._discharge_session_started)
        self.assertEqual(previous, original)  # No forecast lots or realized margin.
        for soc in (95., 97., 99.5):
            c._charge_session_started, c._discharge_session_started = True, False
            c._reconcile_elapsed_battery_phase(previous, now, soc)
            self.assertTrue(c._charge_session_started)
            self.assertFalse(c._discharge_session_started)
        # Matching a partial fill's endpoint is not proof of reaching maximum.
        incomplete = copy.deepcopy(previous)
        incomplete['energy'] = 7.5
        c._charge_session_started, c._discharge_session_started = True, False
        c._reconcile_elapsed_battery_phase(incomplete, now, 96.)
        self.assertTrue(c._charge_session_started)
        self.assertFalse(c._discharge_session_started)
        # Future discharge alone must not release an incomplete fill.
        future = copy.deepcopy(previous)
        future['actions'][1]['start'] = now.isoformat()
        future['actions'][1]['end'] = (now+timedelta(minutes=9)).isoformat()
        c._reconcile_elapsed_battery_phase(future, now, 98.5)
        self.assertTrue(c._charge_session_started)
        # Nor may stationary SOC, even at the expected endpoint, prove execution.
        stationary = copy.deepcopy(previous)
        stationary['energy'] = 7.85
        c._reconcile_elapsed_battery_phase(stationary, now, 98.5)
        self.assertTrue(c._charge_session_started)

    def _partial_solar_between_refreshes(self, *, measured_soc=None, refresh_profit=None, expensive_stock=False):
        c = coordinator()
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_cycle_discharge_floor_kwh = 4.
        options = dict(reserve=60, max_charge=2.5, instance=c, isolated_cycles=True)
        start, slots, first = replay_full_plan(
            "2026_09_23", "2026-09-24T16:40:04.999681+02:00", soc=62.5, **options)
        refresh = start + timedelta(minutes=15)
        self.assertTrue(c._charge_session_started)
        self.assertEqual(c._battery_charge_source, 'laden_met_zonne_energie')
        self.assertEqual(c._partial_pv_stock['quantity'], 0.)  # Admission is not acquisition.
        executed = [dict(w, end=min(refresh, datetime.fromisoformat(w['end'])).isoformat())
                    for w in first.planned_battery_mode_windows if datetime.fromisoformat(w['start']) < refresh]
        self.assertEqual([(w['start'], w['end'], w['mode']) for w in executed],
                         [(start.isoformat(), refresh.isoformat(), 'laden_met_zonne_energie')])
        # Feed back the independently integrated published command, or the original
        # adverse sensor reading. Do not treat later forecast PV as a measurement.
        delivered = energy_trace(start, slots, executed, initial=6.25, max_charge=2.5)[-1][1] - 6.25
        self.assertAlmostEqual(delivered, .319)
        soc = (6.25 + delivered) * 10 if measured_soc is None else measured_soc
        c.data = first
        if refresh_profit is not None:
            options['profit'] = refresh_profit
        if expensive_stock:
            # The opening stock cannot earn its cost even at the evening peak.
            c._battery_grid_charge_price = .50
            c._battery_margin_state = dict(
                at=refresh.isoformat(), energy=soc / 10 - 2., reserve=0.,
                lots=[[4., .36], [soc / 10 - 6., .50]], provenance_version=1,
                credit=0., actions=[], pending_actions=[])
        now, slots, result = replay_full_plan("2026_09_23", refresh.isoformat(), soc=soc, **options)
        trace = energy_trace(now, slots, result.planned_battery_mode_windows, initial=soc / 10, max_charge=2.5)
        self.assertTrue(trace)
        self.assertAlmostEqual(c._battery_cycle_discharge_floor_kwh, 4.)  # plus 2 kWh physical minimum
        self.assertGreaterEqual(min(e for _, e, _ in trace), 6. - 1e-6)
        return c, slots, result, trace

    def test_partial_solar_release_between_refreshes_keeps_reserve(self):
        # No additional profitable grid purchase: isolate the measured PV release.
        c, slots, result, trace = self._partial_solar_between_refreshes(refresh_profit=.18)
        self.assertFalse(c._charge_session_started)
        self.assertTrue(c._discharge_session_started)
        self.assertEqual(c._battery_charge_source, 'laden_met_zonne_energie')
        self.assertAlmostEqual(c._partial_pv_stock['quantity'], .319)
        self.assertAlmostEqual(c._partial_pv_stock['basis'], .22)  # dearest elapsed export tariff
        self.assertAlmostEqual(c._partial_pv_stock['reserve'], 4.)
        self.assertEqual([w['mode'] for w in result.planned_battery_mode_windows], ['accu_uit', 'ontladen'])
        home = result.planned_battery_mode_windows[-1]
        start, end = map(datetime.fromisoformat, (home['start'], home['end']))
        for slot in slots:
            if slot['start'] < end and start < slot['end']:
                self.assertGreaterEqual(slot['import_price'], .22 + .18)
        self.assertAlmostEqual(trace[-1][1], 6.)

    def test_partial_solar_followed_by_short_grid_refill_counts_only_measured_pv(self):
        c, slots, result, trace = self._partial_solar_between_refreshes()
        self.assertAlmostEqual(c._partial_pv_stock['quantity'], .319)
        self.assertAlmostEqual(c._partial_pv_stock['basis'], .22)
        self.assertAlmostEqual(c._partial_pv_stock['reserve'], 4.)
        self.assertTrue(c._charge_session_started)
        self.assertFalse(c._discharge_session_started)
        self.assertEqual(c._battery_charge_source, 'laden_van_net')
        self.assertEqual([w['mode'] for w in result.planned_battery_mode_windows],
                         ['laden_van_net', 'accu_uit', 'ontladen'])
        grid, idle, home = result.planned_battery_mode_windows
        self.assertAlmostEqual(max(e for _, e, _ in trace), 6.25 + .319 + .256)
        self.assertAlmostEqual(trace[-1][1], 6. + .03575)
        cloudy = [dict(s, net_solar_kwh=s['net_solar_kwh'] - .25 * s['solar_kwh']) for s in slots]
        stressed = energy_trace(slots[0]['start'], cloudy, result.planned_battery_mode_windows,
                                initial=6.569, max_charge=2.5)
        self.assertAlmostEqual(stressed[-1][1], 6.)
        start, end = map(datetime.fromisoformat, (home['start'], home['end']))
        self.assertGreaterEqual(start - datetime.fromisoformat(grid['end']), timedelta(minutes=30))
        for slot in slots:
            if slot['start'] < end and start < slot['end']:
                self.assertGreaterEqual(slot['import_price'], max(.22, grid['price']) + .08)

    def test_declining_soc_between_refreshes_earns_no_pv_or_reserve_release(self):
        measured = 62.18605176514447
        c, slots, result, trace = self._partial_solar_between_refreshes(measured_soc=measured)
        self.assertIsNone(c._partial_pv_stock)
        self.assertTrue(c._charge_session_started)
        self.assertFalse(c._discharge_session_started)
        self.assertEqual(c._battery_charge_source, 'laden_van_net')
        self.assertEqual([w['mode'] for w in result.planned_battery_mode_windows],
                         ['laden_van_net', 'accu_uit', 'ontladen'])
        # The opening stock above reserve also clears the evening tariff.
        self.assertAlmostEqual(trace[-1][1], 6. + .002)
        cloudy = [dict(s, net_solar_kwh=s['net_solar_kwh'] - .25 * s['solar_kwh']) for s in slots]
        stressed = energy_trace(slots[0]['start'], cloudy, result.planned_battery_mode_windows,
                                initial=measured / 10, max_charge=2.5)
        self.assertAlmostEqual(stressed[-1][1], 6.)
        self.assertAlmostEqual(max(e for _, e, _ in trace), measured / 10 + .256)

    def test_declining_soc_does_not_spend_uneconomic_opening_stock(self):
        measured = 62.18605176514447
        c, slots, result, trace = self._partial_solar_between_refreshes(
            measured_soc=measured, refresh_profit=.06, expensive_stock=True)
        self.assertIsNone(c._partial_pv_stock)
        self.assertEqual([w['mode'] for w in result.planned_battery_mode_windows],
                         ['accu_uit', 'laden_van_net', 'accu_uit', 'ontladen'])
        self.assertAlmostEqual(max(e for _, e, _ in trace), measured / 10 + .625)
        # The later home command is backed only by the new grid purchase.
        self.assertAlmostEqual(trace[-1][1], measured / 10 + .003, places=5)
        cloudy = [dict(s, net_solar_kwh=s['net_solar_kwh'] - .25 * s['solar_kwh']) for s in slots]
        stressed = energy_trace(slots[0]['start'], cloudy, result.planned_battery_mode_windows,
                                initial=measured / 10, max_charge=2.5)
        self.assertAlmostEqual(stressed[-1][1], measured / 10, places=5)

    def test_complete_charge_keeps_direction_until_boundary_across_updates(self):
        c, history = self.run_feedback_updates(
            "2026_09_23", "2026-09-23T13:55:04.999681+02:00", 81, 112, minutes=15,
        )
        self.assertTrue(any(r.battery_strategy.startswith('laden_') for _, r, _ in history))
        self.assertTrue(any(r.battery_strategy.startswith('ontladen') for _, r, _ in history))
        # The helper checks every executed transition, including mode changes
        # inside an update (not just the strategy label at its start).
        self.assertGreaterEqual(max(e for _, _, e in history), 9.995)
        self.assertAlmostEqual(min(e for _, _, e in history), 2., delta=.005)

    def test_committed_grid_refill_does_not_cancel_itself_halfway(self):
        _, history = self.run_feedback_updates(
            # October 22: reserve stock cannot earn revenue. Keep this timing
            # test economically valid without the additional 60% reserve.
            "2026_09_19_morning", "2026-09-19T12:30:00+02:00", 20, 60, reserve=20,
        )
        self.assertTrue(all(r.battery_strategy == "laden_van_net" for _, r, _ in history[2:36]))
        # Real bundling may complete the fill earlier and then serve home.
        # The feedback helper checks that no discharge starts before full.
        self.assertGreaterEqual(max(energy for _, _, energy in history), 9.995)

    def test_active_grid_cycle_still_rechecks_profit(self):
        c, history = self.run_feedback_updates(
            "2026_09_19_morning", "2026-09-19T12:30:00+02:00", 20, 15,
        )
        now, _, energy = history[-1]
        _, _, result = replay_full_plan(
            "2026_09_19_morning", (now + timedelta(minutes=5)).isoformat(),
            soc=energy * 10, reserve=60, max_charge=2.5, profit=.50, instance=c,
        )
        self.assertEqual(result.planned_grid_charge_windows, [])
        self.assertNotEqual(result.battery_strategy, "laden_van_net")

    def test_home_allocations_keep_fractional_slot_energy_until_scheduling(self):
        from custom_components.smart_energy_planner.battery_planner import plan_segment_discharge_kwh

        # Mid-slot refresh: rounding each allocation to six decimals shifts
        # the final stop relative to the joint home/export allocation.
        now = datetime.fromisoformat('2026-09-18T21:58:35+02:00')
        slots = [dict(start=now, hours=85/3600, import_price=.35, net_solar_kwh=-85/3600),
                 dict(start=now+timedelta(seconds=85), hours=.25, import_price=.35, net_solar_kwh=-.25)]
        for budget in (.2, .5):
            with self.subTest(budget=budget):
                plan = plan_segment_discharge_kwh(slots=slots, available_energy_kwh=budget,
                                                  max_discharge_kw=3.)
                self.assertEqual(plan[now], 85/3600)
                self.assertAlmostEqual(sum(plan.values()), min(budget, 85/3600+.25), places=12)

    def test_bounded_september_refills_have_physical_strict_outlets(self):
        from test_battery_partial_cycle_economics import imported_margin

        cases = (
            ("2026_09_18_full_cycle", "2026-09-18T21:58:35+02:00", 78, 60, 2.5),
            ("2026_09_18_reserve", "2026-09-18T21:24:16.994088+02:00", 81, 60, 2.5),
            ("2026_09_18_evening", "2026-09-18T19:24:56.329382+02:00", 95, 20, 2.5),
            ("2026_09_18", "2026-09-18T19:15:10.454352+02:00", 96, 60, 3.),
        )
        for snapshot, at, soc, reserve, kw in cases:
            with self.subTest(snapshot=snapshot):
                now, slots, result = replay_full_plan(snapshot, at, soc=soc, discharging=True,
                    reserve=reserve, max_charge=kw, profit=.08)
                # Audit the contiguous horizon recipe, not chart/estimated windows.
                # Publication can stop at the purchase; later use is feasible, not realized.
                commands = result.planned_battery_mode_windows
                grid, = result.planned_grid_charge_windows
                if snapshot == "2026_09_18_full_cycle":
                    # Confirm the audited purchase actually survives cycle isolation.
                    # Do not use the chart's estimated suffix as a discharge order.
                    _, _, published = replay_full_plan(
                        snapshot, at, soc=soc, discharging=True, reserve=reserve,
                        max_charge=kw, profit=.08, isolated_cycles=True,
                    )
                    self.assertEqual(published.planned_grid_charge_windows, [grid])
                    self.assertEqual(published.planned_battery_mode_windows,
                                     [w for w in commands if w["end"] <= grid["end"]])
                self.assertEqual(result.battery_reserved_energy_kwh, (reserve-20)/10)
                self.assertAlmostEqual(result.battery_energy_available_for_discharge_kwh, (soc-reserve)/10)
                self.assertTrue(result.battery_strategy.startswith('ontladen'))
                if reserve > 20:
                    self.assertTrue(result.battery_no_charge_reserve_active)
                for factor in (1., .75):
                    # Stress the SAME commands, not a plan reoptimized for cloud.
                    weather = [{**s, 'net_solar_kwh': s['net_solar_kwh']-(1-factor)*s['solar_kwh']}
                               for s in slots]
                    trace = energy_trace(now, weather, commands, initial=soc/10, max_charge=kw)
                    self.assertGreaterEqual(min(e for _, e, _ in trace), reserve/10-.005)
                    self.assertLessEqual(max(e for _, e, _ in trace), 10.+.005)
                    ledger = imported_margin(weather, commands, initial_usable=(soc-20)/10,
                                             reserve_usable=(reserve-20)/10, charge_kw=kw)
                    self.assertAlmostEqual(ledger['imported'], grid['charge_kwh'], delta=.001)
                    self.assertGreater(ledger['sold'], 0., ledger)
                    self.assertLessEqual(ledger['imported']-ledger['sold'], .5+1e-6, ledger)
                    self.assertGreaterEqual(ledger['margin'], .08-1e-9, ledger)
                    # Strict per-slot check; neither an evening peak nor PV or reserve
                    # may subsidize a below-floor outlet. These fills use a single rate.
                    charged_at = [s['import_price'] for s in weather
                                  if s['start'] < datetime.fromisoformat(grid['end'])
                                  and s['end'] > datetime.fromisoformat(grid['start'])]
                    self.assertEqual(len(set(charged_at)), 1)
                    self.assertGreater(ledger['value'] - ledger['imported']*charged_at[0], 0.)
                    for end, _, mode in trace:
                        if end <= grid['end'] or not mode.startswith('ontladen'):
                            continue
                        slot = next(s for s in weather if s['start'] < datetime.fromisoformat(end) <= s['end'])
                        self.assertTrue(slot['price_known'])
                        if slot['net_solar_kwh'] < 0:
                            self.assertGreaterEqual(slot['import_price']-charged_at[0], .08-1e-9)
                        if mode == 'ontladen_naar_net':
                            self.assertGreaterEqual(slot['export_price']-charged_at[0], .08-1e-9)

    def test_bounded_refill_rejected_when_evening_outlets_miss_margin(self):
        snapshot = '2026_09_18_full_cycle'
        data = json.loads((Path(__file__).parent / f'fixtures/battery_{snapshot}.json').read_text())
        # Same demand, reserve, SOC and cheap block. Remove only the evening
        # spread: .209 is just short of .130 + the configured .080 per kWh.
        for w in data['upcoming_energy_price_windows']:
            if w['start'] >= '2026-09-19T15:00:00+02:00':
                w['price'] = .209
        for isolated in (False, True):
            with self.subTest(isolated=isolated):
                now, slots, result = replay_full_plan(snapshot, '2026-09-18T21:58:35+02:00',
                    soc=78, discharging=True, reserve=60, max_charge=2.5, profit=.08,
                    fixture_data=data, isolated_cycles=isolated)
                self.assertFalse(result.planned_grid_charge_windows)
                self.assertFalse(any(w['mode'] == 'laden_van_net' for w in result.planned_battery_mode_windows))
                self.assertTrue(result.battery_no_charge_reserve_active)
                trace = energy_trace(now, slots, result.planned_battery_mode_windows, initial=7.8, max_charge=2.5)
                self.assertGreaterEqual(min(e for _, e, _ in trace), 6.-.005)

    def test_small_solar_window_gets_grid_topup_and_later_solar_respects_capacity(self):
        now, slots, result = replay_full_plan(
            "2026_09_19_morning", "2026-09-19T08:00:10.907547+02:00",
            # This test checks physical capacity; the 60% reserve stock
            # variant is covered by PreplannedRefillTest.
            soc=44, discharging=True, reserve=20, max_charge=2.5, isolated_cycles=True,
        )
        grid = result.planned_grid_charge_windows
        self.assertEqual(len(grid), 1)
        # The selected price band is now genuinely packed, not chart-merged.
        self.assertEqual(grid[0]["start"], "2026-09-19T12:30:00+02:00")
        self.assertGreater(grid[0]["charge_kwh"], 0.)
        self.assertLessEqual(grid[0]["charge_kwh"], 7.856)
        self.assertAlmostEqual(result.planned_solar_charge_windows[0]["charge_kwh"], .144)
        self.assertTrue(all(w["start"].startswith("2026-09-19") for w in result.planned_solar_charge_windows))
        windows = result.planned_battery_mode_windows
        trace = energy_trace(now, slots, windows, initial=4.4, max_charge=2.5)
        self.assertAlmostEqual(min(row[1] for row in trace), 2, delta=.001)
        self.assertLessEqual(max(row[1] for row in trace), 10.001)
        self.assertGreater(max(row[1] for row in trace), 9.)
        for previous, following in zip(windows, windows[1:]):
            self.assertEqual(previous["end"], following["start"])
        for window in windows:
            self.assertLess(window["start"], window["end"])
            # Existing energy may now cover home demand below the historical
            # purchase margin, including the estimated tail. New grid profit
            # remains covered by test_small_solar_window_does_not_override_minimum_grid_profit.
        self.assertIn("2026-09-19T18:30:00+02:00", [w["start"] for w in
                      windows + result.estimated_battery_mode_windows if w["mode"] == "ontladen"])
        for window in [*grid, *result.planned_solar_charge_windows]:
            mode = "laden_van_net" if window in grid else "laden_met_zonne_energie"
            measured = energy_trace(now, slots, [{**window, "mode": mode}], initial=0, max_charge=2.5)
            self.assertAlmostEqual(measured[-1][1], window["charge_kwh"], delta=.001)

    def test_small_solar_window_does_not_override_minimum_grid_profit(self):
        _, _, result = replay_full_plan(
            "2026_09_19_morning", "2026-09-19T08:00:10.907547+02:00",
            soc=44, discharging=True, reserve=60, max_charge=2.5, profit=.50,
        )
        self.assertEqual(result.planned_grid_charge_windows, [])

    def test_same_snapshot_without_profitable_grid_opportunity_keeps_reserve(self):
        now, slots, result = replay_full_plan(
            "2026_09_18_reserve", "2026-09-18T21:24:16.994088+02:00",
            soc=81, discharging=True, reserve=60, max_charge=2.5, profit=.50,
        )
        self.assertEqual(result.planned_grid_charge_windows, [])
        self.assertTrue(result.battery_no_charge_reserve_active)
        self.assertEqual(result.battery_reserved_energy_kwh, 4)
        self.assertAlmostEqual(result.battery_energy_available_for_discharge_kwh, 2.1)
        trace = energy_trace(now, slots, result.planned_battery_mode_windows, initial=8.1, max_charge=2.5)
        self.assertGreaterEqual(min(row[1] for row in trace), 6.0 - .005)

    def test_higher_configured_profit_rejects_latest_grid_cycle(self):
        _, _, result = replay_full_plan(
            "2026_09_18_evening", "2026-09-18T19:24:56.329382+02:00",
            soc=95, discharging=True, reserve=60, max_charge=2.5, profit=.20,
        )
        self.assertEqual(result.planned_grid_charge_windows, [])
        self.assertTrue(result.battery_no_charge_reserve_active)

    def test_equal_price_topup_adjoins_the_cheapest_block(self):
        now = datetime(2026, 9, 19, 12)
        slots = [dict(start=now+timedelta(minutes=15*i), end=now+timedelta(minutes=15*(i+1)),
                      hours=.25, import_price=.131 if i < 4 else .13 if i < 6 else .4,
                      net_solar_kwh=0 if i < 6 else -.625) for i in range(10)]
        _, grid = coordinator()._plan_charge_windows_for_horizon(
            slots=slots, now=now, usable_capacity_kwh=2.5, current_remaining_capacity_kwh=2.5,
            max_charge_kw=2, max_discharge_kw=3, battery_min_profit=.08,
        )
        self.assertEqual(len(grid), 1)
        self.assertEqual(grid[0]["start"], (now+timedelta(minutes=15)).isoformat())
        self.assertAlmostEqual(grid[0]["charge_kwh"], 2.5)

    def test_replanning_keeps_acquisition_price_floor_during_discharge(self):
        now = datetime(2026, 9, 19, 16)
        c = coordinator()
        c._battery_grid_charge_price = .13
        c._charge_session_started = False
        c._discharge_session_started = True
        slots = [dict(start=now+timedelta(hours=i), end=now+timedelta(hours=i+1), hours=1,
                      import_price=.132 if i == 0 else .21, export_price=.05,
                      net_solar_kwh=-1, demand_kwh=1, solar_kwh=0) for i in range(3)]
        windows, mode = c._build_mode_windows_from_hourly_plan(
            slots=slots, now=now, planned_solar_charge_windows=[], planned_grid_charge_windows=[],
            initial_usable_energy_kwh=2, usable_capacity_kwh=8, battery_soc_percent=40,
            average_price=.2, average_export_price=.1, max_charge_kw=3, max_discharge_kw=3,
            battery_min_profit=.08,
        )
        self.assertEqual(mode, "accu_uit")
        self.assertTrue(any(w["mode"] == "ontladen" for w in windows))
        self.assertTrue(all(datetime.fromisoformat(w["start"]) >= now+timedelta(hours=1)
                            for w in windows if w["mode"] == "ontladen"))

    def test_grid_purchase_floor_survives_restart_even_when_cycle_latch_expires(self):
        now = datetime.now()
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id="battery")
        c._battery_grid_charge_price = .131
        c._store_battery_cycle_state_snapshot(now - timedelta(days=1))
        restarted = coordinator()
        restarted.hass = c.hass
        restarted.config_entry = c.config_entry
        restarted._restore_recent_battery_cycle_state()
        self.assertEqual(restarted._battery_grid_charge_price, .131)

    def test_live_grid_charge_records_cost_before_next_refresh(self):
        now = datetime(2026, 9, 19, 13)
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id="battery")
        slots = [dict(start=now, end=now+timedelta(hours=1), hours=1,
                      import_price=.131, export_price=.03, net_solar_kwh=-1)]
        _, mode = c._build_mode_windows_from_hourly_plan(
            slots=slots, now=now, planned_solar_charge_windows=[],
            planned_grid_charge_windows=[dict(start=now.isoformat(), end=(now+timedelta(minutes=30)).isoformat(),
                                              charge_kwh=1.5, usable_hours=.5)],
            initial_usable_energy_kwh=4, usable_capacity_kwh=8, battery_soc_percent=60,
            average_price=.2, average_export_price=.1, max_charge_kw=3, max_discharge_kw=3,
        )
        self.assertEqual(mode, "laden_van_net")
        self.assertEqual(c._battery_grid_charge_price, .131)
        runtime_key = c._store_battery_cycle_state_snapshot.__globals__["RUNTIME_STATE"]
        self.assertEqual(c.hass.data[runtime_key]["battery"]["battery_grid_charge_price"], .131)

    def test_full_sensor_plan_preserves_energy_limited_stop_times(self):
        now, slots, result = replay_full_plan("2026_09_18", "2026-09-18T19:15:10+02:00", soc=96, discharging=True)
        windows = result.planned_battery_mode_windows
        trace = energy_trace(now, slots, windows, initial=9.6)
        self.assertGreaterEqual(min(row[1] for row in trace), 2.0 - 0.005)
        self.assertLessEqual(max(row[1] for row in trace), 10.0 + 0.005)
        for previous, following in zip(windows, windows[1:]):
            self.assertEqual(previous["end"], following["start"])
        discharge_end = next(w["end"] for w in windows if w["mode"] == "ontladen")
        self.assertIn({"at": discharge_end, "mode": "accu_uit"}, result.planned_battery_mode_schedule)

    def test_small_charge_does_not_create_full_battery(self):
        now = datetime(2026, 9, 17, 12)
        _, energy, _ = coordinator()._append_charge_window_mode(
            hourly_modes=[], slot={"start": now, "import_price": .16},
            charge_window={"end": now + timedelta(minutes=10), "charge_kwh": .5},
            mode="laden_van_net", price_key="import_price", now=now, current_mode="accu_uit",
            sim_usable_energy_kwh=1, usable_capacity_kwh=8, max_charge_kw=3,
        )
        self.assertEqual(energy, 1.5)

    def test_partial_charge_waits_for_full_before_discharge(self):
        now = datetime(2026, 9, 17, 12)
        slots = [dict(start=now+timedelta(hours=i), end=now+timedelta(hours=i+1), hours=1,
                      import_price=.16 if i == 0 else .42, export_price=.10,
                      net_solar_kwh=-1, demand_kwh=1, solar_kwh=0) for i in range(5)]
        windows, _ = coordinator()._build_mode_windows_from_hourly_plan(
            slots=slots, now=now, planned_solar_charge_windows=[],
            planned_grid_charge_windows=[dict(start=now.isoformat(), end=(now+timedelta(minutes=10)).isoformat(),
                                              usable_hours=1/6, charge_kwh=.5)],
            initial_usable_energy_kwh=1, usable_capacity_kwh=8, battery_soc_percent=30,
            average_price=.30, average_export_price=.20, max_charge_kw=3, max_discharge_kw=3,
        )
        trace = energy_trace(now, slots, windows, initial=3)
        self.assertGreaterEqual(min(row[1] for row in trace), 2.0 - 1e-5)
        self.assertAlmostEqual(trace[-1][1], 3.5)
        self.assertFalse(any(w['mode'] == 'ontladen' for w in windows))
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows))

    def test_grid_topup_does_not_reuse_the_same_cheap_slot(self):
        now = datetime(2026, 9, 17, 12)
        slots = [dict(start=now+timedelta(minutes=15*i), end=now+timedelta(minutes=15*(i+1)),
                      hours=.25, import_price=.16 if i == 0 else .42, net_solar_kwh=-.25)
                 for i in range(4)]
        _, grid = coordinator()._plan_charge_windows_for_horizon(
            slots=slots, now=now, usable_capacity_kwh=.75, current_remaining_capacity_kwh=.75,
            max_charge_kw=3, max_discharge_kw=3, battery_min_profit=.08,
        )
        self.assertAlmostEqual(sum(w["charge_kwh"] for w in grid), .75)

    def test_unknown_purchase_or_insufficient_estimated_demand_cannot_justify_new_grid_cycle(self):
        now = datetime(2026, 9, 17, 12)
        for unknown_index in (0, 1):
            slots = [dict(start=now+timedelta(hours=i), end=now+timedelta(hours=i+1),
                          hours=1, import_price=.16 if i == 0 else .42, net_solar_kwh=-1,
                          price_known=i != unknown_index) for i in range(2)]
            c = coordinator()
            c._charge_session_started = False
            _, grid = c._plan_charge_windows_for_horizon(
                slots=slots, now=now, usable_capacity_kwh=8, current_remaining_capacity_kwh=3.2,
                max_charge_kw=3, max_discharge_kw=3, battery_min_profit=.08,
            )
            self.assertEqual(grid, [])

    def test_feedback_commands_respect_physical_capacity(self):
        now, slots, _, _, windows, mode = replay()
        self.assertEqual(mode, "laden_van_net")  # Estimated later prices may now support the fill.
        trace = energy_trace(now, slots, windows)
        self.assertGreaterEqual(min(row[1] for row in trace), 2.0 - 0.005)
        self.assertLessEqual(max(row[1] for row in trace), 10.0 + 0.005)


if __name__ == "__main__":
    now, slots, result = replay_full_plan()
    trace = energy_trace(now, slots, result.planned_battery_mode_windows)
    print(result.battery_strategy, "energy range", min(row[1] for row in trace), max(row[1] for row in trace))
    for window in result.planned_battery_mode_windows:
        print(window)
