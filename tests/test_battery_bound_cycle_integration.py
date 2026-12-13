"""Independent physical checks through the complete production coordinator."""
from copy import copy
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_battery_energy_accounting import coordinator, energy_trace, replay_full_plan

NOW = datetime(2026, 11, 14, 16, tzinfo=timezone.utc)


def scenario(count=16, demand_hours=12, charging=False, unknown_from=None):
    rows = []
    for i in range(count):
        home = 1. if i < demand_hours and not charging else 0.
        if charging and 4 <= i < 12:
            home = 1.
        rows.append(dict(start=NOW + timedelta(hours=i), end=NOW + timedelta(hours=i+1),
            hours=1., import_price=.10 if charging and i < 4 else .80,
            export_price=.01, price_known=unknown_from is None or i < unknown_from,
            solar_kwh=0., demand_kwh=home, net_solar_kwh=-home))
    return rows


def replay(c, slots, soc=100., reserve=70., now=NOW, max_charge=2.5, live=False, profit=.10):
    with patch('test_battery_energy_accounting.feedback_slots', return_value=(now, slots)):
        return replay_full_plan('2026_09_19_morning', now.isoformat(), soc=soc,
            reserve=reserve, profit=profit, max_charge=max_charge,
            tax_deduction=.79, external_demand=[dict(start=s['start'].isoformat(),
                end=s['end'].isoformat(), estimated_kwh=s['demand_kwh']) for s in slots],
            instance=c, isolated_cycles=True, live_battery_replan=live)[2]


class BoundCycleIntegrationTest(unittest.TestCase):
    def new(self, charging=False):
        c = coordinator()
        c._charge_session_started = charging
        c._discharge_session_started = not charging
        c._battery_cycle_discharge_floor_kwh = None
        return c

    def test_ended_grid_fill_compares_discharge_with_profitable_extension(self):
        for step in (15, 60):
            for soc, tariff, ended, split, expected in (
                (94., .78, True, False, 'ontladen'),
                (94., .02, True, False, 'laden_van_net'),
                (90., .78, True, False, 'ontladen'),
                (85., .78, True, False, 'ontladen'),
                (85., .02, True, False, 'laden_van_net'),
                (70., .78, True, False, None),
                (85., .78, False, False, None),
                (98., .78, False, False, None),
                (98., .78, False, True, None),
            ):
                with self.subTest(step=step, soc=soc, tariff=tariff, ended=ended, split=split):
                    c = self.new(charging=True)
                    c._battery_charge_source = 'laden_van_net'
                    start = (NOW-timedelta(hours=1)).isoformat()
                    end = (NOW if ended else NOW+timedelta(minutes=15)).isoformat()
                    window = dict(start=start, end=end, mode='laden_van_net')
                    c._battery_block_timing = dict(windows=[window])
                    c._battery_margin_state = dict(
                        at=start, energy=6.5,
                        reserve=0., credit=0., lots=[[6.5, .05]],
                        actions=[dict(window, solar_kw=0., grid_kw=2.5, import_price=.05)],
                    )
                    if split:
                        action = c._battery_margin_state['actions'][0]
                        c._battery_margin_state['actions'] = [dict(action, end=NOW.isoformat()),
                                                              dict(action, start=NOW.isoformat())]
                    slots = []
                    for m in range(0, 11*60, step):
                        hours = step/60
                        # Leave enough time for a 36-minute extension and the
                        # required 30-minute idle period before costly demand.
                        demand = hours if m >= 120 else 0.
                        slots.append(dict(start=NOW+timedelta(minutes=m),
                            end=NOW+timedelta(minutes=m+step), hours=hours,
                            import_price=tariff if m < 60 else .80, export_price=.01,
                            price_known=True, solar_kwh=0., demand_kwh=demand, net_solar_kwh=-demand))
                    result = replay(c, slots, soc=soc)
                    active = [w for w in result.planned_battery_mode_windows
                              if w['mode'] != 'accu_uit' and not w.get('standby')]
                    if expected is None:
                        self.assertFalse(any(w['mode'].startswith('ontladen') for w in active), active)
                        if not ended:
                            later = replay(c, slots, soc=98., now=NOW+timedelta(minutes=31))
                            discharge = [w for w in later.planned_battery_mode_windows
                                         if w['mode'].startswith('ontladen')]
                            self.assertTrue(discharge, later.planned_battery_mode_windows)
                            self.assertGreaterEqual(datetime.fromisoformat(discharge[0]['start']),
                                                    NOW+timedelta(minutes=30))
                    else:
                        self.assertTrue(active and active[0]['mode'].startswith(expected), active)
                        self.assertTrue(any(w['mode'].startswith('ontladen') for w in active), active)
                        self.assertEqual(c._charge_session_started, expected == 'laden_van_net')
                        if expected == 'ontladen':
                            trace = energy_trace(NOW, slots, active, initial=soc/10, max_charge=2.5)
                            self.assertGreaterEqual(min(e for _, e, _ in trace), 7.-.005)

    def test_expired_leftover_does_not_block_independent_refill_or_reverse_it(self):
        for outlet, floor, admitted in ((.80, 5., True), (.80, 0., True), (.16, 5., False)):
            with self.subTest(outlet=outlet, floor=floor):
                slots = scenario(count=16, charging=True)
                for slot in slots:
                    if slot['demand_kwh']:
                        slot['import_price'] = outlet
                c = self.new()
                c._battery_grid_charge_price = .30
                c._battery_cycle_discharge_floor_kwh = floor
                c._released_window_kwh = lambda now: .5
                result = replay(c, slots, soc=80., reserve=70.)
                def active(result):
                    return [w for w in result.planned_battery_mode_windows
                            if w['mode'] != 'accu_uit' and not w.get('standby')]
                commands = active(result)
                buys = [w for w in commands if w['mode'] == 'laden_van_net']
                self.assertEqual(bool(buys), admitted, commands)
                if admitted:
                    self.assertEqual(commands[0]['mode'], 'laden_van_net')
                    self.assertTrue(any(w['mode'] == 'ontladen' for w in commands))
                    tick = datetime.fromisoformat(buys[0]['start']) + timedelta(minutes=5)
                    c.data = result
                    with patch.object(c, '_start_background_battery_search'):
                        next_plan = replay(c, slots, soc=82., reserve=70., now=tick, live=True)
                    current = next(w for w in next_plan.planned_battery_mode_windows
                                   if datetime.fromisoformat(w['start']) <= tick < datetime.fromisoformat(w['end']))
                    self.assertEqual(current['mode'], 'laden_van_net', active(next_plan))

    def test_measured_linked_receipt_changes_executable_home_only_after_expiry(self):
        start = NOW - timedelta(hours=3)
        charge_end = start + timedelta(hours=1)
        # 80% may be 8.05 kWh; 87.5% may be 8.745 kWh.
        for expiry, allowed in ((NOW, .695), (NOW + timedelta(minutes=15), 0.)):
            with self.subTest(expiry=expiry):
                c = self.new()
                c._battery_grid_charge_price = .30
                c._battery_cycle_discharge_floor_kwh = 5.
                meter = [None, 10.]
                c._observe_window_energy(start, 8., 2.5, meter, step_kwh=.1)
                original = [dict(start=start.isoformat(), end=charge_end.isoformat(), mode='laden_van_net'),
                            dict(start=(NOW - timedelta(hours=1)).isoformat(), end=expiry.isoformat(), mode='ontladen')]
                c._publish_window_commands(start, original)
                c._observe_window_energy(charge_end, 9., 2.5, meter, step_kwh=.1)
                c._publish_window_commands(charge_end, original[1:])
                slots = scenario(count=6)
                for slot in slots:
                    slot['import_price'] = .15
                c._battery_block_timing = {'windows': original[1:]}
                build = c._build_plan
                with patch.object(c, '_build_plan', side_effect=lambda **kw: build(**kw, window_sample_at=NOW, window_soc_step=.1)):
                    plan = replay(c, slots, soc=87.5)
                commands = plan.planned_battery_mode_windows
                self.assertAlmostEqual(c._released_window_kwh(NOW), allowed)
                self.assertFalse(any(w['mode'] in ('laden_van_net', 'ontladen_naar_net') for w in commands))
                self.assertAlmostEqual(energy_trace(NOW, slots, commands, initial=8.75)[-1][1],
                                       8.75 - allowed/3, places=5)

    def test_published_home_suffix_cannot_outlive_its_measured_allowance(self):
        slots = scenario(count=6)
        for row in slots:
            row['import_price'] = .15
        for quantity in (0., 1.5):
            with self.subTest(quantity=quantity):
                c = self.new()
                c._battery_grid_charge_price = .30
                c._released_window_kwh = lambda now: quantity
                c._battery_block_timing = {'windows': [dict(start=NOW.isoformat(),
                    end=slots[2]['end'].isoformat(), mode='ontladen')]}
                result = replay(c, slots, soc=100., reserve=70.)
                trace = energy_trace(NOW, slots, result.planned_battery_mode_windows, initial=10.)
                self.assertAlmostEqual(trace[-1][1], 10. - quantity/3, places=3)

    def test_slow_grid_fill_before_ninety_percent_survives_refresh(self):
        for step in (15, 60):
            with self.subTest(step=step):
                slots = [dict(start=NOW+timedelta(minutes=m), end=NOW+timedelta(minutes=m+step),
                              hours=step/60, import_price=.262 if m < 120 else .80,
                              export_price=.01, price_known=True, solar_kwh=0.,
                              demand_kwh=step/60 if m >= 120 else 0.,
                              net_solar_kwh=-step/60 if m >= 120 else 0.)
                         for m in range(0, 11*60, step)]
                c = self.new(charging=True)
                c._battery_charge_source = 'laden_van_net'
                window = dict(start=(NOW-timedelta(hours=1)).isoformat(),
                              end=(NOW+timedelta(minutes=26, seconds=24)).isoformat(),
                              mode='laden_van_net')
                c._battery_block_timing = dict(windows=[window])
                c._battery_margin_state = dict(
                    at=(NOW-timedelta(minutes=15)).isoformat(), energy=6.65,
                    reserve=0., credit=0., lots=[[6.65, .262]],
                    actions=[dict(window, solar_kw=0., grid_kw=2.5, import_price=.262)])
                # 10 kWh battery: 0.25 kWh gained per quarter, not 0.625.
                for minutes, soc in ((0, 89.), (1, 89.1), (15, 91.5), (15, 91.5), (30, 94.)):
                    tick = NOW + timedelta(minutes=minutes)
                    # Check the one-minute refresh without changing the quarter-hour samples.
                    result = replay(copy(c) if minutes == 1 else c, slots, soc=soc, now=tick,
                                    reserve=60., profit=.02)
                    active = [w for w in result.planned_battery_mode_windows if w['mode'] != 'accu_uit']
                    self.assertEqual([w['mode'] for w in active], ['laden_van_net', 'ontladen'])
                    self.assertEqual(datetime.fromisoformat(active[0]['start']), tick)
                    end = datetime.fromisoformat(active[0]['end'])
                    self.assertAlmostEqual((end-tick).total_seconds()/3600, (100-soc)/10, places=4)
                    self.assertEqual(datetime.fromisoformat(active[1]['start']), NOW+timedelta(hours=2))
                    self.assertEqual(datetime.fromisoformat(active[1]['end']), NOW+timedelta(hours=6))

    def test_tail_rate_requires_continuous_grid_evidence(self):
        def charging():
            c = self.new(charging=True)
            c._battery_charge_source = 'laden_van_net'
            window = dict(start=(NOW-timedelta(hours=1)).isoformat(),
                          end=(NOW+timedelta(hours=1)).isoformat(), mode='laden_van_net')
            c._battery_block_timing = dict(windows=[window])
            c._battery_margin_state = dict(at=(NOW-timedelta(minutes=15)).isoformat(),
                                           energy=6.65, actions=[dict(window, grid_kw=2.5)])
            return c

        for key, value in (('mode', 'laden_van_zon'), ('grid_kw', 0.),
                           ('start', (NOW-timedelta(minutes=10)).isoformat())):
            with self.subTest(key=key):
                c = charging()
                c._battery_margin_state['actions'][0][key] = value
                self.assertEqual(c._grid_fill_tail_rate(NOW, 89., 6.9, 2.5), 2.5)
        for soc, energy in ((79., 6.9), (100., 6.9), (89., 6.65), (89., 6.6), (89., 7.4)):
            self.assertEqual(charging()._grid_fill_tail_rate(NOW, soc, energy, 2.5), 2.5)
        c = charging()
        c._bounded_grid_window = {}
        self.assertEqual(c._grid_fill_tail_rate(NOW, 89., 6.9, 2.5), 2.5)
        c = charging()
        self.assertAlmostEqual(c._grid_fill_tail_rate(NOW, 89., 6.9, 2.5), 1.)
        for minute in range(1, 8):
            tick = NOW + timedelta(minutes=minute)
            c._battery_margin_state.update(at=(tick-timedelta(minutes=1)).isoformat(),
                                           energy=6.9+(minute-1)/60)
            self.assertAlmostEqual(c._grid_fill_tail_rate(tick, 89.+minute/6, 6.9+minute/60, 2.5), 1.)
        c._battery_block_timing = {}
        self.assertEqual(c._grid_fill_tail_rate(tick, 90., 7., 2.5), 2.5)

    def test_slow_grid_fill_is_extended_before_the_published_end(self):
        start = NOW - timedelta(hours=1)
        old_end = NOW + timedelta(minutes=5)
        slots = [dict(start=NOW+timedelta(minutes=m), end=NOW+timedelta(minutes=m+15),
                      hours=.25, import_price=.02 if m < 60 else .80,
                      export_price=.01, price_known=True, solar_kwh=0.,
                      demand_kwh=.25 if m >= 60 else 0.,
                      net_solar_kwh=-.25 if m >= 60 else 0.)
                 for m in range(0, 11*60, 15)]
        c = self.new(charging=True)
        c._battery_charge_source = 'laden_van_net'
        window = dict(start=start.isoformat(), end=old_end.isoformat(), mode='laden_van_net')
        c._battery_block_timing = dict(windows=[window])
        c._battery_margin_state = dict(
            at=(NOW-timedelta(minutes=15)).isoformat(), energy=7.15,
            reserve=0., credit=0., lots=[[7.15, .05]],
            actions=[dict(window, solar_kw=0., grid_kw=2.5, import_price=.05)],
        )
        result = replay(c, slots, soc=94.)
        charging = [w for w in result.planned_battery_mode_windows if w['mode'] == 'laden_van_net']
        self.assertTrue(charging, result.battery_planner_engine_reason)
        self.assertEqual(datetime.fromisoformat(charging[0]['start']), NOW)
        expected_end = NOW + timedelta(minutes=36)
        self.assertAlmostEqual((datetime.fromisoformat(charging[-1]['end']) - expected_end).total_seconds(),
                               0, delta=2)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in result.planned_battery_mode_windows))
        later = NOW + timedelta(minutes=15)
        result = replay(c, slots[1:], now=later, soc=96.5)
        charging = [w for w in result.planned_battery_mode_windows if w['mode'] == 'laden_van_net']
        self.assertTrue(charging, result.battery_planner_engine_reason)
        self.assertAlmostEqual((datetime.fromisoformat(charging[-1]['end']) - expected_end).total_seconds(),
                               0, delta=2)

    def test_idle_grid_fill_without_end_recovers_after_restart(self):
        for step in (15, 60):
            with self.subTest(step=step):
                c = self.new(charging=True)
                c._battery_charge_source = 'laden_van_net'
                c._battery_cycle_discharge_floor_kwh = 0.
                c._battery_margin_state = dict(
                    at=(NOW-timedelta(hours=1)).isoformat(), energy=7.9,
                    reserve=0., credit=0., lots=[[7.9, .05]], actions=[],
                )
                slots = []
                for m in range(0, 12*60, step):
                    hours = step/60
                    slots.append(dict(start=NOW+timedelta(minutes=m),
                        end=NOW+timedelta(minutes=m+step), hours=hours,
                        import_price=.80, export_price=.01, price_known=True,
                        solar_kwh=0., demand_kwh=hours, net_solar_kwh=-hours))
                first = replay(c, slots, soc=99.)
                self.assertFalse(first.planned_grid_charge_windows)
                self.assertEqual(first.battery_strategy, 'accu_uit')
                self.assertEqual(getattr(c, '_grid_fill_end', None), NOW)
                c = self.restore_after_downtime(c, minutes=1)
                now = NOW+timedelta(minutes=1)
                result = replay(c, slots, soc=85., now=now)
                discharge = [w for w in result.planned_battery_mode_windows
                             if w['mode'].startswith('ontladen')]
                self.assertTrue(discharge, result.planned_battery_mode_windows)
                self.assertGreaterEqual(datetime.fromisoformat(discharge[0]['start']),
                                        NOW+timedelta(minutes=30))
                self.assertFalse(c._charge_session_started)
                trace = energy_trace(now, slots, result.planned_battery_mode_windows,
                                     initial=8.5, max_charge=2.5)
                self.assertGreaterEqual(min(e for _, e, _ in trace), 7.-.005)

    def test_missing_end_enforces_pause_in_first_published_plan(self):
        c = self.new(charging=True)
        c._battery_charge_source = 'laden_van_net'
        slots = [dict(start=NOW+timedelta(minutes=m), end=NOW+timedelta(minutes=m+15),
                      hours=.25, import_price=.01 if 15 <= m < 75 else .80,
                      export_price=.01, price_known=True, solar_kwh=0.,
                      demand_kwh=.25 if m >= 75 else 0.,
                      net_solar_kwh=-.25 if m >= 75 else 0.)
                 for m in range(0, 11*60, 15)]
        result = replay(c, slots, soc=99., max_charge=.10)
        active = [w for w in result.planned_battery_mode_windows if w['mode'] != 'accu_uit']
        self.assertTrue(all(datetime.fromisoformat(w['start']) >= NOW+timedelta(minutes=30)
                            for w in active), active)

    def test_full_pipeline_new_fill_keeps_reserve_without_next_refill(self):
        c, slots = self.new(charging=True), scenario(charging=True)
        result = replay(c, slots, soc=20.)
        trace = energy_trace(NOW, slots, result.planned_battery_mode_windows, initial=2., max_charge=2.5)
        self.assertTrue(result.planned_grid_charge_windows)
        self.assertAlmostEqual(max(e for _, e, _ in trace), 10., delta=.005)
        self.assertAlmostEqual(trace[-1][1], 7., delta=.005)
        # Future completion does not overwrite the still-observed fill state.
        self.assertEqual(c._battery_cycle_discharge_floor_kwh, 0.)
        self.assertTrue(c._charge_session_started, 'future simulated completion is not observed full')
        self.assertFalse(c._discharge_session_started)
        first_discharge = next(datetime.fromisoformat(w['start']) for w in result.planned_battery_mode_windows
                               if w['mode'].startswith('ontladen'))
        self.assertGreaterEqual(first_discharge, NOW+timedelta(hours=4))

    def test_refill_feedback_and_restart_cannot_inherit_old_full_permission(self):
        c = self.new(charging=True)
        c._battery_cycle_discharge_floor_kwh = 0.
        slots = scenario(charging=True)
        replay(c, slots, soc=20.)
        replay(c, slots, soc=80.)
        self.assertTrue(c._charge_session_started)
        restarted = self.restore_after_downtime(c, 1)
        for target in (c, restarted):
            result = replay(target, slots, soc=100.)
            trace = energy_trace(NOW, slots, result.planned_battery_mode_windows,
                                 initial=10., max_charge=2.5)
            self.assertAlmostEqual(min(e for _, e, _ in trace), 7., delta=.005)
            self.assertEqual(target._battery_cycle_discharge_floor_kwh, 5.)
        self.assertEqual(c._discharge_session_started, restarted._discharge_session_started)

    def test_direct_empty_to_full_reselects_floor_live_and_after_json_restart(self):
        for next_refill in (False, True):
            with self.subTest(next_refill=next_refill):
                c = self.new(charging=True)
                c._battery_cycle_discharge_floor_kwh = 0.
                replay(c, scenario(charging=True), soc=20.)
                self.assertEqual(c._battery_cycle_discharge_floor_kwh, 0.)
                self.assertTrue(c._charge_session_started)
                restarted = self.restore_after_downtime(c, 24*60)
                slots = scenario(count=24 if next_refill else 16, charging=True)
                if next_refill:
                    for row in slots[12:16]:
                        row['import_price'] = .10
                    for row in slots[16:]:
                        row.update(demand_kwh=1., net_solar_kwh=-1.)
                for target in (c, restarted):
                    result = replay(target, slots, soc=100.)
                    trace = energy_trace(NOW, slots, result.planned_battery_mode_windows,
                                         initial=10., max_charge=2.5)
                    self.assertEqual(target._battery_cycle_discharge_floor_kwh,
                                     0. if next_refill else 5.)
                    self.assertAlmostEqual(min(e for _, e, _ in trace),
                                           2. if next_refill else 7., delta=.005)
                    self.assertEqual(bool(result.planned_grid_charge_windows), next_refill)
                self.assertEqual(c._discharge_session_started, restarted._discharge_session_started)

    def test_fill_between_soc_samples_reselects_floor_live_and_after_json_restart(self):
        for next_refill in (False, True):
            for restart in (False, True):
                with self.subTest(next_refill=next_refill, restart=restart):
                    c = self.new(charging=True)
                    slots = scenario(charging=True)
                    previous = replay(c, slots, soc=20.)
                    fill_end = max(datetime.fromisoformat(w['end'])
                                   for w in previous.planned_grid_charge_windows)
                    self.assertEqual(fill_end, NOW+timedelta(hours=3.2))
                    first_discharge = next(datetime.fromisoformat(w['start'])
                        for w in previous.planned_battery_mode_windows
                        if w['mode'].startswith('ontladen'))
                    self.assertEqual(first_discharge, NOW+timedelta(hours=4))
                    self.assertEqual(c._battery_cycle_discharge_floor_kwh, 0.)
                    self.assertTrue(c._charge_session_started)
                    if restart:
                        c = self.restore_after_downtime(c, 300)
                    if next_refill:
                        slots = scenario(count=24, charging=True)
                        for row in slots[12:16]:
                            row['import_price'] = .10
                        for row in slots[16:]:
                            row.update(demand_kwh=1., net_solar_kwh=-1.)
                    now = NOW+timedelta(hours=5)
                    result = replay(c, slots, soc=90., now=now)
                    trace = energy_trace(now, slots, result.planned_battery_mode_windows,
                                         initial=9., max_charge=2.5)
                    self.assertEqual(c._battery_cycle_discharge_floor_kwh,
                                     0. if next_refill else 5.)
                    self.assertAlmostEqual(min(e for _, e, _ in trace),
                                           2. if next_refill else 7., delta=.005)
                    self.assertEqual(bool(result.planned_grid_charge_windows), next_refill)
                    self.assertFalse(c._charge_session_started)
                    self.assertTrue(c._discharge_session_started)

    def test_grid_admission_rejects_stock_without_executable_discharge(self):
        c = self.new(charging=True)
        c._battery_cycle_discharge_floor_kwh = 0.
        slots = scenario(charging=True)
        for row in slots[4:]:
            row.update(demand_kwh=0., net_solar_kwh=0.)
        slots[4].update(demand_kwh=1., net_solar_kwh=-1.)
        result = replay(c, slots, soc=20.)
        self.assertFalse(result.planned_grid_charge_windows,
            'a cheap partial fill without executable post-full sale is not profitable admission')

    def test_negative_import_price_does_not_bypass_executable_profit(self):
        c = self.new(charging=True)
        slots = scenario(charging=True)
        for item in slots[:4]:
            item['import_price'] = -.01
        for item in slots[4:]:
            item.update(import_price=.01, demand_kwh=0., net_solar_kwh=0.)
        result = replay(c, slots, soc=20.)
        self.assertEqual(result.planned_grid_charge_windows, [])
        self.assertFalse(any(w['mode'] == 'laden_van_net'
                             for w in result.planned_battery_mode_windows))

    def test_new_grid_charge_requires_forecast_margin_before_import(self):
        # A below-reserve loss waiver is not admission to buy first and wait
        # indefinitely for the desired ten-cent spread to appear.
        for floor in (0., 5.):
            for outlet, accepted in ((.19, False), (.21, True)):
                with self.subTest(floor=floor, outlet=outlet):
                    c = self.new(charging=True)
                    c._battery_cycle_discharge_floor_kwh = floor
                    slots = scenario(charging=True)
                    for row in slots[4:]:
                        row['import_price'] = outlet
                    result = replay(c, slots, soc=20.)
                    self.assertEqual(bool(result.planned_grid_charge_windows), accepted)
                    if not accepted:
                        self.assertFalse(any(w['mode'] == 'laden_van_net' for w in
                            result.planned_battery_mode_windows + result.estimated_battery_mode_windows))

    def test_near_full_live_measurement_keeps_charging_phase(self):
        c = self.new(charging=True)
        replay(c, scenario(charging=True), soc=99.7)
        self.assertTrue(c._charge_session_started)
        self.assertFalse(c._discharge_session_started)

    def test_source_selection_does_not_release_boundary_above_mode_tolerance(self):
        c = self.new()
        c._battery_cycle_discharge_floor_kwh = 5.
        result = replay(c, scenario(charging=True), soc=70.07)
        self.assertTrue(c._discharge_session_started)
        self.assertFalse(c._charge_session_started)
        self.assertEqual(c._battery_cycle_discharge_floor_kwh, 5.)
        self.assertFalse(result.battery_strategy.startswith('laden_'))

    def test_full_and_configured_70_percent_reserve_survive_forecast_updates_and_json_restore(self):
        for complete in (False, True):
            with self.subTest(complete=complete):
                c = self.new()
                slots = scenario(demand_hours=12 if complete else 4)
                baseline = replay(c, slots)
                floor = 0. if complete else 5.
                self.assertEqual(c._battery_cycle_discharge_floor_kwh, floor)
                trace = energy_trace(NOW, slots, baseline.planned_battery_mode_windows, initial=10., max_charge=2.5)
                self.assertAlmostEqual(min(e for _, e, _ in trace), floor+2., delta=.005)
                # Observed partial progress, followed by the opposite forecast.
                changed = scenario(demand_hours=4 if complete else 12)
                replay(c, changed, soc=90.)
                self.assertEqual(c._battery_cycle_discharge_floor_kwh, floor)
                self.assertTrue(c._discharge_session_started)
                c.hass = SimpleNamespace(data={})
                c.config_entry.entry_id = 'bound-integration'
                c._store_battery_cycle_state_snapshot(NOW)
                saved = json.loads(json.dumps(c.hass.data))
                restarted = self.new()
                restarted.hass = SimpleNamespace(data=saved)
                restarted.config_entry = SimpleNamespace(entry_id='bound-integration')
                clock = restarted._restore_recent_battery_cycle_state.__globals__['dt_util']
                with patch.object(clock, 'now', return_value=NOW):
                    restarted._restore_recent_battery_cycle_state()
                del restarted.hass
                del c.hass
                self.assertEqual(restarted._battery_cycle_discharge_floor_kwh, floor)
                actual = replay(restarted, changed, soc=90.)
                expected = replay(c, changed, soc=90.)
                self.assertEqual(actual.planned_battery_mode_windows, expected.planned_battery_mode_windows)
                self.assertEqual(actual.estimated_battery_mode_windows, expected.estimated_battery_mode_windows)

    def restore_after_downtime(self, c, minutes):
        c.hass = SimpleNamespace(data={})
        c.config_entry.entry_id = 'bound-downtime'
        c._store_battery_cycle_state_snapshot(NOW)
        saved = json.loads(json.dumps(c.hass.data))
        del c.hass
        restarted = self.new()
        # Match constructor defaults, not this suite's active-cycle fixture.
        restarted._charge_session_started = False
        restarted._discharge_session_started = False
        restarted._battery_cycle_state_initialized = False
        restarted.hass = SimpleNamespace(data=saved)
        restarted.config_entry = SimpleNamespace(entry_id='bound-downtime')
        clock = restarted._restore_recent_battery_cycle_state.__globals__['dt_util']
        with patch.object(clock, 'now', return_value=NOW+timedelta(minutes=minutes)):
            restarted._restore_recent_battery_cycle_state()
        del restarted.hass
        return restarted

    def test_committed_discharge_survives_long_downtime_without_early_refill(self):
        for minutes in (31, 24*60, 7*24*60):
            for complete in (True, False):
                with self.subTest(minutes=minutes, complete=complete):
                    c = self.new()
                    replay(c, scenario(demand_hours=12 if complete else 4))
                    floor = 0. if complete else 5.
                    restored = self.restore_after_downtime(c, minutes)
                    self.assertEqual(restored._battery_cycle_discharge_floor_kwh, floor)
                    self.assertTrue(restored._discharge_session_started)
                    self.assertFalse(restored._charge_session_started)
                    now = NOW+timedelta(minutes=minutes)
                    slots = scenario(charging=True)
                    for slot in slots:
                        slot['start'] += now-NOW
                        slot['end'] += now-NOW
                    for soc in (90., 70.07) if not complete else (90., 70.):
                        result = replay(restored, slots, soc=soc, now=now)
                        self.assertEqual(restored._battery_cycle_discharge_floor_kwh, floor)
                        self.assertTrue(restored._discharge_session_started)
                        self.assertFalse(restored._charge_session_started)
                        self.assertFalse(result.battery_strategy.startswith('laden_'))
                    # Actual completion during downtime, not elapsed time, may
                    # release the old discharge and admit a new fill.
                    replay(restored, slots, soc=20. if complete else 70., now=now)
                    self.assertFalse(restored._discharge_session_started)
                    self.assertTrue(restored._charge_session_started)

    def test_committed_charge_survives_long_downtime_until_measured_full(self):
        for minutes in (31, 24*60, 7*24*60):
            with self.subTest(minutes=minutes):
                c = self.new(charging=True)
                replay(c, scenario(charging=True), soc=20.)
                restored = self.restore_after_downtime(c, minutes)
                self.assertEqual(restored._battery_cycle_discharge_floor_kwh, 0.)
                self.assertTrue(restored._charge_session_started)
                self.assertFalse(restored._discharge_session_started)
                now = NOW+timedelta(minutes=minutes)
                slots = scenario(demand_hours=4)
                for slot in slots:
                    slot['start'] += now-NOW
                    slot['end'] += now-NOW
                result = replay(restored, slots, soc=90., now=now)
                self.assertTrue(restored._charge_session_started)
                self.assertFalse(restored._discharge_session_started)
                self.assertFalse(any(w['mode'].startswith('ontladen')
                                     for w in result.planned_battery_mode_windows))
                replay(restored, slots, soc=100., now=now)
                self.assertFalse(restored._charge_session_started)
                self.assertTrue(restored._discharge_session_started)

    def test_executable_outlook_seam_preserves_each_selected_boundary(self):
        for complete in (False, True):
            with self.subTest(complete=complete):
                c = self.new()
                slots = scenario(demand_hours=12, unknown_from=8)
                if not complete:
                    for s in slots[3:8]:
                        s.update(demand_kwh=0., net_solar_kwh=0.)
                result = replay(c, slots)
                self.assertTrue(result.planned_battery_mode_windows)
                self.assertTrue(result.estimated_battery_mode_windows)
                self.assertEqual(result.planned_battery_mode_windows[-1]['end'],
                                 result.estimated_battery_mode_windows[0]['start'])
                floor = 0. if complete else 5.
                self.assertEqual(c._battery_cycle_discharge_floor_kwh, floor)
                trace = energy_trace(NOW, slots,
                    result.planned_battery_mode_windows + result.estimated_battery_mode_windows,
                    initial=10., max_charge=2.5)
                self.assertGreaterEqual(min(e for _, e, _ in trace), floor+2.-.005)
                self.assertLessEqual(max(e for _, e, _ in trace), 10.005)


if __name__ == '__main__':
    unittest.main()
