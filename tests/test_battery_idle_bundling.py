"""One-cent fluctuations should not scatter the available discharge energy."""
from datetime import datetime, timedelta
import unittest

from test_battery_energy_accounting import coordinator, energy_trace, replay_full_plan
from custom_components.smart_energy_planner.battery_optimizer import evaluate_battery_plan
from custom_components.smart_energy_planner.battery_planner import plan_segment_discharge_kwh


class IdleBundlingTest(unittest.TestCase):
    def test_future_grid_cycle_bundles_small_price_gaps(self):
        now = datetime(2026, 10, 1, 12)
        slots = [dict(start=now+timedelta(hours=i), end=now+timedelta(hours=i+1),
                      hours=1., price_known=True, import_price=p, export_price=p-.11,
                      net_solar_kwh=-1., solar_kwh=0., demand_kwh=1.)
                 for i, p in enumerate((.4, .1, .109, .1, .1, .4, .4, .4))]
        c = coordinator()
        c._charge_session_started = False
        solar, grid = c._plan_charge_windows_for_horizon(slots=slots, now=now,
            usable_capacity_kwh=3, current_remaining_capacity_kwh=3,
            max_charge_kw=1, max_discharge_kw=1, battery_min_profit=.08)
        self.assertFalse(solar)
        self.assertEqual(len(grid), 1)
        self.assertEqual(grid[0]['start'], (now+timedelta(hours=1)).isoformat())
        self.assertEqual(grid[0]['end'], (now+timedelta(hours=4)).isoformat())
        self.assertAlmostEqual(grid[0]['charge_kwh'], 3.)

    def test_discharge_groups_idle_at_end_of_price_band(self):
        now = datetime(2026, 10, 1, 18)
        slots = [dict(start=now+timedelta(minutes=15*i), hours=.25,
                      import_price=p, net_solar_kwh=-.25)
                 for i, p in enumerate((.401, .41, .402, .409, .404, .41))]
        plan = plan_segment_discharge_kwh(slots=slots, available_energy_kwh=.75,
                                          max_discharge_kw=1)
        self.assertEqual(list(plan), [s['start'] for s in slots[:3]])
        self.assertAlmostEqual(sum(plan.values()), .75)
        # Repeated replanning with the remaining energy keeps the same block.
        for i in range(3):
            plan = plan_segment_discharge_kwh(slots=slots[i:],
                available_energy_kwh=.75-i*.25, max_discharge_kw=1)
            self.assertEqual(list(plan), [s['start'] for s in slots[i:3]])

    def test_band_does_not_chain_or_cross_large_price_difference(self):
        now = datetime(2026, 10, 1)
        slots = [dict(start=now+timedelta(hours=i), hours=1.,
                      import_price=p, net_solar_kwh=-1.)
                 for i, p in enumerate((.38, .389, .398, .407))]
        plan = plan_segment_discharge_kwh(slots=slots, available_energy_kwh=1.,
                                          max_discharge_kw=1)
        self.assertEqual(list(plan), [slots[2]['start']])

    def test_real_snapshot_below_reserve_funds_only_reserve_and_profitable_refill(self):
        c = coordinator()
        c._charge_session_started = False
        c._discharge_session_started = True
        now = datetime.fromisoformat('2026-10-01T08:34:19.167332+02:00')
        energy = peak = 3.9
        saw_grid = False
        for step in range(96):
            _, slots, result = replay_full_plan('2026_10_01_restart', now.isoformat(),
                soc=energy*10, instance=c, reserve=60, max_charge=2.5,
                tax_deduction=.11, isolated_cycles=True)
            if not step:
                self.assertEqual(len(result.planned_grid_charge_windows), 1)
                for slot in slots:
                    slot['export_price'] = slot['export_price_floor'] = round(slot['import_price'] - .11, 3)
                settings = dict(slots=slots, now=now, initial=energy-2., capacity=8., max_charge=2.5,
                                max_discharge=3., allow_export=True, fallback_reserve=4.,
                                discharge_floor=4., bounded_grid_fill=True, minimum_profit=.08)
                for factor in (1., .75):
                    with self.subTest(solar_factor=factor):
                        score = evaluate_battery_plan(windows=result.planned_battery_mode_windows,
                                                      solar_factor=factor, **settings)
                        wait = evaluate_battery_plan(windows=[], solar_factor=factor, **settings)
                        assert score is not None and wait is not None
                        self.assertGreater(score.spent_grid_kwh, 0.)
                        self.assertLessEqual(score.unspent_grid_kwh, .5 + 1e-9)
                        self.assertGreaterEqual(score.end, max(4., wait.end) - .005)
                        # Only the first 2.1 kWh restore reserve. The unused
                        # trade purchase remains part of the actual bill.
                        self.assertAlmostEqual(score.reserve_grid_cost, .675925)
                        self.assertGreater(score.cost, wait.cost)
                        self.assertLess(score.cost - score.reserve_grid_cost + .01 * score.switches, wait.cost)
            until = now + timedelta(minutes=5)
            commands = [{**w, 'end': min(datetime.fromisoformat(w['end']), until).isoformat()}
                        for w in result.planned_battery_mode_windows
                        if datetime.fromisoformat(w['start']) < until]
            trace = energy_trace(now, slots, commands, initial=energy, max_charge=2.5)
            self.assertTrue(trace)
            self.assertGreaterEqual(min(e for _, e, _ in trace), 2-.005)
            self.assertLessEqual(max(e for _, e, _ in trace), 10+.005)
            saw_grid |= any(w['mode'] == 'laden_van_net' for w in commands)
            peak = max(peak, *(e for _, e, _ in trace))
            energy = trace[-1][1]
            now = until
        self.assertTrue(saw_grid)
        self.assertGreater(peak, 6.)
        self.assertGreaterEqual(energy, 6. - .005)
