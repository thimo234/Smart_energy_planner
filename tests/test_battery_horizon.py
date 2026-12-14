"""Automatic command publication, not just the forecast or the winning score."""
import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock
from test_battery_energy_accounting import coordinator, replay_full_plan
now = datetime.fromisoformat('2026-12-13T21:00:00+01:00')
def scenario(prices, demand, lots, unknown, minute=0, live=True, inst=None):
    start = now + timedelta(minutes=minute)
    def rows(values, step, field):
        return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                     price_known=True, **{field: value}) for i, value in enumerate(values)]
    data = dict(
        upcoming_energy_price_windows=rows([v for p in prices for v in [p]*4], timedelta(minutes=15), 'price'),
        upcoming_export_price_windows=rows([0.] * (4*len(prices)), timedelta(minutes=15), 'price'),
        estimated_hourly_solar_forecast=[],
        estimated_hourly_home_demand=rows(demand, timedelta(hours=1), 'estimated_kwh'))
    if inst is None:
        inst = coordinator()
        inst._charge_session_started = False
        inst._discharge_session_started = True
        inst._battery_cycle_state_restored_recent = True
        inst._battery_grid_charge_price = .357
        inst._battery_margin_state = dict(at=start.isoformat(), energy=7.1, reserve=4.,
            credit=0., lots=lots, actions=[], pending_actions=[], provenance_version=1,
            unattributed_lots=unknown)
        inst._start_background_battery_search = Mock()
    _, slots, result = replay_full_plan(timestamp=start.isoformat(), fixture_data=data,
        soc=91., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
        snapshot_exports=True, instance=inst, live_battery_replan=live)
    inst.data = result
    return inst, slots, result


class HorizonTests(unittest.TestCase):
    prices = [.35]*3 + [.31]*2 + [.21]*2 + [.3]*5 + [.434]*4 + [.33]*11
    demand = [1.]*3 + [0.]*9 + [1.]*4 + [0.]*11

    def test_accounted_opening_outweighs_stale_session_price(self):
        _, _, result = scenario(self.prices, self.demand, [[3.1, .266]], [], 37)
        actions = [w for w in result.planned_battery_mode_windows if w['mode'] != 'accu_uit']
        self.assertEqual([w['mode'] for w in actions], ['ontladen', 'laden_van_net'])
        self.assertEqual(actions[0]['start'][11:16], '21:37')
        self.assertEqual(actions[1]['start'][11:16], '02:00')
        self.assertTrue(any(w['mode'] == 'ontladen' and w['start'][11:16] == '09:00'
                            for w in result.estimated_battery_mode_windows))

    def test_worker_and_live_refresh_keep_the_cycle(self):
        for live in (True, False):
            with self.subTest(live=live):
                inst, _, first = scenario(self.prices, self.demand, [[3.1, .266]], [], 37, live)
                _, _, next_plan = scenario(self.prices, self.demand, [], [], 38, inst=inst)
                for result in (first, next_plan):
                    actions = [w for w in result.planned_battery_mode_windows if w['mode'] != 'accu_uit']
                    self.assertEqual([w['mode'] for w in actions], ['ontladen', 'laden_van_net'])
                    self.assertEqual(actions[1]['start'][11:16], '02:00')

    def test_no_premature_draw_for_low_value_or_unproven_opening(self):
        for prices, unknown, cost in (
            ([.15] * 3 + self.prices[3:], [], .266),
            (self.prices, [0], .266),
            (self.prices, [], .37),
        ):
            with self.subTest(evening=prices[0], unknown=unknown, cost=cost):
                _, _, result = scenario(prices, self.demand, [[3.1, cost]], unknown, 37)
                actions = [(w['mode'], w['start'][11:16]) for w in result.planned_battery_mode_windows
                           if w['mode'] != 'accu_uit']
                self.assertEqual(actions, [('ontladen', '09:00')])

    @staticmethod
    def horizon(evening=.50, shift=0):
        start = now + timedelta(hours=shift)
        rates = [evening, .30, .20, .60, .45, .45]
        demand = [.63, 1.37, 0., 0., 2., 1.37]
        slots = [dict(start=start + timedelta(hours=i), end=start + timedelta(hours=i+1),
                      import_price=p, export_price=.1, net_solar_kwh=-d, hours=1., price_known=True)
                 for i, (p, d) in enumerate(zip(rates, demand))]
        return dict(now=start, slots=slots, max_charge_kw=2., max_discharge_kw=2.,
                    usable_capacity_kwh=8., initial_usable_energy_kwh=6.,
                    no_charge_reserve_kwh=4., battery_min_profit=.02)

    def test_elapsed_solar_tail_before_bounded_grid_refill(self):
        from custom_components.smart_energy_planner.battery_forecast import build_energy_balance_slots
        from custom_components.smart_energy_planner.battery_models import SolarWindow
        from custom_components.smart_energy_planner.price_models import PlannerWindow

        plan = self.horizon()
        plan['now'] = now + timedelta(minutes=55)
        solar_end = now + timedelta(hours=1)
        plan['slots'][:1] = build_energy_balance_slots(
            price_windows=[PlannerWindow(now, solar_end, .50, True)],
            export_price_windows=[PlannerWindow(now, solar_end, .10, True)],
            solar_windows=[SolarWindow(now, solar_end, 2., None, None)],
            hourly_demand=[dict(start=now.isoformat(), end=solar_end.isoformat(), estimated_kwh=1.)],
            horizon_start=plan['now'], demand_safety_margin=0, solar_transition_buffer_minutes=10)
        refill = plan['slots'][2]
        inst = coordinator()
        inst._charge_session_started = False
        inst._discharge_session_started = True
        inst._battery_margin_state = dict(at=plan['now'].isoformat(), energy=6., reserve=4.,
            credit=0., lots=[[2., .266]], actions=[], pending_actions=[], provenance_version=1,
            unattributed_lots=[])
        windows, mode = inst._build_mode_windows_from_hourly_plan(
            **plan, average_price=.35, average_export_price=.10, planned_solar_charge_windows=[],
            planned_grid_charge_windows=[dict(start=refill['start'].isoformat(),
                end=refill['end'].isoformat(), usable_hours=1., charge_kwh=2.)],
            bounded_grid_fill=True, bounded_discharge_floor=4.)
        self.assertEqual(mode, 'ontladen')
        self.assertTrue(windows[0]['standby'])
        self.assertEqual(windows[0]['end'], solar_end.isoformat())

    def test_purchase_cannot_exceed_profitable_outlets_to_restore_end_stock(self):
        from custom_components.smart_energy_planner.battery_horizon import optimize_refills

        plan = self.horizon()
        plan['slots'][4]['net_solar_kwh'] = -1.5
        plan['slots'][5]['net_solar_kwh'] = 0.
        offers = optimize_refills(plan, 4.5)
        self.assertTrue(offers)
        at_low_price = [(amount, remaining) for start, amount, remaining in offers
                        if start == plan['slots'][2]['start']]
        self.assertTrue(at_low_price)
        for amount, remaining in at_low_price:
            self.assertLessEqual(amount, 1.5 + 1e-9)
            self.assertGreaterEqual(remaining + amount, 4.5 - 1e-9)

    def test_exact_value_breakpoint_not_a_fraction_of_stock(self):
        for shift in (0, 7):
            plan = self.horizon(shift=shift)
            block, remaining = coordinator()._joint_overnight_grid_refills(plan, 4.)[0]
            self.assertEqual(block['start'], plan['slots'][2]['start'].isoformat())
            self.assertAlmostEqual(remaining, 5.37)
            self.assertEqual(block['end'], plan['slots'][2]['end'].isoformat())
