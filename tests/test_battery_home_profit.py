"""Only a measured, expired household receipt waives the dispatch margin."""
import unittest
from datetime import timedelta

import test_battery_bound_cycle_policy as bound_policy
from test_battery_energy_accounting import energy_trace


class HouseholdProfitTest(unittest.TestCase):
    def fixture(self, *, cost=.232, credit=0., lots=None):
        h = bound_policy.BoundCyclePolicyTest()
        h.setUp()
        h.c._battery_cycle_discharge_floor_kwh = 4.
        h.c._battery_grid_charge_price = cost
        h.c._battery_margin_state = dict(at=h.now.isoformat(), energy=8.,
            reserve=0., lots=lots if lots is not None else [[8., cost]],
            credit=credit, pending_actions=[], actions=[])
        return h

    def assert_waiver(self, h, slots, windows, initial, authorized):
        # The test forecast is 1 kW, but the same HOME mode can draw 3 kW.
        for rate in (1., 3.):
            at_load = [dict(s, net_solar_kwh=-rate*s['hours']) for s in slots]
            self.assertAlmostEqual(energy_trace(h.now, at_load, windows, initial=initial)[-1][1],
                                   initial - authorized*rate/3.)

    def continuing_home(self, h):
        h.c._battery_block_timing = {'windows': [dict(start=(h.now-timedelta(hours=1)).isoformat(),
                                                      end=h.now.isoformat(), mode='ontladen')]}

    def assert_no_discharge(self, h, slots):
        windows = h.build(slots, 8.)
        self.assertFalse(any(w['mode'].startswith('ontladen') for w in windows), windows)
        self.assertAlmostEqual(energy_trace(h.now, slots, windows, initial=10.)[-1][1], 10.)
        return windows

    def test_unlinked_stock_still_needs_its_margin(self):
        h = self.fixture()
        self.assert_no_discharge(h, h.slots(count=4, home=1., price=.15))

    def test_unpriced_stock_cannot_discharge_into_nonpositive_import(self):
        h = self.fixture(cost=None)
        h.c._released_window_kwh = lambda now: 1.5
        for price in (-.01, 0.):
            with self.subTest(price=price):
                self.assert_no_discharge(h, h.slots(count=2, home=1., price=price))

    def test_expired_outlet_waives_only_its_measured_remainder(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 1.5
        slots = h.slots(count=4, home=1., price=.15)
        windows = h.build(slots, 8.)
        self.assert_waiver(h, slots, windows, 10., 1.5)

    def test_waived_home_command_cannot_unlock_implicit_pv_topup(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 1.
        slots = h.slots(count=3, home=1., price=.15)
        self.continuing_home(h)  # 20 minutes may continue, not start, a HOME block.
        slots[0]['import_price'] = .21
        slots[1].update(solar_kwh=1., net_solar_kwh=1., demand_kwh=0.)
        windows = h.build(slots, 5.)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows), windows)
        self.assertFalse(any(w['mode'].startswith('laden') for w in windows), windows)

    def test_preview_cannot_spend_the_measured_remainder_again(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 1.
        slots = h.slots(count=4, home=1., price=.15)
        actual = [dict(start=slots[0]['start'].isoformat(), end=slots[0]['end'].isoformat(), mode='ontladen')]
        preview = h.c._estimate_unknown_price_plan(slots=slots, now=h.now, actual_windows=actual,
            initial_energy=8., capacity=8., max_charge=2., max_discharge=2., reserve=4.,
            min_profit=.1, preview_start=slots[1]['start'])
        self.assertFalse(any(w['mode'] == 'ontladen' for w in preview), preview)

    def test_expired_home_allowance_does_not_spend_a_full_cycles_reserve(self):
        h = self.fixture()
        h.c._battery_cycle_discharge_floor_kwh = 0.
        self.continuing_home(h)
        h.c._released_window_kwh = lambda now: 3.
        slots = h.slots(count=4, home=1., price=.15)
        windows = h.build(slots, 5.)
        self.assert_waiver(h, slots, windows, 7., 1.)
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows), windows)

    def test_partial_pv_basis_limits_unreleased_household_stock(self):
        h = self.fixture(cost=.05)
        h.c._partial_pv_stock = dict(quantity=3., basis=.30, reserve=4.)
        h.c._released_window_kwh = lambda now: 1.5
        slots = h.slots(count=4, home=1., price=.15)
        windows = h.build(slots, 8.)
        self.assert_waiver(h, slots, windows, 10., 1.5)

    def test_expired_remainder_continues_adjacent_home_block_before_later_peak(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 1.
        past = (h.now - timedelta(hours=1)).isoformat()
        h.c._battery_block_timing = {'windows': [dict(start=past, end=h.now.isoformat(),
                                                       mode='ontladen')]}
        slots = h.slots(count=2, home=1., price=.12)
        slots[1]['import_price'] = .21
        windows = h.build(slots, 5.)
        home = [w for w in windows if w['mode'] == 'ontladen' and not w.get('standby')]
        self.assertEqual([(w['start'], w['end']) for w in home],
                         [(slots[0]['start'].isoformat(), (h.now+timedelta(minutes=20)).isoformat())])

    def test_household_can_use_stock_below_cost_without_spending_reserve(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 4.
        slots = h.slots(count=4, home=1., price=.15)
        windows = h.build(slots, 8.)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows), windows)
        self.assert_waiver(h, slots, windows, 10., 4.)

    def test_exact_minimum_profit_is_allowed(self):
        h = self.fixture()
        windows = h.build(h.slots(count=4, home=1., price=.332), 8.)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows), windows)
        self.assertLess(energy_trace(h.now, h.slots(count=4, home=1., price=.332),
            windows, initial=10.)[-1][1], 10.)

    def test_just_below_minimum_is_allowed_for_measured_stock(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 4.
        windows = h.build(h.slots(count=4, home=1., price=.33199), 8.)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows), windows)

    def test_realized_credit_does_not_unlock_discharge_at_negative_import(self):
        h = self.fixture(credit=100.)
        self.assert_no_discharge(h, h.slots(count=4, home=1., price=-.01))

    def test_expensive_remaining_lot_is_protected_in_new_cycle(self):
        h = self.fixture(cost=.10, lots=[[7., .10], [1., .50]])
        h.c._battery_require_profitable_cycle = True
        self.assert_no_discharge(h, h.slots(count=4, home=1., price=.40))

    def test_profitable_evening_cannot_subsidize_morning(self):
        h = self.fixture()
        slots = h.slots(count=8, home=1., price=.311)
        for slot in slots[4:]:
            slot['import_price'] = .60
        windows = h.build(slots, 8.)
        morning_end = slots[4]['start'].isoformat()
        self.assertFalse(any(w['mode'].startswith('ontladen') and
            w['start'] < morning_end for w in windows), windows)
        self.assertTrue(any(w['mode'] == 'ontladen' and
            w['start'] >= morning_end for w in windows), windows)

    def test_below_cost_household_leg_does_not_unlock_export(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 4.
        slots = h.slots(count=4, home=1., price=.15)
        for slot in slots:
            slot['export_price'] = .80
        windows = h.build(slots, 8.)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows), windows)
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows), windows)

    def test_estimated_profitable_household_forecast_remains_eligible(self):
        h = self.fixture()
        slots = h.slots(count=4, home=1., price=.40)
        for slot in slots:
            slot['price_known'] = False
        windows = h.build(slots, 8.)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows), windows)

    def test_legacy_historical_anchor_alone_still_protects_new_cycle(self):
        h = self.fixture()
        h.c._battery_margin_state = None
        h.c._battery_require_profitable_cycle = True
        self.assert_no_discharge(h, h.slots(count=4, home=1., price=.231))

    def test_estimated_prices_do_not_unlock_below_cost_redispatch(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 4.
        slots = h.slots(count=4, home=1., price=.15)
        for slot in slots:
            slot['price_known'] = False
        self.assert_no_discharge(h, slots)

    def test_new_cycle_profit_proof_does_not_use_relaxed_redispatch(self):
        h = self.fixture()
        h.c._released_window_kwh = lambda now: 4.
        h.c._battery_require_profitable_cycle = True
        self.assert_no_discharge(h, h.slots(count=4, home=1., price=.311))
