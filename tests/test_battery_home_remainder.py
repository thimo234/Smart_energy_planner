"""An explicit household waiver must not turn into a discount on future imports."""
import json
import unittest
from datetime import datetime, timedelta

import test_battery_bound_cycle_policy as policy
from test_battery_energy_accounting import energy_trace, replay_full_plan


class HomeRemainderTest(unittest.TestCase):
    def setUp(self):
        h = self.h = policy.BoundCyclePolicyTest()
        h.setUp()
        h.c._battery_cycle_discharge_floor_kwh = 4.
        h.c._battery_grid_charge_price = .36
        h.c._battery_margin_state = dict(at=h.now.isoformat(), energy=4.1, reserve=0.,
            lots=[[4., .36], [.1, .40]], provenance_version=1, credit=0., actions=[], pending_actions=[],
            home_remainder=dict(reserve=4., quantity=.1, cost=.40))

    def fill(self, sale, *, initial=4.1, floor=4.1):
        h = self.h
        slots = h.slots(count=5, home=1., price=sale)
        slots[0].update(import_price=.32)
        modes = h.c._build_mode_windows_from_hourly_plan(slots=slots, now=h.now,
            planned_solar_charge_windows=[], planned_grid_charge_windows=[h.charge(0, .5, 1.25)],
            initial_usable_energy_kwh=initial, usable_capacity_kwh=8., no_charge_reserve_kwh=4.,
            battery_min_profit=.02, average_price=.35, average_export_price=.01,
            max_charge_kw=2.5, max_discharge_kw=3., bounded_grid_fill=True,
            bounded_discharge_floor=floor)[0]
        trace = energy_trace(h.now, slots, modes, initial=initial+2., max_charge=2.5)
        self.assertGreaterEqual(min(e for _, e, _ in trace), 6.1-1e-6)
        self.assertEqual(next(w['mode'] for w in modes if w['mode'] != 'accu_uit'), 'laden_van_net')
        return [w for w in modes if w['mode'].startswith('ontladen')]

    def test_fill_without_first_discharging_charges_its_own_price(self):
        self.assertTrue(self.fill(.35))
        self.assertAlmostEqual(self.h.c._battery_margin_state['lots'][-1][1], .40)

    def test_new_grid_energy_still_needs_two_cents(self):
        self.assertFalse(self.fill(.339))

    def test_no_implicit_permission_for_unknown_or_unapproved_stock(self):
        self.h.c._battery_margin_state.pop('home_remainder')
        self.assertFalse(self.fill(.35, floor=4.))

    def test_matched_stock_does_not_need_a_waiver_to_buy(self):
        self.h.c._battery_margin_state.pop('home_remainder')
        self.assertTrue(self.fill(.34))

    def test_protected_stock_cannot_subsidize_a_purchase(self):
        self.h.c._battery_margin_state.pop('home_remainder')
        self.assertFalse(self.fill(.339))

    def test_release_spends_only_executable_minutes_after_pause(self):
        h = self.h
        state = h.c._battery_margin_state
        state.update(energy=4.75, lots=[[4., .36], [.75, .40]])
        state['home_remainder']['quantity'] = .75
        h.c._battery_block_timing = {'wait_until': (h.now+timedelta(minutes=10)).isoformat()}
        slots = h.slots(count=2, home=.75, price=.25)
        for i, slot in enumerate(slots):
            slot.update(start=h.now+timedelta(minutes=15*i),
                        end=h.now+timedelta(minutes=15*(i+1)), hours=.25)
        active = [w for w in h.build(slots, 4.75) if w['mode'] != 'accu_uit']
        self.assertEqual([(w['mode'], w['start'], w['end']) for w in active],
                         [('ontladen', (h.now+timedelta(minutes=10)).isoformat(),
                           (h.now+timedelta(minutes=25)).isoformat())])

    def test_authorized_home_draw_cannot_cross_the_reserve(self):
        h = self.h
        slots = h.slots(count=2, home=3., price=.25)
        h.c._battery_block_timing = {'windows': [dict(
            start=(h.now-timedelta(minutes=40)).isoformat(),
            end=(h.now+timedelta(minutes=5)).isoformat(), mode='ontladen')]}
        modes = h.build(slots, 4.1)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in modes))
        self.assertAlmostEqual(energy_trace(h.now, slots, modes, initial=6.1)[-1][1], 6.)

    def test_idle_approval_survives_restart_once_but_not_elapsed_draw(self):
        h = self.h
        state = h.c._battery_margin_state
        state.pop('home_remainder')
        self.assertTrue(h.c.confirm_home_remainder(h.now))
        h.c._battery_margin_state = json.loads(json.dumps(h.c._battery_margin_state))
        self.assertFalse(h.c.confirm_home_remainder(h.now))
        self.assertTrue(self.fill(.35))
        h.c._battery_margin_state['actions'] = [dict(mode='ontladen', start=h.now.isoformat(),
            end=(h.now+timedelta(minutes=2)).isoformat(), sale_price=.25, power=3., grid_kw=0.)]
        h.now += timedelta(minutes=3)
        h.build(h.slots(count=2, home=1., price=.25), 4.1)
        self.assertNotIn('home_remainder', h.c._battery_margin_state)
        self.assertFalse(h.c.confirm_home_remainder(h.now))

    def test_reject_stale_unknown_or_open_inventory(self):
        h = self.h
        state = h.c._battery_margin_state
        state.pop('home_remainder')
        self.assertFalse(h.c.confirm_home_remainder(h.now+timedelta(hours=1)))
        for change in (dict(energy=4.2), dict(lots=[[4., .36], [.1, None]]),
                       dict(actions=[dict(mode='ontladen')]), dict(pending_actions=[{}])):
            h.c._battery_margin_state = dict(state, **change)
            self.assertFalse(h.c.confirm_home_remainder(h.now))

    def test_replan_after_confirmed_charge_does_not_transfer_home_waiver(self):
        h = self.h
        self.assertTrue(self.fill(.35))
        h.now += timedelta(minutes=45)
        slots = h.slots(count=3, home=1., price=.339)
        slots[1]['import_price'] = .35
        # Completed bounded block: replay measured import, not an open fill.
        h.c._charge_session_started = False
        h.c._discharge_session_started = True
        h.c._battery_margin_state = json.loads(json.dumps(h.c._battery_margin_state))
        modes = h.c._build_mode_windows_from_hourly_plan(slots=slots, now=h.now,
            planned_solar_charge_windows=[], planned_grid_charge_windows=[],
            initial_usable_energy_kwh=5.35, usable_capacity_kwh=8., no_charge_reserve_kwh=4.,
            battery_min_profit=.02, average_price=.35, average_export_price=.01,
            max_charge_kw=2.5, max_discharge_kw=3.)[0]
        # Only the previously released 0.1 kWh may be drawn before the profitable hour.
        draws = [(datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']))
                 for w in modes if w['mode'] == 'ontladen']
        self.assertEqual(draws, [(h.now, h.now + timedelta(minutes=2)),
                                 (slots[1]['start'], slots[1]['end'])])

    def test_idle_soc_rise_keeps_price_but_cannot_be_released(self):
        h = self.h
        state = h.c._battery_margin_state
        state.pop('home_remainder')
        state.update(energy=4., lots=[[4., .36]])
        for _ in range(2):
            h.now += timedelta(minutes=1)
            h.build(h.slots(count=2, home=0., price=.25), 4.1)
            h.c._battery_margin_state = json.loads(json.dumps(h.c._battery_margin_state))
            self.assertEqual(h.c._battery_margin_state['lots'][-1][1], .36)
            self.assertFalse(h.c.confirm_home_remainder(h.now))

    def test_missing_history_does_not_authorize_estimated_opening_cost(self):
        h = self.h
        h.c._battery_margin_state = None
        self.assertTrue(self.fill(.35))
        state = json.loads(json.dumps(h.c._battery_margin_state))
        self.assertEqual(state['lots'][0][1], .36)
        self.assertEqual(state.get('unattributed_lots'), [0])

    def test_missing_history_stays_unknown_after_measured_refill_and_restart(self):
        self.h.c._battery_margin_state = None
        self.check_unknown_remainder(missing_history=True)

    def test_priced_legacy_stock_is_not_source_evidence(self):
        h = self.h
        legacy = dict(at=h.now.isoformat(), energy=4.1, reserve=4., lots=[[.1, .36]],
                      held_cost=None, credit=0., actions=[], pending_actions=[])
        for refresh in (False, True):
            with self.subTest(refresh=refresh):
                h.c._battery_margin_state = json.loads(json.dumps(legacy))
                if refresh:
                    h.now += timedelta(minutes=1)
                    h.build(h.slots(count=2, home=0., price=.25), 4.1)
                    h.c._battery_margin_state = json.loads(json.dumps(h.c._battery_margin_state))
                self.assertFalse(h.c.confirm_home_remainder(h.now))
        self.assertTrue(self.fill(.35))

    def test_legacy_stock_stays_separate_from_measured_purchases(self):
        self.h.c._battery_margin_state = dict(at=self.h.now.isoformat(), energy=4.1, reserve=4.,
            lots=[[.1, .36]], held_cost=None, credit=0., actions=[], pending_actions=[])
        self.check_unknown_remainder(missing_history=True, draw_end=204)

    def test_excess_household_draw_does_not_replace_unknown_stock(self):
        self.h.c._battery_margin_state = None
        self.check_unknown_remainder(missing_history=True, draw_end=204)

    def test_mixed_draws_keep_the_remaining_protected_lot(self):
        from custom_components.smart_energy_planner.battery_margin import observed_stock

        h = self.h
        for floors in ((None, 4.1), (4.1, None), (4.1, 4.2), (4.2, 4.1)):
            with self.subTest(floors=floors):
                actions = [dict(mode='ontladen', power=1., sale_price=.35, grid_kw=0.,
                    start=(h.now+timedelta(minutes=i*3)).isoformat(),
                    end=(h.now+timedelta(minutes=(i+1)*3)).isoformat(), refill_floor=floor)
                    for i, floor in enumerate(floors)]
                state = dict(h.c._battery_margin_state, reserve=4., energy=4.4,
                             lots=[[.1, .36], [.1, .33], [.2, .32]], unattributed_lots=[0],
                             home_remainder=None, actions=actions)
                # An ordinary FIFO draw spends half the old lot. The extra
                # measured use must still come from the bounded refill first.
                energy = 4.05 if None in floors else 4.1
                stock = observed_stock(state, h.now+timedelta(minutes=6), energy, 4., .02)
                self.assertEqual(stock.unattributed, [True])
                self.assertEqual(stock.lots[0][1], .36)
                self.assertAlmostEqual(stock.lots[0][0], energy - 4.)
                self.assertLessEqual(stock.credit, 0.)

    def test_unknown_remainder_survives_refill_and_measured_home_use(self):
        h = self.h
        h.c._battery_margin_state = dict(at=(h.now-timedelta(minutes=1)).isoformat(),
            energy=4., reserve=0., lots=[[4., .36]], credit=0., actions=[])
        self.check_unknown_remainder(missing_history=False)

    def check_unknown_remainder(self, *, missing_history, draw_end=210):
        from custom_components.smart_energy_planner.battery_margin import observed_stock

        h = self.h
        c = h.c
        start = h.now

        def observe(minutes, energy, mode=None, duration=0, reserve=4.):
            h.now = start + timedelta(minutes=minutes)
            windows = [dict(mode=mode, start=h.now.isoformat(),
                end=(h.now+timedelta(minutes=duration)).isoformat())] if mode else []
            c._apply_retained_battery_plan(windows, dict(now=h.now,
                slots=h.slots(count=3, home=1., price=.32 if mode == 'laden_van_net' else .35),
                initial_usable_energy_kwh=energy, no_charge_reserve_kwh=reserve,
                battery_min_profit=.02, max_charge_kw=2.5, max_discharge_kw=3.,
                battery_soc_percent=70.), bounded_grid_fill=True, refill_floor=4.1)
            c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
            return c._battery_margin_state

        if missing_history:
            state = observe(0, 4.1)
            self.assertEqual(state['lots'][0][1], .36)
        else:
            state = observe(0, 4.1, reserve=0.)
            self.assertFalse(c.confirm_home_remainder(h.now))
            # Also exercise a saved state from the original tail-only format.
            state.pop('provenance_version', None)
            state.pop('unattributed_lots', None)
            self.assertTrue(state['unattributed_tail'])
        observe(0, 4.1, 'laden_van_net', 60)
        for minutes, energy, duration in ((60, 6.6, 60), (120, 5.6, 90)):
            state = observe(minutes, energy, 'ontladen', duration)
            stock = observed_stock(state, h.now, energy, 4., .02)
            self.assertEqual(stock.refill_costs(4.1), [.32])
        state = observe(draw_end, 4.1)
        if draw_end == 210:
            self.assertAlmostEqual(state['credit'], 2.5 * (.35 - .32 - .02))
        else:
            self.assertEqual(state['credit'], 0.)
        self.assertAlmostEqual(state['lots'][-1][0], .1)
        self.assertEqual(state['lots'][-1][1], .36)
        self.assertFalse(c.confirm_home_remainder(h.now))
        state = observe(211, 4.05)
        self.assertAlmostEqual(state['lots'][0][0], .05)
        self.assertFalse(c.confirm_home_remainder(h.now))
        observe(212, 4.05, reserve=0.)
        self.assertFalse(c.confirm_home_remainder(h.now))
        # Once the unknown lot is actually gone, a new purchase is eligible.
        observe(213, 4., 'laden_van_net', 12)
        observe(225, 4.5, 'ontladen', 24)
        observe(249, 4.1)
        self.assertTrue(c.confirm_home_remainder(h.now))

    def future_refill(self):
        c = self.h.c
        start = datetime.fromisoformat('2026-12-12T16:00:00+01:00')
        c._start_background_battery_search = lambda *args: None
        c._battery_margin_state['at'] = start.isoformat()
        c._battery_margin_state.pop('home_remainder')

        def rows(values, key):
            return [dict(start=(start + timedelta(hours=i)).isoformat(),
                         end=(start + timedelta(hours=i+1)).isoformat(), price_known=True, **{key: v})
                    for i, v in enumerate(values)]

        def refresh(minutes, sale=.35, soc=61.):
            data = dict(upcoming_energy_price_windows=rows([.38, .32] + [sale]*5, 'price'),
                        upcoming_export_price_windows=rows([.01]*7, 'price'),
                        estimated_hourly_solar_forecast=rows([0.]*7, 'estimated_kwh'),
                        estimated_hourly_home_demand=rows([0., 0.] + [1.]*5, 'estimated_kwh'))
            at = start + timedelta(minutes=minutes)
            _, _, c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                live_battery_replan=True, soc=soc, reserve=60., profit=.02, max_charge=2.5,
                isolated_cycles=True, snapshot_exports=True, optimizer_v2=True, instance=c)
            return [(w['mode'], w['start'], w['end']) for w in c.data.planned_battery_mode_windows
                    if w['mode'] != 'accu_uit']

        return refresh

    def guarded_refill(self):
        refresh = self.future_refill()
        self.h.c._battery_margin_state.update(unproven_home=True, unattributed_lots=[1])
        return refresh

    def test_guarded_refill_only_spends_new_purchase_across_refreshes(self):
        refresh = self.guarded_refill()
        c = self.h.c
        plan = refresh(0)
        self.assertEqual([w[0] for w in plan], ['laden_van_net', 'ontladen'])
        self.assertEqual(c._published_battery_recipe[3], 4.1)
        self.assertEqual(refresh(60), plan)
        self.assertEqual(refresh(90, soc=73.5)[-1:], plan[-1:])
        self.assertEqual(refresh(120, soc=86.), plan[-1:])
        self.assertEqual(refresh(270), [])
        self.assertTrue(c._battery_margin_state['unproven_home'])
        self.assertAlmostEqual(c._battery_margin_state['lots'][0][0], .1)
        self.assertEqual(c._battery_margin_state['unattributed_lots'], [0])

    def check_guarded_high_tariff(self, *, replan):
        refresh = self.guarded_refill()
        c = self.h.c
        c._battery_margin_state.update(energy=4.8, reserve=4., lots=[[.8, .40]], unattributed_lots=[0])
        expected = [
            ('laden_van_net', '2026-12-12T17:00:00+01:00', '2026-12-12T18:00:00+01:00'),
            ('ontladen', '2026-12-12T18:00:00+01:00', '2026-12-12T20:30:00+01:00'),
        ]
        if replan:
            self.assertEqual(refresh(0, sale=.35, soc=68.), expected)
        self.assertEqual(refresh(5 if replan else 0, sale=.45, soc=68.), expected)
        self.assertNotIn('published_plan_not_revalidated', c.data.battery_plan_rejection_reasons)
        self.assertAlmostEqual(c._published_battery_recipe[3], 4.8)
        self.assertTrue(c._battery_margin_state['unproven_home'])
        self.assertEqual(c._battery_margin_state['unattributed_lots'], [0])

    def test_guarded_refill_survives_home_tariff_rise(self):
        self.check_guarded_high_tariff(replan=True)

    def test_guarded_refill_at_high_home_tariff_from_scratch(self):
        self.check_guarded_high_tariff(replan=False)

    def test_guarded_high_tariff_waits_without_purchase(self):
        refresh = self.guarded_refill()
        c = self.h.c
        c._battery_margin_state.update(energy=4.8, reserve=4., lots=[[.8, .40]], unattributed_lots=[0])
        self.assertEqual(refresh(120, sale=.45, soc=68.), [])
        self.assertNotIn('publication_mismatch', c.data.battery_plan_rejection_reasons)
        self.assertEqual(c._battery_margin_state['lots'], [[.8, .40]])
        self.assertTrue(c._battery_margin_state['unproven_home'])
        self.assertEqual(c._battery_margin_state['unattributed_lots'], [0])

    def test_guarded_active_purchase_survives_one_candidate_budget(self):
        from itertools import islice
        from unittest.mock import patch

        refresh = self.guarded_refill()
        charge, discharge = refresh(0)
        refresh(60)
        context = self.h.c._select_battery_plan.__globals__
        optimize = context['optimize_battery_plan']
        with patch.dict(context, optimize_battery_plan=lambda **kw: optimize(
                **dict(kw, candidates=islice(kw['candidates'], 1), clock=lambda: 0.))):
            active = refresh(90, soc=73.5)
        self.assertEqual(active, [(charge[0], '2026-12-12T17:30:00+01:00', charge[2]), discharge])
        self.assertNotIn('published_plan_not_revalidated', self.h.c.data.battery_plan_rejection_reasons)

    def test_guarded_refill_rejects_lost_purchase_and_insufficient_margin(self):
        refresh = self.guarded_refill()
        self.assertEqual(refresh(0, sale=.339), [])
        self.assertTrue(refresh(60))
        self.h.c._battery_margin_state['actions'] = []
        self.assertEqual(refresh(120, soc=86.), [])
        self.assertTrue(self.h.c._battery_margin_state['unproven_home'])

    def test_future_refill_revalidates_unchanged_through_start(self):
        refresh = self.future_refill()
        expected = refresh(0)
        self.assertEqual([w[0] for w in expected], ['laden_van_net', 'ontladen'])
        self.assertEqual(expected[0][1], '2026-12-12T17:00:00+01:00')
        for minutes in range(0, 61, 5):
            actual = refresh(minutes)
            reasons = self.h.c.data.battery_plan_rejection_reasons
            self.assertNotIn('published_plan_not_revalidated', reasons, minutes)
            self.assertEqual(actual, expected, minutes)
            self.assertEqual(self.h.c._battery_margin_state['lots'], [[.1, .40]])

    def test_future_refill_rechecks_new_margin_before_start(self):
        refresh = self.future_refill()
        self.assertEqual(refresh(0)[0][0], 'laden_van_net')
        self.assertNotIn('laden_van_net', [w[0] for w in refresh(5, sale=.339)])
        self.assertIn('published_discharge_tariff', self.h.c.data.battery_plan_rejection_reasons)

    def test_future_refill_revalidates_each_measured_step(self):
        refresh = self.future_refill()
        charge, discharge = refresh(0)
        for minutes in range(60, 121, 5):
            at = datetime.fromisoformat(charge[1]) + timedelta(minutes=minutes-60)
            active = refresh(minutes, soc=61. + (minutes-60)*25/60)
            expected = [] if minutes == 120 else [(charge[0], at.isoformat(), charge[2])]
            self.assertEqual(active, expected + [discharge], minutes)
            lots = self.h.c._battery_margin_state['lots']
            self.assertEqual(lots[0], [.1, .40])
            self.assertAlmostEqual(sum(q for q, _ in lots[1:]), (minutes-60)*2.5/60)
            self.assertNotIn('published_plan_not_revalidated', self.h.c.data.battery_plan_rejection_reasons)

    def test_future_refill_adjusts_discharge_to_rounded_measurement(self):
        refresh = self.future_refill()
        charge, discharge = refresh(0)
        refresh(60)
        adjusted = refresh(65, soc=63.)
        self.assertEqual([w[0] for w in adjusted], ['laden_van_net', 'ontladen'])
        self.assertEqual(adjusted[0][2], charge[2])
        self.assertEqual(adjusted[1][1], discharge[1])
        self.assertLess(adjusted[1][2], discharge[2])
        self.assertAlmostEqual(sum(q for q, _ in self.h.c._battery_margin_state['lots']), .3)

    def idle_restart(self, *, lots=None, unknown=(0,), legacy=False, reserve=60.):
        # No remembered recipe, charge window or command. Only the persisted
        # ledger can distinguish the measured purchases from the opening stock.
        c = self.h.c
        start = datetime.fromisoformat('2026-12-12T16:30:00+01:00')
        c._start_background_battery_search = lambda *args: None
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_cycle_state_restored_recent = True
        c._battery_grid_charge_price = .357
        state = dict(at=start.isoformat(), energy=4.8, reserve=(reserve - 20.) / 10, credit=-.01428,
                     lots=lots or [[.1, .40], [.3, .347], [.3, .348], [.1, .347]],
                     actions=[], pending_actions=[])
        if not legacy:
            state.update(provenance_version=1, unattributed_lots=list(unknown))
        c._battery_margin_state = json.loads(json.dumps(state))

        def refresh(minutes=0, soc=68., demand=.7, price=.38, live=True):
            at = start + timedelta(minutes=minutes)

            def rows(value, key):
                return [dict(start=(start + timedelta(minutes=15*i)).isoformat(),
                             end=(start + timedelta(minutes=15*(i+1))).isoformat(),
                             price_known=True, **{key: value[i] if isinstance(value, list) else value})
                        for i in range(10)]

            data = dict(upcoming_energy_price_windows=rows(price, 'price'),
                        upcoming_export_price_windows=rows(.01, 'price'),
                        estimated_hourly_solar_forecast=rows(0., 'estimated_kwh'),
                        estimated_hourly_home_demand=rows(demand/4, 'estimated_kwh'))
            _, slots, c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                live_battery_replan=live, soc=soc, reserve=reserve, profit=.02, max_charge=2.5,
                isolated_cycles=True, snapshot_exports=True, optimizer_v2=True, instance=c)
            windows = c.data.planned_battery_mode_windows
            trace = energy_trace(at, slots, windows, initial=soc/10)
            if windows:
                self.assertGreaterEqual(min(e for _, e, _ in trace), 6.1 - 1e-8)
            return [(w['mode'], w['start'][11:19], w['end'][11:19]) for w in windows if w['mode'] != 'accu_uit']
        return refresh

    def test_measured_home_compares_continuous_draw_across_short_price_peaks(self):
        for published in (False, True):
            with self.subTest(published=published):
                self.setUp()
                c = self.h.c
                refresh = self.idle_restart(lots=[[1., .40], [.5, .348], [2.3, .266], [.1, .40], [.1, .40]],
                                            unknown=[0, 3, 4])
                c._battery_margin_state.update(energy=8., unproven_home=True)
                workers = []
                c._start_background_battery_search = lambda *args: workers.append(args)
                if published:
                    split = refresh(soc=100., demand=1.8, price=[.30] + [.423]*2 + [.30]*4 + [.423]*3)
                    self.assertEqual(split, [('ontladen', '16:45:00', '17:15:00'),
                                             ('ontladen', '18:15:00', '19:00:00')])
                # A legal short tail can use the full metered balance while skipping lower prices.
                prices = [.30] + [.423]*2 + [.40, .40, .42, .40] + [.423]*3
                result = refresh(soc=100., demand=1.8, price=prices)
                if published:
                    worker, args = workers[-1]
                    selected, reason = worker._select_battery_plan(**args, diagnostics=set(),
                        background_search=True, stop_requested=lambda: False)
                    self.assertEqual(reason, 'plan_improved')
                    c._background_battery_proposal = selected[4]
                    result = refresh(minutes=1, soc=100., demand=1.8, price=prices)
                self.assertEqual(result, [('ontladen', '16:45:00', '17:33:20'),
                                          ('ontladen', '18:15:00', '19:00:00')])
                self.assertEqual(refresh(minutes=2, soc=100., demand=1.8, price=prices), result)

    def test_measured_home_values_larger_purchase_on_restart_and_replan(self):
        for published in (False, True):
            with self.subTest(published=published):
                self.setUp()
                c = self.h.c
                refresh = self.idle_restart(lots=[[1.1, .40], [.5, .348], [2.3, .266], [.1, .40]],
                                            unknown=[0, 3])
                c._battery_margin_state['energy'] = 8.
                workers = []
                c._start_background_battery_search = lambda *args: workers.append(args)
                if published:
                    short = refresh(soc=100., demand=1., price=[.27]*6 + [.38]*4)
                    self.assertEqual(short, [('ontladen', '18:00:00', '19:00:00')])
                prices = [.35]*6 + [.38]*4
                result = refresh(soc=100., demand=1., price=prices)
                if published:
                    worker, args = workers[-1]
                    selected, reason = worker._select_battery_plan(**args, diagnostics=set(),
                        background_search=True, stop_requested=lambda: False)
                    self.assertEqual(reason, 'plan_improved')
                    c._background_battery_proposal = selected[4]
                    result = refresh(soc=100., demand=1., price=prices)
                self.assertEqual(result, [('ontladen', '16:30:00', '18:48:00')])

    def test_guarded_measured_home_keeps_split_unknown_tail_through_settlement(self):
        lots = [[.6, .40], [.7, .256], [.8, .26], [.8, .266], [.1, .40], [.1, .40]]
        refresh = self.idle_restart(lots=lots, unknown=[0, 4, 5])
        c = self.h.c
        c._battery_margin_state.update(energy=7.1, unproven_home=True)
        for minutes, soc, start in ((0, 91., '16:30:00'), (5, 91., '16:35:00'), (30, 83., '17:00:00')):
            self.assertEqual(refresh(minutes, soc=soc, demand=1.6, price=.30),
                             [('ontladen', start, '17:56:15')])
            self.assertNotIn('published_plan_not_revalidated', c.data.battery_plan_rejection_reasons)
            c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
        self.assertFalse(refresh(87, soc=68., demand=1.6, price=.30))
        state = c._battery_margin_state
        self.assertEqual(state['lots'], [lots[0], *lots[-2:]])
        self.assertEqual(state['unattributed_lots'], [0, 1, 2])
        self.assertTrue(state['unproven_home'])

    def test_guarded_measured_home_rechecks_proof_and_price(self):
        lots = [[.6, .40], [.7, .256], [.8, .26], [.8, .266], [.1, .40]]
        refresh = self.idle_restart(lots=lots, unknown=[0, 4])
        c = self.h.c
        c._battery_margin_state['energy'] = 7.
        self.assertTrue(refresh(soc=90., demand=1.6, price=.30))
        c._battery_margin_state['unproven_home'] = True
        self.assertEqual(refresh(5, soc=90., demand=1.6, price=.30),
                         [('ontladen', '16:35:00', '17:56:15')])
        self.assertNotIn('published_plan_not_revalidated', c.data.battery_plan_rejection_reasons)
        self.assertFalse(refresh(10, soc=90., demand=1.6, price=.27))
        c._battery_margin_state['unattributed_lots'] = list(range(len(lots)))
        self.assertFalse(refresh(15, soc=90., demand=1.6, price=.30))

    def test_guarded_measured_home_does_not_move_floor_after_unexplained_gain(self):
        refresh = self.idle_restart(lots=[[.6, .40], [2.3, .266], [.1, .40]], unknown=[0, 2])
        c = self.h.c
        c._battery_margin_state.update(energy=7., unproven_home=True)
        self.assertTrue(refresh(soc=90., demand=1.6, price=.30))
        self.assertFalse(refresh(5, soc=91., demand=1.6, price=.30))
        c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
        self.assertFalse(refresh(10, soc=91., demand=1.6, price=.30))

    def test_guarded_idle_replan_cannot_restore_proof_after_unexplained_gain(self):
        refresh = self.idle_restart(lots=[[.7, .40], [2.3, .266]], unknown=[0])
        c = self.h.c
        c._battery_margin_state.update(energy=7., unproven_home=True)
        for minutes, soc, price in ((0, 90., .30), (5, 90., .27), (10, 91., .30), (15, 91., .30)):
            with self.subTest(minutes=minutes):
                windows = refresh(minutes, soc=soc, demand=1.6, price=price)
                c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
                if minutes == 0:
                    self.assertTrue(windows)
                else:
                    self.assertFalse(windows)

    def test_idle_restart_protects_closing_lot_during_replay_and_settlement(self):
        for unknown in ([0, 4], []):
            with self.subTest(unknown=unknown):
                self.setUp()
                c = self.h.c
                lots = [[.6, .40], [.7, .256], [.8, .26], [.8, .266], [.1, .40]]
                refresh = self.idle_restart(lots=lots, unknown=unknown)
                c._battery_margin_state['energy'] = 7.
                for minutes, soc, start in ((0, 90., '16:30:00'), (5, 90., '16:35:00'), (30, 82., '17:00:00')):
                    windows = refresh(minutes, soc=soc, demand=1.6, price=.30)
                    self.assertEqual(windows, [('ontladen', start, '17:56:15')])
                    state = json.loads(json.dumps(c._battery_margin_state))
                    self.assertEqual(state['lots'][0], lots[0])
                    self.assertEqual(state['lots'][-1], lots[-1])
                    if minutes == 30:
                        self.assertAlmostEqual(state['credit'], -.01428 + .7 * .024 + .1 * .02)
                    c._battery_margin_state = state
                self.assertFalse(refresh(87, soc=67., demand=1.6, price=.30))
                state = c._battery_margin_state
                self.assertEqual(state['lots'], [lots[0], lots[-1]])
                self.assertEqual(state['unattributed_lots'], [0, 1] if unknown else [])

    def test_idle_restart_closing_lot_does_not_waive_profit_or_provenance(self):
        for price, legacy in ((.27, False), (.30, True)):
            with self.subTest(price=price, legacy=legacy):
                self.setUp()
                refresh = self.idle_restart(lots=[[.6, .40], [2.3, .266], [.1, .40]],
                                            unknown=[0, 2], legacy=legacy)
                self.h.c._battery_margin_state['energy'] = 7.
                self.assertFalse(refresh(soc=90., demand=1.6, price=price))

    def test_idle_restart_all_proven_stock_keeps_full_profitable_discharge(self):
        refresh = self.idle_restart(lots=[[2., .266], [1., .40]], unknown=[], reserve=61.)
        self.h.c._battery_margin_state['energy'] = 7.1
        for minutes, start in ((0, '16:30:00'), (5, '16:35:00')):
            self.assertEqual(refresh(minutes, soc=91., demand=1.6, price=.45),
                             [('ontladen', start, '18:22:30')])

    def test_idle_restart_expensive_last_purchase_needs_proof_even_at_high_price(self):
        for unknown, end in (([0], '18:00:00'), ([0, 4], '17:56:15')):
            with self.subTest(unknown=unknown):
                self.setUp()
                refresh = self.idle_restart(lots=[[.6, .40], [.7, .256], [.8, .26], [.8, .266], [.1, .40]],
                                            unknown=unknown)
                self.h.c._battery_margin_state['energy'] = 7.
                self.assertEqual(refresh(soc=90., demand=1.6, price=.45), [('ontladen', '16:30:00', end)])

    def test_idle_restart_does_not_shorten_a_profitable_measured_refill(self):
        refresh = self.idle_restart(lots=[[.7, .40], [.7, .256], [.8, .26], [.8, .266]])
        self.h.c._battery_margin_state['energy'] = 7.
        self.assertEqual(refresh(soc=90., demand=1.6, price=.30), [('ontladen', '16:30:00', '17:56:15')])

    def test_idle_restart_nonlive_refresh_cannot_spend_lost_ledger(self):
        refresh = self.idle_restart()
        self.assertTrue(refresh())
        c = self.h.c
        c._battery_margin_state = c._battery_grid_charge_price = None
        self.assertEqual(refresh(5, price=.10, live=False), [])
        self.assertEqual(refresh(10, price=.10), [])

    def test_idle_restart_zero_usable_reserve_keeps_refill_basis(self):
        refresh = self.idle_restart(lots=[[4.1, .40], [.7, .348]], reserve=20.)
        self.h.c._battery_cycle_discharge_floor_kwh = None
        self.assertEqual(refresh(), [('ontladen', '16:30:00', '17:30:00')])
        self.assertEqual(refresh(30, 65.), [('ontladen', '17:00:00', '17:30:00')])
        self.assertEqual(self.h.c._battery_margin_state['lots'][0], [4.1, .40])
        self.assertEqual(refresh(60, 61.), [])


    def test_idle_restart_recovers_measured_refill_and_debits_only_it(self):
        refresh = self.idle_restart()
        self.assertEqual(refresh(), [('ontladen', '16:30:00', '17:30:00')])
        state = self.h.c._battery_margin_state
        self.assertAlmostEqual(state['credit'], -.01428)
        self.assertAlmostEqual(state['actions'][0]['refill_floor'], 4.1)
        self.h.c._battery_margin_state = json.loads(json.dumps(state))
        self.assertEqual(refresh(30, 65.), [('ontladen', '17:00:00', '17:30:00')])
        state = self.h.c._battery_margin_state
        self.assertEqual(state['lots'][0], [.1, .40])
        self.assertAlmostEqual(state['credit'], -.01428 + .3*(.38 - .347 - .02))
        self.assertEqual(refresh(60, 61.), [])
        self.assertEqual(self.h.c._battery_margin_state['lots'], [[.1, .40]])

    def test_idle_restart_split_prefix_and_exact_margin(self):
        refresh = self.idle_restart(lots=[[.06, .41], [.04, .40], [.7, .348]], unknown=())
        self.assertEqual(refresh(price=.368), [('ontladen', '16:30:00', '17:30:00')])
        self.assertEqual(refresh(5, price=.3679), [])

    def test_idle_restart_invalidates_stale_proof(self):
        for missing in (True, False):
            with self.subTest(missing=missing):
                self.setUp()
                refresh = self.idle_restart()
                self.assertTrue(refresh())
                c = self.h.c
                if missing:
                    c._battery_margin_state = None
                    c._battery_grid_charge_price = None
                    self.assertEqual(refresh(5, price=.10), [])
                else:
                    self.assertEqual(refresh(5, soc=69., price=.43), [])
                self.assertNotEqual((c._published_battery_recipe or (None,))[0], 'measured_home')
                state = c._battery_margin_state or {}
                self.assertFalse(any('refill_floor' in a for a in state.get('actions', ())))

    def test_idle_restart_lost_ledger_stays_protected(self):
        for malformed in (False, True):
            with self.subTest(malformed=malformed):
                self.setUp()
                refresh = self.idle_restart()
                self.assertTrue(refresh())
                c = self.h.c
                c._battery_margin_state = c._battery_grid_charge_price = None
                if malformed:
                    recipe = ('measured_home',)
                    c._published_battery_recipe = recipe
                    c._battery_plan_for_revalidation = (c.data.planned_battery_mode_windows, recipe)
                self.assertEqual(refresh(5, price=.10), [])
                c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
                self.assertEqual(refresh(35, price=.10), [])
                self.assertEqual(refresh(40, price=.43), [])

    def test_idle_restart_partial_ledger_cannot_authorize_measured_discharge(self):
        refresh = self.idle_restart(lots=[[.1, .40], [.7, .348]])
        self.assertEqual(refresh(), [('ontladen', '16:30:00', '17:30:00')])
        c = self.h.c
        self.assertEqual(c._published_battery_recipe[0], 'measured_home')
        c._battery_margin_state['lots'][1][0] = .1  # SOC is still 68%.
        self.assertEqual(refresh(5), [])
        self.assertTrue(c._battery_margin_state['unproven_home'])
        c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
        self.assertEqual(refresh(10), [])

    def test_idle_restart_unexplained_soc_round_trip_cannot_restore_proof(self):
        refresh = self.idle_restart()
        self.assertTrue(refresh())
        c = self.h.c
        self.assertEqual(refresh(5, 69., price=.43), [])
        state = c._battery_margin_state
        self.assertAlmostEqual(state['energy'], 4.9)
        self.assertTrue(state['unattributed_tail'])
        c._battery_margin_state = json.loads(json.dumps(state))
        self.assertEqual(refresh(10, 68.), [])
        self.assertTrue(c._battery_margin_state['unattributed_tail'])
        self.assertEqual(refresh(40, 68., price=.43), [])

    def test_idle_restart_new_purchase_after_loss_is_not_blocked(self):
        refresh = self.idle_restart()
        self.assertTrue(refresh())
        c = self.h.c
        c._battery_margin_state = c._battery_grid_charge_price = None
        self.assertEqual(refresh(5, price=.10), [])
        # A later metered increase during a grid command proves only that lot.
        state = c._battery_margin_state
        assert state is not None
        start = datetime.fromisoformat(state['at'])
        state['actions'] = [dict(mode='laden_van_net', start=state['at'],
            end=(start + timedelta(minutes=80)).isoformat(), grid_kw=2.4,
            solar_kw=0., import_price=.345)]
        c._battery_margin_state = json.loads(json.dumps(state))
        self.assertEqual(refresh(35, soc=80.), [])
        self.assertTrue(c._charge_session_started)
        state = c._battery_margin_state
        assert state is not None
        state['actions'] = [dict(mode='laden_van_net', start=state['at'],
            end=(start + timedelta(minutes=80)).isoformat(), grid_kw=2.4,
            solar_kw=0., import_price=.345)]
        c._battery_margin_state = json.loads(json.dumps(state))
        self.assertEqual(refresh(85, soc=100., demand=3.), [('ontladen', '17:55:00', '18:59:00')])
        self.assertEqual(c._published_battery_recipe[0], 'measured_home')
        self.assertAlmostEqual(c._published_battery_recipe[1], 4.8)
        self.assertEqual(refresh(149, soc=68., price=.43), [])

    def test_idle_restart_ledger_lost_at_or_below_saved_floor(self):
        for soc, floor in ((61., 4.1), (61., 4.8), (68., 4.8)):
            with self.subTest(soc=soc, floor=floor):
                self.setUp()
                refresh = self.idle_restart()
                self.assertTrue(refresh())
                c = self.h.c
                c._battery_margin_state = c._battery_grid_charge_price = None
                recipe = ('measured_home', floor)
                c._published_battery_recipe = recipe
                c._battery_plan_for_revalidation = (c.data.planned_battery_mode_windows, recipe)
                self.assertEqual(refresh(60, soc, price=.10), [])
                c._battery_margin_state = json.loads(json.dumps(c._battery_margin_state))
                self.assertEqual(refresh(65, soc, price=.43), [])

    def test_idle_restart_malformed_recipe_cannot_bypass_validation(self):
        refresh = self.idle_restart()
        self.assertTrue(refresh())
        c = self.h.c
        c._published_battery_recipe = ('measured_home',)
        c._battery_plan_for_revalidation = (c.data.planned_battery_mode_windows, ('measured_home',))
        self.assertEqual(refresh(5, price=.32), [])

    def test_idle_restart_rejects_unproven_or_unusable_refill(self):
        for options, settings in [({'legacy': True}, {}), ({'unknown': [0, 3]}, {}),
                                  ({'lots': [[.1, .40], [.7, None]]}, {}),
                                  ({}, {'price': .366})]:
            with self.subTest(options=options, settings=settings):
                self.setUp()
                self.assertEqual(self.idle_restart(**options)(**settings), [])

    def test_idle_restart_uses_proven_energy_in_28_minutes(self):
        self.assertEqual(self.idle_restart()(demand=1.5), [('ontladen', '16:30:00', '16:58:00')])

    def waiting_after_refill(self):
        c = self.h.c
        start = datetime.fromisoformat('2026-12-12T12:45:00+01:00')
        c._start_background_battery_search = lambda *args: None
        c._battery_margin_state['at'] = start.isoformat()
        c._battery_margin_state.pop('home_remainder')

        def rows(values, key):
            return [dict(start=(start + timedelta(minutes=15*i)).isoformat(),
                         end=(start + timedelta(minutes=15*(i+1))).isoformat(), price_known=True, **{key: v})
                    for i, v in enumerate(values)]

        def refresh(minutes, soc=68., demand=.64, sale=.35):
            data = dict(upcoming_energy_price_windows=rows([.32]*2 + [.33]*9 + [sale]*10, 'price'),
                        upcoming_export_price_windows=rows([.01]*21, 'price'),
                        estimated_hourly_solar_forecast=rows([0.]*21, 'estimated_kwh'),
                        estimated_hourly_home_demand=rows([0.]*11 + [demand/4]*10, 'estimated_kwh'))
            at = start + timedelta(minutes=minutes)
            _, slots, c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                live_battery_replan=True, soc=soc, reserve=60., profit=.02, max_charge=2.5,
                isolated_cycles=True, snapshot_exports=True, optimizer_v2=True, instance=c)
            trace = energy_trace(at, slots, c.data.planned_battery_mode_windows, initial=soc/10)
            self.assertGreaterEqual(min(e for _, e, _ in trace), 6.1 - 1e-8)
            return [(w['mode'], w['start'], w['end']) for w in c.data.planned_battery_mode_windows
                    if w['mode'] != 'accu_uit']

        # Slower than the planned 2.5 kW; the observed increase is only 0.7 kWh.
        for minute, soc in ((0, 61), (10, 63), (20, 66), (30, 68), (45, 68)):
            refresh(minute, soc)
        before = refresh(139)  # 15:04, still idle
        self.assertEqual(before, [('ontladen', '2026-12-12T15:30:00+01:00',
                                   '2026-12-12T16:35:37.500000+01:00')])
        return refresh, before

    def test_waiting_refill_shortens_only_when_needed_and_keeps_purchase_basis(self):
        refresh, before = self.waiting_after_refill()
        self.assertEqual(refresh(139), before)
        original = self.h.c._published_battery_recipe
        # 0.7 kWh at 0.8 kW lasts 52.5 min, including a partial last quarter.
        adjusted = [('ontladen', before[0][1], '2026-12-12T16:22:30+01:00')]
        for minute in range(140, 166, 5):
            self.assertEqual(refresh(minute, demand=.8), adjusted, minute)
            self.assertEqual(self.h.c._published_battery_recipe, original)
            state = self.h.c._battery_margin_state
            self.assertEqual(state['lots'][0], [.1, .40])
            self.assertEqual(state['actions'][-1]['end'], adjusted[0][2])

    def test_active_refill_responds_to_rounded_soc_and_second_forecast_change(self):
        refresh, _ = self.waiting_after_refill()
        end = refresh(140, demand=.8)[0][2]
        for minute, soc in zip(range(165, 215, 5), (68, 67, 67, 66, 65, 65, 64, 63, 63, 62), strict=True):
            at = datetime.fromisoformat('2026-12-12T12:45:00+01:00') + timedelta(minutes=minute)
            (block,) = refresh(minute, soc, demand=.8 if minute < 175 else .88)
            self.assertEqual(block[:2], ('ontladen', at.isoformat()))
            self.assertLessEqual(block[2], end)
            if minute in (170, 180):
                self.assertLess(block[2], end)
            end = block[2]
            self.assertEqual(self.h.c._battery_margin_state['lots'][0], [.1, .40])
        self.assertEqual(refresh(215, 61, demand=.88), [])
        self.assertEqual(self.h.c._battery_margin_state['lots'], [[.1, .40]])

    def test_waiting_refill_accepts_exact_minimum_at_margin(self):
        refresh, before = self.waiting_after_refill()
        self.assertEqual(refresh(140, demand=1.4, sale=.34),
                         [('ontladen', before[0][1], '2026-12-12T16:00:00+01:00')])

    def test_waiting_refill_shortens_to_exact_energy(self):
        refresh, before = self.waiting_after_refill()
        self.assertEqual(refresh(140, demand=1.6),
                         [('ontladen', before[0][1], '2026-12-12T15:56:15+01:00')])

    def test_waiting_refill_cannot_waive_margin(self):
        refresh, _ = self.waiting_after_refill()
        self.assertEqual(refresh(140, demand=.8, sale=.339), [])
        self.assertIn('published_discharge_tariff', self.h.c.data.battery_plan_rejection_reasons)

    def test_measured_refill_still_rejects_lost_margin(self):
        refresh = self.future_refill()
        refresh(0)
        self.assertEqual(refresh(60)[0][0], 'laden_van_net')
        self.assertNotIn('laden_van_net', [w[0] for w in refresh(65, soc=63., sale=.339)])
        self.assertAlmostEqual(sum(q for q, _ in self.h.c._battery_margin_state['lots']), .3)

    def replay_refill(self, *, grant, split=False, export=.01, sale=.35):
        c = self.h.c
        start = datetime.fromisoformat('2026-12-12T16:00:00+01:00')
        c._start_background_battery_search = lambda *args: None
        state = c._battery_margin_state
        state['at'] = start.isoformat()
        if not grant:
            state.pop('home_remainder')
        if split:
            state['lots'][1:] = [[.05, .40], [.05, .40]]

        def rows(values, key):
            return [dict(start=(start + timedelta(hours=i)).isoformat(),
                         end=(start + timedelta(hours=i+1)).isoformat(), price_known=True, **{key: v})
                    for i, v in enumerate(values)]

        data = dict(upcoming_energy_price_windows=rows([.32] + [sale]*6, 'price'),
                    upcoming_export_price_windows=rows([export]*7, 'price'),
                    estimated_hourly_solar_forecast=rows([0.]*7, 'estimated_kwh'),
                    estimated_hourly_home_demand=rows([0.] + [1.]*6, 'estimated_kwh'))
        draws = []
        for minutes, soc in ((0, 61.), (30, 73.5), (60, 86.)):
            at = start + timedelta(minutes=minutes)
            _, _, plan = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                live_battery_replan=bool(minutes), soc=soc, reserve=60., profit=.02, max_charge=2.5,
                isolated_cycles=True, snapshot_exports=True, optimizer_v2=True, instance=c)
            c.data = plan
            windows = plan.planned_battery_mode_windows
            active = [w for w in windows if w['mode'] != 'accu_uit' and not w.get('standby')]
            self.assertTrue(active, (at, plan.battery_planner_engine_reason))
            self.assertEqual(datetime.fromisoformat(active[0]['start']), at)
            if minutes < 60:
                self.assertEqual(active[0]['mode'], 'laden_van_net')
                self.assertEqual(datetime.fromisoformat(active[0]['end']), start + timedelta(hours=1))
            else:
                self.assertEqual(active[0]['mode'], 'ontladen')
                self.assertAlmostEqual(sum(q for q, price in c._battery_margin_state['lots']
                                           if price == .32), 2.5)
            self.assertNotIn('ontladen_naar_net', [w['mode'] for w in windows])
            hours = sum((datetime.fromisoformat(w['end']) - datetime.fromisoformat(w['start'])).total_seconds()
                        / 3600 for w in active if w['mode'] == 'ontladen')
            self.assertGreaterEqual(hours, 2.5 - 1e-6)
            draws.append(hours)
        for hours in draws[:2]:
            self.assertLessEqual(hours, 2.5 + 1e-6)
        self.assertLessEqual(draws[-1], (2.6 if grant else 2.5) + 1e-6)
        if split:
            # Measured household use must consume the refill, not silently
            # exchange the two protected lots for cheaper inventory.
            for minutes, soc in ((90, 81.), (120, 76.), (210, 61.)):
                at = start + timedelta(minutes=minutes)
                _, _, c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                    live_battery_replan=True, soc=soc, reserve=60., profit=.02, max_charge=2.5,
                    isolated_cycles=True, snapshot_exports=True, optimizer_v2=True, instance=c)
                self.assertEqual(c._battery_margin_state['lots'][:2], [[.05, .40], [.05, .40]])
                self.assertNotIn('home_remainder', c._battery_margin_state)
                if minutes < 210:
                    self.assertTrue(any(w['mode'] == 'ontladen' and w['end'] ==
                                        (start + timedelta(minutes=210)).isoformat()
                                        for w in c.data.planned_battery_mode_windows))

    def test_v2_measured_refill_keeps_own_basis_with_release(self):
        self.replay_refill(grant=True)

    def test_v2_measured_refill_keeps_own_basis_without_release(self):
        self.replay_refill(grant=False)

    def test_v2_split_opening_inventory_needs_no_release_or_depletion(self):
        self.replay_refill(grant=False, split=True)

    def test_v2_separate_home_basis_never_discounts_exports(self):
        self.replay_refill(grant=False, export=.37)
