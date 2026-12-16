"""V2 scores executable command windows, not proposed energy."""
from copy import copy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from typing import Any
from zoneinfo import ZoneInfo

from partial_solar_assertions import assert_executable_plan
from test_battery_energy_accounting import coordinator, energy_trace, replay_full_plan
from test_battery_evening_peak_regression import replay_evening_gap
import test_battery_nov15_brief_discharge
from test_support import install_package_stub

install_package_stub()

from custom_components.smart_energy_planner.battery_optimizer import BatteryScore, evaluate_battery_plan, optimize_battery_plan
from custom_components.smart_energy_planner.battery_planner import build_battery_mode_schedule


class OptimizerScoreTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 25, 12)
        self.slots = [self.slot(0, solar=3, demand=1, tariff=.25),
                      self.slot(1, solar=0, demand=2, tariff=.70)]

    def slot(self, hour, *, solar, demand, tariff) -> dict[str, Any]:
        start = self.now + timedelta(hours=hour)
        return dict(start=start, end=start + timedelta(hours=1), hours=1.,
                    solar_kwh=solar, demand_kwh=demand, net_solar_kwh=solar-demand,
                    import_price=tariff, export_price=.10, price_known=True)

    def window(self, hour, mode):
        slot = self.slots[hour]
        return dict(start=slot['start'].isoformat(), end=slot['end'].isoformat(), mode=mode)

    def score(self, windows, factor=1.):
        return evaluate_battery_plan(self.slots, windows, now=self.now, initial=0.,
                                   capacity=2., max_charge=2., max_discharge=2.,
                                   solar_factor=factor)

    def test_cloud_risk_uses_gross_generation_and_limits_discharge(self):
        windows = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen')]
        clear = self.score(windows)
        clouds = self.score(windows, .75)
        self.assertAlmostEqual(clear.cost, -1.20)
        self.assertAlmostEqual(clouds.cost, -.75)
        self.assertAlmostEqual(clear.peak, 2.)
        self.assertAlmostEqual(clouds.peak, 1.25)
        self.assertEqual(clear.switches, 1)

    def test_partial_solar_margin_uses_surplus_remaining_under_clouds(self):
        self.slots = [dict(self.slot(0, solar=4, demand=3, tariff=.25), export_price=.01),
                      dict(self.slot(1, solar=1, demand=0, tariff=.25), export_price=.19),
                      self.slot(2, solar=0, demand=2, tariff=.20)]
        windows = [self.window(0, 'laden_met_zonne_energie'),
                   self.window(1, 'laden_met_zonne_energie'), self.window(2, 'ontladen')]
        # At 75% generation the first slot just covers demand, leaving only .19 PV.
        for tariff in (.20, .27):
            self.slots[2]['import_price'] = tariff
            for factor in (1., .75):
                with self.subTest(tariff=tariff, factor=factor):
                    reasons = []
                    score = evaluate_battery_plan(
                        self.slots, windows, now=self.now, initial=0., capacity=6.,
                        max_charge=2., max_discharge=2., partial_solar=True,
                        minimum_profit=.08, solar_factor=factor, on_reject=reasons.append)
                    if factor == .75 and tariff == .20:
                        self.assertIsNone(score)
                        self.assertEqual(reasons, ['partial_solar_margin'])
                    else:
                        self.assertIsNotNone(score, reasons)
                        self.assertAlmostEqual(score.peak, 2. if factor == 1. else .75)

    def test_prices_grid_import_and_separates_home_from_export(self):
        windows = [self.window(0, 'laden_van_net'), self.window(1, 'ontladen_naar_net')]
        self.slots[1].update(demand_kwh=1., net_solar_kwh=-1.)
        self.slots[0].update(solar_kwh=2., net_solar_kwh=1.)
        self.assertAlmostEqual(self.score(windows).cost, .25 + .10 - .70 - .10)
        self.assertAlmostEqual(self.score(windows, .75).cost, 1.5*.25 + .5*.10 - .70 - .10)

    def test_expired_budget_still_validates_running_grid_continuation(self):
        candidate = ('continuation', None)
        grid = self.window(0, 'laden_van_net')
        settings = dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2.)
        for known, expected in ((True, candidate), (False, None)):
            with self.subTest(known=known):
                self.slots[0]['price_known'] = known
                ticks = iter((0., 60.))
                result = optimize_battery_plan(candidates=iter((candidate,)),
                    simulate=lambda _: [grid], settings=settings,
                    clock=lambda: next(ticks, 60.), validate_first_continuation=True)
                self.assertEqual(result, (expected, 'time_budget'))

    def test_expired_budget_revalidates_exact_running_home_block(self):
        candidate = ('active_home_replay', None)
        home = self.window(1, 'ontladen')
        now = self.slots[1]['start']
        settings = dict(slots=self.slots, now=now, initial=2., capacity=2.,
                        max_charge=2., max_discharge=2., fallback_reserve=1.)
        self.slots[1].update(solar_kwh=0., demand_kwh=1., net_solar_kwh=-1.)
        for stock, windows, expected in ((2., [home], candidate), (1., [home], None),
                (2., [dict(home, end=(now + timedelta(minutes=45)).isoformat())], None),
                (2., [dict(home, standby=True)], None)):
            with self.subTest(stock=stock, windows=windows):
                ticks = iter((0., 60.))
                result = optimize_battery_plan(candidates=(), simulate=lambda _: windows,
                    settings=dict(settings, initial=stock), clock=lambda: next(ticks, 60.),
                    active_home_discharge_end=datetime.fromisoformat(home['end']))
                self.assertEqual(result, (expected, 'time_budget'))

    def test_partial_refill_includes_projected_stock_between_measured_and_reserve(self):
        night = self.now.replace(hour=0, minute=0) + timedelta(days=1, hours=4)
        slots = [dict(start=night + i * timedelta(minutes=15), end=night + (i + 1) * timedelta(minutes=15),
                      hours=.25, net_solar_kwh=0., import_price=.20, export_price=.03)
                 for i in range(7)]
        slots.append(dict(start=night + timedelta(hours=12), end=night + timedelta(hours=14),
                          hours=2., net_solar_kwh=-4., import_price=1., export_price=.03))
        slots.append(dict(start=night + timedelta(hours=2), end=night + timedelta(hours=3),
                          hours=1., net_solar_kwh=0., import_price=.20, export_price=.03))
        slots.sort(key=lambda slot: slot['start'])
        plan = dict(now=self.now, slots=slots, max_charge_kw=2.5, max_discharge_kw=2.5,
                    battery_min_profit=.05)
        blocks = coordinator()._partial_overnight_grid_refills(plan, 4.5, 3.,
                                                               projected_stock=lambda _: 1.5)
        self.assertAlmostEqual(blocks[0]['charge_kwh'], 2.5)
        self.assertTrue(any(abs(block['charge_kwh'] - 4.) < 1e-6 for block in blocks))

    def test_partial_refill_below_reserve_also_proposes_the_full_cheap_run(self):
        night = self.now.replace(hour=0, minute=0) + timedelta(days=1, hours=3)
        slots = [dict(start=night + i * timedelta(hours=1), end=night + (i + 1) * timedelta(hours=1),
                      hours=1., net_solar_kwh=0., import_price=.20, export_price=.03)
                 for i in range(3)]
        slots.append(dict(start=night + timedelta(hours=12), end=night + timedelta(hours=14),
                          hours=2., net_solar_kwh=-3.8, import_price=.50, export_price=.03))
        plan = dict(now=self.now, slots=slots, max_charge_kw=2., max_discharge_kw=2.,
                    battery_min_profit=.10)
        blocks = coordinator()._partial_overnight_grid_refills(plan, 4., -2.)
        roomy = coordinator()._partial_overnight_grid_refills(plan, 5., -2.)
        self.assertTrue(any(block['charge_kwh'] == 6. for block in roomy))
        self.assertTrue(all(block['charge_kwh'] < 6. for block in blocks))

    def test_publication_requires_minimum_profit_on_new_grid_energy(self):
        windows = [self.window(0, 'laden_van_net'), self.window(1, 'ontladen')]
        self.slots[0].update(solar_kwh=0., net_solar_kwh=-1., import_price=.50)
        settings = dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2., minimum_profit=.08)
        for tariff in (.0, .55, .58):
            with self.subTest(tariff=tariff):
                self.slots[1]['import_price'] = tariff
                reasons = []
                result = optimize_battery_plan(candidates=[('grid', None)], simulate=lambda _: windows,
                    clock=lambda: 0., settings=settings)
                if tariff < .58:
                    self.assertIsNone(evaluate_battery_plan(windows=windows, on_reject=reasons.append, **settings))
                    self.assertEqual(reasons, ['grid_minimum_profit'])
                    self.assertEqual(result, (None, 'no_valid_plan'))
                else:
                    self.assertEqual(result, (('grid', None), 'battery_cost_and_cloud_risk'))

    def test_night_topup_cannot_be_preferred_without_profitable_use_of_grid_energy(self):
        self.slots[0].update(solar_kwh=0., net_solar_kwh=-1., import_price=.20)
        self.slots[1].update(solar_kwh=1., net_solar_kwh=1., export_price=.10)
        grid = self.window(0, 'laden_van_net')
        grid['end'] = (self.now + timedelta(minutes=30)).isoformat()
        solar = self.window(1, 'laden_met_zonne_energie')
        options = [('night_topup', None), ('reserve_only', None)]
        reasons = set()
        result = optimize_battery_plan(candidates=options,
            simulate=dict(zip(options, ([grid, solar], []))).__getitem__, clock=lambda: 0.,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2., minimum_profit=.08),
            topup_target=(self.slots[1]['start'], self.slots[1]['end'], 1.),
            rejection_reasons=reasons)
        self.assertEqual(result[0], options[1])
        self.assertIn('night_topup_unproven_profit', reasons)

    def test_truncated_grid_plan_requires_profitable_outlook(self):
        self.slots[0].update(solar_kwh=0., net_solar_kwh=-1., import_price=.50)
        grid = self.window(0, 'laden_van_net')
        discharge = self.window(1, 'ontladen')
        option = ('grid', None)
        settings = dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2., minimum_profit=.08)
        for tariff, expected in ((.00, None), (.55, None), (.58, option)):
            with self.subTest(tariff=tariff):
                self.slots[1]['import_price'] = tariff
                result, _ = optimize_battery_plan(candidates=[option], simulate=lambda _: [grid],
                    clock=lambda: 0., settings=settings,
                    candidate_settings=lambda _: {'profit_outlook': [grid, discharge]})
                self.assertEqual(result, expected)
        # No downstream use, or use based on a different published charge,
        # cannot prove profitability for the actual command.
        shifted_grid = dict(grid, start=(self.now + timedelta(minutes=30)).isoformat())
        for outlook in ([grid], [shifted_grid, discharge]):
            with self.subTest(outlook=outlook):
                result, reason = optimize_battery_plan(candidates=[option], simulate=lambda _: [grid],
                    clock=lambda: 0., settings=settings,
                    candidate_settings=lambda _: {'profit_outlook': outlook})
                self.assertIsNone(result)
                self.assertEqual(reason, 'no_valid_plan')

    def test_weighted_grid_margin_does_not_count_retained_stock_as_profit(self):
        self.slots = [self.slot(0, solar=0, demand=0, tariff=.10),
                      self.slot(1, solar=0, demand=0, tariff=.30),
                      self.slot(2, solar=0, demand=1, tariff=.27)]
        windows = [self.window(0, 'laden_van_net'), self.window(1, 'laden_van_net'),
                   self.window(2, 'ontladen')]
        settings = dict(now=self.now, initial=0., capacity=2., max_charge=1.,
                        max_discharge=1., minimum_profit=.08)
        self.assertIsNone(evaluate_battery_plan(self.slots, windows, **settings))
        self.slots[2]['import_price'] = .28
        score = evaluate_battery_plan(self.slots, windows, **settings)
        self.assertAlmostEqual(score.unspent_grid_kwh, 1.)
        self.assertAlmostEqual(score.spent_grid_kwh, 1.)

    def test_overnight_purchase_can_only_exclude_protected_opening_stock(self):
        self.slots[0].update(solar_kwh=0., net_solar_kwh=-1., import_price=.30)
        grid = self.window(0, 'laden_van_net')
        grid['end'] = (self.now + timedelta(minutes=30)).isoformat()
        discharge = self.window(1, 'ontladen')
        baseline, refill = ('reserve_only', None), ('partial_overnight_refill', None)
        # Of 4.8 kWh at opening, 4 kWh is physical reserve. Only a higher
        # enforced floor can set aside the other 0.8 for the no-buy plan.
        for floor, demand, tariff, expected in (
                (4.8, 1.25, .42, refill), (4., 1.25, .42, baseline),
                (4.8, 1.25, .319, baseline), (4.8, .75, .65, refill),
                (4.8, .74, .65, baseline),
                (4.8, 0., .65, baseline), (4.8, 1.30, .42, baseline)):
            with self.subTest(floor=floor, demand=demand, tariff=tariff):
                self.slots[1].update(import_price=tariff, demand_kwh=demand, net_solar_kwh=-demand)
                winner, _ = optimize_battery_plan(candidates=[baseline, refill],
                    simulate={baseline: [], refill: [grid, discharge]}.__getitem__, clock=lambda: 0.,
                    settings=dict(slots=self.slots, now=self.now, initial=4.8, capacity=8.,
                        max_charge=2.5, max_discharge=3., minimum_profit=.02, discharge_floor=4.,
                        fallback_reserve=4., physical_reserve=4.),
                    candidate_settings=lambda variant: {'fallback_reserve': floor} if variant == refill else {})
                self.assertEqual(winner, expected)

    def test_mixed_discharge_keeps_separate_export_margin(self):
        windows = [self.window(0, 'laden_van_net'), self.window(1, 'ontladen_naar_net')]
        self.slots[0].update(solar_kwh=0., net_solar_kwh=-1., import_price=.20)
        self.slots[1].update(demand_kwh=1., net_solar_kwh=-1.)
        for home, export, accepted in ((.40, .25, False), (.15, .40, False),
                                       (.15, .55, False), (.25, .40, False), (.40, .28, True)):
            with self.subTest(home=home, export=export):
                self.slots[1].update(import_price=home, export_price=export)
                score = evaluate_battery_plan(self.slots, windows, now=self.now, initial=0.,
                    capacity=2., max_charge=2., max_discharge=2., minimum_profit=.08)
                self.assertEqual(score is not None, accepted)

    def test_bounded_mixed_sale_cannot_hide_loss_or_insufficient_margin(self):
        self.slots = [self.slot(0, solar=0., demand=0., tariff=.20),
                      self.slot(2, solar=.5, demand=0., tariff=.25),
                      self.slot(4, solar=0., demand=.5, tariff=.60)]
        self.slots[1]['export_price'] = .01
        windows = [self.window(0, 'laden_van_net'), self.window(1, 'laden_met_zonne_energie'),
                   self.window(2, 'ontladen_naar_net')]
        hold, mixed = ('reserve_only', None), ('partial_overnight_refill', None)
        settings = dict(now=self.now, slots=self.slots, initial=4., capacity=8., max_charge=2.,
                        max_discharge=2.5, fallback_reserve=4., minimum_profit=.08)
        # Neither the average export price nor a valuable simultaneous home
        # outlet may subsidise a sub-margin quarter in the export command.
        for home, floor, accept in ((.60, .19, False), (.60, .279, False),
                                    (.279, .40, False), (.28, .28, True)):
            with self.subTest(home=home, floor=floor):
                self.slots[2].update(import_price=home, export_price=.40, export_price_floor=floor)
                winner, _ = optimize_battery_plan(candidates=[hold, mixed], clock=lambda: 0.,
                    simulate={hold: [], mixed: windows}.__getitem__, settings=settings)
                self.assertEqual(winner, mixed if accept else hold)

    def test_rejects_unknown_tariff_and_overlap(self):
        charge = self.window(0, 'laden_met_zonne_energie')
        self.assertIsNone(self.score([charge, charge]))
        self.slots[0]['price_known'] = False
        self.assertIsNone(self.score([charge]))

    def test_solar_transition_cannot_be_scheduled_to_charge(self):
        self.slots[0]['solar_transition'] = 'lead'
        self.assertIsNone(self.score([self.window(0, 'laden_met_zonne_energie')]))

    def test_cheaper_but_incomplete_grid_fill_cannot_win(self):
        self.slots[0].update(import_price=-.50, solar_kwh=0., net_solar_kwh=-1.)
        charge = dict(self.window(0, 'laden_van_net'), end=(self.now + timedelta(minutes=30)).isoformat())
        self.assertTrue(self.score([charge]).incomplete_grid_fill)
        result = optimize_battery_plan(candidates=[('grid', 1)], simulate=lambda _: [charge],
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2.))
        self.assertEqual(result, (None, 'no_valid_plan'))

    def test_partial_ranking_includes_reserve_cost_after_admission(self):
        self.slots = [self.slot(2, solar=0, demand=0, tariff=.30),
                      self.slot(4, solar=0, demand=0, tariff=.25),
                      self.slot(6, solar=0, demand=1.5, tariff=.60),
                      self.slot(8, solar=0, demand=1.5, tariff=.53)]
        options = [('reserve_only', None), ('partial_overnight_refill', 1), ('partial_overnight_refill', 2)]
        commands = {options[0]: [], options[1]: [self.window(0, 'laden_van_net'), self.window(2, 'ontladen')],
                    options[2]: [self.window(1, 'laden_van_net'), self.window(3, 'ontladen')]}
        settings = dict(slots=self.slots, now=self.now, initial=3., capacity=8., max_charge=2.5,
                        max_discharge=3.2, fallback_reserve=4., minimum_profit=.05)
        first, second = [evaluate_battery_plan(windows=commands[o], bounded_grid_fill=True,
                         discharge_floor=4., **settings) for o in options[1:]]
        assert first is not None and second is not None
        self.assertAlmostEqual(first.end, second.end)
        self.assertLess(first.cost - first.reserve_grid_cost, second.cost - second.reserve_grid_cost)
        self.assertGreater(first.cost, second.cost)
        for choices in (options[:2], options, [options[0], options[2], options[1]]):
            winner, _ = optimize_battery_plan(candidates=choices, simulate=commands.__getitem__,
                                              settings=settings, clock=lambda: 0.)
            self.assertEqual(winner, options[1] if len(choices) == 2 else options[2])

    def test_partial_turnover_must_beat_holding_after_switches(self):
        # Same horizon and ending SOC: sell today's surplus now and replace
        # overnight, or keep it for the more expensive demand tomorrow.
        for evening_price, profitable in ((.40, True), (.35, False)):
            with self.subTest(evening_price=evening_price):
                self.slots = [self.slot(6, solar=0, demand=1.5, tariff=evening_price),
                              self.slot(14, solar=0, demand=0, tariff=.34),
                              self.slot(28, solar=0, demand=1.5, tariff=.45)]
                hold = [('reserve_only', None), ('partial_overnight_refill', None)]
                tomorrow = self.window(2, 'ontladen')
                commands = {hold[0]: [tomorrow], hold[1]: [self.window(0, 'ontladen'),
                            self.window(1, 'laden_van_net'), tomorrow]}
                settings = dict(slots=self.slots, now=self.now, initial=5.5, capacity=8., max_charge=1.5,
                                max_discharge=1.5, fallback_reserve=4., minimum_profit=.05)
                for factor in (1., .75):
                    waiting, traded = [evaluate_battery_plan(windows=windows, solar_factor=factor,
                                       bounded_grid_fill=True, discharge_floor=4., **settings)
                                       for windows in commands.values()]
                    assert waiting is not None and traded is not None
                    self.assertAlmostEqual(waiting.end, traded.end)
                    self.assertAlmostEqual(traded.end, 4.)
                    self.assertAlmostEqual(traded.spent_grid_kwh, 1.5)
                    gain = waiting.cost - traded.cost - .01 * (traded.switches - waiting.switches)
                    self.assertEqual(gain > 0., profitable)
                winner, _ = optimize_battery_plan(candidates=hold, simulate=commands.__getitem__,
                                                  settings=settings, clock=lambda: 0.)
                self.assertEqual(winner, hold[1] if profitable else hold[0])

    def test_bounded_route_cannot_join_separate_unfinished_purchases(self):
        self.slots = [self.slot(0, solar=0, demand=0, tariff=.10),
                      self.slot(2, solar=0, demand=0, tariff=.10),
                      self.slot(4, solar=0, demand=2, tariff=.45)]
        options = [('reserve_only', None), ('partial_overnight_refill', None)]
        commands = {options[0]: [], options[1]: [self.window(0, 'laden_van_net'),
                    self.window(1, 'laden_van_net'), self.window(2, 'ontladen')]}
        settings = dict(slots=self.slots, now=self.now, initial=4., capacity=8., max_charge=1.,
                        max_discharge=2., fallback_reserve=4., minimum_profit=.05)
        winner, _ = optimize_battery_plan(candidates=options, simulate=commands.__getitem__,
                                          settings=settings, clock=lambda: 0.)
        self.assertEqual(winner, options[0])

    def test_partial_below_reserve_counts_unused_cost_and_requires_profitable_use(self):
        options = [('reserve_only', None), ('partial_overnight_refill', None)]
        for demand, tariff, accept in ((1., .60, True), (.99, .60, False),
                                       (1., .40, False), (0., .60, False)):
            with self.subTest(demand=demand, tariff=tariff):
                self.slots = [self.slot(2, solar=0, demand=0, tariff=.30),
                              self.slot(4, solar=0, demand=demand, tariff=tariff)]
                commands = {options[0]: [], options[1]: [self.window(0, 'laden_van_net'),
                            self.window(1, 'ontladen')]}
                settings = dict(slots=self.slots, now=self.now, initial=3., capacity=8., max_charge=2.5,
                                max_discharge=3.2, fallback_reserve=4., minimum_profit=.05)
                winner, _ = optimize_battery_plan(candidates=options, simulate=commands.__getitem__,
                                                  settings=settings, clock=lambda: 0.)
                self.assertEqual(winner, options[1] if accept else options[0])

    def test_partial_must_preserve_stock_even_if_only_cloudy_forecast_loses_it(self):
        self.slots = [self.slot(2, solar=0, demand=0, tariff=.10),
                      self.slot(4, solar=.4, demand=0, tariff=.20),
                      self.slot(6, solar=0, demand=1.9, tariff=.65)]
        options = [('reserve_only', None), ('partial_overnight_refill', None)]
        commands = {options[0]: [], options[1]: [self.window(0, 'laden_van_net'),
                    self.window(1, 'laden_met_zonne_energie'), self.window(2, 'ontladen')]}
        settings = dict(slots=self.slots, now=self.now, initial=4.4, capacity=8., max_charge=1.5,
                        max_discharge=3.2, fallback_reserve=4., minimum_profit=.05)
        for factor, end in ((1., 4.4), (.75, 4.3)):
            score = evaluate_battery_plan(windows=commands[options[1]], solar_factor=factor,
                                          bounded_grid_fill=True, discharge_floor=4., **settings)
            assert score is not None
            self.assertAlmostEqual(score.end, end)
        reasons = set()
        winner, _ = optimize_battery_plan(candidates=options, simulate=commands.__getitem__,
                                          settings=settings, clock=lambda: 0., rejection_reasons=reasons)
        self.assertEqual(winner, options[0])
        self.assertIn('partial_grid_no_equivalent_savings', reasons)

    def test_profitable_overnight_partial_refill_allows_bounded_remainder_without_losing_stock(self):
        self.slots = [self.slot(6, solar=0, demand=1.5, tariff=.40),
                      self.slot(14, solar=0, demand=0, tariff=.34),
                      self.slot(28, solar=0, demand=3.2, tariff=.45)]
        evening = self.window(0, 'ontladen')
        full = self.window(1, 'laden_van_net')
        tomorrow = self.window(2, 'ontladen')
        partial = dict(full, end=(self.slots[1]['start'] + timedelta(minutes=48)).isoformat())
        reserve_only = [dict(tomorrow, end=(self.slots[2]['start']
                             + timedelta(seconds=1687.5)).isoformat())]
        settings: dict[str, Any] = dict(
            slots=self.slots, now=self.now, initial=5.5, capacity=8., max_charge=4.,
            max_discharge=3.2, fallback_reserve=4., minimum_profit=.05)
        outlook = [evening, full, tomorrow]
        full_score = evaluate_battery_plan(windows=outlook, **settings)
        fallback_score = evaluate_battery_plan(windows=reserve_only, **settings)
        assert full_score is not None and fallback_score is not None
        self.assertAlmostEqual(full_score.spent_grid_kwh, 3.2)
        self.assertAlmostEqual(full_score.unspent_grid_kwh, .8)
        self.assertAlmostEqual(full_score.retained_initial_kwh, 4.)
        self.assertAlmostEqual(full_score.end - .8, fallback_score.end)
        # Counterfactual: removing the unused purchase preserves the discharge
        # in the outlook and puts its ending SOC on par with the fallback.
        self.assertGreaterEqual(.45 - .34, settings['minimum_profit'])
        self.assertAlmostEqual(fallback_score.cost - (full_score.cost - .8 * .34), .277)

        options = [('reserve_only', None), ('contiguous_grid_refill', None), ('grid', None),
                   ('partial_overnight_refill', None)]
        commands = dict(zip(options, (reserve_only, [evening, full], [evening, partial], [evening, partial])))
        for variant in ('profitable', 'within_tolerance', 'at_tolerance', 'above_tolerance',
                        'below_margin', 'less_stock', 'more_stock'):
            with self.subTest(variant=variant):
                later = self.slots[2]
                demand = {'within_tolerance': 3., 'at_tolerance': 2.7,
                          'above_tolerance': 2.69}.get(variant, 3.2)
                later.update(import_price=.38 if variant == 'below_margin' else .45,
                             demand_kwh=demand, net_solar_kwh=-demand)
                fallback = [dict(reserve_only[0], end=(later['start'] + timedelta(minutes=25)).isoformat())]
                commands[options[0]] = fallback if variant == 'less_stock' else reserve_only
                earlier = (dict(evening, end=(self.slots[0]['end'] - timedelta(minutes=4)).isoformat())
                           if variant == 'more_stock' else evening)
                commands[options[3]] = [earlier, partial]
                selected, _ = optimize_battery_plan(candidates=options, simulate=commands.__getitem__,
                    settings=settings, clock=lambda: 0., candidate_settings=lambda candidate: {
                        'profit_outlook': outlook if candidate == options[1] else [earlier, partial, tomorrow],
                        'fallback_reserve': 4.1 if variant == 'more_stock' and candidate == options[3] else 4.,
                    } if candidate in (options[1], options[3]) else {})
                accepted = ('profitable', 'within_tolerance', 'at_tolerance', 'more_stock')
                self.assertEqual(selected, options[3] if variant in accepted else options[0])

        reasons = []
        self.assertIsNone(evaluate_battery_plan(windows=[evening, partial, tomorrow],
                                                on_reject=reasons.append, **settings))
        self.assertEqual(reasons, ['unfinished_grid_fill_discharge'])

    def test_bounded_grid_continuation_must_beat_stopping_at_equal_stock(self):
        self.slots = [self.slot(0, solar=0, demand=0, tariff=.34),
                      self.slot(1, solar=0, demand=1., tariff=.90),
                      self.slot(3, solar=0, demand=2., tariff=.45)]
        charge = dict(self.window(0, 'laden_van_net'),
                      end=(self.now + timedelta(minutes=30)).isoformat())
        stop = ('finish_partial_grid_fill', None)
        continue_buying = ('bounded_grid_continuation', None)
        commands = {stop: [self.window(1, 'ontladen')],
                    continue_buying: [charge, self.window(2, 'ontladen')]}
        settings = dict(slots=self.slots, now=self.now, initial=5., capacity=8.,
                        max_charge=2., max_discharge=2., fallback_reserve=4., minimum_profit=.05)
        for high_tariff, expected in ((.90, stop), (.45, continue_buying)):
            with self.subTest(high_tariff=high_tariff):
                self.slots[1]['import_price'] = high_tariff
                selected, _ = optimize_battery_plan(candidates=[stop, continue_buying],
                    simulate=commands.__getitem__, settings=settings, clock=lambda: 0.)
                self.assertEqual(selected, expected)

    def test_starting_full_does_not_count_as_solar_refill(self):
        self.slots[0].update(demand_kwh=1., solar_kwh=0., net_solar_kwh=-1.)
        self.slots[1].update(solar_kwh=.5, demand_kwh=0., net_solar_kwh=.5, export_price=-.50)
        discharge = self.window(0, 'ontladen')
        refill = self.window(1, 'laden_met_zonne_energie')
        result = optimize_battery_plan(candidates=[('solar', 1)], simulate=lambda _: [discharge, refill],
            settings=dict(slots=self.slots, now=self.now, initial=2., capacity=2.,
                          max_charge=2., max_discharge=2.))
        self.assertEqual(result, (None, 'no_valid_plan'))

    def test_active_grid_fill_cannot_discharge_before_it_reaches_full(self):
        self.slots = [self.slot(0, solar=0, demand=1, tariff=.50),
                      self.slot(1, solar=1, demand=0, tariff=.20),
                      self.slot(2, solar=0, demand=1, tariff=.50)]
        option = ('continuation', None)
        settings = dict(slots=self.slots, now=self.now, initial=1., capacity=2.,
                        max_charge=1., max_discharge=1., fallback_reserve=0.,
                        minimum_profit=.08)
        premature_discharge = self.window(0, 'ontladen')
        solar = self.window(1, 'laden_met_zonne_energie')
        later_discharge = self.window(2, 'ontladen')
        reasons = set()
        self.assertEqual(optimize_battery_plan(candidates=[option],
            simulate=lambda _: [premature_discharge, solar], clock=lambda: 0.,
            settings=settings, rejection_reasons=reasons), (None, 'no_valid_plan'))
        self.assertIn('unfinished_grid_fill_discharge', reasons)
        self.assertEqual(optimize_battery_plan(candidates=[option],
            simulate=lambda _: [solar, later_discharge], clock=lambda: 0., settings=settings)[0], option)

    def test_deadline_keeps_validated_candidate(self):
        result = optimize_battery_plan(candidates=[('solar', 1), ('solar', 2)],
            simulate=lambda source: [self.window(0, 'laden_met_zonne_energie'),
                                     self.window(1, 'ontladen')],
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2.),
            clock=iter([0., .01, .25]).__next__)
        self.assertEqual(result, (('solar', 1), 'time_budget'))

    def test_deadline_without_a_valid_candidate_issues_no_plan(self):
        result = optimize_battery_plan(candidates=[('grid', 1)], simulate=lambda _: None,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2.),
            clock=iter([0., .01, .25]).__next__)
        self.assertEqual(result, (None, 'time_budget'))

    def test_candidate_cap_depends_on_refresh_type(self):
        for manual, expected in ((False, 12), (True, 24)):
            with self.subTest(manual=manual):
                simulate = Mock(return_value=None)
                optimize_battery_plan(candidates=[('grid', i) for i in range(30)],
                    simulate=simulate, settings={}, clock=lambda: 0., manual_refresh=manual)
                self.assertEqual(simulate.call_count, expected)

    def test_manual_deadline_allows_more_work_and_preserves_last_valid_trial(self):
        options = [('solar', i) for i in range(3)]
        simulate = Mock(side_effect=[None, [self.window(0, 'laden_met_zonne_energie'),
                                           self.window(1, 'ontladen')]])
        result = optimize_battery_plan(candidates=options, simulate=simulate,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2.), manual_refresh=True,
            clock=iter([0., .01, .25, .49, .50]).__next__)
        self.assertEqual(result, (options[1], 'time_budget'))
        self.assertEqual(simulate.call_count, 2)

    def test_publication_check_rejects_export_and_tries_next_candidate(self):
        options = [('grid', 1), ('grid', 2)]
        invalid = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen_naar_net')]
        valid = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen')]
        result = optimize_battery_plan(candidates=options,
            simulate=dict(zip(options, (invalid, valid))).__getitem__, clock=lambda: 0.,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2., allow_export=False))
        self.assertEqual(result[0], options[1])

    def test_reserve_cannot_be_released_by_a_future_refill(self):
        windows = [self.window(0, 'ontladen_naar_net'), self.window(1, 'accu_uit')]
        reasons = []
        result = evaluate_battery_plan(self.slots, windows, now=self.now, initial=2., capacity=3.,
            max_charge=2., max_discharge=2., discharge_floor=0., fallback_reserve=1.,
            on_reject=reasons.append)
        self.assertIsNone(result)
        self.assertEqual(reasons, ['discharge_reserve'])

    def test_new_full_cycle_requires_its_refill_in_the_executable_prefix(self):
        self.slots[0].update(solar_kwh=0., net_solar_kwh=-1.5, demand_kwh=1.5)
        discharge = self.window(0, 'ontladen')
        refill = self.window(1, 'laden_van_net')
        settings = dict(now=self.now, initial=1.5, capacity=2., max_charge=2.,
                        max_discharge=2., fallback_reserve=1.)
        self.assertIsNone(evaluate_battery_plan(self.slots, [discharge, refill], **settings))
        settings['allow_refill_backed_discharge'] = True
        self.assertIsNone(evaluate_battery_plan(self.slots, [discharge], **settings))
        self.assertIsNotNone(evaluate_battery_plan(self.slots, [discharge, refill], **settings))

    def test_next_plan_wraps_deduplicates_and_does_not_replace_valid_work_with_idle(self):
        options = [('grid', 1), ('grid', 2), ('grid', 3), ('reserve_only', None)]
        original = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen')]
        alternative = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen_naar_net')]
        plans = dict(zip(options, (original, alternative, alternative, [])))
        settings = dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2.)
        feedback = [{'vote': 'rejected', 'plan': {'planned_battery_mode_windows': original}}]
        def select(current=None, *, candidates=options, clock=lambda: 0., **kwargs):
            return optimize_battery_plan(candidates=candidates, simulate=plans.__getitem__,
                clock=clock, settings=settings, feedback=feedback, cycle_from=current, **kwargs)[0]
        self.assertEqual(select(candidates=[options[0], options[-1]]), options[0])
        self.assertEqual(select(original), options[1])
        self.assertEqual(select(alternative), options[0])
        self.assertEqual(select(held_plan=alternative), options[1])
        self.assertEqual(select(original, candidates=[options[0], options[-1]]), options[0])
        ticks = iter((0., 0., 1.))
        self.assertEqual(select(original, clock=lambda: next(ticks)), options[0])

        # A third valid command must be reachable before wrapping; a second
        # source recipe producing the same commands does not add a stop.
        solar_only = original[:1]
        third = ('solar', 4)
        plans[third] = solar_only
        candidates = [*options, third]
        middle = select(original, candidates=candidates)
        last = select(plans[middle], candidates=candidates)
        self.assertEqual({middle, last}, {options[1], third})
        self.assertEqual(select(plans[last], candidates=candidates), options[0])

    def test_next_plan_timeout_rejects_changed_or_inadmissible_incumbent(self):
        recipe = ('grid', None)
        old = dict(mode='ontladen', start=(self.now - timedelta(hours=1)).isoformat(),
                   end=self.now.isoformat())
        current = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen_naar_net')]
        changed = [current[0], self.window(1, 'ontladen')]
        for windows, allow_export, expected in (
                (current, True, recipe), (current, False, None), (changed, True, None)):
            with self.subTest(allow_export=allow_export, changed=windows is changed):
                ticks = iter((0., 60.))
                self.assertEqual(optimize_battery_plan(
                    candidates=[('reserve_only', None)], simulate=lambda _: windows,
                    replay_incumbent=lambda: recipe, cycle_from=[old, *current],
                    clock=lambda: next(ticks), settings=dict(slots=self.slots, now=self.now,
                        initial=0., capacity=2., max_charge=2., max_discharge=2.,
                        allow_export=allow_export)), (expected, 'time_budget'))

    def test_current_approval_is_preferred_even_when_not_the_default_winner(self):
        choices = [('grid', 1), ('grid', 2)]
        home = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen')]
        export = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen_naar_net')]
        settings = dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2.)
        def select(*, approved=export, **overrides):
            return optimize_battery_plan(candidates=choices, simulate=dict(zip(choices, (home, export))).__getitem__,
                clock=lambda: 0., settings={**settings, **overrides}, feedback=[
                    {'vote': 'approved', 'plan': {'planned_battery_mode_windows': approved}}])[0]
        self.assertEqual(select(), choices[1])
        self.assertEqual(select(allow_export=False), choices[0])
        self.assertEqual(select(approved=home), choices[0])

    def test_idle_candidate_reports_no_commands(self):
        for standby in (False, True):
            with self.subTest(standby=standby):
                idle = self.window(0, 'accu_uit')
                windows = [{**idle, 'standby': standby}]
                self.assertEqual(optimize_battery_plan(candidates=[('reserve_only', None)],
                    simulate=lambda _: windows, clock=lambda: 0., settings=dict(
                        slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2.)), (('reserve_only', None), 'no_battery_action'))

    def test_standby_discharge_window_is_still_a_command(self):
        windows = [{**self.window(0, 'ontladen'), 'standby': True}]
        with patch.dict(optimize_battery_plan.__globals__, evaluate_battery_plan=Mock(
                return_value=BatteryScore(cost=0., peak=0., end=1., switches=1,
                                          incomplete_grid_fill=False, completed_solar_fill=False))):
            self.assertEqual(optimize_battery_plan(candidates=[('reserve_only', None)],
                simulate=lambda _: windows, clock=lambda: 0., settings={}),
                (('reserve_only', None), 'battery_cost_and_cloud_risk'))

    def test_next_plan_skips_duplicates_that_only_differ_in_standby(self):
        current = [self.window(1, 'ontladen')]
        standby = [{**current[0], 'standby': True}]
        normal, duplicate = ('grid', 1), ('grid', 2)
        simulate = dict(zip((normal, duplicate), (current, standby))).__getitem__
        settings = dict(slots=self.slots, now=self.now, initial=2., capacity=2.,
                        max_charge=2., max_discharge=2.)
        self.assertEqual(build_battery_mode_schedule(planning_start=self.now, full_planned_mode_windows=current),
                         build_battery_mode_schedule(planning_start=self.now, full_planned_mode_windows=standby))
        self.assertLess(evaluate_battery_plan(windows=current, **settings).end,
                        evaluate_battery_plan(windows=standby, **settings).end)
        self.assertEqual(optimize_battery_plan(candidates=[normal, duplicate], simulate=simulate,
            clock=lambda: 0., settings=settings, cycle_from=current),
            (normal, 'plan_retained'))

    def test_old_feedback_breaks_ties_without_skipping_the_hard_checks(self):
        options = [('grid', 1), ('grid', 2)]
        pv_home = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen')]
        pv_export = [self.window(0, 'laden_met_zonne_energie'), self.window(1, 'ontladen_naar_net')]
        old = [{**w, **{k: (datetime.fromisoformat(w[k]) - timedelta(days=1)).isoformat()
                        for k in ('start', 'end')}} for w in pv_export]
        settings = dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2.)
        for slot in self.slots:
            slot['export_price'] = slot['import_price']
        options_map = dict(zip(options, (pv_home, pv_export)))
        feedback = [{'vote': 'approved', 'plan': {'planned_battery_mode_windows': old}}]
        self.assertEqual(optimize_battery_plan(candidates=options, simulate=options_map.__getitem__,
            clock=lambda: 0., settings=settings)[0], options[0])
        self.assertEqual(optimize_battery_plan(candidates=options, simulate=options_map.__getitem__,
            clock=lambda: 0., settings=settings, feedback=feedback)[0], options[1])
        self.assertEqual(optimize_battery_plan(candidates=options, simulate=options_map.__getitem__,
            clock=lambda: 0., settings={**settings, 'allow_export': False}, feedback=feedback)[0], options[0])

    def test_night_grid_leaves_room_for_solar_and_full_charge(self):
        self.now = self.now.replace(hour=3)
        self.slots = [self.slot(0, solar=0, demand=0, tariff=.30),
                      self.slot(8, solar=1, demand=0, tariff=.35),
                      self.slot(15, solar=0, demand=2, tariff=.70)]
        grid = dict(self.window(0, 'laden_van_net'), end=(self.now + timedelta(minutes=30)).isoformat())
        solar = self.window(1, 'laden_met_zonne_energie')
        discharge = self.window(2, 'ontladen')
        options = [('grid', 1), ('night_topup', 2)]
        result = optimize_battery_plan(candidates=options,
            simulate=dict(zip(options, ([self.window(0, 'laden_van_net'), discharge],
                                        [grid, solar, discharge]))).__getitem__, clock=lambda: 0.,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                          max_charge=2., max_discharge=2.),
            topup_target=(self.slots[1]['start'], self.slots[1]['end'], 1.))
        self.assertEqual(result[0], options[1])

    def test_measured_home_counts_used_lots_and_switches_in_both_orders(self):
        short, long = ('measured_home', 1), ('measured_home', 2)
        for demand, tariff, improves in ((1., .36, True), (.25, .28, False)):
            self.slots = [self.slot(0, solar=0, demand=1., tariff=.38),
                          self.slot(1, solar=0, demand=1., tariff=.21),
                          self.slot(2, solar=0, demand=demand, tariff=tariff)]
            first = self.window(0, 'ontladen')
            windows = {short: [first], long: [first, self.window(2, 'ontladen')]}
            history = dict(basis=.26, home_basis=.26, refill_lots=((1., .25), (1., .26)))
            for order in ((short, long), (long, short)):
                with self.subTest(order=order, tariff=tariff):
                    kwargs = dict(candidates=order, simulate=windows.__getitem__, clock=lambda: 0.,
                        candidate_settings=lambda _: dict(fixed_history=history, discharge_floor=5.),
                        settings=dict(slots=self.slots, now=self.now, initial=7., capacity=8.,
                                      max_charge=2., max_discharge=2., fallback_reserve=5., minimum_profit=.02))
                    # A marginal saving cannot pay for two more switches,
                    # but the shorter plan cannot worsen either energy bill.
                    winner = long if improves else order[0]
                    self.assertEqual(optimize_battery_plan(**kwargs)[0], winner)
                    other = short if winner == long else long
                    self.assertEqual(optimize_battery_plan(**kwargs, held_plan=windows[other]),
                                     (other, 'manual_plan_selected'))

    def test_dispatch_cost_beats_transient_peak_in_either_candidate_order(self):
        early, late = ('early', None), ('late', None)
        for first, last, expected in ((.65, .30, early), (.30, .65, late)):
            self.slots = [self.slot(0, solar=0, demand=1, tariff=first),
                          self.slot(1, solar=1, demand=0, tariff=.20),
                          self.slot(2, solar=0, demand=1, tariff=last)]
            solar = self.window(1, 'laden_met_zonne_energie')
            windows = {early: [self.window(0, 'ontladen'), solar],
                       late: [solar, self.window(2, 'ontladen')]}
            settings = dict(slots=self.slots, now=self.now, initial=7., capacity=10.,
                            max_charge=2., max_discharge=2., fallback_reserve=6.,
                            discharge_floor=6., minimum_profit=.08)
            for factor, end in ((1., 7.), (.75, 6.75)):
                scores = {k: evaluate_battery_plan(windows=w, solar_factor=factor, **settings)
                          for k, w in windows.items()}
                self.assertEqual(scores[early].end, end)
                self.assertEqual(scores[late].end, end)
                self.assertLess(scores[early].peak, scores[late].peak)
                self.assertAlmostEqual(scores[late].cost - scores[early].cost, first - last)
            for order in ((late, early), (early, late)):
                with self.subTest(first=first, order=order):
                    kwargs = dict(candidates=order, simulate=windows.__getitem__,
                                  settings=settings, clock=lambda: 0.)
                    self.assertEqual(optimize_battery_plan(**kwargs),
                                     (expected, 'battery_cost_and_cloud_risk'))
                    other = late if expected == early else early
                    self.assertEqual(optimize_battery_plan(**kwargs, held_plan=windows[other]),
                                     (other, 'manual_plan_selected'))

    def test_cheaper_clear_weather_cannot_hide_cloud_cost_or_lower_stock(self):
        incumbent = ('grid', 1)
        candidate = ('grid', 2)
        def score(cost, stock=1.):
            return BatteryScore(cost=cost, peak=2., end=stock, switches=2,
                                incomplete_grid_fill=False, completed_solar_fill=False)
        for clear, cloudy in ((score(-.9), score(-.1)), (score(-.9, .5), score(-.5)),
                              (score(-.9), score(-.5, .5))):
            with self.subTest(clear=clear, cloudy=cloudy):
                namespace = optimize_battery_plan.__globals__
                with patch.dict(namespace, evaluate_battery_plan=Mock(side_effect=[score(-.4), score(-.4), clear, cloudy])):
                    result = optimize_battery_plan(candidates=[incumbent, candidate],
                        simulate=lambda _: [self.window(0, 'ontladen')], settings={}, clock=lambda: 0.)
                self.assertEqual(result, (incumbent, 'battery_cost_and_cloud_risk'))


def solar_scenario() -> dict[str, Any]:
    now = datetime.fromisoformat('2026-11-25T09:00:00+01:00')

    def point(i):
        return dict(start=(now + timedelta(hours=i)).isoformat(),
                    end=(now + timedelta(hours=i+1)).isoformat())

    def prices(values):
        return [dict(**point(i), price=price, price_known=True) for i, price in enumerate(values)]

    data = dict(
        upcoming_energy_price_windows=prices([.6, .4, .6, .9, .9, .4, .9, .25, .4, .4, .25, .6, .4, .4, .9]),
        upcoming_export_price_windows=prices([.02]*2 + [.35, .15, .46, .02, .05] + [.03]*8),
        estimated_hourly_home_demand=[dict(**point(i), estimated_kwh=kwh) for i, kwh in
            enumerate([0., 2., .5, 2., 1., .5, 2., 1., 0., 1., .5, 0., 1., .5, 1.])],
        estimated_hourly_solar_forecast=[dict(**point(i), estimated_kwh=kwh) for i, kwh in
                                        enumerate([4., 0., 3., 4., 0.], start=2)],
    )
    return dict(timestamp=now.isoformat(), fixture_data=data, soc=80., discharging=True,
                reserve=60., snapshot_exports=True, isolated_cycles=True)


class OptimizerIntegrationTest(unittest.TestCase):
    def test_overnight_preview_keeps_stock_at_equal_and_near_equal_tariffs(self):
        now = datetime.fromisoformat('2026-12-03T00:00:00+01:00')
        for early, cheap_quarter, should_discharge in (
                (.40, .40, False), (.43, .40, False), (.433, .381, False), (.65, .40, True)):
            with self.subTest(early=early, cheap_quarter=cheap_quarter):
                slots = []
                for i in range(32):
                    start = now + timedelta(minutes=15 * i)
                    demand = .30 if i < 8 else (.625 if i >= 20 else 0.)
                    price = early if i < 8 else 1.10
                    if 10 <= i < 20:
                        price = cheap_quarter if i == 12 else .40
                    slots.append(dict(start=start, end=start + timedelta(minutes=15), hours=.25,
                        demand_kwh=demand, net_solar_kwh=-demand, solar_kwh=0.,
                        import_price=price, export_price=0., price_known=True))
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_discharge_floor_kwh = 6.
                windows = instance._estimate_unknown_price_plan(slots=slots, now=now,
                    actual_windows=[], initial_energy=8., capacity=10., max_charge=2.5,
                    max_discharge=2.5, reserve=6., min_profit=.05, include_known_prices=True,
                    preview_start=now)
                refill = next(w for w in windows if w['mode'] == 'laden_van_net')
                charge_hours = (datetime.fromisoformat(refill['end'])
                                - datetime.fromisoformat(refill['start'])).total_seconds() / 3600.
                self.assertAlmostEqual(charge_hours * 2.5, 4. if should_discharge else 2.)
                early_discharge = [w for w in windows if w['mode'] == 'ontladen'
                                   and not w.get('standby') and w['start'] < refill['start']]
                self.assertEqual(bool(early_discharge), should_discharge, windows)

    def test_running_house_discharge_is_published_across_consecutive_timeouts(self):
        now = datetime.fromisoformat('2026-12-02T18:00:00+01:00')
        begin, end = now - timedelta(minutes=15), now + timedelta(hours=1)

        def intervals(step, count, **values):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **values) for i in range(count)]

        data = dict(upcoming_energy_price_windows=intervals(timedelta(minutes=15), 16, price=.50),
                    upcoming_export_price_windows=intervals(timedelta(minutes=15), 16, price=.00),
                    estimated_hourly_home_demand=intervals(timedelta(hours=1), 4, estimated_kwh=1.),
                    estimated_hourly_solar_forecast=[])
        instance = coordinator()
        instance._charge_session_started = False
        instance._discharge_session_started = True
        instance._battery_cycle_discharge_floor_kwh = 6.
        instance._battery_block_timing = dict(windows=[dict(start=begin.isoformat(),
            end=end.isoformat(), mode='ontladen')], wait_until=begin.isoformat())
        namespace = instance._build_plan_for_horizon.__globals__
        optimizer = namespace['optimize_battery_plan']

        def search(**kwargs):
            ticks = iter((0., 60.))
            return optimizer(**dict(kwargs, clock=lambda: next(ticks, 60.)))

        with patch.dict(namespace, optimize_battery_plan=search):
            for minutes, soc, expected in ((0, 85., 'ontladen'), (15, 82.5, 'ontladen'),
                                            (30, 60., 'accu_uit')):
                at = now + timedelta(minutes=minutes)
                _, _, result = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                    soc=soc, reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
                    snapshot_exports=True, instance=instance)
                if expected == 'ontladen':
                    first = result.planned_battery_mode_windows[0]
                    self.assertEqual(first['mode'], expected)
                    self.assertEqual(datetime.fromisoformat(first['end']), end)
                else:
                    self.assertFalse(any(w['mode'] != 'accu_uit'
                                         for w in result.planned_battery_mode_windows))
                self.assertFalse(result.planned_grid_charge_windows)

    def test_overnight_refill_compares_full_headroom_with_cheapest_short_block(self):
        now = datetime.fromisoformat('2026-12-12T20:00:00+01:00')

        def series(step, values, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        for tail, expected in ((.27, 3.4), (.39, 1.875)):
            with self.subTest(tail=tail):
                tariffs = [.40] * 112
                tariffs[33:39] = [.25] * 3 + [tail] * 3
                data = dict(
                    upcoming_energy_price_windows=series(timedelta(minutes=15), tariffs, 'price'),
                    upcoming_export_price_windows=series(timedelta(minutes=15), [0.] * 112, 'price'),
                    estimated_hourly_home_demand=series(timedelta(hours=1),
                        [0.] * 21 + [1.5] * 3 + [0.] * 4, 'estimated_kwh'),
                    estimated_hourly_solar_forecast=[],
                )
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_discharge_floor_kwh = 6.
                scores = {}

                def capture(**kwargs):
                    score = evaluate_battery_plan(**kwargs)
                    if score and kwargs.get('bounded_grid_fill') and score.spent_grid_kwh:
                        key = round(score.spent_grid_kwh, 3), kwargs.get('solar_factor', 1.)
                        scores.setdefault(key, score)
                    return score

                with patch.dict(optimize_battery_plan.__globals__, evaluate_battery_plan=capture):
                    _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
                        soc=66., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
                        snapshot_exports=True, instance=instance)
                commands = [w for w in result.planned_battery_mode_windows
                            if w['mode'] != 'accu_uit' and not w.get('standby')]
                self.assertEqual(commands[0]['mode'], 'laden_van_net')
                self.assertEqual(commands[-1]['mode'], 'ontladen')
                grid, = result.planned_grid_charge_windows
                self.assertAlmostEqual(grid['charge_kwh'], expected)
                trace = energy_trace(now, slots, commands, initial=6.6, max_charge=2.5)
                self.assertAlmostEqual(max(kwh for _, kwh, _ in trace), 6.6 + expected, places=4)
                self.assertGreaterEqual(min(kwh for _, kwh, _ in trace), 5.995)
                for factor in (1., .75):
                    chosen = scores[expected, factor]
                    self.assertAlmostEqual(chosen.unspent_grid_kwh, 0.)
                    if expected > 1.875:
                        short = scores[1.875, factor]
                        self.assertAlmostEqual(chosen.end, short.end)
                        self.assertLess(chosen.cost, short.cost)

    def test_pending_short_grid_fill_can_be_improved_and_republished(self):
        now = datetime.fromisoformat('2026-12-12T20:00:00+01:00')

        def series(step, values, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        for choice in ('auto', 'immediate', 'manual', 'approved', 'expensive'):
            with self.subTest(choice=choice):
                tariffs = [.40] * 112
                tariffs[33:39] = [.25] * 3 + [.39 if choice == 'expensive' else .27] * 3
                if choice == 'immediate':
                    tariffs[:6] = [.22] * 6
                data = dict(
                    upcoming_energy_price_windows=series(timedelta(minutes=15), tariffs, 'price'),
                    upcoming_export_price_windows=series(timedelta(minutes=15), [0.] * 112, 'price'),
                    estimated_hourly_home_demand=series(timedelta(hours=1),
                        [0.] * 21 + [1.1] * 3 + [0.] * 4, 'estimated_kwh'),
                    estimated_hourly_solar_forecast=[],
                )
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_discharge_floor_kwh = 4.
                instance._battery_grid_charge_price = .55
                jobs = []
                instance._start_background_battery_search = lambda *args: jobs.append(args)
                start = now + timedelta(hours=8, minutes=15)
                end = start + timedelta(minutes=45)
                home = now + timedelta(hours=21)
                windows = [dict(mode=mode, start=a.isoformat(), end=b.isoformat()) for mode, a, b in (
                    ('accu_uit', now, start), ('laden_van_net', start, end), ('accu_uit', end, home),
                    ('ontladen', home, home + timedelta(minutes=90)),
                    ('accu_uit', home + timedelta(minutes=90), now + timedelta(hours=28)))]
                instance.data = SimpleNamespace(planned_battery_mode_windows=windows)
                instance._bounded_grid_window = (start, end)
                instance._published_battery_recipe = ('partial_overnight_refill', start, end, 4.6)
                if choice == 'manual':
                    instance._battery_held_plan = windows
                if choice == 'approved':
                    instance._battery_plan_feedback = [dict(vote='approved', plan=vars(instance.data))]

                at = now

                def refresh():
                    _, _, plan = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                        soc=66., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
                        snapshot_exports=True, instance=instance, live_battery_replan=True)
                    instance.data = plan
                    return plan

                first = refresh()
                self.assertEqual(first.battery_planner_engine_reason, 'plan_retained')
                worker, args = jobs.pop()
                proposal, reason = worker._select_battery_plan(**args, diagnostics=set(), background_search=True)
                if choice not in ('auto', 'immediate'):
                    self.assertEqual(reason, 'plan_retained')
                    if choice == 'manual':
                        self.assertTrue(instance._battery_held_plan)
                    instance._background_battery_proposal = ('partial_overnight_refill', start,
                        start + timedelta(hours=3.4 / 2.5), 4.6, 4.6)
                    self.assertEqual(refresh().planned_grid_charge_windows[0]['end'], end.isoformat())
                    continue
                self.assertEqual(reason, 'plan_improved')
                instance._background_battery_proposal = proposal[4]
                at += timedelta(seconds=30)
                if choice == 'immediate':
                    self.assertEqual(proposal[4][1], now)
                    start = at
                improved = refresh()
                self.assertEqual(improved.battery_planner_engine_reason, 'plan_improved')
                full_end = start + timedelta(hours=3.4 / 2.5)
                self.assertEqual(instance._bounded_grid_window, (start, full_end))
                # The next refresh sees an immediate start as a running block.
                at += timedelta(seconds=30)
                for plan in (improved, refresh()):
                    grid, = [w for w in plan.planned_battery_mode_windows if w['mode'] == 'laden_van_net']
                    self.assertEqual(grid['end'], full_end.isoformat())
                    self.assertTrue(any(w['mode'] == 'ontladen' for w in plan.planned_battery_mode_windows))

                # Rounded SOC puts the previous endpoint just above capacity.
                # Shorten the executable plan instead of dropping the fill.
                now_active = start + timedelta(minutes=35)
                _, _, active = replay_full_plan(timestamp=now_active.isoformat(), fixture_data=data,
                    soc=81., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
                    snapshot_exports=True, instance=instance, live_battery_replan=True)
                grid, = [w for w in active.planned_battery_mode_windows if w['mode'] == 'laden_van_net']
                self.assertEqual(grid['start'], now_active.isoformat())
                self.assertEqual(grid['end'], (now_active + timedelta(hours=1.9 / 2.5)).isoformat())
                self.assertTrue(any(w['mode'] == 'ontladen' for w in active.planned_battery_mode_windows))
                instance.data = active
                _, _, followup = replay_full_plan(timestamp=(now_active + timedelta(seconds=30)).isoformat(),
                    fixture_data=data, soc=81., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
                    snapshot_exports=True, instance=instance, live_battery_replan=True)
                self.assertTrue(followup.planned_grid_charge_windows)
                self.assertTrue(any(w['mode'] == 'ontladen' for w in followup.planned_battery_mode_windows))

    def test_measured_refill_preserves_split_closing_stock(self):
        from custom_components.smart_energy_planner.battery_margin import observed_stock
        now = datetime.fromisoformat('2026-12-13T17:00:00+01:00')
        actions = []
        state = dict(at=now.isoformat(), energy=7.1, reserve=4., lots=[[.6, .4], [2.3, .266], [.1, .4], [.1, .4]],
                     credit=0., actions=actions, provenance_version=1, unattributed_lots=[0, 2, 3])
        stock = observed_stock(state, now, 7.1, 4., .02)
        self.assertEqual(stock.refill_costs(4.8, .2), [.266])
        self.assertIsNone(stock.refill_costs(4.8, .15))
        for i in range(2):
            actions.append(dict(mode='ontladen', power=1.15, sale_price=.37, refill_floor=4.8,
                                closing_kwh=.2, start=(now + timedelta(hours=i)).isoformat(),
                                end=(now + timedelta(hours=i+1)).isoformat()))
        stock = observed_stock(state, now + timedelta(hours=2), 4.8, 4., .02)
        self.assertEqual(stock.lots, [[.6, .4], [.1, .4], [.1, .4]])
        self.assertEqual(stock.unattributed, [True, True, True])
        self.assertAlmostEqual(stock.credit, 2.3 * (.37 - .266 - .02))

    def test_measured_evening_discharge_creates_overnight_headroom(self):
        now = datetime.fromisoformat('2026-12-13T14:00:00+01:00')

        def rows(values, step, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        prices = [.30] * 34
        prices[3:7], prices[14:16], prices[19:23] = [.379] * 4, [.25] * 2, [.434] * 4
        demand = [0.] * 34
        demand[19:22] = [1.] * 3
        data = dict(
            upcoming_energy_price_windows=rows([v for p in prices for v in [p] * 4], timedelta(minutes=15), 'price'),
            upcoming_export_price_windows=rows([0.] * 136, timedelta(minutes=15), 'price'),
            estimated_hourly_solar_forecast=[])
        # With 3.4 kWh tomorrow the evening pair must survive both refreshes,
        # even mid-slot. With 4 kWh, a short direct refill can also pay off.
        split = [[.6, .40], [2.3, .266], [.05, .40], [.05, .40]]
        mixed = [[.6, .40], [2.3, .266], [.1, .40]]
        for lots, unknown, minimum, last_hour in (
                (mixed, [0, 2], 6.7, .4), (mixed, [0, 2], 6.7, 1.),
                (mixed, [], 6.7, .4), (mixed, [], 6.7, 1.),
                (split, [0, 2, 3], 6.7, .4), (split, [0, 2, 3], 6.7, 1.),
                ([[3., .266]], [], 6.0, 1.),
                (split, [0, 2, 3], None, .4), (split, [0, 2, 3], None, 1.)):
            with self.subTest(minimum=minimum, unknown=unknown, last_hour=last_hour):
                # Start mid-slot with less demand than measured stock. The
                # effective refill ends before the nominal proposal. A refresh
                # with unchanged, rounded SOC must not drop the entire pair.
                start = now + timedelta(hours=3, minutes=32) if minimum is None else now
                demand[3:7] = [1., .4, .67, .57] if minimum is None else [1.] * 4
                demand[22] = last_hour
                data['estimated_hourly_home_demand'] = rows(demand, timedelta(hours=1), 'estimated_kwh')
                short_refill = last_hour == 1. and minimum != 6.
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_state_restored_recent = True
                instance._battery_grid_charge_price = .357
                instance._battery_margin_state = dict(at=start.isoformat(), energy=7., reserve=4.,
                    credit=-.01428, lots=lots, actions=[], pending_actions=[], provenance_version=1,
                    unattributed_lots=unknown)
                instance._start_background_battery_search = Mock()

                def refresh(at):
                    _, slots, result = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                        soc=90., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
                        snapshot_exports=True, instance=instance, optimizer_v2=True, live_battery_replan=True)
                    instance.data = result
                    return slots, result

                def check_short_refill(at, slots, windows):
                    # Existing headroom alone fits a 24-minute refill. Even
                    # the untracked lots must clear the margin tomorrow.
                    active = [w for w in windows if not w.get('standby') and w['mode'] != 'accu_uit']
                    self.assertEqual([w['mode'] for w in active], ['laden_van_net', 'ontladen'])
                    charge, discharge = active
                    self.assertEqual((charge['start'], charge['end']),
                        ((now + timedelta(hours=14)).isoformat(), (now + timedelta(hours=14, minutes=24)).isoformat()))
                    self.assertEqual((discharge['start'], discharge['end']),
                        ((now + timedelta(hours=19)).isoformat(), (now + timedelta(hours=23)).isoformat()))
                    self.assertEqual((charge['price'], discharge['price']), (.25, .434))
                    self.assertGreaterEqual(discharge['price'] - max(price for _, price in lots), .02)
                    self.assertGreaterEqual(discharge['price'] - charge['price'], .02)
                    trace = energy_trace(at, slots, active, initial=9., max_charge=2.5)
                    self.assertAlmostEqual(min(e for _, e, _ in trace), 6.)
                    self.assertAlmostEqual(max(e for _, e, _ in trace), 10.)
                    for factor in (1., .75):
                        score = evaluate_battery_plan(slots, active, now=at, initial=9., capacity=10.,
                            max_charge=2.5, max_discharge=3., allow_export=False, fallback_reserve=6.,
                            minimum_profit=.02, solar_factor=factor, bounded_grid_fill=True)
                        self.assertIsNotNone(score)
                        self.assertAlmostEqual(score.spent_grid_kwh, 1.)
                        self.assertAlmostEqual(score.unspent_grid_kwh, 0.)
                        self.assertAlmostEqual(score.end, 6.)
                        self.assertAlmostEqual(score.cost, .25 - 4 * .434)
                        self.assertEqual(score.switches, 3)
                        self.assertGreater(-3 * .434 - score.cost - (score.switches - 1) * .01, .01)

                # Exercise the complete candidate budget, independent of CPU load.
                for at in (start, start + timedelta(minutes=1)):
                    with patch.dict(instance._select_battery_plan.__globals__,
                            optimize_battery_plan=lambda **kw: optimize_battery_plan(**kw, clock=lambda: 0.)):
                        slots, result = refresh(at)
                    commands = [w for w in result.planned_battery_mode_windows if not w.get('standby')]
                    modes = [w['mode'] for w in commands if w['mode'] != 'accu_uit']
                    if short_refill:
                        check_short_refill(at, slots, commands)
                        self.assertFalse(any(w['mode'] != 'accu_uit' for w in result.estimated_battery_mode_windows))
                        continue
                    self.assertEqual(modes, ['ontladen', 'laden_van_net'])
                    trace = energy_trace(at, slots, commands, initial=9., max_charge=2.5)
                    low = min(e for _, e, _ in trace)
                    if minimum is None:
                        self.assertTrue(6.88 < low < 6.92)
                    else:
                        self.assertAlmostEqual(low, minimum, places=2)
                    self.assertGreater(trace[-1][1], 9.9)
                    self.assertLessEqual(trace[-1][1], 10.005)
                    self.assertTrue(any(w['mode'] == 'ontladen' and datetime.fromisoformat(w['start']).date() > now.date()
                                        for w in result.estimated_battery_mode_windows))
                    outlook = result.estimated_battery_mode_windows
                    self.assertTrue(all(datetime.fromisoformat(x['end']) <= datetime.fromisoformat(y['start'])
                                        for x, y in zip(outlook, outlook[1:])))
                    forecast = energy_trace(at, slots, commands + outlook, initial=9., max_charge=2.5)
                    if minimum is not None:
                        self.assertAlmostEqual(min(e for _, e, _ in forecast), minimum, places=2)
                    else:
                        self.assertGreaterEqual(min(e for _, e, _ in forecast), 6.695)

                worker, args = instance._start_background_battery_search.call_args.args
                selected, _ = worker._select_battery_plan(**args, diagnostics=set(), background_search=True,
                                                          stop_requested=lambda: False)
                modes = [w['mode'] for w in selected[2] if not w.get('standby') and w['mode'] != 'accu_uit']
                if short_refill:
                    check_short_refill(at, slots, selected[2])
                else:
                    self.assertEqual(modes[:2], ['ontladen', 'laden_van_net'])

    def test_retained_measured_refill_uses_current_profitable_outlook(self):
        now = datetime.fromisoformat('2026-12-13T14:00:00+01:00')

        def rows(values, step, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        prices = [.30] * 34
        prices[3:7], prices[14:16], prices[19:23] = [.379] * 4, [.25] * 2, [.434] * 3 + [.34]
        demand = [0.] * 34
        demand[3:7] = demand[19:23] = [1.] * 4
        instance = coordinator()
        instance._charge_session_started = False
        instance._discharge_session_started = True
        instance._battery_cycle_state_restored_recent = True
        instance._battery_grid_charge_price = .357
        instance._battery_margin_state = dict(at=now.isoformat(), energy=7., reserve=4.,
            credit=-.01428, lots=[[.6, .40], [2.3, .266], [.1, .40]], actions=[], pending_actions=[],
            provenance_version=1, unattributed_lots=[0, 2])
        instance._start_background_battery_search = Mock()
        # Only the last refresh drops below the refill price plus the required margin.
        for minute, price, end, energy in ((0, .34, '12:18', 6.7), (1, .34, '12:18', 6.7), (2, .26, '12:00', 7.0)):
            with self.subTest(minute=minute):
                at = now + timedelta(minutes=minute)
                prices[22] = price
                data = dict(
                    upcoming_energy_price_windows=rows([p for p in prices for _ in range(4)], timedelta(minutes=15), 'price'),
                    upcoming_export_price_windows=rows([0.] * 136, timedelta(minutes=15), 'price'),
                    estimated_hourly_solar_forecast=[],
                    estimated_hourly_home_demand=rows(demand, timedelta(hours=1), 'estimated_kwh'))
                _, slots, result = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                    soc=90., reserve=60., max_charge=2.5, profit=.02, isolated_cycles=True,
                    snapshot_exports=True, instance=instance, optimizer_v2=True, live_battery_replan=True)
                instance.data = result
                commands = result.planned_battery_mode_windows
                active = [(w['mode'], w['start'], w['end']) for w in commands if w['mode'] != 'accu_uit']
                if minute == 0:
                    original = active
                else:
                    self.assertEqual(result.battery_planner_engine_reason, 'plan_retained')
                    self.assertEqual(active, original)
                outlook = result.estimated_battery_mode_windows
                self.assertEqual([(w['start'], w['end']) for w in outlook if w['mode'] == 'ontladen'],
                                 [('2026-12-14T09:00:00+01:00', f'2026-12-14T{end}:00+01:00')])
                forecast = energy_trace(at, slots, commands + outlook, initial=9., max_charge=2.5)
                self.assertAlmostEqual(forecast[-1][1], energy, places=2)

    def test_joint_overnight_search_can_refill_above_ninety_percent(self):
        now = datetime.fromisoformat('2026-12-02T20:00:00+01:00')

        def intervals(step, values, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        tariffs = [1.50] * 112
        tariffs[:10] = [.65] * 10
        tariffs[34:40] = [.22] * 6  # 04:30-06:00
        tariffs[76:84] = [1.20] * 8
        demand = [0.] * 28
        demand[:3] = [1.6] * 3
        demand[19:21] = [1.875] * 2
        data = dict(
            upcoming_energy_price_windows=intervals(timedelta(minutes=15), tariffs, 'price'),
            upcoming_export_price_windows=intervals(timedelta(minutes=15), [0.] * 112, 'price'),
            estimated_hourly_home_demand=intervals(timedelta(hours=1), demand, 'estimated_kwh'),
            estimated_hourly_solar_forecast=[],
        )
        instance = coordinator()
        instance._charge_session_started = False
        instance._discharge_session_started = True
        instance._battery_cycle_discharge_floor_kwh = 6.
        _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
            soc=90., reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
            snapshot_exports=True, instance=instance)
        self.assertEqual(instance._published_battery_recipe[0], 'partial_overnight_refill')
        self.assertEqual(len(instance._published_battery_recipe), 5)
        commands = [w for w in result.planned_battery_mode_windows if not w.get('standby')]
        self.assertEqual(commands[0]['mode'], 'ontladen')
        grid, = result.planned_grid_charge_windows
        self.assertAlmostEqual(float(grid['charge_kwh']), 3.75)
        trace = energy_trace(now, slots, commands, initial=9., max_charge=2.5)
        self.assertGreaterEqual(min(energy for _, energy, _ in trace), 5.995)
        self.assertGreater(max(energy for _, energy, _ in trace), 9.005)
        self.assertLessEqual(max(energy for _, energy, _ in trace), 10.005)

        start, end = instance._bounded_grid_window
        before_charge = (start - timedelta(minutes=15)).astimezone(now.tzinfo)
        planned_soc = 10. * (trace[-1][1] - grid['charge_kwh'])
        instance.hass = SimpleNamespace(data={})
        instance.config_entry.entry_id = 'battery'
        instance._store_battery_cycle_state_snapshot(before_charge)
        restored = coordinator()
        restored.config_entry = instance.config_entry
        restored.hass = SimpleNamespace(data=json.loads(json.dumps(instance.hass.data)))
        restored._restore_recent_battery_cycle_state()
        self.assertEqual(restored._bounded_grid_prefill_floor_kwh, instance._bounded_grid_prefill_floor_kwh)
        del restored.hass
        _, _, resumed = replay_full_plan(timestamp=before_charge.isoformat(), fixture_data=data,
            soc=planned_soc, reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
            snapshot_exports=True, instance=restored)
        self.assertTrue(resumed.planned_grid_charge_windows)
        self.assertEqual(restored._bounded_grid_window, (start, end))

        mid_charge = (start + timedelta(minutes=30)).astimezone(now.tzinfo)
        _, _, recalculated = replay_full_plan(timestamp=mid_charge.isoformat(), fixture_data=data,
            soc=95., reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
            snapshot_exports=True, instance=restored)
        self.assertFalse(recalculated.planned_grid_charge_windows)

    def test_partial_refill_uses_stock_after_executable_evening_discharge(self):
        now = datetime.fromisoformat('2026-12-02T18:45:00+01:00')

        def entries(step, values, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        tariffs = [.41] * 120
        tariffs[:8] = [.65] * 8
        tariffs[37:41] = [.336] * 4  # 04:00-05:00
        tariffs[84:92] = [.452] * 8  # 15:45-17:45
        demand = [0.] * 30
        demand[:2] = [.81] * 2
        for outlet in (2.5, 1.8):
            with self.subTest(outlet=outlet):
                demand[21:23] = [outlet / 2] * 2
                data = dict(
                    upcoming_energy_price_windows=entries(timedelta(minutes=15), tariffs, 'price'),
                    upcoming_export_price_windows=entries(timedelta(minutes=15), [0.] * 120, 'price'),
                    estimated_hourly_home_demand=entries(timedelta(hours=1), demand, 'estimated_kwh'),
                    estimated_hourly_solar_forecast=[],
                )
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_discharge_floor_kwh = 6.
                _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
                    soc=85., reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
                    snapshot_exports=True, instance=instance)
                commands = [w for w in result.planned_battery_mode_windows if not w.get('standby')]
                trace = energy_trace(now, slots, commands, initial=8.5, max_charge=2.5)
                self.assertGreaterEqual(min(energy for _, energy, _ in trace), 5.995)
                grid = result.planned_grid_charge_windows
                block, = grid
                self.assertEqual(datetime.fromisoformat(block['start']), now + timedelta(hours=9, minutes=15))
                self.assertAlmostEqual(block['charge_kwh'], outlet - .88, places=2)
                self.assertTrue(any(w['mode'] == 'ontladen' and
                    datetime.fromisoformat(w['end']) <= now + timedelta(hours=2) for w in commands))

    def test_standalone_overnight_topup_requires_profitable_demand_after_existing_stock(self):
        now = datetime.fromisoformat('2026-11-30T19:00:00+01:00')

        def interval(i, step):
            return dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat())

        for outlet, starting_soc, cheap_slots in ((2.5, 72., 2), (1.2, 72., 2), (1.5, 72., 2),
                                                   (2.5, 60., 2), (2.5, 72., 4)):
            with self.subTest(outlet=outlet, starting_soc=starting_soc, cheap_slots=cheap_slots):
                quarter = timedelta(minutes=15)
                data = dict(
                    upcoming_energy_price_windows=[dict(interval(i, quarter), price_known=True,
                        price=.336 if 40 <= i < 40 + cheap_slots else .452 if 82 <= i < 94 else .41)
                        for i in range(120)],
                    upcoming_export_price_windows=[dict(interval(i, quarter), price_known=True, price=.03)
                        for i in range(120)],
                    estimated_hourly_home_demand=[dict(interval(i, timedelta(hours=1)),
                        estimated_kwh=outlet / 2 if i in (21, 22) else 0.) for i in range(30)],
                    estimated_hourly_solar_forecast=[],
                )
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_discharge_floor_kwh = 6.
                # At 05:15 the short fill has finished; the longer ones have
                # charged for a quarter hour at 2.5 kW.
                added_soc = {1.2: 0., 1.5: 3.04, 2.5: 6.25}[outlet]
                for at, soc in ((now, starting_soc),
                                (now + timedelta(hours=9, minutes=45), starting_soc),
                                (now + timedelta(hours=10, minutes=15), starting_soc + added_soc)):
                    _, slots, result = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                        soc=soc, reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
                        snapshot_exports=True, instance=instance)
                    commands = [w for w in result.planned_battery_mode_windows
                                if w['mode'] != 'accu_uit' and not w.get('standby')]
                    grid = [w for w in commands if w['mode'] == 'laden_van_net']
                    if outlet == 1.2 or (outlet == 1.5 and soc > starting_soc):
                        self.assertFalse(grid)
                        self.assertIsNone(getattr(instance, '_bounded_grid_window', None))
                        continue
                    self.assertEqual(len(grid), 1, f'no grid charge at {at.isoformat()} with SOC {soc}')
                    self.assertEqual(datetime.fromisoformat(grid[0]['start']), max(at, now + timedelta(hours=10)))
                    end = datetime.fromisoformat(grid[0]['end'])
                    if outlet == 1.5:
                        # Eight rounded 0.188 kWh slots minus the 1.2 kWh
                        # already above reserve leave exactly 0.304 kWh.
                        self.assertEqual([w['mode'] for w in commands], ['laden_van_net', 'ontladen'])
                        charge, discharge = commands
                        self.assertEqual((discharge['start'], discharge['end']),
                            ((now + timedelta(hours=21)).isoformat(), (now + timedelta(hours=23)).isoformat()))
                        self.assertEqual((charge['price'], discharge['price']), (.336, .452))
                        self.assertGreaterEqual(discharge['price'] - charge['price'], .05)
                        bought = (end - datetime.fromisoformat(charge['start'])).total_seconds() * 2.5 / 3600
                        demand = sum(s['demand_kwh'] for s in slots)
                        self.assertAlmostEqual(demand, 1.504)
                        self.assertAlmostEqual(bought, demand - 1.2)
                        trace = energy_trace(at, slots, commands, initial=7.2, max_charge=2.5)
                        self.assertGreaterEqual(min(e for _, e, _ in trace), 6.)
                        for factor in (1., .75):
                            score = evaluate_battery_plan(slots, commands, now=at, initial=7.2, capacity=10.,
                                max_charge=2.5, max_discharge=3., allow_export=False, fallback_reserve=6.,
                                minimum_profit=.05, solar_factor=factor, bounded_grid_fill=True)
                            self.assertIsNotNone(score)
                            self.assertAlmostEqual(score.spent_grid_kwh, bought)
                            self.assertAlmostEqual(score.unspent_grid_kwh, 0.)
                            self.assertAlmostEqual(score.end, 6.)
                            self.assertAlmostEqual(score.cost, bought * .336 - demand * .452)
                            self.assertEqual(score.switches, 3)
                            self.assertGreater(-1.2 * .452 - score.cost - (score.switches - 1) * .01, .01)
                        continue
                    self.assertGreaterEqual(end, now + timedelta(hours=10, minutes=30))
                    self.assertLessEqual(end, now + timedelta(hours=10, minutes=32))
                    self.assertEqual(commands[0]['mode'], 'laden_van_net')
                    trace = energy_trace(at, slots, commands, initial=soc / 10, max_charge=2.5)
                    self.assertGreaterEqual(min(energy for _, energy, _ in trace), 5.995)

    def test_partial_trial_does_not_preempt_full_grid_trial_at_reserve(self):
        now = datetime.fromisoformat('2026-11-30T19:00:00+01:00')

        def intervals(step, values, field):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{field: value}) for i, value in enumerate(values)]

        tariffs = [.41] * 120
        tariffs[40:42] = [.336] * 2
        tariffs[42:47] = [.38] * 5
        tariffs[82:94] = [.452] * 12
        demand = [0.] * 30
        demand[21:23] = [3., 3.]
        data = dict(upcoming_energy_price_windows=intervals(timedelta(minutes=15), tariffs, 'price'),
                    upcoming_export_price_windows=intervals(timedelta(minutes=15), [.03] * 120, 'price'),
                    estimated_hourly_home_demand=intervals(timedelta(hours=1), demand, 'estimated_kwh'),
                    estimated_hourly_solar_forecast=[])
        instance = coordinator()
        instance._charge_session_started = False
        namespace = instance._build_plan_for_horizon.__globals__
        optimizer = namespace['optimize_battery_plan']

        def search(**kwargs):
            ticks = iter((0., 0., 0., 0.))  # Allow the reserve and one grid trial.
            return optimizer(**dict(kwargs, clock=lambda: next(ticks, 60.)))

        with patch.dict(namespace, optimize_battery_plan=search):
            _, _, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
                soc=60., reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
                snapshot_exports=True, instance=instance)
        grid, = result.planned_grid_charge_windows
        self.assertAlmostEqual(grid['charge_kwh'], 4.)
        self.assertEqual(result.battery_planner_engine_reason, 'time_budget')

    def test_grid_extension_uses_elapsed_time_in_repeated_hour(self):
        zone = ZoneInfo('Europe/Amsterdam')
        for utc_start in ('2026-10-25T00:45:00+00:00', '2026-10-25T01:15:00+00:00'):
            with self.subTest(utc_start=utc_start):
                start = datetime.fromisoformat(utc_start)
                end = start + timedelta(minutes=30)
                slot = dict(start=start, end=end, hours=.5, net_solar_kwh=0.,
                            import_price=.20, export_price=.03)
                block, = coordinator()._contiguous_grid_extension([slot], start.astimezone(zone), 1.25, 2.5)
                self.assertEqual(datetime.fromisoformat(block['start']).astimezone(timezone.utc), start)
                self.assertEqual(datetime.fromisoformat(block['end']).astimezone(timezone.utc), end)
                self.assertAlmostEqual(block['price'], .20)

    def test_partial_refill_accounts_for_short_final_household_draw(self):
        now = datetime.fromisoformat('2026-11-30T16:00:00+01:00')

        def intervals(step, values, key):
            return [dict(start=(now + i * step).isoformat(), end=(now + (i + 1) * step).isoformat(),
                         price_known=True, **{key: value}) for i, value in enumerate(values)]

        demand = [0.] * 32
        demand[1:3] = [1., 1.]
        demand[23:26] = [1., 1., .5]
        tariffs = [.38] * 128
        tariffs[4:12] = [.60] * 8
        tariffs[52:54] = [.20] * 2
        tariffs[92:104] = [.80] * 12
        data = dict(upcoming_energy_price_windows=intervals(timedelta(minutes=15), tariffs, 'price'),
                    upcoming_export_price_windows=intervals(timedelta(minutes=15), [.03] * 128, 'price'),
                    estimated_hourly_home_demand=intervals(timedelta(hours=1), demand, 'estimated_kwh'),
                    estimated_hourly_solar_forecast=[])
        instance = coordinator()
        instance._charge_session_started = False
        instance._discharge_session_started = True
        instance._battery_cycle_discharge_floor_kwh = 4.
        outlooks = {}

        def capture_outlook(*args, **kwargs):
            score = evaluate_battery_plan(*args, **kwargs)
            windows = kwargs['windows']
            grid = next((w for w in windows if w['mode'] == 'laden_van_net'), None)
            if grid and score and score.spent_grid_kwh > 0. and kwargs.get('bounded_grid_fill'):
                key = grid['start'], grid['end'], kwargs.get('solar_factor', 1.)
                outlooks.setdefault(key, score)  # Keep the first, matched-stock replay.
            return score

        with patch(f'{optimize_battery_plan.__module__}.evaluate_battery_plan', side_effect=capture_outlook):
            _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data, soc=86., reserve=60.,
                max_charge=2.5, profit=.05, isolated_cycles=True, snapshot_exports=True, instance=instance)
        self.assertEqual(instance._published_battery_recipe[0], 'partial_overnight_refill')
        windows = result.planned_battery_mode_windows
        self.assertTrue(any(w['mode'] == 'ontladen' and w['start'][:10] == now.date().isoformat()
                            and not w.get('standby') for w in windows))
        self.assertEqual(len(result.planned_grid_charge_windows), 1)
        charge = result.planned_grid_charge_windows[0]
        self.assertAlmostEqual(charge['charge_kwh'], 1.9)
        for scenario in (1., .75):
            cheap = outlooks['2026-12-01T04:45:00+01:00', '2026-12-01T05:30:00+01:00', scenario]
            chosen = outlooks[charge['start'], charge['end'], scenario]
            self.assertAlmostEqual(chosen.end, cheap.end)
            self.assertLess(chosen.cost, cheap.cost)
            # The last 0.1 kWh is usable even in a short command.
            self.assertAlmostEqual(chosen.retained_initial_kwh, 4.)
            self.assertAlmostEqual(chosen.end, chosen.retained_initial_kwh)
            self.assertAlmostEqual(chosen.spent_grid_kwh, charge['charge_kwh'])
            self.assertAlmostEqual(chosen.unspent_grid_kwh, 0.)
        trace = energy_trace(now, slots, windows, initial=8.6, max_charge=2.5)
        self.assertGreaterEqual(min(energy for _, energy, _ in trace), 5.995)
        self.assertLessEqual(max(energy for _, energy, _ in trace), 10.005)

    def test_evening_discharge_can_use_a_contiguous_overnight_refill(self):
        now = datetime.fromisoformat('2026-11-29T16:00:00+01:00')
        for profitable, outlet in ((True, 5), (True, 3), (False, 3)):
            with self.subTest(profitable=profitable, outlet=outlet):
                def interval(start, hours):
                    return dict(start=start.isoformat(), end=(start + timedelta(hours=hours)).isoformat())

                def tariff(i):
                    if 4 <= i < 24:
                        return .60
                    if 32 <= i < 56:
                        return .20 if i % 2 == 0 else .22
                    if 64 <= i < 84:
                        return .80 if profitable else .24
                    return .40 if profitable else .24

                data = dict(
                    upcoming_energy_price_windows=[
                        dict(interval(now + timedelta(minutes=15*i), .25), price=tariff(i), price_known=True)
                        for i in range(128)],
                    upcoming_export_price_windows=[
                        dict(interval(now + timedelta(minutes=15*i), .25), price=.03, price_known=True)
                        for i in range(128)],
                    estimated_hourly_home_demand=[
                        dict(interval(now + timedelta(hours=i), 1), estimated_kwh=1. if 1 <= i < 6 or 16 <= i < 16 + outlet else 0.)
                        for i in range(32)],
                    estimated_hourly_solar_forecast=[],
                )
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                instance._battery_cycle_discharge_floor_kwh = 4.
                _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
                    soc=99., reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
                    snapshot_exports=True, instance=instance)
                commands = [w for w in result.planned_battery_mode_windows if w['mode'] != 'accu_uit']
                if profitable:
                    self.assertEqual([w['mode'] for w in commands], ['ontladen', 'laden_van_net'])
                    self.assertEqual(assert_executable_plan(self, slots, result.planned_battery_mode_windows,
                                                           initial=9.9, reserve=6., max_charge=2.5)['saw_full'], outlet == 5)
                    if outlet == 3:
                        charge_start, charge_end = (datetime.fromisoformat(commands[1][key]) for key in ('start', 'end'))
                        amount = (charge_end - charge_start).total_seconds() / 3600 * 2.5
                        self.assertGreater(amount, 1.25)
                        self.assertLessEqual(amount, 3.)
                        for extra_outlet in (False, True):
                            refreshed = copy(instance)
                            forecast = dict(data, estimated_hourly_home_demand=[
                                dict(row, estimated_kwh=1.) if extra_outlet and i in (19, 20) else row
                                for i, row in enumerate(data['estimated_hourly_home_demand'])])
                            _, refreshed_slots, refreshed_plan = replay_full_plan(
                                timestamp=(now + timedelta(minutes=15)).isoformat(),
                                fixture_data=forecast, soc=99., reserve=60., max_charge=2.5,
                                profit=.05, isolated_cycles=True, snapshot_exports=True, instance=refreshed)
                            self.assertTrue(refreshed_plan.planned_grid_charge_windows)
                            self.assertEqual(assert_executable_plan(
                                self, refreshed_slots, refreshed_plan.planned_battery_mode_windows,
                                initial=9.9, reserve=6., max_charge=2.5)['saw_full'], extra_outlet)
                        cancelled = copy(instance)
                        no_outlet = dict(data, estimated_hourly_home_demand=[
                            dict(row, estimated_kwh=0.) for row in data['estimated_hourly_home_demand']])
                        _, _, revised = replay_full_plan(
                            timestamp=(charge_start + timedelta(minutes=30)).isoformat(),
                            fixture_data=no_outlet, soc=72.5, reserve=60., max_charge=2.5,
                            profit=.05, isolated_cycles=True, snapshot_exports=True, instance=cancelled)
                        self.assertFalse(any(w['mode'] == 'laden_van_net'
                                             for w in revised.planned_battery_mode_windows))
                        self.assertIsNone(cancelled._bounded_grid_window)
                        for time, soc in ((charge_start - timedelta(minutes=15), 60.),
                                          (charge_start + timedelta(minutes=30), 72.5),
                                          (charge_end, 60. + amount * 10.)):
                            replay_full_plan(timestamp=time.isoformat(), fixture_data=data, soc=soc,
                                             reserve=60., max_charge=2.5, profit=.05,
                                             isolated_cycles=True, snapshot_exports=True, instance=instance)
                            self.assertEqual(instance._charge_session_started, charge_start <= time < charge_end)
                            if time < charge_end:
                                self.assertEqual(instance._bounded_grid_window[1], charge_end)
                            else:
                                self.assertIsNone(instance._bounded_grid_window)
                            if time == charge_start + timedelta(minutes=30):
                                instance.hass = SimpleNamespace(data={})
                                instance.config_entry.entry_id = 'battery'
                                instance._store_battery_cycle_state_snapshot(time)
                                restored = coordinator()
                                restored.config_entry = instance.config_entry
                                restored.hass = SimpleNamespace(data=json.loads(json.dumps(instance.hass.data)))
                                restored._restore_recent_battery_cycle_state()
                                self.assertEqual(restored._bounded_grid_window, instance._bounded_grid_window)
                                del restored.hass
                                del instance.hass
                                _, _, restored_plan = replay_full_plan(timestamp=time.isoformat(), fixture_data=data,
                                    soc=soc, reserve=60., max_charge=2.5, profit=.05, isolated_cycles=True,
                                    snapshot_exports=True, instance=restored)
                                self.assertTrue(restored_plan.planned_grid_charge_windows)
                                self.assertEqual(restored._bounded_grid_window[1], charge_end)
                else:
                    # No overnight refill: only the 0.1 kWh of headroom now
                    # pays for itself against the expensive evening demand.
                    block, = result.planned_grid_charge_windows
                    self.assertEqual(datetime.fromisoformat(block['start']), now)
                    self.assertAlmostEqual(block['charge_kwh'], .1)
                    self.assertEqual([w['mode'] for w in commands], ['laden_van_net', 'ontladen'])

    def test_manual_budget_is_used_for_one_build_only_even_with_stored_rejection(self):
        instance = coordinator()
        instance._manual_battery_refresh_pending = True
        instance._battery_plan_feedback = [{'vote': 'rejected', 'plan': {}}]
        instance._charge_session_started = False
        instance._discharge_session_started = True
        namespace = instance._build_plan_for_horizon.__globals__
        search = Mock(wraps=namespace['optimize_battery_plan'])
        with patch.dict(namespace, optimize_battery_plan=search):
            replay_full_plan(instance=instance, **solar_scenario())
            replay_full_plan(instance=instance, **solar_scenario())
        self.assertEqual([call.kwargs.get('manual_refresh', False) for call in search.call_args_list],
                         [True, False])

    def test_night_topup_is_planned_only_when_it_can_pay_and_leave_room_for_pv(self):
        now = datetime.fromisoformat('2026-11-25T01:00:00+01:00')

        def point(i):
            return dict(start=(now + timedelta(hours=i)).isoformat(),
                        end=(now + timedelta(hours=i + 1)).isoformat())

        values = [.35, .10, .10] + [.35] * 11 + [.85] * 5 + [.35] * 5
        for profitable, tight_budget, discharging in (
                (True, False, False), (False, False, False), (True, True, False),
                (True, False, True), (True, True, True)):
            with self.subTest(profitable=profitable, tight_budget=tight_budget, discharging=discharging):
                data = dict(
                    upcoming_energy_price_windows=[dict(point(i), price=v if profitable else .35, price_known=True)
                                                   for i, v in enumerate(values)],
                    upcoming_export_price_windows=[dict(point(i), price=max(.01, v - .10) if profitable else .25,
                                                         price_known=True) for i, v in enumerate(values)],
                    estimated_hourly_home_demand=[dict(point(i), estimated_kwh=2. if 14 <= i < 19 else 0.)
                                                  for i in range(len(values))],
                    estimated_hourly_solar_forecast=[dict(point(i), estimated_kwh=2.) for i in (10, 11)],
                )
                namespace = coordinator()._build_plan_for_horizon.__globals__
                optimizer = namespace['optimize_battery_plan']

                def search(**kwargs):
                    if tight_budget:
                        # Exactly one trial can finish before the deadline.
                        ticks = iter((0., 0.))
                        kwargs['clock'] = lambda: next(ticks, 60.)
                    return optimizer(**kwargs)

                with patch.dict(namespace, optimize_battery_plan=search):
                    instance = coordinator()
                    instance._charge_session_started = False
                    instance._discharge_session_started = discharging
                    _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
                        soc=30., instance=instance, reserve=20., isolated_cycles=True, snapshot_exports=True)
                if profitable and not discharging:
                    # A fully checked top-up remains executable when the
                    # live search budget expires before all trials finish.
                    self.assertIn(result.battery_planner_engine_reason, ('night_topup_with_solar', 'time_budget'))
                    grid, = result.planned_grid_charge_windows
                    self.assertEqual(datetime.fromisoformat(grid['start']), now + timedelta(hours=1))
                    self.assertEqual(datetime.fromisoformat(grid['end']), now + timedelta(hours=2))
                    self.assertTrue(result.planned_solar_charge_windows)
                    trace = assert_executable_plan(self, slots, result.planned_battery_mode_windows,
                                                   initial=3., reserve=2.)
                    self.assertTrue(trace['saw_full'])
                    self.assertAlmostEqual(trace['bought'] - trace['pv_basis_kwh'], 3., delta=.005)
                else:
                    # An unfinished discharge may rule out a new grid refill,
                    # but should not rule out a valid PV-only alternative.
                    self.assertFalse(result.planned_grid_charge_windows)
                    self.assertTrue(result.planned_solar_charge_windows)
                    self.assertFalse(any(w['mode'] == 'laden_van_net'
                                         for w in result.planned_battery_mode_windows))
                    if tight_budget:
                        self.assertEqual(result.battery_planner_engine_reason, 'time_budget')

    def test_partial_refill_outlook_tie_prefers_cheaper_executable_commands(self):
        # Synthetic counterexample, not a reconstruction of a historical plan.
        args = solar_scenario()
        for series, field, values in (
            ('upcoming_energy_price_windows', 'price',
             [.48, .48, .48, .33, .85, .33, .48, .22, .65, .22, .33, .48, .22, .65, .15]),
            ('upcoming_export_price_windows', 'price',
             [.035, .12, .035, .19, .035, .06, .04, .12, .12, .19, .04, .04, .035, .05, .04]),
            ('estimated_hourly_home_demand', 'estimated_kwh',
             [1., .5, 1., 1.5, 1., 2., 1.5, 1.5, 1., 1., 2., 2., 1., 1., 2.]),
            ('estimated_hourly_solar_forecast', 'estimated_kwh', [0., 0., 1.5, 1.5, 1.5]),
        ):
            for row, value in zip(args['fixture_data'][series], values, strict=True):
                row[field] = value
        now = datetime.fromisoformat(args['timestamp'])
        def window(start, end, mode):
            return dict(start=(now + timedelta(hours=start)).isoformat(),
                        end=(now + timedelta(hours=end)).isoformat(), mode=mode)
        earlier = [window(0, 2.5, 'ontladen'), window(7, 8, 'laden_van_net')]
        namespace = coordinator()._build_plan_for_horizon.__globals__
        def replay(expected_cost, *, approved=False, check_next=False):
            c = coordinator()
            c._discharge_session_started, c._charge_session_started = True, False
            if approved:
                c._battery_plan_feedback = [{'vote': 'approved', 'plan': {'planned_battery_mode_windows': earlier}}]
            # Keep the real candidate limit; exclude machine speed from this ranking test.
            search = Mock(side_effect=lambda **kw: optimize_battery_plan(**kw, clock=lambda: 0.))
            def build(cost=None):
                _, _, result = replay_full_plan(instance=c, **args)
                settings = search.call_args.kwargs['settings']
                for factor in (1., .75):
                    score = evaluate_battery_plan(windows=result.planned_battery_mode_windows,
                        bounded_grid_fill=True, discharge_floor=settings['fallback_reserve'],
                        physical_reserve=settings['fallback_reserve'], solar_factor=factor, **settings)
                    self.assertIsNotNone(score)
                    if cost is None:
                        # The next valid alternative now uses short discharge windows.
                        self.assertAlmostEqual(score.end, 4.5 if factor == 1. else 4.125)
                        self.assertAlmostEqual(score.cost, -.9425 if factor == 1. else -.955625)
                    else:
                        self.assertAlmostEqual(score.end, 7.)
                        self.assertAlmostEqual(score.cost, cost)
                c.data = result
                return result
            with patch.dict(namespace, optimize_battery_plan=search):
                first = build(expected_cost)
                if approved:
                    self.assertEqual(first.battery_planner_engine_reason, 'approved_plan')
                if check_next:
                    c._manual_battery_refresh_pending = True
                    second = build()
                    self.assertEqual(second.battery_planner_engine_reason, 'manual_plan_selected')
                    self.assertEqual(build().planned_battery_mode_windows, second.planned_battery_mode_windows)

        replay(-.30, approved=True)
        replay(-.47)
        # Negative control: cheaper late-afternoon import removes the benefit.
        args['fixture_data']['upcoming_energy_price_windows'][8]['price'] = .33
        replay(-.30, check_next=True)

    def test_next_plan_is_published_and_can_be_approved(self):
        args = solar_scenario()
        _, _, initial = replay_full_plan(**args)
        self.assertTrue(initial.planned_solar_charge_windows)
        instance = coordinator()
        instance._charge_session_started = False
        instance._discharge_session_started = True
        instance.data = initial
        instance._manual_battery_refresh_pending = True
        _, slots, alternative = replay_full_plan(instance=instance, **args)
        self.assertNotEqual(alternative.planned_battery_mode_windows, initial.planned_battery_mode_windows)
        self.assertNotIn(alternative.battery_planner_engine_reason,
                         ('no_feedback_alternative', 'publication_mismatch', 'optimizer_error'))
        assert_executable_plan(self, slots, alternative.planned_battery_mode_windows, initial=8., reserve=6.)
        instance.data = alternative
        _, _, held = replay_full_plan(instance=instance, **args)
        self.assertEqual(held.planned_battery_mode_windows, alternative.planned_battery_mode_windows)
        instance.data = held
        instance._battery_held_plan = None
        instance._battery_plan_feedback = [{'vote': 'approved', 'plan': {
            'planned_battery_mode_windows': held.planned_battery_mode_windows}}]
        _, _, approved = replay_full_plan(instance=instance, **args)
        self.assertEqual(approved.battery_planner_engine_reason, 'approved_plan')
        self.assertEqual(approved.planned_battery_mode_windows, held.planned_battery_mode_windows)
        instance.data = approved
        instance._manual_battery_refresh_pending = True
        _, _, next_plan = replay_full_plan(instance=instance, **args)
        self.assertEqual(next_plan.battery_planner_engine_reason, 'manual_plan_selected')
        self.assertNotEqual(next_plan.planned_battery_mode_windows, approved.planned_battery_mode_windows)

    def test_next_plan_timeout_replays_the_current_plan_under_fresh_inputs(self):
        for variant in ('unchanged', 'lost_solar', 'committed_grid_charge'):
            with self.subTest(variant=variant):
                args = solar_scenario()
                instance = coordinator()
                instance._charge_session_started = False
                instance._discharge_session_started = True
                _, _, initial = replay_full_plan(instance=instance, **args)
                self.assertTrue(initial.planned_solar_charge_windows)
                self.assertIsNotNone(instance._published_battery_recipe)
                instance.data = initial
                instance._manual_battery_refresh_pending = True
                # Advance into an idle interval and expire alternative search
                # before its first trial. The separate incumbent must still run.
                args['timestamp'] = '2026-11-25T09:05:00+01:00'
                if variant == 'lost_solar':
                    args['fixture_data']['estimated_hourly_solar_forecast'] = []
                elif variant == 'committed_grid_charge':
                    instance._charge_session_started = True
                    instance._battery_charge_source = 'laden_van_net'
                ns = instance._build_plan_for_horizon.__globals__
                optimizer = ns['optimize_battery_plan']

                def search(**kwargs):
                    ticks = iter((0.,))
                    return optimizer(**kwargs, clock=lambda: next(ticks, 60.))

                with patch.dict(ns, optimize_battery_plan=search):
                    _, slots, result = replay_full_plan(instance=instance, **args)
                self.assertEqual(result.battery_planner_engine_reason, 'time_budget')
                key = optimizer.__globals__['command_key']
                now = datetime.fromisoformat(args['timestamp'])
                if variant == 'unchanged':
                    self.assertEqual(key(result.planned_battery_mode_windows, now),
                                     key(initial.planned_battery_mode_windows, now))
                    assert_executable_plan(self, slots, result.planned_battery_mode_windows, initial=8., reserve=6.)
                else:
                    self.assertFalse(result.planned_battery_mode_windows)
                    self.assertIsNone(instance._published_battery_recipe)

    def test_final_replay_mismatch_never_reaches_the_schedule(self):
        namespace = coordinator()._build_plan_for_horizon.__globals__
        with patch.dict(namespace, _LOGGER=Mock()):
            planner_class = type(coordinator())
            clip = planner_class._executable_battery_windows

            def replay(self, windows, now):
                checked = clip(self, windows, now)
                return checked if not getattr(self, '_test_alter_replay', False) else []

            select = planner_class._select_battery_plan

            def select_then_alter(self, **kwargs):
                result = select(self, **kwargs)
                self._test_alter_replay = True
                return result

            with patch.object(planner_class, '_executable_battery_windows', replay), \
                    patch.object(planner_class, '_select_battery_plan', select_then_alter):
                _, _, result = replay_full_plan(**solar_scenario())
        self.assertEqual(result.battery_planner_engine_reason, 'publication_mismatch')
        self.assertFalse(result.planned_battery_mode_windows)
        self.assertEqual(result.battery_strategy, 'accu_uit')

    def _mixed_scenario(self):
        args = solar_scenario()
        args['soc'] = 60.
        data = args['fixture_data']
        for series, field, values in (
            ('upcoming_energy_price_windows', 'price', [.20,.65,.09,.20,.48,.20,.48,.65,.65,.04,.48,.04,.48,.85,.04]),
            ('upcoming_export_price_windows', 'price', [.05,.25,.01,.12,.33,.01,.33,.57,.25,.01,.40,.01,.40,.70,.01]),
            ('estimated_hourly_home_demand', 'estimated_kwh', [.5,2.,1.,3.,3.,0.,2.,0.,.5,.5,.5,1.,3.,.5,3.]),
            ('estimated_hourly_solar_forecast', 'estimated_kwh', [0.,0.,0.,.5,1.]),
        ):
            for row, value in zip(data[series], values, strict=True):
                row[field] = value
        return args

    def test_v2_jointly_selects_grid_solar_home_and_export(self):
        args = self._mixed_scenario()
        data = args['fixture_data']
        now, slots, v2 = replay_full_plan(**args)
        self.assertEqual(v2.battery_planner_engine, 'v2', v2.battery_planner_engine_reason)
        self.assertTrue(v2.planned_grid_charge_windows)
        self.assertTrue({'laden_van_net', 'laden_met_zonne_energie', 'ontladen', 'ontladen_naar_net'}
                        <= {w['mode'] for w in v2.planned_battery_mode_windows})
        exports = {row['start']: row['price'] for row in data['upcoming_export_price_windows']}
        for slot in slots:
            slot['export_price'] = slot['export_price_floor'] = exports[slot['start'].isoformat()]
        trace = assert_executable_plan(self, slots, v2.planned_battery_mode_windows, initial=6., reserve=6.)
        self.assertTrue(trace['saw_full'])

    def test_published_partial_purchase_uses_pv_first_and_requires_grid_margin(self):
        args = solar_scenario()
        args['soc'] = 60.
        data = args['fixture_data']
        for k, row in enumerate(data['upcoming_energy_price_windows']):
            row['price'] = .60 if k == 7 else .55
            data['upcoming_export_price_windows'][k]['price'] = .01
            data['estimated_hourly_home_demand'][k]['estimated_kwh'] = 3. if k == 7 else 0.
        for k, row in enumerate(data['estimated_hourly_solar_forecast']):
            row['estimated_kwh'] = .5 if k == 0 else 0.
        # In a single charge command the first .5 kWh is free surplus
        # (except for lost export); the remaining 2.5 kWh is a grid lot.
        for price, buy in ((.61, False), (.521, False), (.52, True), (.09, True)):
            with self.subTest(price=price):
                data['upcoming_energy_price_windows'][2]['price'] = price
                c = coordinator()
                c._charge_session_started = False
                c._discharge_session_started = True
                now, slots, result = replay_full_plan(**args, instance=c)
                for slot in slots:
                    slot['export_price'] = slot['export_price_floor'] = .01
                commands = result.planned_battery_mode_windows
                bound = (slots[2]['start'], slots[2]['end']) if buy else None
                self.assertEqual(getattr(c, '_bounded_grid_window', None), bound)
                self.assertEqual(bool(result.planned_grid_charge_windows), buy)
                self.assertEqual(bool(result.planned_solar_charge_windows), not buy)
                checked = assert_executable_plan(self, slots, commands, initial=6., reserve=6.,
                                                 bounded_grid_window=bound)
                self.assertFalse(checked['saw_full'])
                self.assertAlmostEqual(checked['energy'], 6.)
                self.assertAlmostEqual(checked['sold'], 3. if buy else .5)
                for factor in (1., .75):
                    score = evaluate_battery_plan(slots, commands, now=now, initial=4., capacity=8.,
                        max_charge=3., max_discharge=3., fallback_reserve=4., discharge_floor=4.,
                        bounded_grid_fill=buy, partial_solar=not buy, minimum_profit=.08, solar_factor=factor)
                    self.assertIsNotNone(score)
                    grid = 3. - .5 * factor if buy else 0.
                    solar_saving = .5 * factor * (.60 - .01)
                    self.assertAlmostEqual(score.spent_grid_kwh, grid)
                    self.assertAlmostEqual(score.unspent_grid_kwh, 0.)
                    self.assertAlmostEqual(score.end, 4.)
                    self.assertAlmostEqual(-score.cost, solar_saving + grid * (.60 - price))
                    if buy:
                        self.assertGreater(-score.cost, solar_saving)

    def test_partial_mixed_plan_beats_solar_with_equal_stock(self):
        args = self._mixed_scenario()
        data = args['fixture_data']
        now, slots, result = replay_full_plan(**args)
        windows = [dict(start=slots[k]['start'].isoformat(), end=slots[k]['end'].isoformat(), mode=mode)
                   for k, mode in [(2, 'laden_van_net'), (5, 'laden_met_zonne_energie'),
                                   (10, 'ontladen'), (13, 'ontladen_naar_net')]]
        exports = {row['start']: row['price'] for row in data['upcoming_export_price_windows']}
        for slot in slots:
            slot['export_price'] = slot['export_price_floor'] = exports[slot['start'].isoformat()]
        trace = assert_executable_plan(self, slots, windows, initial=6., reserve=6.,
                                       bounded_grid_window=(slots[2]['start'], slots[2]['end']))
        self.assertFalse(trace['saw_full'])
        for factor, saving in ((1., 2.14), (.75, 2.05375)):
            settings = dict(slots=slots, now=now, initial=4., capacity=8., max_charge=3., max_discharge=3.,
                            fallback_reserve=4., discharge_floor=4.,
                            minimum_profit=.08, allow_export=True, solar_factor=factor)
            solar_only = [w for w in windows if w['mode'] == 'laden_met_zonne_energie']
            solar_only.append(dict(windows[-1], mode='ontladen'))
            waiting = evaluate_battery_plan(windows=[], **settings)
            pv = evaluate_battery_plan(windows=solar_only, partial_solar=True, **settings)
            mixed = evaluate_battery_plan(windows=windows, bounded_grid_fill=True, **settings)
            published = evaluate_battery_plan(windows=result.planned_battery_mode_windows, **settings)
            for score in (waiting, pv, mixed, published):
                self.assertIsNotNone(score)
            self.assertAlmostEqual(waiting.cost - pv.cost, .42 * factor)
            self.assertEqual((pv.switches, mixed.switches), (3, 7))
            self.assertAlmostEqual(mixed.unspent_grid_kwh, 0.)
            # The full option can now buy an extra ten minutes. Its actual
            # commands must beat even the valid partial alternative.
            self.assertAlmostEqual(published.end, mixed.end)
            self.assertLess(published.cost + .01 * published.switches, mixed.cost + .01 * mixed.switches)
            self.assertAlmostEqual(mixed.spent_grid_kwh, 3.)
            self.assertAlmostEqual(mixed.end, waiting.end)
            self.assertAlmostEqual(mixed.end, pv.end)
            self.assertAlmostEqual(waiting.cost - mixed.cost, saving)
            self.assertLess(mixed.cost + .01 * mixed.switches, pv.cost + .01 * pv.switches)

        options = [('reserve_only', None), ('partial_solar', None), ('grid', None),
                   ('partial_overnight_refill', None)]
        commands = dict(zip(options, ([], solar_only, windows, windows)))
        settings = dict(slots=slots, now=now, initial=4., capacity=8., max_charge=3., max_discharge=3.,
                        fallback_reserve=4., minimum_profit=.08, allow_export=True)
        for choices in (options[:-1], options):
            selected, _ = optimize_battery_plan(candidates=choices, simulate=commands.__getitem__,
                                                settings=settings, clock=lambda: 0.)
            self.assertEqual(selected, options[1] if len(choices) == 3 else options[3])

    def test_v2_selects_executable_solar_refill_with_or_without_old_options(self):
        args = solar_scenario()
        _, slots, default = replay_full_plan(**args)
        self.assertEqual(default.battery_planner_engine, 'v2')
        self.assertFalse(default.planned_grid_charge_windows)
        trace = assert_executable_plan(self, slots, default.planned_battery_mode_windows, initial=8., reserve=6.)
        self.assertTrue(trace['saw_full'])
        for flags in ({'optimizer_v2': True}, {'optimizer_solar_only': True}):
            with self.subTest(flags=flags):
                _, _, legacy = replay_full_plan(**args, **flags)
                self.assertEqual(legacy.battery_planner_engine, 'v2')
                self.assertEqual(legacy.planned_battery_mode_windows, default.planned_battery_mode_windows)

    def test_unexpected_error_produces_no_new_commands(self):
        namespace = coordinator()._build_plan_for_horizon.__globals__
        broken_optimizer = Mock(side_effect=ValueError('bad input'))
        with patch.dict(namespace, optimize_battery_plan=broken_optimizer, _LOGGER=Mock()):
            _, _, result = replay_full_plan(**solar_scenario())
        broken_optimizer.assert_called()
        self.assertEqual((result.battery_planner_engine, result.battery_planner_engine_reason), ('v2', 'optimizer_error'))
        self.assertEqual(result.battery_strategy, 'accu_uit')
        self.assertFalse(result.planned_battery_mode_windows)
        self.assertFalse(result.planned_grid_charge_windows)
        self.assertFalse(result.planned_solar_charge_windows)

    def test_replay_all_saved_battery_snapshots(self):
        snapshots = sorted(Path(__file__).with_name('fixtures').glob('battery_*.json'))
        self.assertGreaterEqual(len(snapshots), 36)
        for path in snapshots:
            with self.subTest(snapshot=path.stem):
                raw = json.loads(path.read_text())
                committed_full = False
                bounded_grid_window = None
                if path.stem == 'battery_2026_11_15_outlook':
                    replay = test_battery_nov15_brief_discharge.November15LocalCaptureReplayTest()
                    replay.capture = raw
                    v2 = replay.replay()
                    slots = replay.replay_slots
                    soc = raw['plan']['battery_soc_percent']
                    config = raw['effective_config']
                    reserve, minimum = config['battery_no_charge_min_soc_percent'], config['battery_min_soc_percent']
                    max_charge, max_discharge = config['battery_max_charge_kw'], config['battery_max_discharge_kw']
                    state = raw['coordinator_state']
                    committed_full = (state['battery_cycle_discharge_floor_kwh'] == 0.
                                      and state['discharge_session_started']
                                      and not state['charge_session_started']
                                      and not state.get('solar_reserve_relaxation', False))
                elif 'import_prices' in raw:
                    now, slots, v2 = replay_evening_gap()
                    soc, reserve, minimum, max_charge, max_discharge = raw['soc'], 60., 24., 2.5, 3.
                else:
                    data = raw.get('attributes', raw.get('plan', raw))
                    prices = data['upcoming_energy_price_windows']
                    timestamp = data.get('forecast_generated_at') or raw.get('last_updated') or prices[0]['start']
                    if datetime.fromisoformat(timestamp) >= datetime.fromisoformat(prices[-1]['end']):
                        timestamp = prices[0]['start']
                    # Older exports record the forecast only. Use an explicit
                    # synthetic SOC rather than reporting a historical one.
                    soc = data.get('battery_soc_percent', 40.)
                    reserve, minimum, max_charge, max_discharge = 60., 20., 3., 3.
                    instance = coordinator()
                    instance._charge_session_started = False
                    instance._discharge_session_started = True
                    args = dict(timestamp=timestamp, fixture_data=data, soc=soc, instance=instance,
                                reserve=reserve, isolated_cycles=True,
                                snapshot_exports=bool(data.get('upcoming_export_price_windows')))
                    now, slots, v2 = replay_full_plan(**args)
                    bounded_grid_window = getattr(instance, '_bounded_grid_window', None)
                self.assertEqual(v2.battery_planner_engine, 'v2')
                self.assertNotIn(v2.battery_planner_engine_reason, ('disabled', 'optimizer_error'))
                assert_executable_plan(self, slots, v2.planned_battery_mode_windows,
                    initial=soc/10, reserve=reserve/10, minimum=minimum/10,
                    max_charge=max_charge, max_discharge=max_discharge, committed_full=committed_full,
                    allow_refill_backed_discharge=True, bounded_grid_window=bounded_grid_window)
