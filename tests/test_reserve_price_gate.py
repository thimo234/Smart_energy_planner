"""The exceptional reserve gate needs a complete local day and week."""
import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from test_support import install_package_stub

install_package_stub()
from custom_components.smart_energy_planner.price_helpers import (
    complete_daily_import_price, historical_import_price, reserve_price_gate,
)


class ReservePriceGateTest(unittest.TestCase):
    now = datetime(2026, 12, 4, 16, tzinfo=ZoneInfo("Europe/Amsterdam"))

    @staticmethod
    def tariffs(day, prices, minutes=15):
        start = day.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(UTC)
        step = timedelta(minutes=minutes)
        return {'raw_today': [dict(start=(start + i*step).isoformat(),
                                   end=(start + (i+1)*step).isoformat(), value=price)
                              for i, price in enumerate(prices)]}

    def replay(self, instance, *, now=None, soc=35, prices=(.25, .25, .99, 1.012, .25, .25),
               no_deficit=()):
        from test_battery_energy_accounting import replay_full_plan

        anchor = self.now.astimezone(UTC)
        rows = [dict(start=(anchor + timedelta(minutes=15*i)).isoformat(),
                     end=(anchor + timedelta(minutes=15*(i+1))).isoformat())
                for i in range(len(prices))]
        data = dict(
            upcoming_energy_price_windows=[dict(r, price=p if p is not None else .25, price_known=p is not None)
                                           for r, p in zip(rows, prices)],
            estimated_hourly_home_demand=[dict(r, estimated_kwh=0 if i in no_deficit else .75)
                                          for i, r in enumerate(rows)],
            estimated_hourly_solar_forecast=[],
        )
        return replay_full_plan(timestamp=(now or self.now).astimezone(UTC).isoformat(), fixture_data=data,
                                soc=soc, discharging=True, reserve=60, profit=.10,
                                tax_deduction=2., isolated_cycles=True, instance=instance)

    def test_planner_executes_eligible_peak_only_for_household_and_keeps_floor(self):
        from test_battery_energy_accounting import coordinator, energy_trace

        c = coordinator()
        _, _, ordinary = self.replay(c)
        self.assertFalse(any(w['mode'] == 'ontladen' for w in ordinary.planned_battery_mode_windows))
        c = coordinator()
        c._exceptional_reserve_day = self.now.date()
        now, slots, result = self.replay(c)
        windows = result.planned_battery_mode_windows
        self.assertEqual([(w['start'], w['end']) for w in windows if w.get('dynamic_reserve')],
                         [((now + timedelta(minutes=30)).isoformat(),
                           (now + timedelta(minutes=60)).isoformat())])
        self.assertTrue(all(w['mode'] in ('accu_uit', 'ontladen') for w in windows))
        self.assertGreaterEqual(min(energy for _, energy, _ in energy_trace(now, slots, windows, initial=3.5)), 2.)
        self.assertIn({'at': (now + timedelta(hours=1)).isoformat(), 'mode': 'accu_uit'},
                      result.planned_battery_mode_schedule)
        _, _, replanned = self.replay(c, now=now + timedelta(minutes=40), soc=20)
        self.assertFalse(any(w['mode'] == 'ontladen' for w in replanned.planned_battery_mode_windows))
        self.assertEqual(replanned.battery_strategy, 'accu_uit')

    def test_exceptional_peak_competes_with_the_next_days_partial_grid_cycle(self):
        from test_battery_energy_accounting import PlannerWindow, coordinator
        from custom_components.smart_energy_planner import coordinator as module

        now = self.now.replace(hour=14, minute=0)
        peak = now.replace(hour=16, minute=30)
        midnight = now.replace(hour=0) + timedelta(days=1)
        charge = midnight + timedelta(hours=4)
        discharge = midnight + timedelta(hours=16, minutes=45)
        end = discharge + timedelta(hours=1, minutes=45)
        step = timedelta(minutes=15)

        def window(start, finish, mode, price):
            return dict(start=start.isoformat(), end=finish.isoformat(), mode=mode, price=price)

        baseline = [window(now, charge, 'accu_uit', 0),
                    window(charge, charge + 2*step, 'laden_van_net', .389),
                    window(charge + 2*step, discharge, 'accu_uit', 0),
                    window(discharge, end, 'ontladen', .551)]
        ticks = [now + i*step for i in range((end-now)//step)]
        prices = [PlannerWindow(t, t+step, .99 if t == peak else 1.012 if t == peak+step
                                else .389 if charge <= t < charge+2*step
                                else .551 if discharge <= t else .48) for t in ticks]
        demand = [dict(start=t.isoformat(), end=(t+step).isoformat(), estimated_kwh=
                       .75 if peak <= t < peak+2*step else .30 if discharge <= t else 0.)
                  for t in ticks]
        c = coordinator()
        _, _, result = self.replay(c, now=now, soc=66)
        result.estimated_hourly_home_demand = demand
        inputs = {'battery_switch_windows': prices, 'all_solar_windows': []}
        for change in ('export', 'same_day', 'low_savings', 'missing_price', None):
            with self.subTest(change=change):
                plan = [dict(w) for w in baseline]
                if change == 'export':
                    plan[-1]['mode'] = 'terugleveren'
                elif change == 'same_day':
                    plan[0]['end'] = (peak + timedelta(hours=1)).isoformat()
                    plan[1]['start'] = plan[0]['end']
                result.planned_battery_mode_windows = plan
                result.estimated_hourly_home_demand = [
                    {**r, 'estimated_kwh': .075} if change == 'low_savings'
                    and peak.isoformat() <= r['start'] < (peak+2*step).isoformat() else r
                    for r in demand]
                scenario = inputs
                if change == 'missing_price':
                    scenario = {**inputs, 'battery_switch_windows': [
                        PlannerWindow(w.start, w.end, w.price, w.start != charge) for w in prices]}
                result = c._apply_exceptional_reserve(result, scenario, now, midnight)
                if change:
                    self.assertIs(result.planned_battery_mode_windows, plan)
                else:
                    self.assertEqual([(w['start'], w['end']) for w in result.planned_battery_mode_windows
                                      if w.get('dynamic_reserve')],
                                     [(peak.isoformat(), (peak+2*step).isoformat())])
                    self.assertEqual({w['mode'] for w in result.planned_battery_mode_windows},
                                     {'accu_uit', 'ontladen'})
                    self.assertEqual(result.planned_battery_mode_schedule[-1],
                                     {'at': (peak+2*step).isoformat(), 'mode': 'accu_uit'})

        # Replay the publication path with the observed shape of the admitted
        # plan. The controlled demand above is not a recorded forecast.
        _, _, result = self.replay(c, now=now, soc=66)
        c._exceptional_reserve_day = now.date()
        result.estimated_hourly_home_demand = demand
        result.planned_battery_mode_windows = baseline
        result.planned_grid_charge_windows = [{**baseline[1], 'usable_hours': .5}]
        result.battery_charge_hours_needed_until_sunset = .5
        result.battery_charge_hours_needed_total = .5
        result.grid_charge_needed_until_sunset_kwh = 1.5
        result.next_charge_opportunity_start = charge.isoformat()
        c._bounded_grid_window = (charge, charge+2*step)
        c._bounded_grid_prefill_floor_kwh = 4.
        c._published_battery_recipe = ('partial_overnight_refill',)
        with patch.object(module.dt_util, 'now', return_value=now), patch.object(
            c, '_build_plan_for_horizon', return_value=result
        ), patch.object(c, '_estimate_unknown_price_plan', return_value=[]) as outlook:
            result = c._build_plan(planner_kind='battery', battery_soc_percent=66,
                                   all_windows=prices, export_windows=prices,
                                   all_export_windows=prices, **inputs)
        self.assertEqual(result.planned_grid_charge_windows, [])
        self.assertEqual(result.battery_charge_hours_needed_until_sunset, 0.)
        self.assertEqual(result.battery_charge_hours_needed_total, 0.)
        self.assertEqual(result.grid_charge_needed_until_sunset_kwh, 0.)
        self.assertIsNone(c._bounded_grid_window)
        self.assertIsNone(c._bounded_grid_prefill_floor_kwh)
        self.assertIsNone(c._published_battery_recipe)
        self.assertIsNone(result.next_charge_opportunity_start)
        self.assertEqual(outlook.call_args.kwargs['preview_start'], midnight)
        self.assertTrue(any(w.get('dynamic_reserve') for w in result.planned_battery_mode_windows))
        self.assertFalse(any(w['mode'] == 'laden_van_net' for w in result.planned_battery_mode_windows))

    def test_expensive_day_can_publish_full_night_refill_and_reserved_discharge(self):
        from test_battery_energy_accounting import coordinator, energy_trace

        c = coordinator()
        now = self.now.replace(hour=16, minute=15)
        peak = now.replace(minute=45)
        night = (now + timedelta(days=1)).replace(hour=3, minute=0)
        discharge = night.replace(hour=17)
        end = discharge + timedelta(hours=2)
        step = timedelta(minutes=15)

        def scenario(charge_price, cheap_slots=16, cheap_start=night, known_until=end):
            rows = []
            demand = []
            for i in range((end-now)//step):
                t = now + i*step
                times = dict(start=t.isoformat(), end=(t+step).isoformat())
                price = (.99 if t == peak-step else 1.012 if t == peak else
                         charge_price if cheap_start <= t < cheap_start+cheap_slots*step else
                         .551 if discharge <= t else .48)
                rows.append(dict(times, price=price, price_known=t < known_until))
                demand.append(dict(times, estimated_kwh=.75 if peak-step <= t < peak+step
                                   or discharge <= t else 0.))
            return dict(upcoming_energy_price_windows=rows, estimated_hourly_home_demand=demand,
                        estimated_hourly_solar_forecast=[])

        data = scenario(.20)

        def replay(at, soc, data=data):
            from test_battery_energy_accounting import replay_full_plan

            return replay_full_plan(timestamp=at.isoformat(), fixture_data=data, soc=soc,
                                    discharging=True, reserve=60, profit=.10, tax_deduction=2.,
                                    isolated_cycles=True, instance=c)

        c._exceptional_reserve_day = now.date()
        _, slots, result = replay(now, 60)
        windows = result.planned_battery_mode_windows
        self.assertTrue(any(w.get('dynamic_reserve') and w['start'] <= peak.isoformat() < w['end']
                            for w in windows))
        grid = next(w for w in windows if w['mode'] == 'laden_van_net')
        self.assertEqual(result.planned_grid_charge_windows[0]['start'], grid['start'])
        self.assertEqual(result.next_charge_opportunity_start, grid['start'])
        self.assertAlmostEqual(result.grid_charge_needed_until_sunset_kwh, 5.5, places=2)
        trace = energy_trace(now, slots, windows, initial=6.)
        self.assertAlmostEqual(max(e for _, e, _ in trace), 10., places=2)
        self.assertAlmostEqual(trace[-1][1], 6., places=2)
        self.assertGreaterEqual(min(e for _, e, _ in trace), 2.)
        self.assertFalse(any('naar_net' in w['mode'] for w in windows))
        self.assertEqual(result.planned_battery_mode_schedule[-1]['mode'], 'accu_uit')

        _, _, refreshed = replay(peak + timedelta(minutes=5), 52)
        self.assertTrue(any(w.get('dynamic_reserve') for w in refreshed.planned_battery_mode_windows),
                        (refreshed.battery_planner_engine_reason, refreshed.planned_battery_mode_windows,
                         c._battery_block_timing, c._has_grid_fill_latch()))
        _, _, before_midnight = replay(peak + timedelta(minutes=45), 45)
        self.assertTrue(any(w.get('reserve_followup') and w['mode'] == 'laden_van_net'
                            for w in before_midnight.planned_battery_mode_windows))
        c._exceptional_reserve_day = None  # The old exception no longer applies after midnight.
        _, _, overnight = replay(night.replace(hour=0, minute=10), 45)
        self.assertTrue(any(w.get('reserve_followup') and w['mode'] == 'laden_van_net'
                            for w in overnight.planned_battery_mode_windows))
        _, _, charging = replay(night + timedelta(minutes=45), 65)
        self.assertEqual(charging.battery_strategy, 'laden_van_net')
        self.assertTrue(any(w.get('reserve_followup') and w['mode'] == 'laden_van_net'
                            for w in charging.planned_battery_mode_windows))
        _, _, after_charge = replay(night.replace(hour=8), 100)
        self.assertTrue(any(w.get('reserve_followup') and w['mode'] == 'ontladen'
                            for w in after_charge.planned_battery_mode_windows))
        _, _, after_discharge = replay(discharge + timedelta(hours=1, minutes=20), 60)
        self.assertFalse(any(w.get('reserve_followup') for w in after_discharge.planned_battery_mode_windows))

        c = coordinator()
        c._exceptional_reserve_day = now.date()
        early_night = now.replace(hour=22, minute=45)
        early_data = scenario(.20, cheap_start=early_night)
        _, _, early = replay(now, 60, early_data)
        self.assertEqual(early.planned_grid_charge_windows[0]['start'], early_night.isoformat())
        _, _, across_midnight = replay(night.replace(hour=0, minute=5), 85, early_data)
        self.assertTrue(any(w.get('reserve_followup') and w['mode'] == 'laden_van_net'
                            for w in across_midnight.planned_battery_mode_windows))

        c = coordinator()
        c._exceptional_reserve_day = now.date()
        _, _, unknown = replay(now, 60, scenario(.20, cheap_start=early_night, known_until=night.replace(hour=0)))
        self.assertTrue(any(w.get('dynamic_reserve') for w in unknown.planned_battery_mode_windows))
        self.assertFalse(any(w.get('reserve_followup') for w in unknown.planned_battery_mode_windows))

        for charge_price, cheap_slots in ((.389, 2), (.10, 0), (.52, 16)):
            with self.subTest(charge_price=charge_price, cheap_slots=cheap_slots):
                c = coordinator()
                c._exceptional_reserve_day = now.date()
                _, _, rejected = replay(now, 60, scenario(charge_price, cheap_slots))
                self.assertTrue(any(w.get('dynamic_reserve') for w in rejected.planned_battery_mode_windows))
                self.assertFalse(any(w.get('reserve_followup') for w in rejected.planned_battery_mode_windows))

    def test_peak_after_pause_is_independent_of_tariff_split(self):
        from custom_components.smart_energy_planner.battery_optimizer import dynamic_reserve_windows
        now = self.now.replace(hour=10, minute=0)

        def at(m):
            return now + timedelta(minutes=m)

        tariffs = [SimpleNamespace(end=at(15*i), price=p, price_known=True)
                   for i, p in enumerate((.61, .12, .60, .12, .12), 1)]
        for split in (False, True):
            with self.subTest(split=split):
                spans = [(0, 15, .61), (15, 30, .12)]
                spans += [(30, 45, .60), (45, 60, .60)] if split else [(30, 60, .60)]
                slots = [dict(start=at(a), end=at(b), hours=(b-a)/60,
                              import_price=p, export_price=0., solar_kwh=0.,
                              demand_kwh=(b-a)/60, net_solar_kwh=-(b-a)/60)
                         for a, b, p in spans]
                plan = dynamic_reserve_windows(
                    slots, [], import_tariffs=tariffs, now=now, initial=.5, reserve=6.,
                    capacity=10., max_charge=1., max_discharge=1., minimum_profit=.02,
                    timing=(None, now), cutoff=at(60), exceptional_day=True)
                self.assertEqual([(w['start'], w['end']) for w in plan if w['mode'] == 'ontladen'],
                                 [(at(a).isoformat(), at(b).isoformat()) for a, b in ((0, 15), (45, 60))])

    def test_followup_grid_can_start_at_pause_expiry_within_quarter(self):
        from custom_components.smart_energy_planner.battery_optimizer import (
            evaluate_battery_plan, reserve_followup_windows,
        )

        now = self.now.replace(hour=21, minute=15)
        night = (now + timedelta(days=1)).replace(hour=0, minute=0)
        step = timedelta(minutes=15)
        peak = [dict(start=now, end=now+timedelta(minutes=35), mode='ontladen', dynamic_reserve=True)]
        slots = []
        start = now
        while start < night + timedelta(hours=9):
            load = .75 if start < now+3*step or 7 <= start.hour < 9 else 0.
            price = (.99 if start < now+3*step else .20 if start < night+timedelta(hours=1, minutes=45)
                     else .65 if 7 <= start.hour < 9 else .60)
            slots.append(dict(start=start, end=start+step, hours=.25, import_price=price,
                              export_price=0., solar_kwh=0., demand_kwh=load, net_solar_kwh=-load))
            start += step
        settings = dict(now=now, capacity=10.25, max_charge=3., max_discharge=3.)
        plan = reserve_followup_windows(slots, [], peak, night=night, initial=1.75, reserve=6.,
                                        minimum_profit=.10, timing=(None, now), **settings)
        self.assertIsNotNone(plan)
        suffix = [w for w in plan if w.get('reserve_followup')]
        self.assertEqual(suffix[0]['start'], (now + timedelta(minutes=65)).isoformat())
        self.assertEqual(suffix[0]['end'], (night + timedelta(hours=1, minutes=45)).isoformat())
        for factor in (1., .75):
            score = evaluate_battery_plan(slots, suffix, initial=0., discharge_floor=6.,
                                          bounded_grid_fill=True, allow_export=False,
                                          solar_factor=factor, **settings)
            self.assertTrue(score.completed_grid_fill)
            self.assertAlmostEqual(score.cost, -.7125)

    def test_followup_can_resume_at_pause_expiry_within_quarter(self):
        from custom_components.smart_energy_planner.battery_optimizer import (
            evaluate_battery_plan, reserve_followup_windows,
        )

        now = self.now.replace(hour=16, minute=45)
        night = (now + timedelta(days=1)).replace(hour=0, minute=0)
        step = timedelta(minutes=15)
        peak = [dict(start=now, end=now+2*step, mode='ontladen', dynamic_reserve=True)]
        slots = []
        start = now
        while start < night + timedelta(hours=8):
            load = .75 if start < now+2*step or start.hour == 7 else 0.
            price = .20 if 5 <= start.hour < 7 else .65 if start.hour == 7 else .60
            slots.append(dict(start=start, end=start+step, hours=.25, import_price=price,
                              export_price=0., solar_kwh=0., demand_kwh=load, net_solar_kwh=-load))
            start += step
        settings = dict(now=now, capacity=10., max_charge=3., max_discharge=3.)
        plan = reserve_followup_windows(slots, [], peak, night=night, initial=6., reserve=6.,
                                        minimum_profit=.10, timing=(None, now), **settings)
        self.assertIsNotNone(plan)
        suffix = [w for w in plan if w.get('reserve_followup')]
        home = next(w for w in suffix if w['mode'] == 'ontladen')
        self.assertEqual(home['start'], (night + timedelta(hours=7, minutes=20)).isoformat())
        for factor in (1., .75):
            score = evaluate_battery_plan(slots, suffix, initial=4.5, discharge_floor=6.,
                                          bounded_grid_fill=True, allow_export=False,
                                          solar_factor=factor, **settings)
            self.assertTrue(score.completed_grid_fill)
            self.assertAlmostEqual(score.cost, -.20)

    def test_followup_prefers_reaching_reserve_over_higher_savings_from_partial_discharge(self):
        from custom_components.smart_energy_planner.battery_optimizer import (
            evaluate_battery_plan, reserve_followup_windows,
        )

        now = self.now.replace(hour=16, minute=45)
        night = (now + timedelta(days=1)).replace(hour=0, minute=0)
        fill, full, partial = (night + timedelta(hours=h) for h in (3, 17, 21))
        step = timedelta(minutes=15)

        def slot(start, price, load=0.):
            return dict(start=start, end=start+step, hours=.25, import_price=price,
                        export_price=0., solar_kwh=0., demand_kwh=load, net_solar_kwh=-load)

        peak = [dict(start=now, end=now+2*step, mode='ontladen', dynamic_reserve=True)]
        settings = dict(now=now, initial=6., reserve=6., capacity=10., max_charge=3.,
                        max_discharge=3., minimum_profit=.10, timing=(None, now))
        partial_slots = [slot(partial+i*step, 2., .75) for i in range(2)]
        full_slots = [slot(full+i*step, .55, .75) for i in range(6)]
        start = [slot(now, 1.012, .75), slot(now+step, .99, .75),
                 *[slot(fill+i*step, .20) for i in range(8)]]
        for outlets, expected_start, expected_end in (
                (partial_slots, partial, 8.5), (full_slots + partial_slots, full, 6.)):
            with self.subTest(expected_end=expected_end):
                slots = start + outlets
                plan = reserve_followup_windows(slots, [], peak, night=night, **settings)
                self.assertIsNotNone(plan)
                home = next(w for w in plan if w['mode'] == 'ontladen' and w.get('reserve_followup'))
                self.assertEqual(home['start'], expected_start.isoformat())
                suffix = [w for w in plan if w.get('reserve_followup')]
                for factor in (1., .75):
                    score = evaluate_battery_plan(slots, suffix, now=now, initial=4.5,
                                                  capacity=10., max_charge=3., max_discharge=3.,
                                                  discharge_floor=6., bounded_grid_fill=True,
                                                  allow_export=False, solar_factor=factor)
                    self.assertTrue(score.completed_grid_fill)
                    self.assertAlmostEqual(score.end, expected_end)
                    self.assertLess(score.cost, 0.)

    def reserve_followup_scenario(self, *, peak_hour=16, early_fill=False, late_home=False,
                                  exceptional=True, publish_earlier_fill=False):
        from test_battery_energy_accounting import coordinator, replay_full_plan

        now = self.now.replace(hour=peak_hour, minute=15)
        peak = now.replace(minute=30)
        day = (now + timedelta(days=1)).replace(hour=0, minute=0)
        fill = now.replace(hour=22, minute=0) if early_fill else day.replace(hour=3)
        home = day.replace(hour=22 if late_home else 17)
        step = timedelta(minutes=15)
        end = home + timedelta(hours=2)
        prices, demand = [], []
        start = fill-timedelta(minutes=15) if publish_earlier_fill else now
        for i in range((end-start)//step):
            at = start + i*step
            times = dict(start=at.isoformat(), end=(at+step).isoformat())
            peak_load = peak <= at < peak+2*step
            evening = day.replace(hour=17) <= at < day.replace(hour=19)
            if peak_load:
                price = .99 if at == peak else 1.012
            elif publish_earlier_fill and fill <= at < peak:
                price = -1.
            elif fill <= at < fill+16*step:
                price = .20
            elif at >= home:
                price = 1.50 if late_home else .551
            else:
                price = .551 if evening else .48
            prices.append(dict(times, price=price, price_known=True))
            demand.append(dict(times, estimated_kwh=.75 if peak_load or evening or at >= home else 0.))
        data = dict(upcoming_energy_price_windows=prices, estimated_hourly_home_demand=demand,
                    estimated_hourly_solar_forecast=[])
        c = coordinator()
        if exceptional and not publish_earlier_fill:
            c._exceptional_reserve_day = now.date()

        def replay(at, soc):
            if publish_earlier_fill and at >= now:
                c._exceptional_reserve_day = now.date()
            return replay_full_plan(timestamp=at.isoformat(), fixture_data=data, soc=soc,
                                    discharging=True, reserve=60, profit=.10, tax_deduction=2.,
                                    isolated_cycles=True, instance=c)

        return now, peak, day, fill, home, replay

    def assert_followup_home(self, result, home):
        self.assertEqual([(w['start'], w['end']) for w in result.planned_battery_mode_windows
                          if w.get('reserve_followup') and w['mode'] == 'ontladen'],
                         [(home.isoformat(), (home+timedelta(minutes=80)).isoformat())],
                         result.planned_battery_mode_windows)
        self.assertEqual({w.get('reserve_followup_date') for w in result.planned_battery_mode_windows
                          if w.get('reserve_followup')}, {home.date().isoformat()})

    def test_completed_evening_fill_keeps_pending_home_before_and_after_midnight(self):
        now, _, day, fill, home, replay = self.reserve_followup_scenario(early_fill=True)
        _, _, initial = replay(now, 60)
        self.assertEqual([(w['start'], w['end']) for w in initial.planned_battery_mode_windows
                          if w.get('reserve_followup') and w['mode'] == 'laden_van_net'],
                         [(fill.isoformat(), (fill+timedelta(minutes=110)).isoformat())])
        self.assert_followup_home(initial, home)
        replay(fill-timedelta(minutes=5), 45)
        replay(fill+timedelta(minutes=105), 97.5)
        for at in (day-timedelta(minutes=5), day+timedelta(minutes=5)):
            with self.subTest(at=at):
                _, _, refreshed = replay(at, 100)
                self.assert_followup_home(refreshed, home)
                self.assertFalse(any(w['mode'] == 'laden_van_net'
                                     for w in refreshed.planned_battery_mode_windows))

    def test_peak_after_22_can_precede_later_full_refill(self):
        from custom_components.smart_energy_planner.battery_optimizer import evaluate_battery_plan
        from test_battery_energy_accounting import energy_trace

        now, peak, _, fill, home, replay = self.reserve_followup_scenario(peak_hour=22)
        _, slots, result = replay(now, 60)
        windows = result.planned_battery_mode_windows
        self.assertEqual([(w['start'], w['end']) for w in windows if w.get('dynamic_reserve')],
                         [(peak.isoformat(), (peak+timedelta(minutes=30)).isoformat())])
        self.assertEqual([(w['start'], w['end']) for w in windows
                          if w.get('reserve_followup') and w['mode'] == 'laden_van_net'],
                         [(fill.isoformat(), (fill+timedelta(minutes=110)).isoformat())])
        self.assert_followup_home(result, home)
        trace = energy_trace(now, slots, windows, initial=6.)
        self.assertAlmostEqual(min(e for _, e, _ in trace), 4.5)
        self.assertAlmostEqual(max(e for _, e, _ in trace), 10.)
        self.assertAlmostEqual(trace[-1][1], 6.)
        _, _, _, _, _, replay_baseline = self.reserve_followup_scenario(peak_hour=22, exceptional=False)
        _, _, baseline = replay_baseline(now, 60)
        for solar in (1., .75):
            settings = dict(now=now, capacity=10., max_charge=3., max_discharge=3., solar_factor=solar)
            peak_only = [w for w in windows if w.get('dynamic_reserve')]
            suffix = [w for w in windows if w.get('reserve_followup')]
            before = evaluate_battery_plan(slots, baseline.planned_battery_mode_windows, initial=6.,
                                           discharge_floor=6., bounded_grid_fill=True, **settings)
            peak_score = evaluate_battery_plan(slots, peak_only, initial=6., **settings)
            fill_score = evaluate_battery_plan(slots, suffix, initial=peak_score.end,
                                               discharge_floor=6., bounded_grid_fill=True, **settings)
            self.assertAlmostEqual(before.cost, -1.404)
            self.assertAlmostEqual(fill_score.cost, -1.104)
            self.assertAlmostEqual(peak_score.cost + fill_score.cost, -2.6055)

    def test_late_peak_does_not_interrupt_published_earlier_grid_fill(self):
        now, _, _, fill, _, replay = self.reserve_followup_scenario(
            peak_hour=22, early_fill=True, publish_earlier_fill=True)
        _, _, baseline = replay(fill-timedelta(minutes=5), 60)
        first_fill = next(w for w in baseline.planned_battery_mode_windows if w['mode'] == 'laden_van_net')
        self.assertEqual(first_fill['start'], fill.isoformat())
        self.assertGreater(first_fill['end'], now.isoformat())
        _, _, refreshed = replay(now, 67.5)
        self.assertEqual(refreshed.battery_strategy, 'laden_van_net')
        self.assertFalse(any(w.get('dynamic_reserve') for w in refreshed.planned_battery_mode_windows))

    def test_better_carried_home_survives_regenerated_earlier_home(self):
        now, _, day, fill, home, replay = self.reserve_followup_scenario(late_home=True)
        _, _, initial = replay(now, 60)
        self.assert_followup_home(initial, home)
        _, _, overnight = replay(day+timedelta(minutes=10), 45)
        self.assert_followup_home(overnight, home)
        self.assertEqual([w['start'] for w in overnight.planned_battery_mode_windows
                          if w['mode'] == 'laden_van_net'], [fill.isoformat()])
        _, _, after_fill = replay(day.replace(hour=8), 100)
        self.assert_followup_home(after_fill, home)
        self.assertFalse(any(w['mode'] == 'laden_van_net'
                             for w in after_fill.planned_battery_mode_windows))

    def replay_carried_followup(self, *, hour=8, minute=0, home_hour=17, soc=100,
                                cost=.20, load=3., baseline_export=False, restore=False):
        from test_battery_energy_accounting import PlannerWindow, coordinator, replay_full_plan
        from custom_components.smart_energy_planner import coordinator as module
        import json

        night = (self.now + timedelta(days=1)).replace(hour=0)
        now = night.replace(hour=hour, minute=minute)
        home = night.replace(hour=home_hour)
        step = timedelta(minutes=15)
        end = home + timedelta(hours=2)

        def window(start, finish, mode, price, **fields):
            return dict(start=start.isoformat(), end=finish.isoformat(), mode=mode, price=price, **fields)

        prices = []
        demand = []
        for i in range((end-now)//step):
            t = now + i*step
            prices.append(PlannerWindow(t, t+step, .551 if t >= home else .20))
            demand.append(dict(start=t.isoformat(), end=(t+step).isoformat(),
                               estimated_kwh=load/4 if t >= home else 0.))
        c = coordinator()
        _, slots, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=dict(
            upcoming_energy_price_windows=[window(w.start, w.end, 'accu_uit', w.price, price_known=True)
                                           for w in prices],
            estimated_hourly_home_demand=demand, estimated_hourly_solar_forecast=[]),
            soc=soc, discharging=True, reserve=60, profit=.10, tax_deduction=2., isolated_cycles=True, instance=c)
        charge = night.replace(hour=3)
        prior = [window(charge, night.replace(hour=4, minute=15), 'laden_van_net', .20, reserve_followup=True),
                 window(home, end, 'ontladen', .551, reserve_followup=True)]
        c._battery_block_timing = dict(windows=prior)
        if restore:
            c._battery_block_timing = json.loads(json.dumps(c._battery_block_timing))
        c._battery_grid_charge_price = cost
        result.planned_battery_mode_windows = ([window(now, now+2*step, 'ontladen_naar_net', .20)]
                                               if baseline_export else [])
        result.planned_battery_mode_schedule = []
        result.planned_grid_charge_windows = []
        result.estimated_hourly_home_demand = demand
        with patch.object(module.dt_util, 'now', return_value=now), patch.object(
            c, '_build_plan_for_horizon', return_value=result
        ), patch.object(c, '_estimate_unknown_price_plan', return_value=[]):
            result = c._build_plan(planner_kind='battery', battery_soc_percent=soc,
                                   all_windows=prices, export_windows=prices, all_export_windows=prices,
                                   battery_switch_windows=prices, all_solar_windows=[])
        return now, home, slots, result

    def test_carried_followup_does_not_replace_unrelated_export(self):
        now, _, _, result = self.replay_carried_followup(baseline_export=True)
        self.assertEqual([(w['start'], w['end'], w['mode']) for w in result.planned_battery_mode_windows],
                         [(now.isoformat(), (now + timedelta(minutes=30)).isoformat(), 'ontladen_naar_net')])

    def test_late_carried_home_keeps_its_delivery_day(self):
        _, home, _, result = self.replay_carried_followup(home_hour=22, restore=True)
        self.assertEqual([(w['start'], w['end']) for w in result.planned_battery_mode_windows
                          if w.get('reserve_followup') and w['mode'] == 'ontladen'],
                         [(home.isoformat(), (home + timedelta(minutes=80)).isoformat())])

    def test_active_carried_fill_checks_historical_acquisition_price(self):
        _, _, _, result = self.replay_carried_followup(hour=3, minute=45, soc=90, cost=.60)
        self.assertFalse(any(w['mode'] == 'laden_van_net' for w in result.planned_battery_mode_windows))
        _, _, _, profitable = self.replay_carried_followup(hour=3, minute=45, soc=90, cost=.20)
        self.assertEqual(profitable.battery_strategy, 'laden_van_net')

    def test_carried_home_integrates_actual_demand_to_reserve(self):
        from test_battery_energy_accounting import energy_trace

        now, home, slots, result = self.replay_carried_followup(load=2.)
        self.assertEqual([(w['start'], w['end']) for w in result.planned_battery_mode_windows
                          if w.get('reserve_followup') and w['mode'] == 'ontladen'],
                         [(home.isoformat(), (home + timedelta(hours=2)).isoformat())])
        trace = energy_trace(now, slots, result.planned_battery_mode_windows, initial=10.)
        self.assertAlmostEqual(trace[-1][1], 6.)
        self.assertGreaterEqual(min(energy for _, energy, _ in trace), 6.)

    def test_exact_threshold_and_invalid_reference(self):
        self.assertTrue(reserve_price_gate(.75, .50, 50))
        self.assertFalse(reserve_price_gate(.74999, .50, 50))
        self.assertFalse(reserve_price_gate(.75, .50, 51))
        for week in (None, 0, -.50, float("nan")):
            self.assertFalse(reserve_price_gate(.75, week, 50))

    def test_full_day_with_one_spike_does_not_pass(self):
        def day(price):
            return complete_daily_import_price(self.tariffs(self.now, [price]*95 + [1.012]), self.now)
        self.assertFalse(reserve_price_gate(day(.50), .50, 50))
        self.assertTrue(reserve_price_gate(day(.75), .50, 50))
        self.assertIsNone(complete_daily_import_price(self.tariffs(self.now, [.75]*95 + [None]), self.now))

    def test_timestamped_tariffs_require_exact_coverage(self):
        raw = self.tariffs(self.now, [.75]*96)['raw_today']
        self.assertAlmostEqual(complete_daily_import_price({'raw_today': raw}, self.now), .75)
        self.assertIsNone(complete_daily_import_price({'raw_today': raw[:30] + raw[31:]}, self.now))
        self.assertIsNone(complete_daily_import_price({'raw_today': raw + raw[:1]}, self.now))

    def test_daily_tariff_overflow_fails_closed(self):
        for prices in ([10**400] + [.75]*95, [1e308]*96, [1e305]*96):
            with self.subTest(price=prices[0]):
                self.assertIsNone(complete_daily_import_price(self.tariffs(self.now, prices), self.now))

    def test_calendar_week_excludes_today_and_rejects_missing_or_stale_days(self):
        states = [SimpleNamespace(last_updated=day, attributes=self.tariffs(day, [.40 + .01*i]*96))
                  for i in range(8) for day in [self.now-timedelta(days=i)]]
        self.assertAlmostEqual(historical_import_price(states, self.now), .44)
        self.assertIsNone(historical_import_price(states[:-1], self.now))
        missing = states[-1].last_updated
        for stale in ({'today': [.35]*96}, self.tariffs(missing-timedelta(days=1), [.35]*96)):
            self.assertIsNone(historical_import_price(
                [*states[:-1], SimpleNamespace(last_updated=missing, attributes=stale)], self.now))

    def test_recorder_can_supply_a_full_week_without_raw_attributes(self):
        from custom_components.smart_energy_planner.price_helpers import (
            quarter_hour_state_matches_tariff,
        )

        start = (self.now.replace(hour=0) - timedelta(days=7)).astimezone(UTC)
        step = timedelta(minutes=15)
        timestamps = [start + i * step for i in range(7 * 96)]
        samples = [SimpleNamespace(last_updated=t + timedelta(seconds=1),
                                   state='0.45', attributes={}) for t in timestamps]
        # A subsequent update shortly after the boundary supersedes a transient one.
        first = SimpleNamespace(last_updated=start + timedelta(seconds=3),
                                state='0.50', attributes={})
        late = SimpleNamespace(last_updated=start + timedelta(seconds=11),
                               state='0.99', attributes={})
        self.assertAlmostEqual(historical_import_price([late, first, *samples], self.now,
                                                       from_quarter_states=True),
                               .45 + .05 / len(samples))
        self.assertIsNone(historical_import_price(samples, self.now))
        self.assertIsNone(historical_import_price(samples[1:], self.now, from_quarter_states=True))
        self.assertIsNone(historical_import_price(samples[:-1] + [SimpleNamespace(
            last_updated=timestamps[-1], state='unavailable', attributes={})], self.now,
            from_quarter_states=True))
        for value in (10**400, '1e308'):
            with self.subTest(fallback_value=value):
                overflow = [SimpleNamespace(last_updated=s.last_updated, state=value, attributes={})
                            for s in samples]
                self.assertIsNone(historical_import_price(overflow, self.now, from_quarter_states=True))
        attributes = self.tariffs(self.now, [.75]*96)
        self.assertTrue(quarter_hour_state_matches_tariff(attributes, self.now, '0.75'))
        self.assertFalse(quarter_hour_state_matches_tariff(attributes, self.now, '75'))
        self.assertFalse(quarter_hour_state_matches_tariff(attributes, self.now, 'unavailable'))
        self.assertFalse(quarter_hour_state_matches_tariff(attributes, self.now, 10**400))
        self.assertFalse(quarter_hour_state_matches_tariff(
            self.tariffs(self.now, [.75]*24, 60), self.now, '0.75'))

    def test_repeated_fall_back_hour_is_weighted_by_elapsed_time(self):
        now = datetime(2026, 10, 25, 16, tzinfo=self.now.tzinfo)
        prices = [1.]*25
        prices[3] = 2.
        self.assertAlmostEqual(complete_daily_import_price(self.tariffs(now, prices, 60), now), 26/25)
        self.assertIsNone(complete_daily_import_price(self.tariffs(now, prices[:24], 60), now))

    def test_recorder_query_includes_exact_oldest_midnight(self):
        from test_battery_energy_accounting import coordinator
        from custom_components.smart_energy_planner import coordinator as module

        c = coordinator()
        c.hass = object()
        end = self.now.replace(hour=0).astimezone(UTC)
        start = end - timedelta(days=7)
        samples = [SimpleNamespace(last_updated=start + i * timedelta(minutes=15),
                                   state='0.45', attributes={}) for i in range(-1, 7 * 96)]

        def recorder_history(hass, lower, upper, entities, **kwargs):
            self.assertFalse(kwargs['include_start_time_state'])
            return {entities[0]: [s for s in samples if lower < s.last_updated < upper]}

        async def execute(load):
            return load()

        with patch.object(module, 'get_recorder_instance', return_value=SimpleNamespace(
                async_add_executor_job=execute)), patch.object(
                    module.history, 'get_significant_states', side_effect=recorder_history, create=True):
            value = asyncio.run(c._async_reserve_week_price('sensor.price', self.now,
                                                            from_quarter_states=True))
        self.assertAlmostEqual(value, .45)

    def test_schedule_stops_in_repeated_hour(self):
        from test_battery_energy_accounting import PlannerWindow, coordinator

        c = coordinator()
        self.now = datetime(2026, 10, 25, 2, 0, tzinfo=self.now.tzinfo)
        _, slots, result = self.replay(c, prices=(.25, .25, .25, 1., 1., .25))
        # Replay the baseline on an absolute timeline; test the reserve
        # publication boundary with the real local clock and its repeated hour.
        prices = [PlannerWindow(s['start'], s['end'], s['import_price'], s['price_known'])
                  for s in slots]
        result = c._apply_exceptional_reserve(
            result, {'battery_switch_windows': prices, 'all_solar_windows': []},
            self.now, self.now.replace(hour=0) + timedelta(days=1),
        )
        self.assertIn({'at': '2026-10-25T02:45:00+02:00', 'mode': 'ontladen'},
                      result.planned_battery_mode_schedule)
        self.assertIn({'at': '2026-10-25T02:15:00+01:00', 'mode': 'accu_uit'},
                      result.planned_battery_mode_schedule)
        times = [datetime.fromisoformat(w['at']).astimezone(UTC) for w in result.planned_battery_mode_schedule]
        self.assertEqual(times, sorted(times))

    def test_reserve_overlay_accepts_local_zoneinfo_across_repeated_hour(self):
        from test_battery_energy_accounting import PlannerWindow, coordinator
        from custom_components.smart_energy_planner.battery_models import SolarWindow

        c = coordinator()
        self.now = datetime(2026, 10, 25, 2, 0, tzinfo=self.now.tzinfo)
        _, slots, result = self.replay(c, prices=(.25, .25, .25, 1., 1., .25))
        zone = self.now.tzinfo
        prices = [PlannerWindow(s['start'].astimezone(zone), s['end'].astimezone(zone),
                                s['import_price'], s['price_known']) for s in slots]
        self.assertGreater(prices[3].start, prices[3].end)  # Wall clock, not elapsed time.
        result.estimated_hourly_home_demand = [
            dict(start=w.start, end=w.end, estimated_kwh=.75) for w in prices]
        solar = [SolarWindow(prices[3].start, prices[4].end, .1, None, None)]
        c._apply_exceptional_reserve(result, {'battery_switch_windows': prices, 'all_solar_windows': solar},
                                     self.now, self.now.replace(hour=0) + timedelta(days=1))
        self.assertEqual(result.planned_battery_mode_schedule, [
            {'at': self.now.isoformat(), 'mode': 'accu_uit'},
            {'at': '2026-10-25T02:45:00+02:00', 'mode': 'ontladen'},
            {'at': '2026-10-25T02:15:00+01:00', 'mode': 'accu_uit'},
        ])

    def test_forecast_slot_splits_do_not_change_median_tariff(self):
        from test_battery_energy_accounting import PlannerWindow, coordinator

        now = self.now.astimezone(UTC)
        edges = [now + timedelta(minutes=m) for m in (0, 30, 60, 90)]
        prices = [PlannerWindow(start, end, price)
                  for start, end, price in zip(edges, edges[1:], (.25, 1., .25))]
        for splits in ((0, 30, 60, 90), (0, 30, 40, 50, 60, 90)):
            with self.subTest(splits=splits):
                c = coordinator()
                _, _, result = self.replay(c, soc=35)
                result.estimated_hourly_home_demand = [
                    dict(start=(now + timedelta(minutes=a)).isoformat(),
                         end=(now + timedelta(minutes=b)).isoformat(), estimated_kwh=(b-a)*.05)
                    for a, b in zip(splits, splits[1:])]
                c._apply_exceptional_reserve(result, {'battery_switch_windows': prices, 'all_solar_windows': []},
                                             now, edges[-1])
                self.assertEqual(result.planned_battery_mode_schedule, [
                    {'at': now.isoformat(), 'mode': 'accu_uit'},
                    {'at': edges[1].isoformat(), 'mode': 'ontladen'},
                    {'at': edges[2].isoformat(), 'mode': 'accu_uit'},
                ])
                window = next(w for w in result.planned_battery_mode_windows if w.get('dynamic_reserve'))
                self.assertAlmostEqual(window['reserve_price_threshold'], .35)

    def test_refresh_retains_the_whole_published_discharge_run(self):
        from test_battery_energy_accounting import coordinator

        prices = (.25, .25, 1., 1., 1., 1., .25, .25, .25, .25, .25, .25)
        start = self.now + timedelta(minutes=30)
        refresh = self.now + timedelta(minutes=35)
        end = self.now + timedelta(minutes=90)

        for soc, tail_price, next_price, no_deficit, expected in (
            (48, 1., .25, (), 'ontladen'),
            (48, 1., 1., (), 'ontladen'),
            (40, 1., .25, (), 'accu_uit'),
            (48, .30, .25, (), 'accu_uit'),
            (48, None, .25, (), 'accu_uit'),
            (48, 1., .25, (5,), 'accu_uit'),
        ):
            with self.subTest(soc=soc, tail_price=tail_price, next_price=next_price,
                              no_deficit=no_deficit):
                c = coordinator()
                c._exceptional_reserve_day = self.now.date()
                _, _, first = self.replay(c, soc=50, prices=prices)
                self.assertIn({'at': start.astimezone(UTC).isoformat(), 'mode': 'ontladen'},
                              first.planned_battery_mode_schedule)
                self.assertIn({'at': end.astimezone(UTC).isoformat(), 'mode': 'accu_uit'},
                              first.planned_battery_mode_schedule)
                _, _, second = self.replay(c, now=refresh, soc=soc, no_deficit=no_deficit,
                                           prices=(*prices[:5], tail_price, next_price, *prices[7:]))
                self.assertEqual(second.battery_strategy, expected)
                if expected == 'ontladen':
                    self.assertEqual(second.planned_battery_mode_schedule,
                                     [{'at': refresh.astimezone(UTC).isoformat(), 'mode': expected},
                                      {'at': end.astimezone(UTC).isoformat(), 'mode': 'accu_uit'}])
                else:
                    self.assertFalse(any(w['mode'] == 'ontladen'
                                         for w in second.planned_battery_mode_windows))

    def test_running_block_stops_if_remaining_prices_no_longer_clear_median(self):
        from test_battery_energy_accounting import coordinator

        c = coordinator()
        c._exceptional_reserve_day = self.now.date()
        prices = (.25, .25, .25, .25, 1., 1.)
        _, _, first = self.replay(c, prices=prices)
        self.assertTrue(any(w.get('dynamic_reserve') for w in first.planned_battery_mode_windows))
        _, _, second = self.replay(c, now=self.now+timedelta(minutes=65), soc=34, prices=prices)
        self.assertFalse(any(w['mode'] == 'ontladen' for w in second.planned_battery_mode_windows))

    def test_running_block_stops_if_remaining_tariff_falls_below_threshold(self):
        from test_battery_energy_accounting import coordinator

        c = coordinator()
        c._exceptional_reserve_day = self.now.date()
        prices = (.25, .25, .25, .25, 1., 1., .25, .25, .25)
        _, _, first = self.replay(c, prices=prices)
        self.assertTrue(any(w.get('dynamic_reserve') for w in first.planned_battery_mode_windows))
        _, _, second = self.replay(c, now=self.now+timedelta(minutes=65), soc=34,
                                   prices=(*prices[:5], .30, *prices[6:]))
        self.assertFalse(any(w['mode'] == 'ontladen' for w in second.planned_battery_mode_windows))
        self.assertEqual(second.planned_battery_mode_schedule[0]['mode'], 'accu_uit')

    def test_running_block_does_not_keep_stale_threshold_after_repricing(self):
        from test_battery_energy_accounting import coordinator

        c = coordinator()
        c._exceptional_reserve_day = self.now.date()
        _, _, first = self.replay(c, soc=50, prices=(.25, .25, 1., 1., 1., 1., .25, .25, .25))
        self.assertTrue(any(w.get('dynamic_reserve') for w in first.planned_battery_mode_windows))
        _, _, refreshed = self.replay(c, now=self.now + timedelta(minutes=35), soc=48,
                                      prices=(.25, .25, .80, .80, .80, .80, 1., 1., 1.))
        self.assertFalse(any(w['mode'] == 'ontladen' for w in refreshed.planned_battery_mode_windows))
