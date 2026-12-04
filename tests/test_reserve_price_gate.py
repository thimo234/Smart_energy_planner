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
