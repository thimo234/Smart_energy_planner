"""An automatic replan must earn the right to replace executable commands."""
import asyncio
import json
from copy import copy
from functools import partial
from types import SimpleNamespace
from threading import Event
from unittest.mock import AsyncMock, Mock, patch
from datetime import datetime, timedelta, timezone
import unittest

from test_support import install_package_stub
from test_battery_energy_accounting import coordinator, replay_full_plan

install_package_stub()
from custom_components.smart_energy_planner.coordinator import PLANNER_KIND_BATTERY, RUNTIME_STATE
from custom_components.smart_energy_planner.battery_optimizer import evaluate_battery_plan, optimize_battery_plan


class PlanContinuityTest(unittest.TestCase):
    def setUp(self):
        start = datetime(2026, 12, 4, 3, tzinfo=timezone.utc)
        self.now = start - timedelta(seconds=1)
        self.slots = []
        for hour, (price, demand) in enumerate(((.20, 0), (.10, 0), (.70, 2))):
            at = start + timedelta(hours=hour)
            self.slots.append(dict(start=at, end=at+timedelta(hours=1), hours=1,
                solar_kwh=0, demand_kwh=demand, net_solar_kwh=-demand,
                import_price=price, export_price=.05, price_known=True))
        def window(hour, mode):
            s = self.slots[hour]
            return dict(start=s['start'].isoformat(), end=s['end'].isoformat(), mode=mode)
        discharge = window(2, 'ontladen')
        self.old = ('grid', 'old')
        self.new = ('grid', 'new')
        self.plans = {self.old: [window(0, 'laden_van_net'), discharge],
                      self.new: [window(1, 'laden_van_net'), discharge]}

    def select(self, proposal=None, **kwargs):
        return optimize_battery_plan(candidates=iter((self.new,)), simulate=self.plans.get,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                max_charge=2., max_discharge=2., minimum_profit=.04),
            published_plan=self.plans[self.old], replay_published=lambda: self.old,
            replay_proposal=(lambda: proposal) if proposal else None, **kwargs)

    def test_timeout_one_second_before_grid_start_keeps_published_block(self):
        ticks = iter((0., 0., 60.))
        self.assertEqual(self.select(background_search=True, clock=lambda: next(ticks, 60.)),
                         (self.old, 'plan_retained_timeout'))

    def test_no_proposal_keeps_current_plan(self):
        self.assertEqual(self.select(), (self.old, 'plan_retained'))

    def test_equal_or_worse_proposal_does_not_replace_current_plan(self):
        for price in (.20, .30):
            with self.subTest(price=price):
                self.slots[1]['import_price'] = price
                self.assertEqual(self.select(self.new), (self.old, 'plan_retained'))

    def test_delayed_proposal_is_refused_when_its_tariff_is_no_longer_valid(self):
        self.slots[1]['price_known'] = False
        self.assertEqual(self.select(self.new), (self.old, 'plan_retained'))

    def test_proposal_with_spent_charge_is_not_published(self):
        self.now = self.slots[1]['end']
        self.assertIsNone(self.select(self.new)[0])

    def test_idle_only_background_replay_does_not_report_a_validated_plan(self):
        idle = ('grid', 'without_grid')
        slot = self.slots[0]
        windows = [dict(start=slot['start'].isoformat(), end=slot['end'].isoformat(), mode='accu_uit')]
        winner, reason = optimize_battery_plan(candidates=iter((idle,)), simulate=lambda v: windows,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                max_charge=2., max_discharge=2., minimum_profit=.04),
            published_plan=windows, replay_proposal=lambda: idle)
        self.assertEqual((winner, reason), (idle, 'no_battery_action'))

    def test_profitable_background_proposal_replaces_idle_only_plan(self):
        slot = self.slots[0]
        idle = [dict(start=slot['start'].isoformat(), end=slot['end'].isoformat(), mode='accu_uit')]
        winner, reason = optimize_battery_plan(candidates=iter(()), simulate=self.plans.get,
            settings=dict(slots=self.slots, now=self.now, initial=0., capacity=2.,
                max_charge=2., max_discharge=2., minimum_profit=.04),
            published_plan=idle, replay_proposal=lambda: self.new)
        self.assertEqual((winner, reason), (self.new, 'background_plan_validated'))

    def test_strictly_cheaper_proposal_replaces_current_plan(self):
        self.assertEqual(self.select(self.new), (self.new, 'plan_improved'))

    def test_invalid_tariff_does_not_keep_published_plan(self):
        self.slots[0]['price_known'] = False
        self.assertIs(self.select(self.new)[0], self.new)

    def test_background_compares_against_published_plan(self):
        self.assertEqual(self.select(background_search=True), (self.new, 'plan_improved'))

    def test_deadline_keeps_a_proven_improvement(self):
        ticks = iter((0., 0., 0., 60.))
        self.assertEqual(self.select(background_search=True, clock=lambda: next(ticks, 60.)),
                         (self.new, 'plan_improved'))

    def test_coordinator_keeps_grid_charge_through_its_start_while_search_runs(self):
        self.check_grid_charge_survives_refresh()

    def test_coordinator_revalidates_saved_grid_charge_on_restart(self):
        self.check_grid_charge_survives_refresh(restart=True)

    def test_coordinator_revalidates_grid_charge_when_soc_returns(self):
        self.check_grid_charge_survives_refresh(soc_gap=True)

    def test_coordinator_rejects_saved_grid_charge_without_its_tariff(self):
        self.check_grid_charge_survives_refresh(restart=True, tariff_gap=True)

    def test_coordinator_keeps_evening_plan_through_midnight_and_restart(self):
        self.check_grid_charge_survives_refresh(restart=True, soc_gap=True, overnight=True)

    def test_coordinator_revalidates_saved_grid_charge_after_tariffs_return(self):
        self.check_grid_charge_survives_refresh(restart=True, overnight=True, tariff_outage=True)

    def test_fragmented_cheap_tariffs_allow_an_executable_full_grid_fill(self):
        self.check_contiguous_grid_fill()

    def test_cheaper_grid_blocks_after_final_discharge_do_not_displace_valid_fill(self):
        self.check_contiguous_grid_fill(late_cheaper=True)

    def check_contiguous_grid_fill(self, late_cheaper=False):
        now = datetime.fromisoformat('2026-12-05T22:00:00+01:00')
        def point(i):
            start = now + timedelta(minutes=15 * i)
            return dict(start=start.isoformat(), end=(start + timedelta(minutes=15)).isoformat())

        prices = [.65] * 96
        prices[21:36] = [.14] * 15
        prices[24], prices[30] = .16, .16
        demand_end = 63 if late_cheaper else len(prices)
        if late_cheaper:
            prices[70:86] = [.08] * 16
        data = dict(
            upcoming_energy_price_windows=[dict(point(i), price=p, price_known=True)
                                           for i, p in enumerate(prices)],
            estimated_hourly_home_demand=[dict(point(i), estimated_kwh=.625 if 45 <= i < demand_end else 0.)
                                          for i in range(len(prices))],
            estimated_hourly_solar_forecast=[],
        )
        c = coordinator()
        c._charge_session_started = False
        # Exercise candidate ordering without depending on machine speed.
        with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=partial(
                optimize_battery_plan, clock=lambda: 0.)):
            _, _, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=data,
                soc=27., reserve=60., max_charge=2.5, profit=.1, tax_deduction=1.,
                instance=c, isolated_cycles=True)
        charge = [w for w in result.planned_battery_mode_windows if w['mode'] == 'laden_van_net']
        self.assertTrue(charge, result.battery_planner_engine_reason)
        self.assertEqual(len(charge), 1, charge)
        self.assertEqual(result.next_charge_window_start, charge[0]['start'])
        hours = (datetime.fromisoformat(charge[0]['end']) - datetime.fromisoformat(charge[0]['start'])
                 ).total_seconds() / 3600
        self.assertAlmostEqual(hours * 2.5, 7.3, delta=.005)

    def test_morning_refill_after_restart_is_not_crowded_out_by_cheaper_evening(self):
        now = datetime.fromisoformat('2026-12-06T07:54:00+01:00')
        first = now.replace(hour=8, minute=0)
        intervals = [dict(start=(first + timedelta(minutes=15 * i)).isoformat(),
                          end=(first + timedelta(minutes=15 * (i + 1))).isoformat())
                     for i in range(64)]
        prices = [.65] * len(intervals)
        prices[:12] = [.20 if i % 4 != 3 else .22 for i in range(12)]
        prices[41:51] = [.07] * 10
        for enough_demand, overlap in ((True, False), (False, False), (True, True)):
            with self.subTest(enough_demand=enough_demand, overlap=overlap):
                price_windows = [dict(interval, price=price, price_known=True)
                                 for interval, price in zip(intervals, prices)]
                demand_windows = [dict(interval, estimated_kwh=.625 if
                    (enough_demand and 34 <= i < 41) or 51 <= i < 55 else 0.)
                    for i, interval in enumerate(intervals)]
                if overlap:
                    price_windows = price_windows[:48] + [dict(intervals[48], end=intervals[51]['end'],
                        price=.40, price_known=True)] + price_windows[52:]
                    for i in range(40, 48):
                        price_windows[i]['price'] = .01
                    demand_windows = [dict(intervals[i], estimated_kwh=.625) for i in range(32, 40)] + [
                        dict(intervals[48], end=intervals[51]['end'], estimated_kwh=2.5),
                        dict(intervals[52], end=intervals[59]['end'], estimated_kwh=1.5),
                    ]
                fixture = dict(upcoming_energy_price_windows=price_windows,
                               estimated_hourly_home_demand=demand_windows,
                               estimated_hourly_solar_forecast=[])
                c = coordinator()
                c._charge_session_started = False
                with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=partial(
                        optimize_battery_plan, clock=lambda: 0.)):
                    _, _, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=fixture,
                        soc=40., reserve=60., max_charge=2.5, profit=.1, tax_deduction=1.,
                        instance=c, isolated_cycles=True)
                charge = [(w['start'], w['end']) for w in result.planned_battery_mode_windows
                          if w['mode'] == 'laden_van_net']
                if overlap:
                    # The 24-minute morning buy plus 5 kWh at .01 reaches
                    # full for .25. Avoiding 2.5 * .40 + 1.5 * .65 saves
                    # 1.725 net, versus 1.375 for filling in the morning.
                    self.assertEqual(charge, [
                        (intervals[9]['start'], (first + timedelta(hours=2, minutes=39)).isoformat()),
                        (intervals[40]['start'], intervals[48]['start']),
                    ])
                    discharge, = [w for w in result.planned_battery_mode_windows if w['mode'] == 'ontladen']
                    self.assertEqual(discharge['start'], intervals[48]['start'])
                    self.assertAlmostEqual(datetime.fromisoformat(discharge['end']),
                                           first + timedelta(hours=15), delta=timedelta(minutes=1))
                    continue
                # Without the earlier demand, a full refill cannot pay. The
                # later outlets can still justify a smaller evening purchase.
                start, end = ((first, first + timedelta(hours=2, minutes=24)) if enough_demand else
                              (first + timedelta(hours=10, minutes=15), first + timedelta(hours=12, minutes=3)))
                self.assertEqual(charge, [(start.isoformat(), end.isoformat())],
                                 result.battery_planner_engine_reason)

    def test_partial_grid_fill_uses_same_rules_at_any_hour(self):
        for hour in (2, 8, 14, 20):
            for profitable in (True, False):
                with self.subTest(hour=hour, profitable=profitable):
                    now = datetime.fromisoformat('2026-12-06T00:00:00+01:00').replace(hour=hour)
                    points = [now + timedelta(minutes=15 * i) for i in range(49)]
                    intervals = [dict(start=a.isoformat(), end=b.isoformat())
                                 for a, b in zip(points, points[1:])]
                    fixture = dict(
                        upcoming_energy_price_windows=[dict(interval, price=.20 if 4 <= i < 8 else
                            (.50 if profitable else .27), price_known=True)
                            for i, interval in enumerate(intervals)],
                        estimated_hourly_home_demand=[dict(interval, estimated_kwh=.625)
                            for interval in intervals[16:20]],
                        estimated_hourly_solar_forecast=[],
                    )
                    c = coordinator()
                    c._charge_session_started = False
                    with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=
                                    partial(optimize_battery_plan, clock=lambda: 0.)):
                        _, _, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=fixture,
                            soc=60., reserve=60., max_charge=2.5, profit=.1, tax_deduction=1.,
                            instance=c, isolated_cycles=True)
                    charge = [(r['start'], r['end']) for r in result.planned_battery_mode_windows
                              if r['mode'] == 'laden_van_net']
                    self.assertEqual(charge, [(points[4].isoformat(), points[8].isoformat())]
                                     if profitable else [], result.battery_planner_engine_reason)

    def test_partial_night_fill_is_found_on_both_sides_of_midnight(self):
        start = datetime.fromisoformat('2026-12-05T22:00:00+01:00')
        points = [start + timedelta(minutes=15 * i) for i in range(193)]
        cases = ((0, 60., .625, 0, False, True), (9, 60., .625, 0, False, True),
                 (9, 60., .625, 0, True, True), (9, 60., .625, 96, False, True),
                 (9, 60., 0., 0, False, False))
        for first, soc, demand, offset, rejected, expected in cases:
            with self.subTest(first=first, soc=soc, demand=demand, offset=offset, rejected=rejected):
                now = points[first]
                intervals = [dict(start=a.isoformat(), end=b.isoformat())
                             for a, b in zip(points[:96 + offset], points[1:97 + offset])]
                fixture = dict(
                    upcoming_energy_price_windows=[dict(interval, price=.14 if 21 <= i - offset < 25 else .65,
                                                        price_known=True)
                                                   for i, interval in enumerate(intervals)],
                    estimated_hourly_home_demand=[dict(interval, estimated_kwh=demand if 45 <= i - offset < 49 else 0.)
                                                  for i, interval in enumerate(intervals)],
                    estimated_hourly_solar_forecast=[],
                )
                c = coordinator()
                c._charge_session_started = False
                def search(**kwargs):
                    if rejected:
                        kwargs['published_plan'] = [dict(intervals[9], mode='ontladen_naar_net')]
                    return optimize_battery_plan(clock=lambda: 0., **kwargs)

                with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=search):
                    _, _, result = replay_full_plan(timestamp=now.isoformat(), fixture_data=fixture,
                        soc=soc, reserve=60., max_charge=2.5, profit=.1, tax_deduction=1.,
                        instance=c, isolated_cycles=True)
                charge = [(datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']))
                          for w in result.planned_battery_mode_windows if w['mode'] == 'laden_van_net']
                self.assertEqual(charge, [(points[21 + offset], points[25 + offset])] if expected else [],
                                 result.battery_planner_engine_reason)

    def test_partial_night_fill_can_buy_missing_reserve_but_not_unprofitable_surplus(self):
        midnight = datetime.fromisoformat('2026-12-06T00:00:00+01:00')
        points = [midnight + timedelta(minutes=15 * i) for i in range(-8, 64)]
        intervals = [dict(start=a.isoformat(), end=b.isoformat()) for a, b in zip(points, points[1:])]
        for now_index, later_price, expected in ((0, .34, True), (9, .34, True), (9, .28, False)):
            with self.subTest(now_index=now_index, later_price=later_price):
                fixture = dict(
                    upcoming_energy_price_windows=[dict(interval, price=.20 if 20 <= i < 30 else later_price,
                                                        price_known=True)
                                                   for i, interval in enumerate(intervals)],
                    estimated_hourly_home_demand=[dict(interval, estimated_kwh=.625 if 45 <= i < 49 else 0.)
                                                  for i, interval in enumerate(intervals)],
                    estimated_hourly_solar_forecast=[],
                )
                c = coordinator()
                c._charge_session_started = False
                def search(**kwargs):
                    return optimize_battery_plan(clock=lambda: 0., **kwargs)
                with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=search):
                    _, _, result = replay_full_plan(timestamp=points[now_index].isoformat(), fixture_data=fixture,
                        soc=27., reserve=60., max_charge=2.5, profit=.1, tax_deduction=1.,
                        instance=c, isolated_cycles=True)
                charged = sum((datetime.fromisoformat(w['end']) - datetime.fromisoformat(w['start'])).total_seconds()
                              / 3600 * 2.5 for w in result.planned_battery_mode_windows if w['mode'] == 'laden_van_net')
                self.assertAlmostEqual(charged, 5.8 if expected else 0., delta=.005)

    def test_expensive_reserve_slots_do_not_raise_dispatch_margin_on_replan(self):
        night = datetime.fromisoformat('2026-12-06T00:00:00+01:00')
        points = [night + timedelta(minutes=15 * i) for i in range(72)]
        intervals = [dict(start=a.isoformat(), end=b.isoformat()) for a, b in zip(points, points[1:])]
        prices = [dict(w, price=.28 if 13 <= i < 18 else .20 if 18 <= i < 22 else .34,
                       price_known=True) for i, w in enumerate(intervals)]
        fixture = dict(upcoming_energy_price_windows=prices, estimated_hourly_solar_forecast=[],
            estimated_hourly_home_demand=[dict(w, estimated_kwh=.625 if 47 <= i < 51 else 0.)
                                          for i, w in enumerate(intervals)])
        c = coordinator()
        c._charge_session_started = False
        def build(index, soc, live=False):
            return replay_full_plan(timestamp=points[index].isoformat(), fixture_data=fixture,
                soc=soc, reserve=60., max_charge=2.5, profit=.1, tax_deduction=1., instance=c,
                isolated_cycles=True, live_battery_replan=live)[2]
        def search(**kwargs):
            return optimize_battery_plan(clock=lambda: 0., **kwargs)
        with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=search):
            c._start_background_battery_search = Mock()
            c.data = build(1, 28.75)
            self.assertEqual(datetime.fromisoformat(c.data.planned_grid_charge_windows[0]['start']), points[14])
            self.assertEqual(datetime.fromisoformat(c.data.planned_grid_charge_windows[0]['end']), points[22])
            for i in (14, 15, 18, 19, 21):
                with self.subTest(slot=i):
                    # Increase the tariff of a slot that feeds only reserve.
                    prices[15]['price'] = .30
                    c.data = build(i, 28.75 + 6.25 * (i - 14), True)
                    self.assertEqual(c.data.battery_strategy, 'laden_van_net')
                    self.assertEqual(datetime.fromisoformat(c.data.planned_grid_charge_windows[0]['end']), points[22])
            self.assertEqual(c._battery_margin_state['held_cost'], .30)
            self.assertEqual({cost for _, cost in c._battery_margin_state['lots']}, {.20})

    def test_running_partial_fill_can_extend_after_delayed_charging(self):
        midnight = datetime.fromisoformat('2026-12-06T00:00:00+01:00')
        points = [midnight + timedelta(minutes=15 * i) for i in range(97)]
        intervals = [dict(start=a.isoformat(), end=b.isoformat()) for a, b in zip(points, points[1:])]
        prices = [dict(w, price=.20 if 14 <= i < 21 else .60, price_known=True)
                  for i, w in enumerate(intervals)]
        fixture = dict(upcoming_energy_price_windows=prices, estimated_hourly_solar_forecast=[],
            estimated_hourly_home_demand=[dict(w, estimated_kwh=.35 if 68 <= i < 78 else 0.)
                                          for i, w in enumerate(intervals)])
        c = coordinator()
        c._charge_session_started = False
        c._start_background_battery_search = Mock()

        def build(now, soc, live=False, target=c, forecast=fixture):
            target.data = replay_full_plan(timestamp=now.isoformat(), fixture_data=forecast,
                soc=soc, reserve=60., max_charge=2.5, profit=.1, tax_deduction=1., instance=target,
                isolated_cycles=True, live_battery_replan=live)[2]
            return target.data

        def grid_end(data):
            return next((datetime.fromisoformat(w['end']) for w in data.planned_battery_mode_windows
                         if w['mode'] == 'laden_van_net'), None)

        with patch.dict(c._build_plan_for_horizon.__globals__, optimize_battery_plan=partial(
                optimize_battery_plan, clock=lambda: 0.)):
            build(points[1], 27.)
        original_end = grid_end(c.data)
        self.assertEqual(original_end, points[21], c.data.battery_planner_engine_reason)
        self.assertEqual(build(points[14], 27., True).battery_strategy, 'laden_van_net')
        for i in range(21, 24):
            prices[i]['price'] = .20
        no_outlet = dict(fixture, estimated_hourly_home_demand=[dict(w, estimated_kwh=0.) for w in intervals])
        end = grid_end(build(points[15], 29., True, target=copy(c), forecast=no_outlet))
        self.assertTrue(end is None or end <= original_end)
        delayed = points[14] + timedelta(minutes=10)
        # The old end still buys .658 kWh above reserve. With only .8 kWh
        # of demand, another quarter would cost more than it saves, even
        # though the unused tail would fit the .5 kWh tolerance.
        limited = dict(fixture, estimated_hourly_home_demand=[
            dict(w, estimated_kwh=.08 if 68 <= i < 78 else 0.) for i, w in enumerate(intervals)])
        short = build(delayed, 27., True, target=copy(c), forecast=limited)
        self.assertGreaterEqual(grid_end(short), original_end)
        self.assertLessEqual(grid_end(short), delayed + timedelta(hours=(3.3 + .8) / 2.5))
        for now, soc in ((delayed, 27.), (points[15], 29.),
                         (points[16], 34.), (points[21], 59.)):
            with self.subTest(now=now, soc=soc):
                result = build(now, soc, True)
                self.assertEqual(result.battery_strategy, 'laden_van_net', result.battery_planner_engine_reason)
                self.assertEqual(grid_end(result), points[24])

    def check_grid_charge_survives_refresh(self, restart=False, soc_gap=False, tariff_gap=False,
                                           overnight=False, tariff_outage=False):
        now = datetime.fromisoformat('2026-11-24T22:00:00+01:00' if overnight
                                     else '2026-11-25T01:00:00+01:00')
        def point(i):
            return dict(start=(now + timedelta(hours=i)).isoformat(),
                        end=(now + timedelta(hours=i+1)).isoformat())
        values = [.35, .10, .10] + [.35] * 11 + [.85] * 5 + [.35] * 5
        if overnight:
            values[1:5] = [.35, .10, .10, .10]
        data = dict(
            upcoming_energy_price_windows=[dict(point(i), price=v, price_known=True)
                                           for i, v in enumerate(values)],
            estimated_hourly_home_demand=[dict(point(i), estimated_kwh=2. if 14 <= i < 19 else 0.)
                                          for i in range(len(values))],
            estimated_hourly_solar_forecast=[dict(point(i), estimated_kwh=2.) for i in (10, 11)],
        )
        c = coordinator()
        c._charge_session_started = False
        def build(at, live=False):
            return replay_full_plan(timestamp=at.isoformat(), fixture_data=data, soc=30.,
                instance=c, isolated_cycles=True, live_battery_replan=live)[2]
        c.data = build(now)
        start = datetime.fromisoformat(c.data.planned_grid_charge_windows[0]['start'])
        if overnight:
            self.assertGreaterEqual(start, now.replace(hour=0) + timedelta(days=1))
        published = [w for w in c.data.planned_battery_mode_windows
                     if datetime.fromisoformat(w['start']) >= start]
        recipe = c._published_battery_recipe
        # A mixed PV/net plan must re-prove PV economics from its source.
        # A pending worker may not remove the future command or block its start.
        tasks = []
        def capture_task(coro):
            coro.close()  # Hold the worker at the scheduling boundary.
            tasks.append(c._background_battery_job)
        c.hass = SimpleNamespace(data={}, async_create_task=capture_task)
        c._store_battery_cycle_state_snapshot(now)
        if restart:
            saved = json.loads(json.dumps(c.hass.data[RUNTIME_STATE]))
            config = c.config_entry
            c = coordinator()
            c.config_entry = config
            c.hass = SimpleNamespace(data={RUNTIME_STATE: saved}, async_create_task=capture_task)
            restore = c._restore_recent_battery_cycle_state
            with patch.object(restore.__func__.__globals__['dt_util'], 'now', return_value=now):
                restore()
        if soc_gap:
            pending = c._build_plan(planner_kind=PLANNER_KIND_BATTERY, live_battery_replan=True,
                battery_soc_percent=None, source_status={}, source_errors=[])
            self.assertEqual(pending.battery_strategy, 'accu_uit')
            self.assertFalse(pending.planned_battery_mode_windows)
            c.data = pending
        if tariff_outage:
            tariffs = data['upcoming_energy_price_windows']
            before_outage = c._battery_plan_for_revalidation
            data['upcoming_energy_price_windows'] = [dict(w, price_known=False) for w in tariffs]
            c.data = build(start - timedelta(minutes=15), True)
            self.assertFalse(c.data.planned_grid_charge_windows)
            self.assertEqual(c._battery_plan_for_revalidation, before_outage)
            data['upcoming_energy_price_windows'] = tariffs
            tasks.clear()
        if tariff_gap:
            before_outage = c._battery_plan_for_revalidation
            missing = next(w for w in data['upcoming_energy_price_windows']
                           if datetime.fromisoformat(w['start']) <= start < datetime.fromisoformat(w['end']))
            missing['price_known'] = False
            with self.assertLogs('custom_components.smart_energy_planner.coordinator', level='INFO') as logs:
                c.data = build(start - timedelta(minutes=15), True)
            self.assertTrue(any('laden_van_net' in msg and 'changed' in msg and start.isoformat() in msg
                                and 'waiting_for_tariffs' in msg for msg in logs.output), logs.output)
            self.assertNotEqual(c.data.battery_planner_engine_reason, 'plan_retained')
            self.assertFalse(any(w['start'] == start.isoformat()
                                 for w in c.data.planned_grid_charge_windows))
            self.assertEqual(c._battery_plan_for_revalidation, before_outage)
            missing['price_known'] = True
            tasks.clear()
        c._background_battery_job = None
        c.data = build(start - timedelta(seconds=1), True)
        self.assertEqual(len(tasks), 1)
        self.assertIs(c._background_battery_job, tasks[0])
        self.assertEqual(c.data.battery_planner_engine_reason, 'plan_retained')
        self.assertEqual(datetime.fromisoformat(c.data.planned_grid_charge_windows[0]['start']), start)
        c.data = build(start, True)
        self.assertEqual(len(tasks), 1)
        self.assertEqual(c.data.battery_strategy, 'laden_van_net')
        self.assertEqual(c.data.battery_planner_engine_reason, 'plan_retained')
        self.assertEqual(c.data.planned_battery_mode_windows, published)
        self.assertTrue(c._has_grid_fill_latch())
        self.assertEqual(c._published_battery_recipe, recipe)
        self.assertEqual(c._battery_margin_state['actions'][0]['start'], start.isoformat())


class ExactPublishedSuffixTest(unittest.TestCase):
    def test_live_refresh_keeps_valid_discharge_until_start(self):
        start = datetime.fromisoformat('2026-12-06T16:30:00+01:00')
        points = [start + timedelta(hours=i) for i in range(5)]
        intervals = [dict(start=a.isoformat(), end=b.isoformat()) for a, b in zip(points, points[1:])]
        old = [dict(intervals[0], mode='ontladen'), dict(intervals[1], mode='laden_van_net')]
        data = dict(
            upcoming_energy_price_windows=[dict(w, price=p, price_known=True)
                                           for w, p in zip(intervals, (.60, .30, .30, .30))],
            estimated_hourly_home_demand=[dict(intervals[0], estimated_kwh=.5)],
            estimated_hourly_solar_forecast=[],
        )
        c = coordinator()
        c._charge_session_started = False
        c._battery_require_profitable_cycle = True
        c._battery_grid_charge_price = .20
        c._battery_block_timing = dict(windows=old)
        c._battery_plan_for_revalidation = (old, ('grid',))
        jobs = []

        def hold_background(coro):
            coro.close()
            jobs.append(c._background_battery_job)

        c.hass = SimpleNamespace(data={}, async_create_task=hold_background)
        for at, mode in ((start - timedelta(seconds=1), 'accu_uit'), (start, 'ontladen')):
            with self.subTest(at=at):
                c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data, soc=75.,
                    instance=c, isolated_cycles=True, live_battery_replan=True)[2]
                self.assertEqual(c.data.battery_planner_engine_reason, 'plan_retained')
                self.assertEqual(c.data.planned_battery_mode_windows, old[:1])
                self.assertFalse(c.data.planned_grid_charge_windows)
                self.assertEqual(c.data.battery_strategy, mode)
        self.assertEqual(len(jobs), 1)

    def test_rejected_bounded_fill_does_not_block_a_new_charge(self):
        start = datetime.fromisoformat('2026-12-06T16:30:00+01:00')
        points = [start + timedelta(hours=i) for i in range(7)]
        intervals = [dict(start=a.isoformat(), end=b.isoformat()) for a, b in zip(points, points[1:])]
        old = [dict(intervals[0], mode='ontladen'), dict(intervals[1], mode='laden_van_net')]
        c = coordinator()
        c._charge_session_started = False
        c._battery_require_profitable_cycle = True
        c._battery_grid_charge_price = .20
        c._battery_block_timing = dict(windows=old)
        c._bounded_grid_window = (points[1], points[2])
        c._bounded_grid_prefill_floor_kwh = .75
        c._battery_plan_for_revalidation = (old, ('partial_overnight_refill', points[1], points[2], .5, .75))

        def refresh(at, soc, prices, demand, *, live):
            data = dict(
                upcoming_energy_price_windows=[dict(w, price=p, price_known=True)
                                               for w, p in zip(intervals, prices)],
                estimated_hourly_home_demand=[dict(intervals[i], estimated_kwh=kwh)
                                              for i, kwh in demand.items()],
                estimated_hourly_solar_forecast=[],
            )
            c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data, soc=soc,
                instance=c, isolated_cycles=True, live_battery_replan=live)[2]

        with patch.object(c, '_start_background_battery_search') as worker:
            refresh(start - timedelta(seconds=1), 75., (.60, .30, .30, .30, .30, .30), {0: .5}, live=True)
        self.assertEqual(c.data.planned_battery_mode_windows, old[:1])
        self.assertIsNone(c._bounded_grid_window)
        self.assertIsNone(c._bounded_grid_prefill_floor_kwh)
        worker.assert_called_once()
        planner, args = worker.call_args.args
        self.assertIsNone(planner._bounded_grid_window)
        self.assertEqual(args['published_plan'], old[:1])
        refresh(points[1], 45., (.60, .01, .90, .90, .30, .30), {0: .5, 2: 2., 3: 2.}, live=False)
        self.assertTrue(c.data.planned_grid_charge_windows)
        self.assertEqual(datetime.fromisoformat(c.data.planned_grid_charge_windows[0]['start']), points[1])

    def select_discharge_then_grid(self, *, home_price=.60, reserve=.5, wait=False,
                                   grid_known=True, future_demand=0.):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slots = fixture.slots
        now = fixture.now
        slots[0].update(import_price=home_price, demand_kwh=.5, net_solar_kwh=-.5)
        slots[1].update(import_price=.30, price_known=grid_known)
        slots[2].update(demand_kwh=future_demand, net_solar_kwh=-future_demand)
        old = [dict(start=s['start'].isoformat(), end=s['end'].isoformat(), mode=mode)
               for s, mode in zip(slots, ('ontladen', 'laden_van_net'))]
        if future_demand:
            old.append(fixture.plans[fixture.old][1])
        c = coordinator()
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_require_profitable_cycle = True
        c._battery_grid_charge_price = .20
        c._battery_block_timing = dict(windows=old)
        if wait:
            c._battery_block_timing['wait_until'] = (slots[0]['start'] + timedelta(minutes=10)).isoformat()
        source = dict(slots=slots, now=now, usable_capacity_kwh=2.,
                      current_remaining_capacity_kwh=.5, max_charge_kw=1., max_discharge_kw=2.,
                      battery_min_profit=.04, charge_safety_margin=0., no_charge_reserve_kwh=reserve)
        diagnostics = set()
        selected, reason = c._select_battery_plan(source_args=source, diagnostics=diagnostics,
            incumbent_recipe=('grid',), published_plan=old, background_proposal=None,
            slots=slots, now=now, initial_usable_energy_kwh=1.5, usable_capacity_kwh=2.,
            battery_soc_percent=75., average_price=.3, average_export_price=.05,
            max_charge_kw=1., max_discharge_kw=2., no_charge_reserve_kwh=reserve, battery_min_profit=.04)
        return selected, reason, old, diagnostics

    def test_bad_future_grid_fill_does_not_cancel_valid_discharge_before_start(self):
        for known in (True, False):
            with self.subTest(grid_tariff_known=known):
                selected, reason, old, diagnostics = self.select_discharge_then_grid(grid_known=known)
                self.assertIn('grid_unproven_profit' if known else 'missing_executable_tariff', diagnostics)
                self.assertEqual(reason, 'plan_retained')
                self.assertEqual(selected[2], old[:1])
                self.assertFalse(selected[1])

    def test_discharge_prefix_cannot_bypass_profit_reserve_or_timing(self):
        for options in (dict(home_price=.21), dict(reserve=1.4), dict(wait=True)):
            with self.subTest(**options):
                selected, reason, old, _ = self.select_discharge_then_grid(**options)
                self.assertNotEqual(reason, 'plan_retained')
                if selected:
                    self.assertNotIn(old[0], selected[2])

    def test_valid_discharge_and_grid_plan_is_retained_in_full(self):
        selected, reason, old, _ = self.select_discharge_then_grid(future_demand=2.)
        self.assertEqual(reason, 'plan_retained')
        self.assertEqual(selected[2], old)

    def select(self, *, proposal=None, known=True, changed_tariff=None, cooldown=False):
        fixture = PlanContinuityTest()
        fixture.setUp()
        now = fixture.slots[0]['start'] + timedelta(minutes=15)
        fixture.slots[2]['price_known'] = known
        if changed_tariff is not None:
            fixture.slots[2]['import_price'] = changed_tariff
        c = coordinator()
        c._charge_session_started = True
        c._discharge_session_started = False
        c._battery_charge_source = 'laden_van_net'
        c._battery_grid_charge_price = .20
        old = fixture.plans[fixture.old]
        c._battery_block_timing = dict(windows=old)
        if cooldown:
            c._battery_block_timing['wait_until'] = (fixture.slots[2]['start'] + timedelta(minutes=10)).isoformat()
        c._published_battery_recipe = ('source_no_longer_available',)
        source = dict(slots=fixture.slots, now=now, usable_capacity_kwh=2.,
                      current_remaining_capacity_kwh=1.5, max_charge_kw=2., max_discharge_kw=2.,
                      battery_min_profit=.04, charge_safety_margin=0., no_charge_reserve_kwh=0.)
        selected, reason = c._select_battery_plan(source_args=source, diagnostics=set(),
            incumbent_recipe=c._published_battery_recipe, published_plan=old,
            background_proposal=proposal, slots=fixture.slots, now=now,
            initial_usable_energy_kwh=.5, usable_capacity_kwh=2., battery_soc_percent=25.,
            average_price=.3, average_export_price=.05, max_charge_kw=2., max_discharge_kw=2.,
            no_charge_reserve_kwh=0., battery_min_profit=.04)
        return c, selected, reason, old, now

    def test_running_suffix_survives_without_regenerating_source(self):
        c, selected, reason, old, now = self.select()
        self.assertEqual(reason, 'plan_retained')
        self.assertEqual([(w['start'], w['end'], w['mode']) for w in selected[2]],
                         [(now.isoformat(), old[0]['end'], 'laden_van_net'),
                          (old[1]['start'], old[1]['end'], 'ontladen')])
        self.assertTrue(c._has_grid_fill_latch())

    def test_exact_suffix_blocks_worse_proposal_without_recipe_replay(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        fixture.slots[1]['import_price'] = .30
        fixed = ('fixed', None)
        plans = {**fixture.plans, fixed: fixture.plans[fixture.old]}
        winner = optimize_battery_plan(candidates=iter(()), simulate=plans.get,
            settings=dict(slots=fixture.slots, now=fixture.now, initial=0., capacity=2.,
                max_charge=2., max_discharge=2., minimum_profit=.04),
            published_plan=plans[fixed], validate_published=lambda: fixed,
            replay_published=lambda: None, replay_proposal=lambda: fixture.new)
        self.assertEqual(winner, (fixed, 'plan_retained'))

    def test_exact_suffix_rejects_missing_or_uneconomic_tariff(self):
        for options in (dict(known=False), dict(changed_tariff=-.1), dict(changed_tariff=.21)):
            with self.subTest(**options):
                _, _, reason, _, _ = self.select(**options)
                self.assertNotEqual(reason, 'plan_retained')

    def test_source_can_prove_profit_beyond_published_cutoff(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        fixed = ('grid', 'published')
        prefix = fixture.plans[fixture.old][:1]
        plans = {fixed: prefix, fixture.old: prefix, fixture.new: fixture.plans[fixture.new]}
        settings = dict(slots=fixture.slots, now=fixture.now, initial=0., capacity=2.,
                        max_charge=2., max_discharge=2., minimum_profit=.04)
        for proof in (fixture.plans[fixture.old], fixture.plans[fixture.new], None):
            with self.subTest(proof=proof):
                result = optimize_battery_plan(candidates=iter(()), simulate=plans.get, settings=settings,
                    candidate_settings=lambda v: {'profit_outlook': proof}
                        if v is fixture.old and proof is not None else {},
                    published_plan=prefix, validate_published=lambda: fixed,
                    replay_published=lambda: fixture.old, replay_proposal=lambda: fixture.new)
                if proof is fixture.plans[fixture.old]:
                    self.assertEqual(result, (fixed, 'plan_retained'))
                else:
                    self.assertEqual(result, (fixture.new, 'background_plan_validated'))

    def test_exact_suffix_cannot_skip_published_cooldown(self):
        _, _, reason, _, _ = self.select(cooldown=True)
        self.assertNotEqual(reason, 'plan_retained')

    def test_recipe_cannot_republish_same_commands_after_failed_timing_check(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        winner, _ = optimize_battery_plan(candidates=iter((fixture.old, fixture.new)),
            simulate=fixture.plans.get, settings=dict(slots=fixture.slots, now=fixture.now,
                initial=0., capacity=2., max_charge=2., max_discharge=2., minimum_profit=.04),
            published_plan=fixture.plans[fixture.old], validate_published=lambda: None,
            replay_proposal=lambda: fixture.old)
        self.assertIs(winner, fixture.new)

    def test_fixed_home_suffix_needs_enough_released_stock_for_actual_command(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slot = dict(fixture.slots[2], import_price=.18)
        window = fixture.plans[fixture.old][1]
        for quantity in (0., 1., 2.):
            with self.subTest(quantity=quantity):
                score = evaluate_battery_plan([slot], [window], now=slot['start'], initial=2.,
                    capacity=2., max_charge=2., max_discharge=2., minimum_profit=.04,
                    fixed_history=dict(basis=.20), released_home_kwh=quantity)
                self.assertEqual(score is not None, quantity == 2.)

    def test_fixed_home_replay_cannot_reuse_one_receipt_in_two_slots(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slots = [dict(s, import_price=.18, demand_kwh=1., net_solar_kwh=-1.) for s in fixture.slots]
        window = dict(start=fixture.now.isoformat(), end=(fixture.now + timedelta(hours=2)).isoformat(), mode='ontladen')
        settings = dict(now=slots[0]['start'], initial=3., capacity=3., max_charge=2., max_discharge=2.,
                        minimum_profit=.04, fallback_reserve=1., fixed_history=dict(basis=.20))
        self.assertIsNone(evaluate_battery_plan(slots, [window], released_home_kwh=1., **settings))
        self.assertIsNone(evaluate_battery_plan(slots, [window], released_home_kwh=2., **settings))
        self.assertIsNone(evaluate_battery_plan(slots, [window], released_home_kwh=4., **settings))
        settings.update(initial=5., capacity=5.)  # 4 kWh above the reserve.
        self.assertIsNone(evaluate_battery_plan(slots, [window], released_home_kwh=3.99, **settings))
        self.assertIsNotNone(evaluate_battery_plan(slots, [window], released_home_kwh=4., **settings))

    def test_measured_home_before_refill_does_not_subsidize_new_energy(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slots = fixture.slots
        slots[0].update(demand_kwh=2., net_solar_kwh=-2., import_price=.18)
        windows = [dict(fixture.plans[fixture.old][0], mode='ontladen'), *fixture.plans[fixture.new]]
        settings = dict(now=slots[0]['start'], initial=3., capacity=3., max_charge=2.,
                        max_discharge=2., minimum_profit=.02, fallback_reserve=1.,
                        fixed_history=dict(basis=.20), released_home_kwh=2.)
        self.assertIsNotNone(evaluate_battery_plan(slots, windows, **settings))
        for price in (.01, .10):
            with self.subTest(price=price):
                slots[0]['import_price'] = price
                self.assertIsNone(evaluate_battery_plan(slots, windows, **settings))
        slots[0]['import_price'] = .18
        slots[2]['import_price'] = .11  # Only one cent on the new purchase.
        self.assertIsNone(evaluate_battery_plan(slots, windows, **settings))
        settings['fixed_history'] = None
        self.assertIsNone(evaluate_battery_plan(slots, windows, **settings))

        # Even an unused balance cannot waive the price check after a refill.
        settings.update(initial=5., capacity=5., released_home_kwh=4., fixed_history=dict(basis=.20))
        slots[2]['import_price'] = .18
        self.assertIsNone(evaluate_battery_plan(slots, windows, **settings))

    def test_measured_pv_outlet_cannot_waive_a_new_purchase_or_export(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slots = [dict(s, import_price=.18, export_price=.15) for s in fixture.slots]
        window = fixture.plans[fixture.old][1]
        settings = dict(now=slots[0]['start'], initial=3., capacity=6., max_charge=2., max_discharge=2.,
                        minimum_profit=.04, fallback_reserve=1., acquired_pv=dict(quantity=2., basis=.20, reserve=1.),
                        released_home_kwh=2.)
        self.assertIsNotNone(evaluate_battery_plan(slots, [window], **settings))
        self.assertIsNone(evaluate_battery_plan(slots, [{**window, 'mode': 'ontladen_naar_net'}], **settings))
        self.assertIsNone(evaluate_battery_plan(slots, fixture.plans[fixture.old], **settings))

    def test_exact_export_rejects_an_unknown_or_unprofitable_subslot_tariff(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slot = fixture.slots[2]
        slot['export_price'] = .70
        window = {**fixture.plans[fixture.old][1], 'mode': 'ontladen_naar_net'}
        settings = dict(now=slot['start'], initial=2., capacity=2., max_charge=2.,
                        max_discharge=2., minimum_profit=.04,
                        fixed_history=dict(basis=.20))
        for floor in (None, .21, .30):
            with self.subTest(floor=floor):
                slot['export_price_floor'] = floor
                score = evaluate_battery_plan([slot], [window], **settings)
                self.assertEqual(score is not None, floor == .30)

    def test_exact_export_can_complete_at_loss_only_below_committed_reserve(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        slot = fixture.slots[2]
        slot.update(export_price=.15, export_price_floor=.15, import_price=.35)
        window = {**fixture.plans[fixture.old][1], 'mode': 'ontladen_naar_net'}
        settings = dict(now=slot['start'], capacity=3., max_charge=2., max_discharge=2.,
                        fallback_reserve=2., minimum_profit=.04,
                        fixed_history=dict(basis=.20))
        for committed, initial, tariff, home_price, expected in (
                (True, 2., .15, .35, True), (False, 2., .15, .35, False),
                (True, 2.5, .15, .35, False), (True, 2., None, .35, False),
                (True, 2., .15, .15, False)):
            with self.subTest(committed=committed, initial=initial, tariff=tariff, home_price=home_price):
                slot.update(export_price_floor=tariff, import_price=home_price)
                score = evaluate_battery_plan([slot], [window], **settings,
                                              committed_full=committed, initial=initial)
                self.assertEqual(score is not None, expected)

    def test_exact_solar_prefix_requires_fresh_source_admission(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        fixture.slots[0].update(solar_kwh=3., net_solar_kwh=3., export_price=.45)
        pv = {**fixture.plans[fixture.old][0], 'mode': 'laden_met_zonne_energie'}
        fixed, source = ('published_commands',), ('grid', None)
        for matching in (False, True):
            with self.subTest(matching=matching):
                result = optimize_battery_plan(candidates=iter(()),
                    simulate={fixed: [pv], source: [pv] if matching else []}.get,
                    settings=dict(slots=fixture.slots, now=fixture.now, initial=0., capacity=2.,
                                  max_charge=2., max_discharge=2., minimum_profit=.04),
                    candidate_settings=lambda v: {'fixed_history': dict(basis=None)}
                        if v is fixed else {},
                    published_plan=[pv], validate_published=lambda: fixed,
                    replay_published=lambda: source)
                self.assertEqual(result == (fixed, 'plan_retained'), matching)

    def test_bounded_proposal_replays_against_finishing_the_current_fill(self):
        fixture = PlanContinuityTest()
        fixture.setUp()
        baseline = ('finish_partial_grid_fill', None)
        bounded = ('bounded_grid_continuation', None)
        seen = []

        def simulate(variant):
            seen.append(variant)
            return {baseline: [], bounded: fixture.plans[fixture.old]}.get(variant)

        result = optimize_battery_plan(candidates=iter(()), simulate=simulate,
            settings=dict(slots=fixture.slots, now=fixture.now, initial=0., capacity=3.,
                max_charge=2., max_discharge=2., minimum_profit=.04),
            replay_baseline=baseline[0], replay_proposal=lambda: bounded)
        self.assertEqual(seen, [baseline, bounded])
        self.assertEqual(result, (bounded, 'background_plan_validated'))


class BackgroundJobTest(unittest.IsolatedAsyncioTestCase):
    async def test_stopping_worker_always_hands_off_to_latest_valid_search(self):
        prefix = dict(incumbent_recipe=('published_discharge_prefix',))
        grid = dict(incumbent_recipe=('grid',))
        for invalidate in (True, False):
            with self.subTest(invalidate=invalidate):
                c = coordinator()
                entered, finish = asyncio.Event(), asyncio.Event()
                async def submit(search):
                    entered.set()
                    await finish.wait()
                    return search()
                c.hass = SimpleNamespace(async_add_executor_job=submit, async_create_task=asyncio.create_task)
                c.async_request_refresh = AsyncMock()
                old, superseded, latest = Mock(), Mock(), Mock()
                for worker, recipe in ((old, 'old'), (superseded, 'superseded'), (latest, 'latest')):
                    worker._select_battery_plan.return_value = (([], [], [], None, (recipe,)), 'plan_improved')
                c._start_background_battery_search(old, prefix if invalidate else grid)
                await entered.wait()
                if invalidate:
                    c._invalidate_battery_replan()
                    c._start_background_battery_search(latest, prefix)
                else:
                    c._start_background_battery_search(superseded, prefix)
                    c._start_background_battery_search(latest, grid)
                finish.set()
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                superseded._select_battery_plan.assert_not_called()
                self.assertEqual(c._background_battery_proposal, ('latest',))
                c.async_request_refresh.assert_awaited_once()

    async def test_retained_prefix_replaces_stale_worker_without_overlapping(self):
        c = coordinator()
        entered, finish = asyncio.Event(), asyncio.Event()
        async def submit(search):
            entered.set()
            await finish.wait()
            return search()
        create = Mock(side_effect=asyncio.create_task)
        c.hass = SimpleNamespace(async_add_executor_job=submit, async_create_task=create)
        c.async_request_refresh = AsyncMock()
        old, replacement = Mock(), Mock()
        old._select_battery_plan.return_value = (([], [], [], None, ('stale',)), 'plan_improved')
        replacement._select_battery_plan.return_value = (([], [], [], None, ('fresh',)), 'plan_improved')
        prefix = dict(incumbent_recipe=('published_discharge_prefix',))
        c._start_background_battery_search(old, dict(incumbent_recipe=('grid',)))
        await entered.wait()
        c._start_background_battery_search(replacement, prefix)
        self.assertEqual(create.call_count, 1)
        stale = c._background_battery_job
        self.assertTrue(stale.is_set())
        finish.set()
        await asyncio.sleep(0)
        fresh = c._background_battery_job
        self.assertIsNot(fresh, stale)
        self.assertEqual(create.call_count, 2)
        c._start_background_battery_search(replacement, prefix)
        self.assertFalse(fresh.is_set())
        await asyncio.sleep(0)
        self.assertIsNone(c._background_battery_job)
        self.assertEqual(c._background_battery_proposal, ('fresh',))
        c.async_request_refresh.assert_awaited_once()

    async def test_only_actionable_background_results_trigger_a_refresh(self):
        for reason in ('no_battery_action', 'no_battery_action_timeout', 'plan_improved'):
            with self.subTest(reason=reason):
                c = coordinator()
                create = Mock(side_effect=asyncio.create_task)
                c.hass = SimpleNamespace(async_add_executor_job=AsyncMock(side_effect=lambda search: search()),
                                         async_create_task=create)
                c.async_request_refresh = AsyncMock()
                planner = Mock()
                recipe = ('grid',)
                planner._select_battery_plan.return_value = (([], [], [], None, recipe), reason)
                c._start_background_battery_search(planner, {})
                await asyncio.sleep(0)
                self.assertIsNone(c._background_battery_job)
                if reason == 'plan_improved':
                    self.assertEqual(c._background_battery_proposal, recipe)
                    c.async_request_refresh.assert_awaited_once()
                else:
                    self.assertIsNone(getattr(c, '_background_battery_proposal', None))
                    c.async_request_refresh.assert_not_called()

    async def test_soc_outage_discards_background_work(self):
        c = coordinator()
        entered, finish = asyncio.Event(), asyncio.Event()
        async def submit(search):
            entered.set()
            await finish.wait()
            return search()
        c.hass = SimpleNamespace(async_add_executor_job=submit, async_create_task=asyncio.create_task)
        c._build_pending_result = Mock()
        c.async_request_refresh = AsyncMock()
        planner = Mock()
        planner._select_battery_plan.return_value = (([], [], [], None, ('grid',)), 'plan_improved')
        c._start_background_battery_search(planner, {})
        await entered.wait()
        c._build_plan(planner_kind='battery', battery_soc_percent=None,
                      source_status={}, source_errors=[], live_battery_replan=True)
        finish.set()
        await asyncio.sleep(0)
        self.assertIsNone(c._background_battery_proposal)
        c.async_request_refresh.assert_not_called()

    async def test_worker_is_single_flight_and_cannot_publish_after_cancellation(self):
        c = coordinator()
        entered, finish = asyncio.Event(), asyncio.Event()
        async def submit(search):
            entered.set()
            await finish.wait()
            return search()
        create = Mock(side_effect=asyncio.create_task)
        c.hass = SimpleNamespace(async_add_executor_job=submit, async_create_task=create)
        c.async_request_refresh = AsyncMock()
        planner = Mock()
        planner._select_battery_plan.return_value = (([], [], [], None, ('grid',)), 'plan_improved')
        c._start_background_battery_search(planner, {})
        await entered.wait()
        c._start_background_battery_search(planner, {})
        self.assertEqual(create.call_count, 1)
        c._cancel_background_battery_search()
        finish.set()
        await asyncio.sleep(0)
        self.assertTrue(planner._select_battery_plan.call_args.kwargs['stop_requested']())
        self.assertIsNone(c._background_battery_job)
        self.assertIsNone(c._background_battery_proposal)
        c.async_request_refresh.assert_not_called()
