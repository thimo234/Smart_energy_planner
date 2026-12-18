"""End-to-end acceptance of the single battery control path."""
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import Mock, patch

from test_battery_energy_accounting import coordinator, replay_full_plan


class DispatchTest(unittest.TestCase):
    def test_persisted_cycle_cannot_change_commands(self):
        plans = []
        for charging in (True, False):
            c = coordinator()
            c._charge_session_started = charging
            c._discharge_session_started = not charging
            c._start_background_battery_search = Mock()
            _, _, r = replay_full_plan(instance=c, soc=99, profit=.02, reserve=60,
                                       isolated_cycles=True, live_battery_replan=True)
            plans.append(r.planned_battery_mode_schedule)
            self.assertEqual(r.battery_planner_engine, 'dispatch_v3')
            c._start_background_battery_search.assert_not_called()
            self.assertTrue(r.planned_battery_mode_windows)
        self.assertEqual(*plans)

from custom_components.smart_energy_planner.battery_dispatch import dispatch, OFF, HOME, SUN, GRID, ETA


class StandbyTest(unittest.TestCase):
    start = datetime.fromisoformat('2026-09-17T19:15:00+02:00')

    def replay(self, now, sample, instance=None, soc=99):
        return replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
                                reserve=60, soc_step=1, isolated_cycles=True,
                                live_battery_replan=True, sample_at=sample, instance=instance,
                                legacy_options=dict(battery_dc_charge_limit_kw=4.,
                                                    battery_dc_discharge_limit_kw=6.))[2]

    def assert_preview_only(self, result):
        self.assertTrue(result.planned_battery_mode_windows)
        self.assertEqual(result.battery_strategy, OFF)
        self.assertEqual([x['mode'] for x in result.planned_battery_mode_schedule], [OFF])
        self.assertTrue(all(w['execute_until'] == w['start']
                            for w in result.planned_battery_mode_windows))
        self.assertEqual(result.battery_planner_engine_reason, 'waiting_for_battery_soc')

    def test_only_a_numeric_change_after_start_or_recovery_grants_new_budget(self):
        c = coordinator()
        def observe(value, seconds, restored=False):
            at = self.start + timedelta(seconds=seconds)
            return c._soc_observation('sensor.soc', value, at, restored, at)
        self.assertIsNone(observe(99, 0))
        first = self.start + timedelta(seconds=120)
        self.assertEqual(observe(98, 120), first)
        self.assertEqual(observe(98., 150), first)
        self.assertIsNone(observe(None, 151))
        self.assertIsNone(observe(98, 152))
        self.assertIsNone(observe(97, 153, True))
        self.assertIsNone(observe(97, 154))
        self.assertEqual(observe(96, 155), self.start + timedelta(seconds=155))

    def test_expired_sample_preserves_preview_not_commands(self):
        for seconds in (1800, 1801, 13 * 3600):
            with self.subTest(age=seconds):
                result = self.replay(self.start, self.start - timedelta(seconds=seconds))
                self.assert_preview_only(result)
                self.assertTrue(any(w['mode'] == HOME for w in result.planned_battery_mode_windows))

    def test_no_one_second_cold_start(self):
        result = self.replay(self.start, self.start - timedelta(seconds=1799))
        self.assertEqual(result.battery_planner_engine_reason, 'waiting_for_battery_soc')
        self.assertEqual(result.battery_strategy, OFF)
        self.assertFalse(any(x['mode'] != OFF for x in result.planned_battery_mode_schedule))

    def test_missing_timestamp_never_grants_live_budget(self):
        self.assert_preview_only(self.replay(self.start, None))

    def test_late_update_then_timeout_restart_and_recovery(self):
        c = coordinator()
        sample = self.start - timedelta(hours=12)
        c.data = self.replay(self.start, sample, c)
        self.assert_preview_only(c.data)
        observed = self.start + timedelta(minutes=5, seconds=41)
        c.data = self.replay(observed, observed, c, soc=98)
        self.assertEqual(c.data.battery_strategy, HOME)
        for instance in (c, coordinator()):
            expired = self.replay(observed + timedelta(minutes=30), observed, instance, soc=98)
            self.assert_preview_only(expired)
        missing = self.replay(observed, None, c, soc=None)
        self.assertFalse(missing.planned_battery_mode_windows)
        self.assertNotEqual(missing.battery_strategy, HOME)


class WakeTest(unittest.TestCase):
    start = StandbyTest.start
    assert_preview_only = StandbyTest.assert_preview_only
    # Synthetic limits in DC kW. Binary signal must certify continuous isolation.
    profile = dict(battery_dc_charge_limit_kw=4., battery_dc_discharge_limit_kw=6.,
                   battery_standby_loss_w=10., battery_isolated_sensor='binary_sensor.isolated')

    def setup_session(self, soc=99):
        from types import SimpleNamespace
        self.c = coordinator()
        self.sample = self.start - timedelta(hours=13)
        self.c._soc_observation('sensor.soc', soc-1, self.sample-timedelta(seconds=30), False, self.sample)
        self.c._soc_observation('sensor.soc', soc, self.sample, False, self.sample)
        self.proof = SimpleNamespace(state='on', attributes={}, last_changed=self.sample+timedelta(seconds=90), last_reported=self.start)
        self.c.hass = SimpleNamespace(states=Mock())
        self.c.hass.states.get.return_value = self.proof

    def step(self, elapsed, soc=99, fresh=False, profile=None):
        now = self.start + timedelta(seconds=elapsed)
        if fresh:
            self.sample = self.c._soc_observation('sensor.soc', soc, now, False, now)
        self.c.data = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02, reserve=60,
            soc_step=1, isolated_cycles=True, live_battery_replan=True, sample_at=self.sample,
            instance=self.c, legacy_options=self.profile if profile is None else profile)[2]
        return self.c.data

    def fault_profile(self, value, elapsed=-1, restored=False):
        from types import SimpleNamespace
        status = SimpleNamespace(state=value, attributes={'restored': restored},
                                 last_changed=self.start + timedelta(seconds=elapsed))
        self.c.hass.states.get.side_effect = {
            'sensor.fault': status if value is not None else None,
            'binary_sensor.isolated': self.proof,
        }.get
        return dict(self.profile, battery_fault_sensor='sensor.fault')

    def assert_blocked(self, result, why):
        self.assertEqual(result.battery_strategy, OFF)
        self.assertEqual(result.battery_planner_engine_reason, why)
        self.assertEqual([x['mode'] for x in result.planned_battery_mode_schedule], [OFF])
        self.assertTrue(result.planned_battery_mode_windows)
        self.assertTrue(all(w['execute_until'] == w['start'] for w in result.planned_battery_mode_windows))

    def test_retired_fault_does_not_veto_fresh_or_running_command(self):
        for value in ('411.0', 'unknown', 'unavailable', 'nan', None, '0'):
            with self.subTest(value=value):
                self.setup_session()
                cfg = self.fault_profile(value, restored=value == '0')
                self.assertEqual(self.step(0, 98, True, cfg).battery_strategy, HOME)
                self.assertEqual(self.step(18, 98, False, cfg).battery_strategy, HOME)

    def test_stale_isolation_cannot_authorize_start(self):
        for report in (None, self.start-timedelta(seconds=61), self.start+timedelta(seconds=1)):
            with self.subTest(report=report):
                self.setup_session()
                self.proof.last_reported = report
                self.assert_preview_only(self.step(0))

    def test_out_of_order_cannot_rearm(self):
        self.setup_session()
        self.assertEqual(self.step(0).battery_strategy, HOME)
        for value, age in [(98, 120), (97, 60), (99, 0)]:
            old = self.sample-timedelta(seconds=age)
            self.assertIsNone(self.c._soc_observation('sensor.soc', value, old, False, self.start))

    def test_single_start_no_extension_no_retry(self):
        self.setup_session()
        for elapsed in (0, 30, 341):
            if elapsed:
                self.proof.state = 'off'  # expected during operation
            plan = self.step(elapsed)
            self.assertEqual(plan.battery_planner_engine_reason, 'awaiting_start_feedback')
            self.assertEqual([x['mode'] for x in plan.planned_battery_mode_schedule], [HOME, OFF])
            self.assertEqual(datetime.fromisoformat(plan.planned_battery_mode_schedule[-1]['at']),
                             self.start + timedelta(seconds=360))
        self.proof.state = 'on'
        self.assert_stopping(self.step(360))
        self.assert_stopping(self.step(900))

    def assert_stopping(self, result):
        self.assertEqual(result.battery_strategy, OFF)
        self.assertEqual([x['mode'] for x in result.planned_battery_mode_schedule], [OFF])
        self.assertTrue(all(w['execute_until'] == w['start'] for w in result.planned_battery_mode_windows))
        self.assertEqual(result.battery_planner_engine_reason, 'waiting_for_battery_stop')

    def test_late_soc_must_not_reverse_a_stop(self):
        for delay in (360, 429.7, 500.2, 520):
            with self.subTest(delay=delay):
                self.setup_session()
                self.assertEqual(self.step(0).battery_strategy, HOME)
                self.proof.state = 'off'
                # First refresh may be later than the sensor's programmed OFF.
                self.assert_stopping(self.step(delay, 98, fresh=True))
                self.proof.state = 'on'
                self.proof.last_reported = self.start + timedelta(seconds=540)
                self.assert_stopping(self.step(540, 98))  # old transition
                self.proof.last_changed = self.start + timedelta(seconds=480)
                self.assert_stopping(self.step(665, 98))  # stale confirmation
                self.proof.last_reported = self.start + timedelta(seconds=670)
                self.assertEqual(self.step(670, 98).battery_strategy, HOME)

    def test_interrupted_start_keeps_stop_guard_even_with_early_confirmation(self):
        self.setup_session()
        self.assertEqual(self.step(0).battery_strategy, HOME)
        self.assertEqual(self.step(100, profile={}).battery_strategy, OFF)
        self.proof.last_changed = self.start + timedelta(seconds=210)
        self.proof.last_reported = self.start + timedelta(seconds=240)
        self.assert_stopping(self.step(240, 98, fresh=True))
        self.assert_stopping(self.step(250, 98))
        self.proof.last_reported = self.start + timedelta(seconds=399)
        self.assert_stopping(self.step(399, 98))
        self.assertEqual(self.step(400, 98).battery_strategy, HOME)

    def test_blocked_home_start_does_not_spend_observation(self):
        self.setup_session()
        self.c._last_direction = GRID, self.start.timestamp()
        self.assertEqual(self.step(0).battery_strategy, OFF)
        self.proof.last_reported = self.start + timedelta(seconds=300)
        self.assertEqual(self.step(300).battery_strategy, HOME)
        self.assertEqual(self.step(660).battery_strategy, OFF)

    def test_change_during_start_resumes_normal_planning(self):
        self.setup_session()
        self.assertEqual(self.step(0).battery_strategy, HOME)
        result = self.step(341, 98, fresh=True)
        self.assertEqual(result.battery_strategy, HOME)
        self.assertEqual(result.battery_planner_engine_reason, 'forecast_cost')
        self.assertGreater(datetime.fromisoformat(result.planned_battery_mode_schedule[-1]['at']),
                           self.start + timedelta(seconds=360))

    def test_no_start_without_proof_or_with_insufficient_reserve(self):
        self.setup_session()
        self.assert_blocked(self.step(0, profile={}), 'battery_preview_only')
        self.proof.attributes['restored'] = True
        self.assert_preview_only(self.step(0))
        self.proof.attributes.clear()
        self.proof.state = 'off'
        self.assert_preview_only(self.step(0))
        self.proof.state = 'on'
        self.assert_preview_only(self.step(0, profile=dict(self.profile, battery_standby_loss_w=400)))
        self.c._soc_seen = None
        self.assert_preview_only(self.step(0))
        self.setup_session(69)
        result = self.step(0, 69)
        self.assert_blocked(result, 'scheduled_standby')
        self.assertTrue(any(w['mode'] == HOME for w in result.planned_battery_mode_windows))
        self.assert_preview_only(self.step(900, 69))  # insufficient budget even at the peak
        self.setup_session(60)
        result = self.step(0, 60)
        self.assert_blocked(result, 'forecast_cost')
        self.assertTrue(all(w['mode'] == OFF for w in result.planned_battery_mode_windows))
        self.assertFalse(result.battery_plan_rejection_reasons)


class PurchaseMarginTest(unittest.TestCase):
    start = datetime(2026, 12, 18, 19, tzinfo=timezone.utc)

    def replay(self, tariffs, *, soc=94, margin=.10, demand=2., instance=None):
        data = dict(upcoming_energy_price_windows=[], estimated_hourly_home_demand=[],
                    estimated_hourly_solar_forecast=[])
        for i, price in enumerate(tariffs):
            hour = self.start + timedelta(hours=i)
            window = dict(start=hour.isoformat(), end=(hour + timedelta(hours=1)).isoformat())
            if demand is not None:
                data['estimated_hourly_home_demand'].append(dict(**window, estimated_kwh=demand))
            data['estimated_hourly_solar_forecast'].append(dict(**window, estimated_kwh=0.))
            for j in range(4):
                at = hour + timedelta(minutes=15*j)
                data['upcoming_energy_price_windows'].append(dict(
                    start=at.isoformat(), end=(at + timedelta(minutes=15)).isoformat(),
                    price=price, price_known=True))
        return replay_full_plan(timestamp=self.start.isoformat(), fixture_data=data, instance=instance,
                                soc=soc, profit=margin, reserve=60, sample_at=self.start, soc_step=1.,
                                isolated_cycles=True, live_battery_replan=True,
                                legacy_options={'battery_apx_control': True})[2]

    def test_reload_then_peak_uses_stock_without_uneconomic_refill(self):
        prices = [.350, .345, .236, .340, .340]
        c = coordinator()
        missing = self.replay(prices, demand=None, instance=c)
        self.assertEqual(missing.battery_strategy, OFF)
        c.data = missing
        result = self.replay(prices, instance=c)
        self.assertEqual(result.battery_strategy, HOME)
        start, stop = result.planned_battery_mode_schedule[:2]
        self.assertEqual((start['mode'], stop['mode']), (HOME, OFF))
        self.assertGreater(datetime.fromisoformat(stop['at']), self.start)
        self.assertIsNone(result.next_charge_window_start)
        self.assertIsNotNone(self.replay(prices, margin=.02).next_charge_window_start)
        at_floor = self.replay(prices, soc=60)
        self.assertEqual(at_floor.battery_strategy, OFF)
        self.assertIsNone(at_floor.next_charge_window_start)
        self.assertIsNone(at_floor.next_discharge_window_start)

    def test_grid_needs_additional_demand_and_margin_after_losses(self):
        # 34 ct minus 23.6 ct passes before losses, not after them.
        for peak in (.34, .36):
            result = self.replay([.236, peak, peak], soc=60)
            self.assertIsNone(result.next_charge_window_start)
        profitable = self.replay([.236, .42, .42], soc=60)
        self.assertEqual(profitable.battery_strategy, GRID)
        self.assertIsNotNone(profitable.next_discharge_window_start)
        covered = self.replay([.236, .42], soc=94)
        self.assertIsNone(covered.next_charge_window_start)
        self.assertIsNotNone(covered.next_discharge_window_start)

    def test_save_limited_stock_for_the_higher_peak(self):
        result = self.replay([.30, .35, .345, .236])
        self.assertEqual(result.battery_strategy, OFF)
        self.assertIsNotNone(result.next_discharge_window_start)
        self.assertEqual(datetime.fromisoformat(result.next_discharge_window_start),
                         self.start + timedelta(hours=1))
        self.assertIsNone(result.next_charge_window_start)


class EconomicTest(unittest.TestCase):
    start = datetime(2026, 12, 16, tzinfo=timezone.utc)

    def slots(self, *pairs):
        return [dict(start=self.start + timedelta(minutes=15*i),
                     end=self.start + timedelta(minutes=15*(i+1)),
                     price_known=True, demand_known=True, net_kw=net,
                     import_price=p, export_price=p-.12, export_price_floor=p-.12)
                for i, (p, net) in enumerate(pairs)]

    def plan(self, slots, soc=9.9, **kw):
        kw.setdefault('sample_at', self.start)
        kw.setdefault('dc_limits', (2.5, 3 / ETA))
        return dispatch(slots, self.start, soc, 10, 6, 2.5, 3, .02, **kw)[0]

    def test_direction_change_requires_new_authorization(self):
        slots = self.slots((.9, -2.), (-.15, -1.), (.6, -3.))
        for slot in slots:
            for key in ('start', 'end'):
                slot[key] -= timedelta(minutes=7)
        rows = self.plan(slots, soc=8., continuing=HOME)
        first, second = rows[:2]
        self.assertEqual((first['mode'], second['mode']), (HOME, GRID))
        self.assertEqual(first['execute_until'], first['end'])
        self.assertEqual(second['execute_until'], second['start'])

    def test_zero_discharge_preserves_charging_and_never_uses_home(self):
        for price, net, mode in ((-.15, -1., GRID), (.20, 3., SUN), (.45, -7., OFF)):
            with self.subTest(mode=mode):
                slots = self.slots((price, net), (.30, -3.))
                slots[0]['export_price'] = .01
                plan, why = dispatch(slots, self.start, 5., 10., 2., 2.5, 0., .02,
                                     continuing=HOME, sample_at=self.start, dc_limits=(4., 6.))
                self.assertEqual(why, 'forecast_cost')
                self.assertFalse(any(w['mode'] == HOME for w in plan))
                self.assertEqual(plan[0]['mode'], mode)
                self.assertEqual(plan[0]['execute_until'] != plan[0]['start'], mode != OFF)

    def test_zero_discharge_does_not_bypass_missing_bounds_or_stale_soc(self):
        for stamp, bounds, why in ((None, (4., 6.), 'waiting_for_battery_soc'),
                                   (self.start, None, 'battery_preview_only')):
            with self.subTest(why=why):
                plan, reason = dispatch(self.slots((-.15, -1.)), self.start, 5., 10., 2.,
                                        2.5, 0., .02, sample_at=stamp, dc_limits=bounds)
                self.assertEqual(reason, why)
                self.assertEqual(plan[0]['mode'], GRID)
                self.assertEqual(plan[0]['execute_until'], plan[0]['start'])
        for invalid in (-1., float('nan'), float('inf'), None, False):
            with self.subTest(invalid=invalid):
                self.assertEqual(dispatch(self.slots((-.15, -1.)), self.start, 5., 10., 2.,
                                          2.5, invalid, .02, sample_at=self.start, dc_limits=(4., 6.)),
                                 ([], 'invalid_battery_inputs'))

    def test_six_kw_with_old_measurement_and_five_minute_run_on(self):
        # Do not clip simulated SOC: even one excess second must be visible.
        for mode, price, net in ((HOME, .45, -7.), (GRID, -.2, 0.), (SUN, .125, 7.)):
            for age in (0, 60, 600):
                active = 0
                for soc in range(19, 101):
                    plan, _ = dispatch(self.slots((price, net)), self.start, soc / 10, 10., 2.,
                                       2.5, 3., .02, continuing=mode, reference=.1,
                                       sample_at=self.start - timedelta(seconds=age),
                                       soc_step=1., dc_limits=(6., 6.))
                    end = datetime.fromisoformat(plan[0]['execute_until'])
                    seconds = (end - self.start).total_seconds()
                    if not seconds:
                        continue
                    active += 1
                    self.assertEqual(plan[0]['mode'], mode)
                    change = .1 + (age + seconds + 300) * 6 / 3600
                    battery = soc / 10 - change if mode == HOME else soc / 10 + change
                    self.assertTrue(2. - 1e-6 <= battery <= 10. + 1e-6,
                                    (mode, age, soc, seconds, battery))
                self.assertGreater(active, 0, (mode, age))

    def test_running_discharge_preserves_twenty_percent_through_delayed_stop(self):
        rows = self.slots((.45, -7.))
        # Test envelope: 6 kW DC for up to another five minutes after OFF.
        # The metered value may overstate the actual charge by one point.
        for soc in (19, 20, 21, 24, 25, 26, 27, 30, 50, 99):
            with self.subTest(soc=soc):
                plan, _ = dispatch(rows, self.start, soc / 10, 10., 2., 2.5, 3., .02,
                                   continuing=HOME, sample_at=self.start, soc_step=1.,
                                   reference=.1, dc_limits=(4., 6.))
                seconds = (datetime.fromisoformat(plan[0]['execute_until']) - self.start).total_seconds()
                if soc <= 26:
                    self.assertEqual(seconds, 0.)
                else:
                    self.assertEqual(plan[0]['mode'], HOME)
                    self.assertGreater(seconds, 0.)
                    self.assertGreaterEqual(soc / 10 - .1 - (seconds + 300) * 6 / 3600, 2. - 1e-6)

    def test_power_limits_are_not_forecast_rates(self):
        for mode, stock, price, net, kw in [(HOME, 6.7, .65, -2, 6.), (GRID, 9.5, -.2, 0, 4.)]:
            with self.subTest(mode=mode):
                rows = self.slots((price, net), (.2, -1))
                before = self.plan(rows, stock, continuing=mode)[0]
                first = self.plan(rows, stock, continuing=mode, dc_limits=(4., 6.))[0]
                self.assertEqual(first['mode'], mode)
                seconds = (datetime.fromisoformat(first['execute_until']) - self.start).total_seconds()
                self.assertGreater(seconds, 0)
                margin = (stock - 6 if mode == HOME else 10 - stock) - .1
                self.assertLessEqual((seconds + 300) * kw / 3600, margin + 1e-6)
                self.assertLess(first['execute_until'], before['execute_until'])

    def test_invalid_limits_block_execution(self):
        rows = self.slots((.65, -2), (.20, -1))
        for limits in ((0,6), (4,None), (4,float('nan')), (4,'6'), (True,6)):
            self.assertEqual(dispatch(rows,self.start,9.9,10,6,2.5,3,.02,
                                      sample_at=self.start, dc_limits=limits)[1], 'invalid_battery_inputs')

    def test_undeclared_precision_keeps_a_point_of_margin(self):
        rows = self.slots((.65, -2), (.20, -1))
        default = self.plan(rows, 6.5, continuing=HOME)[0]
        explicit = self.plan(rows, 6.5, continuing=HOME, soc_step=1)[0]
        self.assertEqual(default['execute_until'], explicit['execute_until'])

    def test_sample_does_not_grant_another_budget(self):
        rows = self.slots((.65, -2), (.20, -1))
        first = self.plan(rows, 6.5, continuing=HOME, sample_at=self.start)[0]
        end = datetime.fromisoformat(first['execute_until'])
        self.assertGreater(end, self.start)
        for later in (self.start + timedelta(minutes=3), self.start + timedelta(minutes=5)):
            with self.subTest(later=later):
                second = dispatch(rows, later, 6.5, 10, 6, 2.5, 3, .02,
                                  continuing=HOME, sample_at=self.start, dc_limits=(2.5, 3 / ETA))[0][0]
                # Once the budget is spent the new interval starts and ends at 'later'.
                self.assertEqual(datetime.fromisoformat(second['execute_until']), max(later, end))

    def test_no_short_restarts_at_reserve(self):
        rows = self.slots((.65, -2), (.20, -1))
        first = self.plan(rows, 6.7)[0]
        self.assertEqual(first['execute_until'], first['start'])

    def test_no_token_top_up(self):
        self.assertEqual(self.plan(self.slots((.26, 0), (.36, -3)))[0]['mode'], OFF)

    def test_no_repeated_start_cost_or_repricing_of_inventory(self):
        # 0.1 kWh at a premium worth less than a new start but worth continuing.
        rows = self.slots((.36, -.4))
        self.assertEqual(self.plan(rows, reference=.26)[0]['mode'], OFF)
        self.assertEqual(self.plan(rows, reference=.26, continuing=HOME)[0]['mode'], HOME)

    def test_estimated_sale_cannot_fund_grid_charge(self):
        rows = self.slots((.25, 0), (.55, -3))
        active = self.plan(rows, 6)[0]
        self.assertEqual(active['mode'], GRID)
        self.assertNotEqual(active['execute_until'], active['start'])
        rows[1]['price_known'] = False
        self.assertEqual(self.plan(rows, 6)[0]['mode'], OFF)

    def test_repeated_hour_uses_real_elapsed_time(self):
        from zoneinfo import ZoneInfo
        zone = ZoneInfo('Europe/Amsterdam')
        self.start = datetime(2026, 10, 25, 0, 50, tzinfo=timezone.utc)
        rows = self.slots((.25, 0), (.55, -3))
        self.start = self.start.astimezone(zone)
        for row in rows:
            for key in ('start', 'end'):
                row[key] = row[key].astimezone(zone)
        first = self.plan(rows, 6)[0]
        self.assertEqual(first['mode'], GRID)
        end = datetime.fromisoformat(first['execute_until'])
        self.assertEqual(end.timestamp() - self.start.timestamp(), 900)

    def test_incomplete_telemetry(self):
        for soc in (None, float('nan'), -1, 10.1):
            self.assertFalse(self.plan(self.slots((.1, 0), (.5, -2)), soc))
        for key in ('price_known', 'demand_known', 'net_kw', 'import_price'):
            rows=self.slots((.1, 0), (.5, -2))
            del rows[0][key]
            self.assertFalse(self.plan(rows))

    def test_no_command_across_gap_or_unknown_export(self):
        rows = self.slots((.3, 1), (.3, 0), (.55, -3))
        rows[0]['export_price'] = None
        self.assertEqual([x['mode'] for x in self.plan(rows[::2], 7)], [OFF])

    def test_only_profitable_cycles(self):
        for p, expected in ((.29, [OFF, OFF]), (.55, [GRID, HOME, OFF])):
            cmds = self.plan(self.slots((.25, 0), (p, -3)), 6)
            self.assertEqual([w['mode'] for w in cmds], expected)
            if p == .55:
                seconds = (datetime.fromisoformat(cmds[1]['end']) - datetime.fromisoformat(cmds[1]['start'])).total_seconds()
                self.assertAlmostEqual(seconds * 3 / 3600, .25*2.5*.90)

    def test_invalid_soc_integration(self):
        for soc in (-1, 101, float('nan')):
            r=replay_full_plan(soc=soc, isolated_cycles=True)[2]
            self.assertFalse(any(w['mode'] != OFF for w in r.planned_battery_mode_windows))
            self.assertEqual(r.battery_planner_engine_reason, 'missing_data')

    def test_home_command_expires_before_worst_case_floor(self):
        rows = self.slots((.55, -.5))
        cmds = self.plan(rows, 6.1, reference=.26, continuing=HOME)
        self.assertEqual(cmds[0]['mode'], HOME)
        expiry = datetime.fromisoformat(cmds[0]['execute_until'])
        self.assertLessEqual((expiry-self.start).total_seconds(), 3600*.1*ETA/3 + 1e-6)


class ApxCapacityTest(unittest.TestCase):
    start = StandbyTest.start
    # Synthetic bounds for this test only; not inferred from the inverter name.
    limits = dict(battery_dc_charge_limit_kw=4., battery_dc_discharge_limit_kw=6.)

    def replay(self, soc, reserve=20, limits=None, age=0, instance=None):
        return replay_full_plan(
            timestamp=self.start.isoformat(), soc=soc, profit=.02, reserve=reserve,
            max_charge=2.5, soc_step=1, tax_deduction=.12, isolated_cycles=True,
            live_battery_replan=True, sample_at=self.start - timedelta(seconds=age),
            legacy_options=limits, instance=instance)[2]

    def test_disabling_discharge_retracts_running_order_without_losing_plan(self):
        c = coordinator()
        c.data = self.replay(50, limits=self.limits)
        self.assertEqual(c.data.battery_strategy, HOME)
        disabled = dict(self.limits, battery_max_discharge_kw=0.)
        after = self.replay(50, limits=disabled, instance=c)
        self.assertEqual(after.battery_planner_engine_reason, 'forecast_cost')
        self.assertTrue(after.planned_battery_mode_windows)
        self.assertEqual(after.battery_strategy, OFF)
        for rows in (after.planned_battery_mode_windows, after.planned_battery_mode_schedule):
            self.assertNotIn(HOME, [row['mode'] for row in rows])

    def test_capacity_is_not_derated_twice(self):
        for soc, reserve, usable, mode in (
                (100, 20, 8, HOME), (99, 20, 7.9, HOME), (50, 20, 3, HOME),
                (100, 60, 4, HOME), (50, 60, 0, OFF), (21, 20, .1, OFF),
                (20, 20, 0, OFF), (19, 20, 0, OFF), (20, 0, 0, OFF)):
            with self.subTest(soc=soc, reserve=reserve):
                r = self.replay(soc, reserve, self.limits)
                self.assertAlmostEqual(r.battery_total_energy_kwh, soc / 10)
                self.assertAlmostEqual(r.battery_energy_available_for_discharge_kwh, usable)
                self.assertEqual(r.battery_strategy, mode)
                self.assertEqual(r.planned_battery_mode_schedule[0]['mode'], mode)
                self.assertEqual(r.planned_battery_mode_schedule[-1]['mode'], OFF)

    def test_no_bounds_no_commands_even_after_active_replan(self):
        c = coordinator()
        for previous in (None, self.replay(50, limits=self.limits)):
            with self.subTest(running=previous is not None):
                c.data = previous
                r = self.replay(50, instance=c)
                self.assertTrue(any(w['mode'] == HOME for w in r.planned_battery_mode_windows))
                self.assertEqual(r.battery_strategy, OFF)
                self.assertEqual([x['mode'] for x in r.planned_battery_mode_schedule], [OFF])
                self.assertEqual(r.battery_planner_engine_reason, 'battery_preview_only')

    def test_zero_on_either_configuration_field_disables_commands(self):
        for charge, discharge in ((0, 0), (0, 6), (4, 0)):
            with self.subTest(charge=charge, discharge=discharge):
                result = self.replay(50, limits=dict(battery_dc_charge_limit_kw=charge,
                                                     battery_dc_discharge_limit_kw=discharge))
                self.assertEqual(result.battery_strategy, OFF)
                self.assertTrue(result.planned_battery_mode_windows)
                self.assertEqual(result.battery_planner_engine_reason, 'battery_preview_only')

    def test_standby_without_proof_does_not_start_on_old_soc(self):
        r = self.replay(50, limits=self.limits, age=13*3600)
        self.assertEqual(r.battery_strategy, OFF)
        self.assertEqual(r.battery_planner_engine_reason, 'waiting_for_battery_soc')

    def test_no_power_bounds_do_not_use_forecast_as_safety_limit(self):
        for price, net, mode, stock in ((.65, -2, HOME, 3.1), (-.2, 0, GRID, 6.)):
            with self.subTest(mode=mode):
                rows = EconomicTest().slots((price, net), (.2, -1))
                now = rows[0]['start']
                plan, why = dispatch(rows, now, stock, 10., 2., 2.5, 3., .02,
                                     sample_at=now - timedelta(seconds=5), soc_step=1.)
                self.assertEqual(plan[0]['mode'], mode)
                self.assertTrue(all(w['execute_until'] == w['start'] for w in plan))
                self.assertEqual(why, 'battery_preview_only')


class HomeStandbyTest(unittest.TestCase):
    start = datetime.fromisoformat('2026-12-18T15:15:00+01:00')

    def setUp(self):
        from types import SimpleNamespace
        self.c = coordinator()
        self.old = self.start - timedelta(hours=2)
        self.mode = SimpleNamespace(state='Accu uit', attributes={},
                                    last_changed=self.old - timedelta(minutes=20))
        self.c.hass = SimpleNamespace(data={}, states={'select.mode': self.mode})
        self.options = dict(ApxCapacityTest.limits, battery_home_cutoff_mode='select.mode')

        def row(at, minutes, **extra):
            return dict(start=at.isoformat(), end=(at + timedelta(minutes=minutes)).isoformat(), **extra)

        self.fixture = dict(
            upcoming_energy_price_windows=[row(self.start + timedelta(minutes=i*15), 15,
                price=.45 if i < 8 else .18, price_known=True) for i in range(12)],
            estimated_hourly_solar_forecast=[],
            estimated_hourly_home_demand=[row(self.start.replace(minute=0) + timedelta(hours=i),
                60, estimated_kwh=1.6) for i in range(4)])

    def tick(self, elapsed=0, soc=98, changed=None, restored=False, reserve=60):
        now = self.start + timedelta(seconds=elapsed)
        sample = self.c._soc_observation('sensor.soc', soc, changed or self.old, restored, now)
        self.c.data = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
            reserve=reserve, soc_step=1, isolated_cycles=True, live_battery_replan=True,
            sample_at=sample, instance=self.c, legacy_options=self.options, fixture_data=self.fixture)[2]
        return self.c.data

    def test_apx_without_old_settings_starts_once_even_if_inverter_ignores_command(self):
        for fault in (None, 'unavailable', '411', '0'):
            with self.subTest(fault=fault):
                self.setUp()
                self.options = {'battery_apx_control': True}
                self.c.hass.states.clear()
                if fault is not None:
                    self.options['battery_fault_sensor'] = 'sensor.fault'
                    self.c.hass.states['sensor.fault'] = Mock(state=fault, attributes={}, last_changed=self.old)
                result = self.tick()
                self.assertEqual(result.battery_strategy, HOME)
                window = result.planned_battery_mode_windows[0]
                self.assertEqual(window['execute_until'], window['end'])
                self.assertEqual(self.tick(899).battery_strategy, HOME)
                expired = self.tick(900)
                self.assertEqual(expired.battery_strategy, OFF)
                self.assertTrue(expired.planned_battery_mode_windows)
                self.assertEqual(expired.battery_planner_engine_reason, 'battery_start_budget_spent')

    def test_preview_then_start_and_expire_on_unchanged_soc(self):
        self.options['battery_fault_sensor'] = 'sensor.fault'
        self.c.hass.states['sensor.fault'] = Mock(state='0', attributes={},
            last_changed=self.old + timedelta(microseconds=447))
        self.fixture['upcoming_energy_price_windows'].insert(0, dict(
            start=(self.start - timedelta(minutes=15)).isoformat(), end=self.start.isoformat(),
            price=.18, price_known=True))
        preview = self.tick(-900)
        self.assertEqual(preview.battery_strategy, OFF)
        self.assertEqual(preview.planned_battery_mode_windows[1]['mode'], HOME)
        self.assertEqual(preview.battery_planner_engine_reason, 'scheduled_standby')
        self.assertFalse(preview.battery_plan_rejection_reasons)
        self.assertFalse(preview.source_errors)
        self.assertEqual(self.tick().battery_strategy, HOME)
        expiry = self.tick(900)
        self.assertEqual(expiry.battery_strategy, OFF)
        self.assertEqual(expiry.battery_planner_engine_reason, 'battery_start_budget_spent')

    def test_upgrade_ignores_retired_mode_and_fault_latch(self):
        self.c.hass.states.clear()
        self.options['battery_fault_sensor'] = 'sensor.missing'
        self.tick(-900)
        state = self.snapshot(-900)
        state.update(hard_fault=True, fault_recovery_after=self.start.timestamp())
        self.reload_snapshot(0)
        self.assertEqual(self.tick().battery_strategy, HOME)
        self.assertNotIn('fault_recovery_after', self.snapshot(0))

    def test_available_soc_starts_same_price_peak_once(self):
        for prior, recent in ((None, False), (98, False), (98, True), (99, False), (99, True)):
            with self.subTest(prior=prior, recent=recent):
                self.setUp()
                if prior:
                    self.c._soc_observation('sensor.soc', prior, self.old-timedelta(seconds=30), False, self.old)
                result = self.tick(changed=self.start if recent else self.old)
                first = result.planned_battery_mode_windows[0]
                self.assertEqual(first['mode'], HOME)
                self.assertEqual(result.battery_strategy, HOME)
                self.assertEqual(result.planned_battery_mode_schedule[0]['mode'], HOME)
                self.assertEqual(first['execute_until'], first['end'])
                fresh = prior == 99 and recent
                self.assertEqual(result.battery_planner_engine_reason,
                                 'forecast_cost' if fresh else 'awaiting_start_feedback')

    def test_delayed_ack_and_equal_reports_never_renew_deadline(self):
        for elapsed in (0, 60, 300, 600, 899, 900, 1500):
            if elapsed == 300:
                self.mode.state, self.mode.last_changed = 'alleen ontladen', self.start + timedelta(seconds=90)
            if elapsed == 1500:
                self.mode.state, self.mode.last_changed = 'Accu uit', self.start + timedelta(seconds=920)
            result = self.tick(elapsed, changed=self.old+timedelta(seconds=elapsed))
            self.assertEqual(result.battery_strategy, HOME if elapsed < 900 else OFF)
            if elapsed < 900:
                self.assertEqual(result.planned_battery_mode_schedule[1]['at'],
                                 (self.start + timedelta(seconds=900)).isoformat())

    def test_real_drop_hands_over_and_floor_stops(self):
        self.assertEqual(self.tick().battery_strategy, HOME)
        self.mode.state, self.mode.last_changed = 'alleen ontladen', self.start
        result = self.tick(300, 97, self.start+timedelta(seconds=300))
        self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason), (HOME, 'forecast_cost'))
        self.assertEqual(self.tick(600, 60, self.start+timedelta(seconds=600)).battery_strategy, OFF)

    def test_no_blind_or_underfunded_discharge(self):
        for case in ('restored', 'near reserve', 'at floor', 'bad isolation'):
            with self.subTest(case=case):
                self.setUp()
                if case == 'bad isolation':
                    self.options['battery_isolated_sensor'] = 'binary_sensor.missing'
                soc = {'near reserve': 79, 'at floor': 60}.get(case, 98)
                self.assertEqual(self.tick(soc=soc, restored=case == 'restored').battery_strategy, OFF)

    def test_clean_start_independent_of_zero_report_order(self):
        for delta in (-1000000, 0, 448, 20000000):
            with self.subTest(delta=delta):
                self.setUp()
                self.options['battery_fault_sensor'] = 'sensor.fault'
                self.c.hass.states['sensor.fault'] = Mock(
                    state='0', attributes={}, last_changed=self.old + timedelta(microseconds=delta))
                self.assertEqual(self.tick().battery_strategy, HOME)
                self.assertEqual(self.tick(900).battery_strategy, OFF)

    def test_reversal_guard_and_interruption_ignore_retired_mode(self):
        self.c._last_direction = GRID, self.start.timestamp()
        self.assertEqual(self.tick().battery_strategy, OFF)
        self.assertEqual(self.tick(300).battery_strategy, HOME)
        self.mode.state = 'alleen ontladen'
        self.mode.last_changed = self.start + timedelta(seconds=310)
        self.assertEqual(self.tick(330).battery_strategy, HOME)
        self.mode.state = 'Accu uit'
        self.mode.last_changed = self.start + timedelta(seconds=340)
        self.assertEqual(self.tick(360).battery_strategy, HOME)
        self.options['battery_apx_control'] = False
        self.assertEqual(self.tick(390).battery_strategy, OFF)
        self.options['battery_apx_control'] = True
        self.assertEqual(self.tick(720).battery_strategy, OFF)

    def stopped_home(self, elapsed=69, soc=94, fresh=True):
        self.options = {'battery_apx_control': True}
        if fresh:
            self.c._soc_observation('sensor.soc', soc + 1, self.old, False, self.old)
        first = self.tick(0, soc, self.start)
        self.assertEqual((first.battery_strategy, first.battery_planner_engine_reason),
                         (HOME, 'forecast_cost' if fresh else 'awaiting_start_feedback'))
        self.options['battery_apx_control'] = False
        self.assertEqual(self.tick(elapsed, soc, self.start).battery_strategy, OFF)
        self.options['battery_apx_control'] = True
        return self.snapshot(elapsed)

    def legacy_history(self):
        from types import SimpleNamespace

        def row(seconds, value, **attributes):
            return SimpleNamespace(last_updated=self.start + timedelta(seconds=seconds),
                                   state=value, attributes=attributes)

        def command(seconds, mode, soc, reason='missing_data'):
            return row(seconds, mode, source_entities={'battery_soc_sensor': 'sensor.soc'},
                       battery_planner_engine_reason=reason, battery_soc_percent=soc)

        return ([row(-48, '95'), row(0, '94'), row(2276, 'unavailable'), row(2277, '94')],
                [command(-48, HOME, 95., 'forecast_cost'), row(63, 'unavailable'),
                 command(68, OFF, 94.), command(2275.9, OFF, None),
                 row(2290, 'unavailable'), command(2294, OFF, 94.)])

    def legacy_tick(self, rows, seconds=2295):
        import asyncio
        from unittest.mock import AsyncMock

        self.reload_snapshot(seconds)
        now = self.start + timedelta(seconds=seconds)
        report = self.start + timedelta(seconds=2277)
        self.c._soc_observation('sensor.soc', 94, report, False, now)
        with patch.object(self.c, '_async_legacy_history', new=AsyncMock(return_value=rows)):
            asyncio.run(self.c._async_recover_legacy_home(now))
        return self.tick(seconds, 94, report)

    def test_restore_measured_legacy_home_once_then_timeout_and_reload(self):
        state = self.stopped_home(69, 94, fresh=True)
        state.pop('dispatch_guard_version', None)
        state.pop('measured_home', None)
        plan = self.legacy_tick(self.legacy_history())
        self.assertEqual(plan.battery_strategy, HOME)
        self.assertEqual(plan.battery_planner_engine_reason, 'awaiting_start_feedback')
        self.assertEqual(plan.planned_battery_mode_schedule[1],
                         dict(at=(self.start + timedelta(seconds=3195)).isoformat(), mode=OFF))
        self.assertEqual(self.tick(3195, 94, self.start + timedelta(seconds=2277)).battery_strategy, OFF)
        self.snapshot(3195)
        self.assertEqual(self.legacy_tick(self.legacy_history(), 3600).battery_strategy, OFF)

    def test_legacy_waits_once_for_recorder_after_reload(self):
        import asyncio
        from unittest.mock import AsyncMock
        state = self.stopped_home(69, 94, fresh=False)
        state.pop('dispatch_guard_version', None)
        soc, commands = self.legacy_history()
        recovered = commands.pop()
        first = self.legacy_tick((soc, commands))
        self.assertEqual(first.battery_strategy, OFF)
        self.assertEqual(first.battery_planner_engine_reason, 'battery_start_budget_spent')
        recovered.state = first.battery_strategy
        recovered.attributes['battery_planner_engine_reason'] = first.battery_planner_engine_reason
        recovered.last_updated = self.start + timedelta(seconds=2298)
        commands.append(recovered)
        with patch.object(self.c, '_async_legacy_history', new=AsyncMock(return_value=(soc, commands))):
            asyncio.run(self.c._async_recover_legacy_home(self.start + timedelta(seconds=2355)))
        self.assertEqual(self.tick(2355, 94, self.start + timedelta(seconds=2277)).battery_strategy, HOME)

    def test_legacy_requires_same_soc_source_and_consistent_stop_and_standby(self):
        for index in (0, 2, 3, -1):
            for field, value in (
                ('source_entities', {'battery_soc_sensor': 'sensor.other'}),
                ('source_entities', {}),
                ('battery_planner_engine_reason', 'awaiting_start_feedback'),
                ('battery_soc_percent', 91.),
            ):
                with self.subTest(index=index, field=field, value=value):
                    self.setUp()
                    self.stopped_home(69, 94, fresh=False).pop('dispatch_guard_version')
                    soc, commands = self.legacy_history()
                    commands[index].attributes[field] = value
                    self.assertEqual(self.legacy_tick((soc, commands)).battery_strategy, OFF)

    def test_legacy_null_soc_only_during_standby_source_outage(self):
        for index in (2, -1):
            with self.subTest(index=index):
                self.setUp()
                self.stopped_home(69, 94, fresh=False).pop('dispatch_guard_version')
                soc, commands = self.legacy_history()
                commands[index].attributes['battery_soc_percent'] = None
                self.assertEqual(self.legacy_tick((soc, commands)).battery_strategy, OFF)

    def test_legacy_recorder_includes_initial_home_and_attribute_only_off_updates(self):
        import asyncio
        import homeassistant.helpers as helpers
        from unittest.mock import AsyncMock

        self.stopped_home(69, 94, fresh=False).pop('dispatch_guard_version')
        self.reload_snapshot(2295)
        now = self.start + timedelta(seconds=2295)
        report = self.start + timedelta(seconds=2277)
        self.c._soc_observation('sensor.soc', 94, report, False, now)
        soc, commands = self.legacy_history()
        start = self.start - timedelta(seconds=120)
        commands[0].last_updated = start
        commands[3].last_changed = commands[2].last_updated
        commands[3].attributes['battery_planner_engine_reason'] = 'awaiting_start_feedback'
        registry, history, recorder = Mock(), Mock(), Mock()
        registry.async_get_entity_id.return_value = 'sensor.renamed_strategy'
        history.get_significant_states.return_value = {'sensor.soc': soc, 'sensor.renamed_strategy': commands}
        recorder.async_add_executor_job = AsyncMock(side_effect=lambda load: load())
        env = self.c._async_legacy_history.__globals__
        with patch.object(helpers, 'entity_registry', create=True) as er, patch.dict(
                env, history=history, get_recorder_instance=Mock(return_value=recorder)):
            er.async_get.return_value = registry
            asyncio.run(self.c._async_recover_legacy_home(now))
        registry.async_get_entity_id.assert_called_once_with(
            'sensor', env['DOMAIN'], f'{self.c.planner_entry.entry_id}_battery_strategy')
        history.get_significant_states.assert_called_once_with(
            self.c.hass, start, now, ['sensor.soc', 'sensor.renamed_strategy'],
            include_start_time_state=True, significant_changes_only=False, no_attributes=False)
        self.assertEqual(self.tick(2295, 94, report).battery_strategy, OFF)

    def test_legacy_history_rejects_ambiguous_or_spent_attempts(self):
        for case in ('cold', 'restored', 'unknown', 'missing', 'changed', 'no_stop',
                     'retry', 'gap', 'current', 'missing_budget', 'null_budget'):
            with self.subTest(case=case):
                self.setUp()
                state = self.stopped_home(69, 94, fresh=False)
                if case != 'current':
                    state.pop('dispatch_guard_version', None)
                soc, commands = self.legacy_history()
                if case == 'cold':
                    commands[0].attributes['battery_planner_engine_reason'] = 'awaiting_start_feedback'
                elif case == 'restored':
                    soc[1].attributes['restored'] = True
                elif case == 'unknown':
                    soc[1].state = 'unknown'
                elif case == 'missing':
                    soc.pop(0)
                elif case == 'changed':
                    soc[-1].state = '93'
                elif case == 'no_stop':
                    del commands[2:]
                elif case == 'retry':
                    commands[-1].state = HOME
                elif case == 'gap':
                    commands[2].last_updated += timedelta(seconds=40)
                elif case == 'missing_budget':
                    state.pop('grid_wake_used', None)
                elif case == 'null_budget':
                    state['grid_wake_used'] = None
                self.assertEqual(self.legacy_tick((soc, commands)).battery_strategy, OFF)

    def test_short_measured_discharge_leaves_one_bounded_home_start(self):
        self.stopped_home()
        self.reload_snapshot(2295)
        report = self.start + timedelta(seconds=2277)
        result = self.tick(2295, 94, report)
        self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason),
                         (HOME, 'awaiting_start_feedback'))
        self.assertEqual(result.planned_battery_mode_schedule[:2], [
            dict(at=(self.start + timedelta(seconds=2295)).isoformat(), mode=HOME),
            dict(at=(self.start + timedelta(seconds=3195)).isoformat(), mode=OFF)])
        for elapsed, expected in ((2400, HOME), (3194, HOME), (3195, OFF), (3600, OFF)):
            self.assertEqual(self.tick(elapsed, 94, self.start + timedelta(seconds=elapsed)).battery_strategy,
                             expected)
        self.snapshot(3600)
        self.reload_snapshot(3900)
        self.assertEqual(self.tick(3900, 94, self.start + timedelta(seconds=3900)).battery_strategy, OFF)

    def test_new_standby_soc_survives_two_reloads(self):
        self.stopped_home()
        self.reload_snapshot(150)
        report = self.start + timedelta(seconds=150)
        self.fixture['upcoming_energy_price_windows'][0]['price'] = .18
        self.assertEqual(self.tick(150, 93, report).battery_strategy, OFF)
        state = self.snapshot(150)
        self.reload_snapshot(900)
        result = self.tick(900, 93, report)
        self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason),
                         (HOME, 'awaiting_start_feedback'))
        self.assertEqual(state['grid_wake_used'], ['sensor.soc', 94])
        self.assertIsNone(state.get('measured_home'))

    def test_interrupted_home_wake_never_leaves_a_second_start(self):
        for fresh in (True, False):
            with self.subTest(fresh=fresh):
                self.setUp()
                self.stopped_home(fresh=fresh)
                self.reload_snapshot(369)
                self.assertEqual(self.tick(369, 94, self.start).battery_strategy, HOME if fresh else OFF)
                self.snapshot(369)
                self.reload_snapshot(380)
                self.assertEqual(self.tick(380, 94, self.start).battery_strategy, OFF)
                self.snapshot(380)
                self.reload_snapshot(2300)
                self.assertEqual(self.tick(2300, 94, self.start).battery_strategy, OFF)
                changed = self.start + timedelta(seconds=2310)
                self.assertEqual(self.tick(2310, 93, changed).battery_strategy, HOME)

    def test_measured_home_requires_stop_time_and_cumulative_headroom(self):
        for stop, at, soc, expected in ((69, 368, 94, OFF), (69, 369, 94, HOME),
                                        (121, 2295, 89, OFF), (421, 2295, 94, OFF)):
            with self.subTest(stop=stop, at=at, soc=soc):
                self.setUp()
                self.stopped_home(stop, soc)
                self.reload_snapshot(at)
                result = self.tick(at, soc, self.start)
                self.assertEqual(result.planned_battery_mode_windows[0]['mode'], HOME)
                self.assertEqual(result.battery_strategy, expected)
                if expected == OFF and at >= stop + 300:
                    self.assertEqual(result.battery_planner_engine_reason, 'battery_home_energy_uncertain')

    def test_unknown_or_mismatched_home_history_is_not_a_measured_release(self):
        for field in ('measured_home', 'soc_baseline', 'grid_wake_used', 'last_direction',
                      'wrong_time', 'wrong_mode', 'bad_type', 'isolation', 'bad_key', 'other_soc'):
            with self.subTest(field=field):
                self.setUp()
                state = self.stopped_home()
                if field == 'wrong_time':
                    state['measured_home'] = ['sensor.soc', 94, self.old.timestamp()]
                elif field == 'wrong_mode':
                    state['last_direction'] = [GRID, state['last_direction'][1]]
                elif field == 'bad_type':
                    state['measured_home'] = True
                elif field == 'bad_key':
                    state['grid_wake_used'] = False
                elif field == 'other_soc':
                    state['grid_wake_used'] = ['sensor.soc', 93]
                elif field == 'isolation':
                    self.options['battery_isolated_sensor'] = 'binary_sensor.missing'
                else:
                    state.pop(field, None)
                self.reload_snapshot(2295)
                self.assertEqual(self.tick(2295, 94, self.start).battery_strategy, OFF)

    def test_reload_cannot_respend_previous_home_release(self):
        import json
        for fresh in (False, True):
            with self.subTest(fresh=fresh):
                self.setUp()
                if fresh:
                    self.c._soc_observation('sensor.soc', 99, self.old, False, self.old)
                stamp = self.start if fresh else self.old
                self.assertEqual(self.tick(changed=stamp).battery_strategy, HOME)
                self.c._store_battery_cycle_state_snapshot(self.start)
                old, self.c = self.c, coordinator()
                self.c.hass, self.c.config_entry = old.hass, old.config_entry
                self.c.hass.data = json.loads(json.dumps(self.c.hass.data))
                clock = self.c._build_plan_for_horizon.__globals__['dt_util']
                with patch.object(clock, 'now', return_value=self.start + timedelta(seconds=1900)):
                    self.c._restore_recent_battery_cycle_state()
                self.assertEqual(self.tick(1900, changed=stamp).battery_strategy, OFF)

    def snapshot(self, elapsed):
        self.c._store_battery_cycle_state_snapshot(self.start + timedelta(seconds=elapsed))
        env = self.c._store_battery_cycle_state_snapshot.__globals__
        runtime = self.c.hass.data[env['RUNTIME_STATE']][self.c.planner_entry.entry_id]
        return runtime[env['_BATTERY_CYCLE_STATE_KEY']]

    def reload_snapshot(self, elapsed):
        import json
        old, self.c = self.c, coordinator()
        self.c.hass, self.c.config_entry = old.hass, old.config_entry
        self.c.hass.data = json.loads(json.dumps(self.c.hass.data))
        clock = self.c._build_plan_for_horizon.__globals__['dt_util']
        with patch.object(clock, 'now', return_value=self.start + timedelta(seconds=elapsed)):
            self.c._restore_recent_battery_cycle_state()

    def test_reload_does_not_rejuvenate_expired_soc(self):
        self.old = self.start - timedelta(hours=25)
        self.mode.last_changed = self.old - timedelta(minutes=10)
        self.assertEqual(self.tick().battery_strategy, OFF)
        report = self.start + timedelta(seconds=60)
        self.assertEqual(self.tick(60, changed=report).battery_strategy, OFF)
        self.snapshot(60)
        self.reload_snapshot(120)
        self.assertEqual(self.tick(120, changed=report).battery_strategy, OFF)
        self.snapshot(120)
        self.reload_snapshot(2100)
        self.assertEqual(self.tick(2100, changed=self.start + timedelta(seconds=2100)).battery_strategy, OFF)

    def test_reload_rejects_delayed_or_conflicting_soc_before_live_transition(self):
        report = self.start + timedelta(seconds=60)
        self.options['battery_apx_control'] = False
        self.assertEqual(self.tick(changed=self.start).battery_strategy, OFF)
        self.assertEqual(self.tick(60, changed=report).battery_strategy, OFF)
        self.snapshot(60)
        self.reload_snapshot(120)
        self.options['battery_apx_control'] = True
        self.assertEqual(self.tick(120, 99, self.start).battery_strategy, OFF)
        self.assertEqual(self.tick(121, 99, report).battery_strategy, OFF)
        result = self.tick(122, changed=report)
        self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason),
                         (HOME, 'awaiting_start_feedback'))
        self.snapshot(122)
        self.reload_snapshot(1900)
        self.assertEqual(self.tick(1900, changed=report).battery_strategy, OFF)

    def test_reload_baseline_cannot_substitute_for_live_soc_or_create_sample(self):
        self.options['battery_apx_control'] = False
        self.assertEqual(self.tick(changed=self.start).battery_strategy, OFF)
        self.snapshot(0)
        self.reload_snapshot(120)
        self.options['battery_apx_control'] = True
        self.assertIsNone(getattr(self.c, '_soc_seen', None))
        self.assertEqual(self.tick(120, restored=True).battery_strategy, OFF)
        result = self.tick(150, 97, self.start + timedelta(seconds=150))
        self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason),
                         (HOME, 'awaiting_start_feedback'))

    def test_invalid_reload_baseline_fails_closed(self):
        old, now = self.old.timestamp(), self.start.timestamp()
        for baseline in ([], ['sensor.soc', 98, old], ['', 98, old, now],
                         ['sensor.soc', True, old, now], ['sensor.soc', 101, old, now],
                         ['sensor.soc', 98, 'bad', now], ['sensor.soc', 98, now, old],
                         ['sensor.soc', 98, old, now + 300]):
            with self.subTest(baseline=baseline):
                self.setUp()
                self.assertEqual(self.tick(restored=True).battery_strategy, OFF)
                self.snapshot(0)['soc_baseline'] = baseline
                self.reload_snapshot(120)
                self.assertEqual(self.tick(120).battery_strategy, OFF)

    def test_legacy_home_release_stays_spent_across_reloads_until_numeric_change(self):
        for missing in (False, True):
            for stopped in (False, True):
                with self.subTest(missing=missing, stopped=stopped):
                    self.setUp()
                    self.c._soc_observation('sensor.soc', 99, self.old, False, self.old)
                    result = self.tick(changed=self.start)
                    self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason),
                                     (HOME, 'forecast_cost'))
                    if stopped:
                        self.assertEqual(self.tick(1800, changed=self.start).battery_strategy, OFF)
                    state = self.snapshot(1800 if stopped else 0)
                    if missing:
                        del state['grid_wake_used']
                    else:
                        state['grid_wake_used'] = None
                    self.reload_snapshot(1900)
                    self.assertEqual(self.tick(1900, changed=self.start).battery_strategy, OFF)
                    self.assertIsNotNone(self.snapshot(1900)['grid_wake_used'])
                    self.reload_snapshot(2000)
                    self.assertEqual(self.tick(2000, changed=self.start + timedelta(seconds=60)).battery_strategy, OFF)
                    result = self.tick(2100, 97, self.start + timedelta(seconds=120))
                    self.assertEqual((result.battery_strategy, result.battery_planner_engine_reason),
                                     (HOME, 'awaiting_start_feedback'))

    def test_idle_snapshot_does_not_spend_standby_start(self):
        self.assertEqual(self.tick(restored=True).battery_strategy, OFF)
        self.snapshot(0)
        self.reload_snapshot(1900)
        self.assertEqual(self.tick(1900).battery_strategy, HOME)

    def test_full_draw_and_run_on_fit_reserve(self):
        for reserve in (20, 60):
            starts = []
            for soc in range(20, 101):
                with self.subTest(reserve=reserve, soc=soc):
                    self.setUp()
                    data = self.tick(soc=soc, reserve=reserve)
                    if data.battery_strategy != HOME:
                        continue
                    starts.append(soc)
                    stop = data.planned_battery_mode_schedule[1]
                    self.assertEqual(stop['mode'], OFF)
                    seconds = (datetime.fromisoformat(stop['at']) - self.start).total_seconds()
                    self.assertTrue(0 < seconds <= 900)
                    # 10 kWh APX: allow for rounding, standby and delayed stop.
                    energy = (soc - 2) / 10 - 6 * (seconds + 300) / 3600
                    self.assertGreater(energy, reserve / 10)
            self.assertIn(100, starts)

    def test_standby_estimate_expires(self):
        self.old = self.start - timedelta(days=1, seconds=1)
        self.mode.last_changed = self.old - timedelta(minutes=10)
        self.assertEqual(self.tick().battery_strategy, OFF)


class GridWakeTest(unittest.TestCase):
    start = StandbyTest.start.replace(hour=13, minute=0)

    def setUp(self):
        from types import SimpleNamespace
        self.c = coordinator()
        self.old = self.start - timedelta(hours=13)
        self.mode = SimpleNamespace(state='Accu uit', attributes={},
                                    last_changed=self.start - timedelta(hours=12))
        self.c.hass = SimpleNamespace(data={}, states={'select.mode': self.mode})
        self.options: dict[str, object] = dict(ApxCapacityTest.limits, battery_grid_cutoff_mode='select.mode')
        self.c._soc_observation('sensor.soc', 21, self.old-timedelta(minutes=1), False, self.start)

    def tick(self, elapsed, soc=20, changed=None, restored=False, reserve=20):
        now = self.start + timedelta(seconds=elapsed)
        sample = self.c._soc_observation('sensor.soc', soc, changed or self.old, restored, now)
        self.c.data = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
            reserve=reserve, max_charge=2.5, soc_step=1, tax_deduction=.12, isolated_cycles=True,
            live_battery_replan=True, sample_at=sample, legacy_options=self.options, instance=self.c)[2]
        return self.c.data

    def test_winter_grid_start_keeps_reserve_and_one_attempt_across_restart(self):
        self.c._soc_seen = None
        result = self.tick(0, soc=60, reserve=60)
        self.assertEqual(result.battery_strategy, GRID)
        self.assertEqual(result.battery_planner_engine_reason, 'awaiting_start_feedback')
        self.assertTrue(result.battery_no_charge_reserve_active)
        self.assertEqual(result.battery_no_charge_min_soc_percent, 60)
        predicted_home = [w for w in result.planned_battery_mode_windows if w['mode'] == HOME]
        self.assertTrue(predicted_home)
        for window in predicted_home:
            self.assertEqual(window['execute_until'], window['start'])
        assert self.c._soc_seen is not None
        self.assertIsNone(self.c._soc_seen[3])
        deadline = datetime.fromisoformat(result.planned_battery_mode_windows[0]['execute_until'])
        self.assertEqual(deadline, self.start + timedelta(seconds=600))
        self.assertEqual(self.tick(600, soc=60, reserve=60).battery_strategy, OFF)
        self.c._store_battery_cycle_state_snapshot(deadline)
        old, self.c = self.c, coordinator()
        self.c.hass, self.c.config_entry = old.hass, old.config_entry
        clock = self.c._build_plan_for_horizon.__globals__['dt_util']
        with patch.object(clock, 'now', return_value=self.start + timedelta(seconds=1500)):
            self.c._restore_recent_battery_cycle_state()
        self.assertEqual(self.tick(1500, soc=60, reserve=60).battery_strategy, OFF)

    def test_winter_start_requires_confirmed_profile_and_stops_on_policy_change(self):
        self.options['battery_min_soc_percent'] = 40
        self.assertEqual(self.tick(0, soc=60, reserve=60).battery_strategy, OFF)
        self.setUp()
        self.assertEqual(self.tick(0, soc=60, reserve=60).battery_strategy, GRID)
        self.assertEqual(self.tick(60, soc=60, reserve=20).battery_strategy, OFF)

    def test_cold_start_uses_available_soc_regardless_of_retired_fault(self):
        for delta, expected in ((-60, GRID), (0, GRID), (60, GRID)):
            with self.subTest(delta=delta):
                self.setUp()
                self.c._soc_seen = None
                self.options.update(battery_dc_charge_limit_kw=6., battery_dc_discharge_limit_kw=6.,
                                    battery_fault_sensor='sensor.fault')
                self.c.hass.states['sensor.fault'] = Mock(
                    state='0', attributes={}, last_changed=self.old + timedelta(seconds=delta))
                self.assertEqual(self.tick(0).battery_strategy, expected)
                self.assertIsNone(self.c._soc_seen[3])

    def test_start_across_planned_quarters_keeps_original_deadline(self):
        for elapsed in (840, 900, 1439):
            if elapsed >= 900:
                self.mode.state = 'Accu laden net'
                self.mode.last_changed = self.start + timedelta(seconds=850)
            result = self.tick(elapsed)
            self.assertEqual(result.battery_strategy, GRID)
            windows = result.planned_battery_mode_windows
            active = [w for w in windows if w['execute_until'] != w['start']]
            self.assertTrue(all(w['mode'] == GRID for w in active))
            self.assertEqual(datetime.fromisoformat(active[-1]['execute_until']),
                             self.start + timedelta(seconds=1440))
        self.assertEqual(self.tick(1440).battery_strategy, OFF)

    def test_no_extension_past_gap_or_unplanned_quarter(self):
        for mode, gap in ((OFF, 0), (HOME, 0), (GRID, 1)):
            with self.subTest(mode=mode, gap=gap):
                self.setUp()
                self.c.config_entry = Mock(data={}, options=self.options)
                self.c._soc_observation('sensor.soc', 20, self.old, False, self.start)
                def slot(offset, end, action):
                    start = (self.start + timedelta(seconds=offset)).isoformat()
                    return dict(start=start, end=(self.start + timedelta(seconds=end)).isoformat(),
                                execute_until=start, mode=action, price=.15)
                windows = [slot(0, 60, GRID), slot(60 + gap, 960, mode)]
                reason = self.c._protected_wake(windows, 'waiting_for_battery_soc', self.start,
                                               self.old, 20, 10, 2, (6., 6.), OFF, None, 1, 3.)
                self.assertEqual(reason, 'waiting_for_battery_soc')
                self.assertTrue(all(w['execute_until'] == w['start'] for w in windows))

    def test_blocked_grid_start_does_not_spend_observation(self):
        self.c._last_direction = HOME, self.start.timestamp()
        self.assertEqual(self.tick(0).battery_strategy, OFF)
        self.assertEqual(self.tick(300).battery_strategy, GRID)
        self.assertEqual(self.tick(900).battery_strategy, OFF)

    def test_grid_wakes_once_and_never_extends_without_new_soc(self):
        deadline = (self.start + timedelta(seconds=600)).timestamp()
        for elapsed in (0, 300, 500):
            if elapsed:
                self.mode.state = 'Accu laden net'
                self.mode.last_changed = self.start + timedelta(seconds=60)
            result = self.tick(elapsed, changed=self.old+timedelta(seconds=elapsed))
            self.assertEqual(result.battery_strategy, GRID)
            self.assertEqual(result.battery_planner_engine_reason, 'awaiting_start_feedback')
            first = result.planned_battery_mode_windows[0]
            self.assertEqual(datetime.fromisoformat(str(first['execute_until'])).timestamp(), deadline)
        self.assertEqual(self.tick(600, changed=self.old+timedelta(seconds=500)).battery_strategy, OFF)
        self.mode.state = 'Accu uit'
        self.assertEqual(self.tick(1200, changed=self.old+timedelta(seconds=500)).battery_strategy, OFF)

    def test_jump_replans_and_full_stops(self):
        self.assertEqual(self.tick(0).battery_strategy, GRID)
        self.mode.state = 'Accu laden net'
        result = self.tick(500.2, 45, self.start + timedelta(seconds=500.2))
        self.assertEqual(result.battery_soc_percent, 45)
        self.assertEqual(result.battery_planner_engine_reason, 'forecast_cost')
        self.assertEqual(result.battery_strategy, GRID)
        self.assertEqual(self.tick(530, 100, self.start+timedelta(seconds=530)).battery_strategy, OFF)

    def test_soc_events_refresh_on_real_change_not_formatting(self):
        from test_household_flows import load_runtime
        runtime, _, _ = load_runtime()
        refresh = runtime._battery_source_requires_refresh
        for old, new in (('20', '45'), ('82', '46'), ('52', '53'), ('90', '100'), ('20', 'unknown')):
            with self.subTest(old=old, new=new):
                self.assertTrue(refresh(old, new, (20.,)))
        self.assertFalse(refresh('20', '20.0', (20.,)))
        self.assertFalse(refresh('20', '45', ()))

    def test_grid_without_retired_fields_ignores_fault_but_not_restored_soc(self):
        for restored in (True, False):
            with self.subTest(restored=restored):
                self.setUp()
                self.options = dict(battery_apx_control=True, battery_fault_sensor='sensor.fault')
                self.c.hass.states.clear()
                self.c.hass.states['sensor.fault'] = Mock(state='411', attributes={}, last_changed=self.old)
                self.assertEqual(self.tick(0, restored=restored).battery_strategy, OFF if restored else GRID)

    def test_restart_does_not_repeat_a_start(self):
        self.assertEqual(self.tick(0).battery_strategy, GRID)
        self.c._store_battery_cycle_state_snapshot(self.start)
        old, self.c = self.c, coordinator()
        self.c.hass, self.c.config_entry = old.hass, old.config_entry
        clock = self.c._build_plan_for_horizon.__globals__['dt_util']
        with patch.object(clock, 'now', return_value=self.start + timedelta(seconds=1500)):
            self.c._restore_recent_battery_cycle_state()
        self.assertEqual(self.tick(1500).battery_strategy, OFF)


class DischargeFeedbackTest(unittest.TestCase):
    start = StandbyTest.start

    def setUp(self):
        from types import SimpleNamespace
        # Keep 3 kWh headroom above the software reserve, not the hardware cutoff.
        self.c = coordinator()
        self.c._soc_observation('sensor.soc', 91, self.start-timedelta(minutes=1), False, self.start)
        self.states = {}
        self.options: dict[str, object] = dict(ApxCapacityTest.limits)
        for name, value, unit in [('fault', 0, None), ('running_status', 1, None),
                                  ('discharge_power', 200, 'W'), ('discharged_energy', 120, 'kWh')]:
            entity = 'sensor.' + name
            self.options['battery_' + name + '_sensor'] = entity
            self.states[entity] = SimpleNamespace(state=str(value), attributes={'unit_of_measurement': unit},
                last_changed=self.start-timedelta(minutes=1), last_reported=self.start)
        self.c.hass = SimpleNamespace(states=self.states)

    def tick(self, seconds, soc=90, fresh=True, meter_fresh=True):
        now = self.start + timedelta(seconds=seconds)
        if fresh:
            self.states['sensor.discharge_power'].last_reported = now
        if meter_fresh:
            self.states['sensor.discharged_energy'].last_reported = now
        stamp = self.c._soc_observation('sensor.soc', soc, now, False, now)
        self.c.data = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
            reserve=60, soc_step=1, isolated_cycles=True, live_battery_replan=True,
            sample_at=stamp, instance=self.c, legacy_options=self.options)[2]
        return self.c.data

    def test_running_low_load_bridges_soc_step_without_inventing_a_sample(self):
        for seconds in range(0, 1830, 30):
            data = self.tick(seconds)
            self.assertEqual(data.battery_strategy, HOME, seconds)
            self.assertEqual(data.planned_battery_mode_schedule[0]['mode'], HOME, seconds)
            self.assertEqual(self.c._soc_seen[3], self.start)
            if seconds >= 1440:
                end = datetime.fromisoformat(data.planned_battery_mode_windows[0]['execute_until'])
                self.assertLessEqual(end, self.start+timedelta(seconds=seconds+90))
        self.assertEqual(self.tick(1830, soc=89).battery_strategy, HOME)

    def delayed_meter_session(self):
        meter = self.states['sensor.discharged_energy']
        for seconds in range(0, 2130, 30):
            if seconds == 900:
                meter.state = '120.1'
                meter.last_changed = meter.last_reported = self.start + timedelta(seconds=seconds)
            self.tick(seconds, meter_fresh=False)
        end = datetime.fromisoformat(self.c.data.planned_battery_mode_windows[0]['execute_until'])
        return end

    def test_duplicate_after_silence_cannot_release_elapsed_budget(self):
        from copy import deepcopy
        end = self.delayed_meter_session()
        self.assertGreater(end, self.start + timedelta(seconds=2130))
        self.assertLess(end, self.start + timedelta(seconds=2155))
        baseline = deepcopy(self.c)
        for seconds in (2130, 2140):
            data = self.tick(seconds)
            with self.subTest(seconds=seconds):
                renewed = datetime.fromisoformat(data.planned_battery_mode_windows[0]['execute_until'])
                self.assertLessEqual(renewed, end)
        self.c = baseline
        self.states = self.c.hass.states
        meter = self.states['sensor.discharged_energy']
        meter.state = '120.2'
        meter.last_changed = end
        self.assertEqual(self.tick((end-self.start).total_seconds()).battery_strategy, OFF)

    def test_change_only_meter_credits_only_confirmed_elapsed_time(self):
        meter = self.states['sensor.discharged_energy']
        meter.last_reported = self.start - timedelta(minutes=1)
        for seconds in range(0, 2190, 30):
            if seconds == 900:
                meter.state = '120.1'
                meter.last_changed = meter.last_reported = self.start + timedelta(seconds=seconds)
            data = self.tick(seconds, meter_fresh=False)
            if seconds <= 1800:
                self.assertEqual(data.battery_strategy, HOME, seconds)
                self.assertEqual(self.c._soc_seen[3], self.start)
            if seconds >= 2160:
                self.assertEqual(data.battery_strategy, OFF, seconds)

    def test_no_step_or_replayed_step_is_not_evidence(self):
        for change in (False, True):
            with self.subTest(change=change):
                self.setUp()
                for seconds in range(0, 1500, 30):
                    if seconds == 900 and change:
                        self.states['sensor.discharged_energy'].state = '120.1'
                    data = self.tick(seconds, meter_fresh=False)
                self.assertEqual(data.battery_strategy, OFF)

    def test_no_extension_with_stalled_telemetry_or_after_expiry(self):
        for seconds in range(0, 1500, 30):
            self.assertEqual(self.tick(seconds).battery_strategy, HOME, seconds)
        self.assertEqual(self.tick(1500, fresh=False).battery_strategy, OFF)
        self.assertEqual(self.tick(1530).battery_strategy, OFF)


    def test_bad_feedback_cannot_renew_expiring_command(self):
        from copy import deepcopy
        for seconds in range(0, 1470, 30):
            self.assertEqual(self.tick(seconds).battery_strategy, HOME, seconds)
        self.assertIsNotNone(self.c._discharge_trace)
        baseline = self.c
        for failure in ('status', 'stale_meter', 'meter_reset', 'meter_jump', 'meter_unit', 'power_unit',
                        'restored', 'fault', 'missing', 'gap', 'restart', 'expired', 'control'):
            with self.subTest(failure=failure):
                self.c = deepcopy(baseline)
                self.states = self.c.hass.states
                meter = self.states['sensor.discharged_energy']
                elapsed = 1470
                if failure == 'status':
                    self.states['sensor.running_status'].state = '0'
                elif failure == 'stale_meter':
                    meter.last_reported = self.start
                elif failure == 'meter_reset':
                    meter.state = '119'
                elif failure == 'meter_jump':
                    meter.state = '121'
                elif failure == 'meter_unit':
                    meter.attributes['unit_of_measurement'] = 'Wh'
                elif failure == 'power_unit':
                    self.states['sensor.discharge_power'].attributes['unit_of_measurement'] = 'kW'
                elif failure == 'restored':
                    meter.attributes['restored'] = True
                elif failure == 'fault':
                    self.states['sensor.fault'].state = '411'
                elif failure == 'missing':
                    del self.states['sensor.discharged_energy']
                elif failure == 'gap':
                    elapsed = 1500
                elif failure == 'restart':
                    self.c._discharge_trace = None
                elif failure == 'expired':
                    elapsed = 1530
                self.assertEqual(self.tick(elapsed, meter_fresh=failure not in ('stale_meter', 'missing')).battery_strategy,
                                 HOME if failure in ('control', 'status', 'fault') else OFF)


class IndependentStopTest(unittest.TestCase):
    """Rolling APX simulation: actual stored energy is separate from sensor values."""

    def run_load(self, offset=0., step=30, mode='alleen ontladen', freeze=False,
                 spike=False, floor=2., power=True, restored=False, dc=.2, initial=50,
                 hardware_cutoff=False):
        from math import ceil, floor as truncate
        from types import SimpleNamespace
        case = DischargeFeedbackTest()
        case.setUp()
        c = case.c
        c.config_entry = SimpleNamespace(data={}, options=case.options.copy())
        if mode:
            c.planner_entry.options['battery_home_cutoff_mode'] = 'select.mode'
            case.states['select.mode'] = SimpleNamespace(state=mode, attributes={'restored': restored},
                                                         last_changed=case.start)
        meter = case.states['sensor.discharged_energy']
        watts = case.states['sensor.discharge_power']
        actual = initial / 10
        prev = OFF
        for elapsed in range(0, 86400, step):
            now = case.start + timedelta(seconds=elapsed)
            rate = 6. if spike and elapsed >= 1500 else dc
            soc = initial if freeze else ceil(actual * 10 - 1e-8)
            stamp = c._soc_observation('sensor.soc', soc, now, False, now)
            if power:
                watts.last_reported = now
            watts.state = str(rate * 1000)
            value = str(120 + truncate((initial / 10 - actual + offset)*10 + 1e-8)/10)
            if value != meter.state:
                meter.state = value
                meter.last_changed = meter.last_reported = now
            slot = dict(start=now, end=now+timedelta(minutes=15), price_known=True,
                        demand_known=True, net_kw=-dc*ETA, import_price=.45)
            rows, reason = dispatch([slot], now, soc/10, 10., floor, 2.5, 3., .02,
                        continuing=prev, reference=.1, sample_at=stamp, soc_step=1., dc_limits=(6., 6.))
            args = now, stamp, soc, 1., 10., floor, (6., 6.), 3., prev
            reason = c._extend_discharge(rows, reason, *args)
            c._standby_start(rows, reason, *args)
            duration = (datetime.fromisoformat(rows[0]['execute_until']) - now).total_seconds()
            self.assertGreaterEqual(duration, 0.)
            if soc <= 20:
                self.assertEqual(duration, 0.)
            if duration:
                self.assertEqual(rows[0]['mode'], HOME)
            # Run the unprotected control as well: sampling is not a hardware limit.
            spent = rate * min(step, duration) / 3600
            if hardware_cutoff:
                spent = min(spent, max(0., actual - floor))
            actual -= spent
            if duration <= step:
                return round((elapsed+duration)/60, 3), round(actual*10, 4)
            prev = HOME
        self.fail('no stop within a day')

    def test_hardware_cutoff_is_distinct_from_sampled_stop(self):
        for load in (.2, 6.):
            with self.subTest(dc=load):
                raw_time, raw_soc = self.run_load(step=37, dc=load)
                self.assertLess(raw_soc, 20.)
                stop_time, soc = self.run_load(step=37, dc=load, hardware_cutoff=True)
                self.assertEqual(soc, 20.)
                self.assertEqual(raw_time, stop_time)
                self.assertGreaterEqual(stop_time, 180 / load)
                self.assertLessEqual(stop_time, 180 / load + 37 / 60)

    def test_change_only_meter_reaches_floor_without_early_stop(self):
        for phase in (0., .024, .05, .098):
            with self.subTest(phase=phase):
                self.assertEqual(self.run_load(phase), (900., 20.))

    def test_no_protected_extension_without_confirmed_profile(self):
        for change in (dict(mode=None), dict(mode='Accu uit'), dict(restored=True)):
            with self.subTest(retired=change):
                self.assertEqual(self.run_load(**change), (900., 20.))
        for change in (dict(power=False), dict(step=56), dict(floor=2.1)):
            with self.subTest(change=change):
                self.assertLessEqual(self.run_load(**change)[0], 24.)
        self.assertEqual(self.run_load(initial=21)[0], 0.)

    def test_frozen_soc_cannot_run_indefinitely(self):
        self.assertLessEqual(self.run_load(freeze=True)[0], 60.)
        self.assertLess(self.run_load(freeze=True, spike=True)[0], 30.)

    def test_rolling_session_needs_continuous_meter_and_power_not_mode(self):
        from types import SimpleNamespace
        from copy import deepcopy
        s = DischargeFeedbackTest()
        s.setUp()
        s.options['battery_home_cutoff_mode'] = 'select.mode'
        s.states['select.mode'] = SimpleNamespace(state='alleen ontladen', attributes={}, last_changed=s.start)
        s.tick(0)
        original = deepcopy(s.states)
        for loss in ('none', 'switch', 'restored', 'gap', 'missing', 'fault', 'power', 'meter', 'status'):
            with self.subTest(loss=loss):
                s.states.clear()
                s.states.update(deepcopy(original))
                s.c._discharge_trace = None
                now = s.start + timedelta(seconds=30)
                row = dict(mode=HOME, start=s.start.isoformat(), end=(now+timedelta(minutes=10)).isoformat(),
                           execute_until=now.isoformat())
                args = s.start, 90, 1., 10., 6., (6., 6.), 3.
                s.c._extend_discharge([row], 'forecast_cost', s.start, *args, OFF)
                if loss == 'gap':
                    now += timedelta(seconds=30)
                if loss != 'power':
                    s.states['sensor.discharge_power'].last_reported = now
                if loss == 'switch':
                    s.states['select.mode'].last_changed = now
                elif loss == 'restored':
                    s.states['select.mode'].attributes['restored'] = True
                elif loss == 'missing':
                    s.states.pop('select.mode')
                elif loss == 'fault':
                    s.states['sensor.fault'].state = '1'
                elif loss == 'meter':
                    s.states['sensor.discharged_energy'].state = '119'
                elif loss == 'status':
                    s.states['sensor.running_status'].state = '0'
                row['start'] = row['execute_until'] = now.isoformat()
                s.c._extend_discharge([row], 'forecast_cost', now, *args, HOME)
                self.assertEqual(row['execute_until'] != row['start'], loss not in ('gap', 'power', 'meter'))

    def test_stop_before_opposite_command(self):
        s = DischargeFeedbackTest()
        s.setUp()
        self.assertEqual(s.tick(0).battery_strategy, HOME)
        now = s.start + timedelta(seconds=30)
        stamp = s.c._soc_observation('sensor.soc', 20, now, False, now)
        row = dict(mode=GRID, start=now.isoformat(), execute_until=(now+timedelta(minutes=10)).isoformat())
        args = now, stamp, 20, 1., 10., 2., (6., 6.), 3.
        s.c._standby_start([row], 'forecast_cost', *args, HOME)
        self.assertEqual(row['execute_until'], row['start'])
        row['execute_until'] = (now+timedelta(minutes=10)).isoformat()
        s.c._standby_start([row], 'forecast_cost', *args, OFF)
        self.assertEqual(row['execute_until'], row['start'])
        for delay in (1, 299, 300):
            at = now + timedelta(seconds=delay)
            row.update(start=at.isoformat(), execute_until=(at + timedelta(minutes=10)).isoformat())
            s.c._standby_start([row], 'forecast_cost', at, *args[1:], OFF)
            self.assertEqual(row['execute_until'] != row['start'], delay == 300)

    def test_stop_after_expired_charge_before_home(self):
        s = DischargeFeedbackTest()
        s.setUp()
        from types import SimpleNamespace
        s.c.config_entry = SimpleNamespace(data={}, options=s.options)
        now = s.start
        stamp = s.c._soc_observation('sensor.soc', 75, now, False, now)
        for delta, mode in ((0, GRID), (605, HOME), (899, HOME), (900, HOME)):
            at = now + timedelta(seconds=delta)
            row = dict(mode=mode, start=at.isoformat(),
                       execute_until=(at + timedelta(minutes=10)).isoformat())
            s.c._standby_start([row], 'forecast_cost', at, stamp, 75, 1., 10., 2., (6., 6.), 3., OFF)
            self.assertEqual(row['execute_until'] != row['start'], delta in (0, 900))


class RestartGuardTest(unittest.TestCase):
    start = StandbyTest.start

    def restart(self, c, elapsed):
        import json
        from types import SimpleNamespace
        at = self.start + timedelta(seconds=elapsed)
        c._store_battery_cycle_state_snapshot(at)
        restored = coordinator()
        restored.hass = SimpleNamespace(data=json.loads(json.dumps(c.hass.data)), states=c.hass.states)
        restored.config_entry = c.config_entry
        from unittest.mock import patch
        with patch.object(c._restore_recent_battery_cycle_state.__globals__["dt_util"], "now", return_value=at):
            restored._restore_recent_battery_cycle_state()
        return restored

    def release(self, c, elapsed, mode):
        at = self.start + timedelta(seconds=elapsed)
        row = dict(mode=mode, start=at.isoformat(), execute_until=(at + timedelta(minutes=10)).isoformat())
        c._standby_start([row], 'forecast_cost', at, at, 75, 1., 10., 2., (6., 6.), 3., OFF)
        return row['execute_until'] != row['start']

    def test_restart_preserves_last_release_even_after_off_replan(self):
        from types import SimpleNamespace
        for first, opposite in ((GRID, HOME), (HOME, GRID), (SUN, HOME)):
            for interrupted in (True, False):
                with self.subTest(first=first, interrupted=interrupted):
                    c = coordinator()
                    c.config_entry = SimpleNamespace(entry_id='a', data={}, options={})
                    c.hass = SimpleNamespace(data={}, states={})
                    self.assertTrue(self.release(c, 0, first))
                    if interrupted:
                        self.assertFalse(self.release(c, 60, opposite))
                    c = self.restart(c, 60)
                    stop = 60 if interrupted else 600
                    self.assertFalse(self.release(c, stop + 1, opposite))
                    c = self.restart(c, stop + 2)
                    self.assertFalse(self.release(c, stop + 299, opposite))
                    self.assertTrue(self.release(c, stop + 300, opposite))

    def test_isolation_after_restart_off_before_original_deadline(self):
        self.check_interrupted_probe(pending=False)

    def test_missing_input_off_counts_as_first_stop_after_restart(self):
        self.check_interrupted_probe(pending=True)

    def check_interrupted_probe(self, pending):
        s = WakeTest()
        s.setup_session()
        s.c.hass.data = {}
        self.assertEqual(s.step(0).battery_strategy, HOME)
        s.c = self.restart(s.c, 30)
        s.proof.state = 'off'
        s.sample = s.c._soc_observation('sensor.soc', 99, s.start, False, s.start)
        if pending:
            import asyncio
            from unittest.mock import AsyncMock, patch
            at = self.start + timedelta(seconds=40)
            env = s.c._build_pending_result.__globals__
            with patch.object(env['dt_util'], 'now', return_value=at):
                result = s.c._build_pending_result('waiting_for_battery_soc', env['PLANNER_KIND_BATTERY'], {}, [])
                s.c._async_refresh_plan = AsyncMock(return_value=result)
                s.c._async_persist_runtime_state = AsyncMock()
                self.assertEqual(asyncio.run(s.c._async_update_data()).battery_strategy, OFF)
                s.c._async_persist_runtime_state.assert_awaited_once()
            with patch.object(s.c, '_store_battery_cycle_state_snapshot'):
                s.c = self.restart(s.c, 50)
        else:
            s.assert_stopping(s.step(40))
        s.proof.state = 'on'
        s.proof.last_changed = s.start + timedelta(seconds=55)
        s.proof.last_reported = s.start + timedelta(seconds=100)
        s.assert_stopping(s.step(100, 98, fresh=True))
        s.proof.last_reported = s.start + timedelta(seconds=339)
        s.assert_stopping(s.step(339, 98, fresh=True))
        s.proof.last_reported = s.start + timedelta(seconds=670)
        self.assertEqual(s.step(670, 97, fresh=True).battery_strategy, HOME)

    def test_home_probe_consumes_grid_wake_until_numeric_change(self):
        from types import SimpleNamespace
        for restart in (False, True):
            with self.subTest(restart=restart):
                s = WakeTest()
                s.setup_session(90)
                s.c.hass.data = {}
                self.assertEqual(s.step(0, 90).battery_strategy, HOME)
                s.assert_stopping(s.step(360, 90))
                if restart:
                    s.c = self.restart(s.c, 390)
                off = s.start + timedelta(seconds=400)
                s.proof.last_changed = off
                s.c.hass.states = {'binary_sensor.isolated': s.proof, 'select.mode':
                                   SimpleNamespace(state='Accu uit', attributes={}, last_changed=off)}
                s.c._config_entity_id = lambda key: 'select.mode' if key == 'battery_grid_cutoff_mode' else None

                def request(elapsed, soc, changed):
                    now = s.start + timedelta(seconds=elapsed)
                    s.proof.last_reported = now
                    sample = s.c._soc_observation('sensor.soc', soc, changed, False, now)
                    row = dict(mode=GRID, start=now.isoformat(), execute_until=now.isoformat(),
                               end=(now + timedelta(minutes=15)).isoformat())
                    s.c._standby_start([row], 'waiting_for_battery_soc', now, sample, soc,
                                       1., 10., 2., (6., 6.), 3., OFF)
                    return row['execute_until'] != row['start']

                self.assertFalse(request(750, 90, s.sample))
                self.assertTrue(request(3000, 89, s.start + timedelta(seconds=800)))

    def test_restart_does_not_clear_probe_isolation_requirement(self):
        for stopped in (True, False):
            with self.subTest(stopped=stopped):
                s = WakeTest()
                s.setup_session()
                s.c.hass.data = {}
                self.assertEqual(s.step(0).battery_strategy, HOME)
                if stopped:
                    s.assert_stopping(s.step(360))
                s.c = self.restart(s.c, 360 if stopped else 30)
                s.proof.state = 'off'
                s.c._soc_observation('sensor.soc', 99, s.start, False, s.start)
                s.assert_stopping(s.step(665, 98, fresh=True))
                s.proof.state = 'on'
                s.proof.last_changed = s.start + timedelta(seconds=666)
                s.proof.last_reported = s.start + timedelta(seconds=670)
                self.assertEqual(s.step(670, 98).battery_strategy, HOME)


class RecordedDispatchTest(unittest.TestCase):
    def test_recorded_commands_match_forecast_and_physical_limits(self):
        import json
        from pathlib import Path
        sources = 0
        active = 0
        for path in sorted(Path(__file__).with_name('fixtures').glob('battery_*.json')):
            with self.subTest(snapshot=path.name):
                raw = json.loads(path.read_text())
                data = raw.get('attributes', raw.get('plan', raw))
                if path.name == 'battery_2026_11_11_evening_gap.json':
                    continue  # synthetic unit scenario, not an HA snapshot
                data = {k: v['items'] if isinstance(v, dict) and 'items' in v else v
                        for k, v in data.items()}
                sources += 1
                start = max(datetime.fromisoformat(data[key][0]['start']) for key in
                            ('upcoming_energy_price_windows', 'estimated_hourly_home_demand'))
                now, slots, result = replay_full_plan(
                    fixture_data=data, timestamp=start.isoformat(), sample_at=start, soc=68, reserve=60,
                    max_charge=2.5, profit=.02, isolated_cycles=True, live_battery_replan=True,
                    legacy_options=dict(battery_dc_charge_limit_kw=2.5,
                                        battery_dc_discharge_limit_kw=3 / ETA),
                    snapshot_exports=bool(data.get('upcoming_export_price_windows')))
                forecast = result.planned_battery_mode_windows
                schedule = result.planned_battery_mode_schedule
                self.assertTrue(forecast)
                self.assertEqual(schedule[-1]['mode'], OFF)
                self.assertEqual(datetime.fromisoformat(schedule[0]['at']), now)
                cursor = now
                draw = fill = 0.
                expected = []
                for w in forecast:
                    begin, end, stop = (datetime.fromisoformat(w[k]) for k in ('start','end','execute_until'))
                    self.assertEqual(begin, cursor)
                    self.assertLess(begin, end)
                    self.assertTrue(begin <= stop <= end)
                    cursor = end
                    if stop == begin:
                        continue
                    source = next(s for s in slots if s['start'] <= begin < s['end'])
                    self.assertTrue(source['price_known'])
                    self.assertLessEqual(end, source['end'])
                    self.assertLessEqual(stop, now + timedelta(seconds=960))
                    self.assertIn(w['mode'], (HOME, SUN, GRID))
                    hours = (stop - begin).total_seconds() / 3600
                    if w['mode'] == HOME:
                        draw += hours * 3 / ETA
                    else:
                        fill += hours * 2.5 * ETA
                    expected.append((begin,stop,w['mode']))
                self.assertGreaterEqual(6.8 - draw, 6 - 1e-8)
                self.assertLessEqual(6.8 + fill, 10 + 1e-8)
                delivered = 0.
                for a, b in zip(schedule, schedule[1:]):
                    begin, end = (datetime.fromisoformat(t['at']) for t in (a,b))
                    self.assertLess(begin, end)
                    if a['mode'] == OFF:
                        continue
                    delivered += (end - begin).total_seconds()
                    self.assertEqual((end - begin).total_seconds(), sum(
                        (y-x).total_seconds() for x,y,m in expected if m == a['mode'] and begin <= x < y <= end))
                self.assertEqual(delivered, sum((y-x).total_seconds() for x,y,_ in expected))
                active += bool(delivered)
        self.assertGreaterEqual(sources, 35)
        self.assertGreater(active, 0)
