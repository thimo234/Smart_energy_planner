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

from custom_components.smart_energy_planner.battery_dispatch import (
    dispatch,
    OFF,
    HOME,
    SUN,
    GRID,
    ETA,
)

EXPORT = 'ontladen_naar_net'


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

    def test_isolation_margin_not_a_start_timer(self):
        self.setup_session()
        for elapsed in (0, 30, 359, 360, 361):
            if elapsed:
                self.proof.state = 'off'
            self.assertEqual(self.step(elapsed).battery_strategy, HOME)
        self.assertEqual(self.step(400, 98, fresh=True).battery_strategy, HOME)

    def test_isolated_discharge_respects_reversal_pause(self):
        self.setup_session()
        self.c._last_direction = GRID, self.start.timestamp()
        self.assertEqual(self.step(0).battery_strategy, OFF)
        self.assertEqual(self.step(300).battery_strategy, HOME)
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




class SolarSaleTest(unittest.TestCase):
    start = datetime(2026, 6, 20, tzinfo=timezone.utc)

    def plan(self, *, stock=10, load=.5, pv=4, sell=.34, later=.01, missing=False,
             age=0, exposure=0, margin=.02, peak=0, limits=(6., 6.4), enabled=True, quarters=16):
        rows = []
        for i in range(quarters):
            export = (sell if i == peak else .03) if i < 4 else later
            rows.append(dict(start=self.start + timedelta(minutes=15*i),
                             end=self.start + timedelta(minutes=15*(i+1)),
                             price_known=True, demand_known=True, net_kw=-load if i < 4 else pv,
                             import_price=.42 if i < 4 else .12, export_price=export,
                             export_price_floor=None if missing else export))
        return dispatch(rows, self.start, stock, 10, 6, 3, 3, margin, minimum=2, reserve={},
                        dc_limits=limits, sample_at=self.start-timedelta(seconds=age),
                        exposure=(0, exposure), soc_step=1., solar_export=enabled)[0]

    def test_only_sell_increment_above_house_at_best_price(self):
        for load in (0, .5):
            plan = self.plan(load=load, peak=1)
            self.assertEqual(plan[0]['mode'], HOME if load else OFF)
            self.assertEqual(plan[1]['mode'], EXPORT)
            self.assertEqual(plan[1]['execute_until'], plan[1]['start'])
            solar = sum(w.get('charge_kwh', 0) for w in plan if w['mode'] == SUN)
            self.assertAlmostEqual(solar * .90, .75 + .75 * load, places=5)

    def test_refill_only_counts_sun_after_last_home_stop_guard(self):
        short = self.plan(load=.5, pv=2.6, quarters=6)
        self.assertNotIn(EXPORT, [w['mode'] for w in short])

    def test_refill_preview_starts_after_last_home_stop_guard(self):
        for quarters, pv in ((16, 2.6), (6, 3.)):
            with self.subTest(quarters=quarters, pv=pv):
                plan = self.plan(load=.5, pv=pv, quarters=quarters)
                self.assertEqual(plan[0]['mode'], EXPORT)
                stop = max(w['end'] for w in plan if w['mode'] == HOME)
                earliest = datetime.fromisoformat(stop) + timedelta(seconds=300)
                sun = [w for w in plan if w['mode'] == SUN]
                self.assertGreaterEqual(datetime.fromisoformat(sun[0]['start']), earliest)
                if quarters == 6:  # All 25 remaining minutes are needed at 3 kW.
                    self.assertEqual(sun[0]['start'], earliest.isoformat())
                self.assertAlmostEqual(sum(w['charge_kwh'] for w in sun), 1.25, places=5)

    def test_no_sale_on_reserve_grid_or_insufficient_solar_or_profit(self):
        for kw in [dict(stock=6), dict(stock=6.5), dict(pv=0), dict(stock=8, pv=.5),
                   dict(load=3), dict(missing=True), dict(age=1800), dict(limits=None),
                   dict(enabled=False), dict(sell=.04), dict(sell=-.1), dict(later=.34),
                   dict(margin=.35), dict(exposure=3.9)]:
            with self.subTest(kw=kw):
                self.assertNotIn(EXPORT, [w['mode'] for w in self.plan(**kw)])

    def test_sale_protects_later_home_demand_with_uncertain_stock(self):
        # The current sale fits the release budget in every case. The sale
        # and three HOME quarters together require 2.625 AC kWh above reserve.
        for stock, exposure, age, allowed in ((8.85, 0, 0, False), (9., .15, 0, False),
                                              (9., 0, 90, False), (9., .1, 50, True)):
            with self.subTest(stock=stock, exposure=exposure, age=age):
                plan = self.plan(stock=stock, load=2.5, exposure=exposure, age=age)
                self.assertEqual(plan[0]['mode'], EXPORT if allowed else HOME)
                if not allowed:
                    self.assertNotIn(EXPORT, [w['mode'] for w in plan])

    def test_sale_requires_new_decision_before_following_home_demand(self):
        plan = self.plan(load=.5)
        self.assertEqual(plan[0]['mode'], EXPORT)
        self.assertEqual(plan[1]['mode'], HOME)
        self.assertEqual(plan[1]['execute_until'], plan[1]['start'])
        changed = self.plan(stock=7, load=.5)
        self.assertNotIn(EXPORT, [w['mode'] for w in changed])

    def test_current_sale_does_not_borrow_charge_budget(self):
        plan = self.plan(load=0)
        self.assertEqual(plan[0]['mode'], EXPORT)
        self.assertEqual(plan[0]['execute_until'], plan[0]['end'])
        self.assertTrue(all(w['execute_until'] == w['start'] for w in plan[1:]))


class PurchaseMarginTest(unittest.TestCase):
    start = datetime(2026, 12, 18, 19, tzinfo=timezone.utc)

    def replay(self, tariffs, *, soc=94, margin=.10, demand=2., instance=None,
               solar=None, minutes=0, age=0, solar_export=False):
        data = dict(upcoming_energy_price_windows=[], estimated_hourly_home_demand=[],
                    estimated_hourly_solar_forecast=[])
        for i, price in enumerate(tariffs):
            hour = self.start + timedelta(hours=i)
            window = dict(start=hour.isoformat(), end=(hour + timedelta(hours=1)).isoformat())
            if demand is not None:
                data['estimated_hourly_home_demand'].append(dict(**window, estimated_kwh=demand))
            data['estimated_hourly_solar_forecast'].append(dict(**window, estimated_kwh=solar[i] if solar else 0.))
            for j in range(4):
                at = hour + timedelta(minutes=15*j)
                data['upcoming_energy_price_windows'].append(dict(
                    start=at.isoformat(), end=(at + timedelta(minutes=15)).isoformat(),
                    price=price[j] if isinstance(price, tuple) else price, price_known=True))
        now = self.start + timedelta(minutes=minutes)
        if instance is not None:
            at = now - timedelta(seconds=age)
            instance._soc_observation('sensor.soc', soc, at, False, now)
        return replay_full_plan(timestamp=now.isoformat(), fixture_data=data, instance=instance,
                                soc=soc, profit=margin, reserve=60, soc_step=1.,
                                sample_at=now - timedelta(seconds=age),
                                isolated_cycles=True, live_battery_replan=True,
                                legacy_options={'battery_apx_control': True,
                                                'battery_solar_export': solar_export,
                                                'export_price_sensor': 'sensor.prices'})[2]

    def test_solar_export_is_opt_in_and_expiring(self):
        c = coordinator()
        opts = dict(soc=100, demand=.5, margin=.02, solar=[0, 5, 5, 5])
        for enabled, age, expected in [(False, 0, HOME), (True, 1800, OFF), (True, 0, EXPORT)]:
            plan = self.replay([.42, .12, .12, .12], instance=c, age=age,
                               solar_export=enabled, **opts)
            if age:
                self.assertNotEqual(plan.battery_strategy, EXPORT)
            else:
                self.assertEqual(plan.battery_strategy, expected)
        first = plan.planned_battery_mode_windows[0]
        self.assertGreater(first['execute_until'], first['start'])
        self.assertLessEqual(first['execute_until'], first['end'])
        self.assertTrue(any(w['mode'] == SUN for w in plan.planned_battery_mode_windows))
        c._settle_dispatch(self.start.timestamp() + 60, EXPORT)
        self.assertGreater(c._dispatch_energy[2], 0)
        self.assertEqual(c._dispatch_energy[1], 0)

    def test_partial_refill_survives_reload_without_duplicate_purchase(self):
        import json
        c = coordinator()
        prices = [.40, .40, .15]
        plan = self.replay(prices, soc=60, margin=.02, instance=c)
        self.assertAlmostEqual(plan.battery_no_charge_min_soc_percent, 60 - 30 * ETA)
        again = self.replay(prices, minutes=30, soc=50, margin=.02, instance=c)
        self.assertAlmostEqual(again.battery_no_charge_min_soc_percent, 60 - 30 * ETA)
        restored = coordinator()
        restored._restore_dispatch_guard(json.loads(json.dumps(c._dispatch_snapshot())))
        result = self.replay(prices, minutes=120, soc=45, margin=.02, instance=restored)
        self.assertEqual(result.battery_strategy, GRID)
        durations = (datetime.fromisoformat(w['end']) - datetime.fromisoformat(w['start'])
                     for w in result.planned_battery_mode_windows if w['mode'] == GRID)
        self.assertAlmostEqual(sum(d.total_seconds() for d in durations) * 3 / 3600,
                               1.5 / ETA, places=5)

    def test_outstanding_refill_can_wake_apx_after_idle(self):
        c = coordinator()
        prices = [.40, .40, .15]
        plan = self.replay(prices, soc=60, margin=.02, instance=c)
        self.assertEqual(plan.battery_strategy, HOME)
        due = self.replay(prices, minutes=120, soc=32, age=2340, margin=.02, instance=c)
        self.assertEqual(due.battery_strategy, GRID)
        self.assertEqual(due.battery_no_charge_min_soc_percent, 60.)

    def test_measured_refill_must_cover_incremental_starts_once(self):
        prices = [.40, .40, .335]
        # The full pair clears two starts; 2 kWh covers only one, 0.1 neither.
        for soc, expected in ((59, OFF), (40, OFF), (32, GRID)):
            with self.subTest(soc=soc):
                c = coordinator()
                plan = self.replay(prices, soc=60, margin=.02, instance=c)
                self.assertEqual(plan.battery_strategy, HOME)
                if soc != 59:
                    c.data = plan
                    c.data = self.replay(prices, minutes=5, soc=59, margin=.02, instance=c)
                    self.assertEqual(c.data.battery_strategy, HOME)
                due = self.replay(prices, minutes=120, soc=soc, margin=.02, instance=c)
                self.assertEqual(due.battery_strategy, expected)
                if expected == GRID:
                    # Keep the purchase active as the remaining shortfall shrinks.
                    c.data = due
                    for minute in range(125, 176, 5):
                        c.data = self.replay(prices, minutes=minute, soc=32 + (minute-120)//2,
                                             margin=.02, instance=c)
                        self.assertEqual(c.data.battery_strategy, GRID, minute)

    def test_home_refresh_before_shortfall_keeps_original_start_costs(self):
        prices = [.40, .40, .335]
        for refresh_soc, final_soc, expected in ((60, 40, OFF), (62, 40, OFF),
                                                 (60, 60, OFF), (60, 32, GRID)):
            with self.subTest(refresh_soc=refresh_soc, final_soc=final_soc):
                c = coordinator()
                c.data = self.replay(prices, soc=60, margin=.02, instance=c)
                self.assertEqual(c.data.battery_strategy, HOME)
                self.assertEqual(c._reserve_refill['starts'], 2)
                c.data = self.replay(prices, minutes=1, soc=refresh_soc, margin=.02, instance=c)
                self.assertEqual(c.data.battery_strategy, HOME)
                due = self.replay(prices, minutes=120, soc=final_soc, margin=.02, instance=c)
                self.assertEqual(due.battery_strategy, expected)

    def test_smaller_peak_before_shortfall_must_still_cover_both_starts(self):
        prices = [.40, .40, .335]
        c = coordinator()
        c.data = self.replay(prices, soc=60, margin=.02, instance=c)
        self.assertEqual(c.data.battery_strategy, HOME)
        smaller = self.replay(prices, minutes=1, soc=60, demand=1., margin=.02, instance=c)
        self.assertEqual(smaller.battery_strategy, OFF)
        self.assertIsNone(c._reserve_refill)

    def test_quarterly_peak_crosses_reserve_before_night_refill(self):
        # A partial first quarter cannot consume the 1.4 kWh above reserve.
        prices = [(.264, .267, .272, .271), (.267, .266, .265, .264),
                  (.263, .262, .261, .260), (.259, .258, .257, .256), .133]
        c = coordinator()
        for minutes, soc in ((46, 74), (60, 73), (150, 59)):
            plan = self.replay(prices, minutes=minutes, soc=soc, demand=.9,
                               margin=.02, instance=c)
            c.data = plan
            self.assertEqual(plan.battery_strategy, HOME)
            self.assertLess(plan.battery_no_charge_min_soc_percent, 60.)
            self.assertGreaterEqual(plan.battery_no_charge_min_soc_percent, 20.)
            first = plan.planned_battery_mode_windows[0]
            self.assertGreater(first['execute_until'], first['start'])
            self.assertTrue(any(w['mode'] == GRID and w['execute_until'] == w['start']
                                for w in plan.planned_battery_mode_windows))
        refill = self.replay(prices, minutes=240, soc=48, demand=.9, margin=.02, instance=c)
        self.assertEqual(refill.battery_strategy, GRID)

    def test_quarterly_peak_must_fund_starts_on_refill_recheck(self):
        # The first three quarters fund both starts. Including the last
        # would fail the refill recheck at the lowest retained tariff.
        prices = [(.21, .21, .21, .188), .15]
        c = coordinator()
        plan = self.replay(prices, soc=60, demand=2., margin=.02, instance=c)
        self.assertAlmostEqual(plan.battery_no_charge_min_soc_percent, 60 - 10 * 1.5 / ETA)
        self.assertEqual(plan.battery_strategy, HOME)
        self.assertEqual(c._reserve_refill['peak'], .21)
        self.assertEqual(c._reserve_refill['starts'], 2)
        self.assertAlmostEqual(c._reserve_refill['amount'], 1.5 / ETA)

    def test_peak_stops_at_first_unprofitable_quarter(self):
        # At 15 ct refill and 2 ct required, 18 ct fails after losses.
        for middle in (.18, .39, .40):
            prices = [(.40, .39, middle, .21), .15]
            plan = self.replay(prices, soc=60, demand=2., margin=.02)
            expected_hours = .5 if middle == .18 else 1 - 5 / 60
            self.assertAlmostEqual(plan.battery_no_charge_min_soc_percent,
                                   60 - 10 * 2 * expected_hours / ETA)

    def test_varying_peak_needs_contiguous_evidence_and_spare_capacity(self):
        prices = [.271, .267, .270, .272, .133, .133]
        slots = [dict(start=self.start + timedelta(minutes=15*i),
                      end=self.start + timedelta(minutes=15*(i+1)), price_known=True,
                      demand_known=True, import_price=p, net_kw=-2.)
                 for i, p in enumerate(prices)]
        for gap in (None, 'price_known', 'demand_known', 'no_refill'):
            rows = [s.copy() for s in slots]
            if gap == 'no_refill':
                rows = rows[:4]
            elif gap:
                rows[1][gap] = False
            reserve = {}
            dispatch(rows, self.start, 6.8, 10., 6., 2., 3., .02,
                     continuing=HOME, minimum=2., reserve=reserve,
                     sample_at=self.start, dc_limits=(3., 3.2))
            if gap:
                self.assertFalse(reserve)
            else:
                self.assertIn('amount', reserve)
                self.assertAlmostEqual(reserve['amount'], ETA)
                self.assertAlmostEqual(reserve['peak'], .267)

    def test_reserve_requires_current_evidence(self):
        c = coordinator()
        for prices, age, expected in (([.40, .40, .15], 1800, OFF),
                                      ([.40, .40, .15], 0, HOME),
                                      ([.40, .40], 0, OFF)):
            plan = self.replay(prices, soc=60, margin=.02, age=age, instance=c)
            self.assertEqual(plan.battery_strategy, expected)
            if expected == OFF:
                self.assertEqual(plan.battery_no_charge_min_soc_percent, 60.)

    def test_solar_refill_uses_only_surplus_and_forgone_export(self):
        # A single surplus hour already goes entirely into ordinary charging.
        used = self.replay([.40, .40, .30], soc=60, margin=.02, solar=[0, 0, 4])
        self.assertEqual(used.battery_strategy, OFF)
        for price, expected in ((.30, HOME), (.46, OFF)):
            plan = self.replay([.40, .40, price, price], soc=60, margin=.02, solar=[0, 0, 5, 5])
            self.assertEqual(plan.battery_strategy, expected)
            if expected == HOME:
                self.assertAlmostEqual(plan.battery_no_charge_min_soc_percent, 60 - 10 * (6 * ETA - 4))
                self.assertTrue(any(w['mode'] == SUN for w in plan.planned_battery_mode_windows))

    def test_solar_refill_revalidated_at_start(self):
        c = coordinator()
        prices = [.40, .40, .30, .30]
        solar = [0, 0, 5, 5]
        for minutes, soc, expected in ((0, 60, HOME), (30, 52, HOME), (120, 45, SUN)):
            plan = self.replay(prices, minutes=minutes, soc=soc, margin=.02, solar=solar, instance=c)
            self.assertEqual(plan.planned_battery_mode_schedule[0]['mode'], expected)

    def test_reserve_margin_includes_both_starts_once(self):
        # 3 kWh bought, 2.7 kWh delivered; both starts cost one cent.
        threshold = .90 * (.40 - .02) - .02 / 3
        for price, expected in ((threshold, HOME), (threshold + .000001, OFF)):
            slots = [dict(start=self.start + timedelta(hours=i),
                          end=self.start + timedelta(hours=i+1), price_known=True,
                          demand_known=True, import_price=p, net_kw=-2.)
                     for i, p in enumerate((.40, .40, price))]
            commands, _ = dispatch(slots, self.start, 6., 10., 6., 3., 3., .02,
                                   minimum=2., reserve={}, sample_at=self.start, dc_limits=(6., 6.))
            self.assertEqual(commands[0]['mode'], expected)

    def test_midnight_refill_rechecked_before_executing(self):
        self.start = self.start.replace(hour=22)
        c = coordinator()
        plan = self.replay([.40, .40, .15], soc=60, margin=.02, instance=c)
        self.assertEqual(plan.planned_battery_mode_schedule[0]['mode'], HOME)
        self.assertEqual(datetime.fromisoformat(plan.next_charge_window_start),
                         self.start + timedelta(hours=2))
        for minutes in (10, 120):
            changed = self.replay([.40, .40, .39], minutes=minutes, soc=55, margin=.02, instance=c)
            self.assertEqual(changed.battery_strategy, OFF)
            self.assertEqual(changed.battery_no_charge_min_soc_percent, 60.)
        empty = self.replay([.40, .40, .15], soc=20, margin=.02, instance=c)
        self.assertEqual(empty.battery_strategy, OFF)

    def test_reserve_needs_profitable_extra_charge(self):
        plan = self.replay([.40, .40, .15, .15], soc=60, margin=.02)
        self.assertEqual(plan.battery_strategy, HOME)
        self.assertAlmostEqual(plan.battery_no_charge_min_soc_percent, 20.)
        self.assertEqual(datetime.fromisoformat(plan.next_charge_window_start), self.start + timedelta(hours=2))
        self.assertFalse(any(w['mode'] == GRID and w['start'] != w['execute_until']
                             for w in plan.planned_battery_mode_windows))
        self.assertEqual(self.replay([.40, .40, .35], soc=60, margin=.02).battery_strategy, OFF)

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

    def test_separate_commands_reserve_each_stop_tail_without_double_counting(self):
        for stock, gap, allowed in ((6.7, 900, False), (7.5, 900, True), (6.8, 30, True)):
            with self.subTest(stock=stock, gap=gap):
                rows = self.slots((1., -3), (1., 0), (1., -3))
                rows[0]['end'] = rows[1]['start'] = self.start + timedelta(seconds=30)
                rows[1]['end'] = rows[2]['start'] = self.start + timedelta(seconds=30 + gap)
                rows[2]['end'] = self.start + timedelta(seconds=60 + gap)
                first, idle, second = self.plan(rows, stock, reference=.1, dc_limits=(4., 6.))
                self.assertEqual((first['mode'], idle['mode'], second['mode']), (HOME, OFF, HOME))
                self.assertEqual(first['execute_until'], first['end'])
                self.assertEqual(second['execute_until'], second['end' if allowed else 'start'])

    def test_short_budget_is_identical_for_new_and_continuing_commands(self):
        rows = self.slots((.65, -2), (.20, -1))
        for stock in (6.7, 6.1):
            with self.subTest(stock=stock):
                first = self.plan(rows, stock)[0]
                ongoing = self.plan(rows, stock, continuing=HOME)[0]
                self.assertEqual(first['execute_until'], ongoing['execute_until'])
                if stock == 6.7:
                    self.assertEqual(first['mode'], HOME)
                    self.assertGreater(first['execute_until'], first['start'])
                else:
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

    def test_command_does_not_depend_on_start_or_legacy_marker(self):
        import json
        reference = None
        for marker, feedback in ((None, 'Accu uit'), (['sensor.soc', 94], HOME),
                                 ('unknown', 'unavailable'), (['sensor.soc', 94], 'Accu uit')):
            with self.subTest(marker=marker, feedback=feedback):
                self.setUp()
                self.mode.state = feedback
                self.tick(0, 60)
                state = self.snapshot(0)
                state.update(dispatch_guard_version=2, grid_wake_used=marker, soc_baseline=None)
                self.reload_snapshot(0)
                commands = []
                for sec in (0, 60, 899, 900, 901):
                    result = self.tick(sec, 94)
                    self.assertEqual(result.battery_strategy, HOME, sec)
                    commands.append((result.battery_strategy, result.battery_planner_engine_reason,
                                     json.dumps(result.planned_battery_mode_windows, sort_keys=True)))
                if reference is None:
                    reference = commands
                self.assertEqual(commands, reference)

    def test_apx_without_old_settings_keeps_plan_even_if_inverter_ignores_command(self):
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
                self.assertEqual(self.tick(900).battery_strategy, HOME)

    def test_preview_then_continue_on_unchanged_soc(self):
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
        self.assertEqual(self.tick(900).battery_strategy, HOME)

    def test_upgrade_ignores_retired_mode_and_fault_latch(self):
        self.c.hass.states.clear()
        self.options['battery_fault_sensor'] = 'sensor.missing'
        self.tick(-900)
        state = self.snapshot(-900)
        state.update(hard_fault=True, fault_recovery_after=self.start.timestamp())
        self.reload_snapshot(0)
        self.assertEqual(self.tick().battery_strategy, HOME)
        self.assertNotIn('fault_recovery_after', self.snapshot(0))

    def test_available_soc_starts_same_price_peak(self):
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
                self.assertEqual(result.battery_planner_engine_reason, 'forecast_cost')

    def test_delayed_ack_and_equal_reports_do_not_reset_energy(self):
        for elapsed in (0, 60, 300, 600, 899, 900, 1500, 1560):
            if elapsed == 300:
                self.mode.state, self.mode.last_changed = 'alleen ontladen', self.start + timedelta(seconds=90)
            if elapsed == 1500:
                self.mode.state, self.mode.last_changed = 'Accu uit', self.start + timedelta(seconds=920)
            result = self.tick(elapsed, changed=self.old+timedelta(seconds=elapsed))
            self.assertEqual(result.battery_strategy, HOME if elapsed < 1560 else OFF)
            if elapsed < 1560:
                self.assertEqual(result.planned_battery_mode_schedule[1]['at'],
                                 (self.start + timedelta(seconds=min(elapsed + 960, 1560))).isoformat())

    def test_real_drop_hands_over_and_floor_stops(self):
        self.assertEqual(self.tick().battery_strategy, HOME)
        # Isolate the stop guard: the hard floor itself must never be released.
        self.options['battery_min_soc_percent'] = 60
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
                soc = {'near reserve': 69, 'at floor': 60}.get(case, 98)
                self.assertEqual(self.tick(soc=soc, restored=case == 'restored').battery_strategy, OFF)

    def test_clean_start_independent_of_zero_report_order(self):
        for delta in (-1000000, 0, 448, 20000000):
            with self.subTest(delta=delta):
                self.setUp()
                self.options['battery_fault_sensor'] = 'sensor.fault'
                self.c.hass.states['sensor.fault'] = Mock(
                    state='0', attributes={}, last_changed=self.old + timedelta(microseconds=delta))
                self.assertEqual(self.tick().battery_strategy, HOME)
                self.assertEqual(self.tick(900).battery_strategy, HOME)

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
        self.assertEqual(self.tick(720).battery_strategy, HOME)

    def stopped_home(self, elapsed=69, soc=94, fresh=True):
        self.options = {'battery_apx_control': True}
        if fresh:
            self.c._soc_observation('sensor.soc', soc + 1, self.old, False, self.old)
        first = self.tick(0, soc, self.start)
        self.assertEqual((first.battery_strategy, first.battery_planner_engine_reason),
                         (HOME, 'forecast_cost'))
        self.options['battery_apx_control'] = False
        self.assertEqual(self.tick(elapsed, soc, self.start).battery_strategy, OFF)
        self.options['battery_apx_control'] = True
        return self.snapshot(elapsed)

    def test_stopped_command_and_tail_survive_two_reloads(self):
        for measured in (False, True):
            with self.subTest(measured=measured):
                self.setUp()
                self.stopped_home(fresh=measured)
                for elapsed in (400, 500):
                    self.reload_snapshot(elapsed)
                    result = self.tick(elapsed, 94, self.start)
                    self.assertEqual(result.battery_strategy, HOME)
                    stop = result.planned_battery_mode_schedule[1]
                    self.assertEqual(stop['at'], (self.start + timedelta(seconds=elapsed + 960)).isoformat())
                    # Keep accounting for the old command, its tail and the new
                    # run, without using that estimate as the APX deadline.
                    drawn_seconds = 69 + 300 + (elapsed - 400)
                    self.assertAlmostEqual(self.c._dispatch_energy[2], drawn_seconds * 6 / 3600)
                    self.snapshot(elapsed)
                self.assertEqual(self.tick(1351, 94, self.start).battery_strategy, HOME)

    def test_legacy_stop_cannot_erase_an_earlier_opposite_run(self):
        self.options = {'battery_apx_control': True}
        self.assertEqual(self.tick(0, 50, self.start, reserve=20).battery_strategy, HOME)
        t = self.start.timestamp()
        self.c._settle_dispatch(t + 600)
        at = self.start + timedelta(seconds=900)
        row = dict(mode=GRID, start=at.isoformat(), execute_until=(at + timedelta(seconds=100)).isoformat())
        self.c._standby_start([row], 'forecast_cost', at, None, 50, 1, 10, 2, (6., 6.), 3., OFF)
        self.c._settle_dispatch(t + 1000)
        state = self.snapshot(1000)
        self.assertEqual(state['last_direction'], (GRID, t + 1000))
        self.assertFalse(state['released_intervals'])
        self.assertAlmostEqual(state.pop('dispatch_energy')[2], 900 * 6 / 3600)
        self.reload_snapshot(1300)
        # Legacy DC control must still enforce the reconstructed bound.
        self.options = ApxCapacityTest.limits.copy()
        result = self.tick(1300, 50, self.start, reserve=20)
        _, filled, drawn, *_ = self.c._dispatch_energy
        self.assertGreaterEqual(drawn, 900 * 6 / 3600)
        self.assertAlmostEqual(filled, 1300 * 6 / 3600)
        if result.battery_strategy == HOME:
            stop = datetime.fromisoformat(result.planned_battery_mode_schedule[1]['at']).timestamp()
            self.assertLessEqual(drawn + (stop - (t + 1300) + 300) * 6 / 3600, 5 - 2)
        self.c._settle_dispatch(t + 1300)
        self.assertEqual(self.c._dispatch_energy[1:3], (filled, drawn))

    def test_legacy_marker_is_free_and_overlapping_stop_debits_once(self):
        self.options = {'battery_apx_control': False}
        self.tick(0, 50, self.start, reserve=20)
        state = self.snapshot(0)
        state.pop('dispatch_energy')
        state['grid_wake_used'] = ['sensor.soc', 50]
        self.reload_snapshot(300)
        t = self.start.timestamp()
        self.c._settle_dispatch(t + 300)
        self.assertEqual(self.c._dispatch_energy[1:3], (0., 0.))
        state = self.snapshot(1000)
        state.pop('dispatch_energy')
        state.update(last_direction=(HOME, t + 1000), released_intervals=[(t, t + 600, SUN)])
        self.reload_snapshot(1100)
        self.c._settle_dispatch(t + 1100)
        self.c._settle_dispatch(t + 1300)
        self.assertAlmostEqual(self.c._dispatch_energy[1], 1000 * 6 / 3600)
        self.assertAlmostEqual(self.c._dispatch_energy[2], 1300 * 6 / 3600)

    def test_withdrawn_home_tail_counts_only_until_next_release(self):
        for elapsed, gap, duration, stopped in ((780, 120, 300, None), (480, 420, 120, None),
                                                 (780, 120, 360, 540)):
            with self.subTest(gap=gap, stopped=stopped):
                self.setUp()
                self.options = {'battery_apx_control': True}
                self.assertEqual(self.tick(0, 94, self.start).battery_strategy, HOME)
                if stopped is not None:
                    self.options['battery_apx_control'] = False
                    self.assertEqual(self.tick(stopped, 94, self.start).battery_strategy, OFF)
                    self.options['battery_apx_control'] = True
                # Solar covers exactly the remaining demand in the first slot.
                self.fixture['estimated_hourly_solar_forecast'] = [dict(
                    start=self.start.isoformat(), end=(self.start + timedelta(minutes=15)).isoformat(),
                    estimated_kwh=.4)]
                now = self.start + timedelta(seconds=elapsed)
                result = self.tick(elapsed, 73, now)
                idle, home = result.planned_battery_mode_windows[:2]
                self.assertEqual((idle['mode'], home['mode']), (OFF, HOME))
                self.assertEqual(home['start'], (now + timedelta(seconds=gap)).isoformat())
                self.assertEqual(home['execute_until'], (now + timedelta(seconds=gap + duration)).isoformat())
                self.assertEqual(self.c._released_intervals, [
                    (now.timestamp() + gap, now.timestamp() + gap + duration, HOME)])

    def test_measured_reload_keeps_charge_bound_and_elapsed_energy(self):
        for elapsed in (300, 700):
            with self.subTest(elapsed=elapsed):
                self.setUp()
                self.options = dict(ApxCapacityTest.limits, battery_dc_charge_limit_kw=10.)
                self.fixture['estimated_hourly_solar_forecast'] = [
                    dict(self.fixture['estimated_hourly_home_demand'][0], estimated_kwh=6.)]
                for slot in self.fixture['upcoming_energy_price_windows'][:3]:
                    slot['price'] = .10
                self.c._soc_observation('sensor.soc', 79, self.old, False, self.old)
                first = self.tick(0, 80, self.start)
                stop = dict(mode=OFF, at=(self.start + timedelta(seconds=384)).isoformat())
                self.assertEqual(first.battery_strategy, SUN)
                self.assertEqual(first.planned_battery_mode_schedule[1], stop)
                self.snapshot(0)
                self.options = dict(ApxCapacityTest.limits, battery_dc_charge_limit_kw=6.)
                self.reload_snapshot(elapsed)
                result = self.tick(elapsed, 80, self.start)
                self.assertEqual(self.c._soc_seen[3], self.start)
                self.assertAlmostEqual(self.c._dispatch_energy[1], min(elapsed, 684) * 10 / 3600)
                if elapsed == 300:
                    self.assertEqual(result.battery_strategy, SUN)
                    self.assertEqual(result.planned_battery_mode_schedule[1], stop)
                else:
                    self.assertEqual(result.battery_strategy, OFF)
                    self.assertFalse(self.c._released_intervals)

    def test_damaged_exposure_blocks_standby_until_numeric_transition(self):
        for key, bad in (('released_intervals', [['bad']]), ('released_intervals', 'bad'),
                         ('last_direction', ['bad', 0]), ('last_direction', [OFF, 1]),
                         ('last_direction', [HOME, self.start.timestamp() + 1])):
            with self.subTest(key=key, bad=bad):
                self.setUp()
                self.options = {'battery_apx_control': True}
                self.c._soc_observation('sensor.soc', 95, self.old, False, self.old)
                first = self.tick(0, 94, self.start)
                self.assertEqual(first.planned_battery_mode_schedule[1],
                                 dict(mode=OFF, at=(self.start + timedelta(seconds=960)).isoformat()))
                state = self.snapshot(0)
                self.assertEqual(state['dispatch_energy'][2], 0.)
                state[key] = bad
                self.reload_snapshot(1260)
                self.assertEqual(self.tick(1260, 94, self.start).battery_strategy, OFF)
                self.assertFalse(self.c._released_intervals)
                self.snapshot(1260)
                self.reload_snapshot(1300)
                self.assertEqual(self.tick(1300, 94, self.start).battery_strategy, OFF)
                now = self.start + timedelta(seconds=1301)
                self.assertEqual(self.tick(1301, 93, now).battery_strategy, HOME)

    def evening_peak(self):
        # Reported times and SOC; synthetic tariffs and constant 417 W demand.
        self.start = datetime.fromisoformat('2026-12-20T19:25:05+01:00')
        self.setUp()
        self.options = {'battery_apx_control': True}
        for row in self.fixture['estimated_hourly_home_demand']:
            row['estimated_kwh'] = .417
        for i, row in enumerate(self.fixture['upcoming_energy_price_windows']):
            at = self.start.replace(minute=15, second=0) + timedelta(minutes=15*i)
            row.update(start=at.isoformat(), end=(at + timedelta(minutes=15)).isoformat(),
                       price=.45 if i < 2 else .18)
        self.c._soc_observation('sensor.soc', 75, self.old, False, self.old)

    def test_apx_evening_peak_follows_plan_not_full_power_timer(self):
        self.evening_peak()
        end = self.start.replace(minute=45, second=0)
        for sec in (0, 295, 480, 1194):
            if sec == 480:
                self.snapshot(295)
                self.reload_snapshot(sec)
            result = self.tick(sec, 74, self.start)
            self.assertEqual(self.c._soc_seen[3], self.start)
            self.assertEqual(result.battery_strategy, HOME, sec)
            now = self.start + timedelta(seconds=sec)
            self.assertEqual(result.planned_battery_mode_schedule, [
                dict(mode=HOME, at=now.isoformat()),
                dict(mode=OFF, at=min(end, now + timedelta(seconds=960)).isoformat())])
        self.assertEqual(self.tick(1195, 74, self.start).battery_strategy, OFF)

    def test_apx_evening_peak_requires_opt_in_and_respects_reserve(self):
        self.evening_peak()
        self.options = ApxCapacityTest.limits.copy()
        self.assertEqual(self.tick(0, 74, self.start).planned_battery_mode_schedule[1],
                         dict(mode=OFF, at='2026-12-20T19:33:05+01:00'))
        self.options = {'battery_apx_control': True}
        self.assertEqual(self.tick(480, 74, self.start).battery_strategy, HOME)
        # The cheap block disappears. No exception to the protected reserve.
        for row in self.fixture['upcoming_energy_price_windows'][2:]:
            row['price'] = .44
        for sec, soc in ((481, 60), (482, 59)):
            self.assertEqual(self.tick(sec, soc, self.start + timedelta(seconds=sec)).battery_strategy, OFF)

    def test_legacy_reload_matches_measured_home_deadline_without_renewing_sample(self):
        self.options = ApxCapacityTest.limits.copy()
        # Isolate the stop guard: the hard floor itself must never be released.
        self.options['battery_min_soc_percent'] = 60
        self.c._soc_observation('sensor.soc', 74, self.old, False, self.old)
        self.assertEqual(self.tick(0, 73, self.start).battery_strategy, HOME)
        self.snapshot(0)
        expected = self.tick(60, 73, self.start).planned_battery_mode_schedule
        self.assertEqual(expected, [dict(mode=HOME, at=(self.start + timedelta(seconds=60)).isoformat()),
                                    dict(mode=OFF, at=(self.start + timedelta(seconds=420)).isoformat())])
        self.reload_snapshot(60)
        self.assertIsNone(getattr(self.c, '_soc_seen', None))
        self.assertEqual(self.tick(60, 73, self.start).planned_battery_mode_schedule, expected)
        repeated = self.start + timedelta(seconds=90)
        self.tick(90, 73, repeated)
        self.snapshot(90)
        self.reload_snapshot(120)
        self.assertEqual(self.tick(120, 73, repeated).planned_battery_mode_schedule[1], expected[1])
        self.assertEqual(self.c._soc_seen[3], self.start)
        self.assertEqual(self.tick(421, 73, repeated).battery_strategy, OFF)

    def test_reload_requires_intact_sample_and_matching_live_soc_without_gap(self):
        for case in ('baseline only', 'malformed', 'wrong age', 'bad ledger', 'bad interval',
                     'bad direction', 'restored', 'gap', 'different report'):
            with self.subTest(case=case):
                self.setUp()
                self.options = {'battery_apx_control': True}
                self.c._soc_observation('sensor.soc', 74, self.old, False, self.old)
                self.tick(0, 73, self.start)
                state = self.snapshot(0)
                if case == 'baseline only':
                    state.pop('soc_sample_at', None)
                elif case == 'malformed':
                    state['soc_sample_at'] = True
                elif case == 'wrong age':
                    state['soc_sample_at'] = self.old.timestamp()
                elif case == 'bad ledger':
                    state['dispatch_energy'] = []
                elif case == 'bad interval':
                    state['released_intervals'] = [['bad']]
                elif case == 'bad direction':
                    state['last_direction'] = ['bad', 0]
                self.reload_snapshot(60)
                now = self.start + timedelta(seconds=60)
                if case in ('restored', 'gap'):
                    self.assertIsNone(self.c._soc_observation('sensor.soc', 73 if case == 'restored' else None,
                                                              self.start, case == 'restored', now))
                report = now if case == 'different report' else self.start
                self.assertEqual(self.tick(60, 73, report).battery_strategy, OFF)
                self.assertIsNone(self.c._soc_seen[3])

    def near_full(self, grid=False):
        self.start = datetime.fromisoformat('2026-12-20T13:15:15+01:00')
        self.setUp()
        self.old = datetime.fromisoformat('2026-12-20T11:49:22+01:00')
        self.options = {'battery_apx_control': True}
        if grid:
            self.fixture['upcoming_energy_price_windows'][0]['price'] = -.10
        else:
            self.fixture['estimated_hourly_solar_forecast'] = [
                dict(self.fixture['estimated_hourly_home_demand'][0], estimated_kwh=2.5)]
            for slot in self.fixture['upcoming_energy_price_windows'][:3]:
                slot['price'] = .10

    def test_inverter_limits_charging_not_the_planner(self):
        for mode in (SUN, GRID):
            for measured in (False, True):
                with self.subTest(mode=mode, measured=measured):
                    self.near_full(grid=mode == GRID)
                    if measured:
                        self.c._soc_observation('sensor.soc', 93, self.old, False, self.old)
                    report = self.start if measured else self.old
                    result = self.tick(0, 94, report)
                    first = result.planned_battery_mode_windows[0]
                    self.assertEqual(first['mode'], mode)
                    self.assertEqual(first['execute_until'], first['end'])
                    self.assertEqual(result.battery_strategy, mode)
                    schedule = result.planned_battery_mode_schedule
                    self.assertEqual([row['mode'] for row in schedule], [mode, OFF])
                    self.assertLessEqual(datetime.fromisoformat(schedule[1]['at']),
                                         self.start + timedelta(seconds=960))
                    self.snapshot(0)
                    self.reload_snapshot(60)
                    self.assertEqual(self.tick(60, 94, report).battery_strategy, mode)
                    self.assertAlmostEqual(self.c._dispatch_energy[1], .1)
                    self.assertEqual(self.tick(600, 94, report).battery_strategy, mode)
                    full = self.start + timedelta(seconds=660)
                    self.assertEqual(self.tick(660, 100, full).battery_strategy, OFF)

    def test_missing_soc_uses_same_source_without_faking_a_measurement(self):
        from types import SimpleNamespace
        self.near_full()
        absent = SimpleNamespace(state='unavailable', attributes={})
        self.assertEqual(self.c._planning_soc('sensor.soc', absent, self.start), (None, None))
        self.tick(0, 94)
        self.snapshot(0)
        self.reload_snapshot(60)
        now = self.start + timedelta(seconds=60)
        for state in (None, absent, SimpleNamespace(state='unknown', attributes={})):
            soc, sample = self.c._planning_soc('sensor.soc', state, now)
            self.assertEqual((soc, sample), (94, None))
            self.assertEqual(self.c._soc_seen[2], self.old)
        result = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
            reserve=60, soc_step=1, isolated_cycles=True, live_battery_replan=True,
            sample_at=sample, instance=self.c, legacy_options=self.options, fixture_data=self.fixture)[2]
        self.assertEqual(result.battery_strategy, SUN)
        self.assertAlmostEqual(self.c._dispatch_energy[1], .1)
        delayed = SimpleNamespace(state='95', last_changed=self.old - timedelta(seconds=1), attributes={})
        self.assertIsNone(self.c._planning_soc('sensor.soc', delayed, now)[1])
        self.assertIsNone(self.c._soc_seen)
        self.assertEqual(self.c._planning_soc('sensor.other', absent, now), (None, None))
        for raw in ('101', 'bad', '-1'):
            invalid = SimpleNamespace(state=raw, attributes={})
            self.assertEqual(self.c._planning_soc('sensor.soc', invalid, now), (None, None))
        self.c.planner_entry.options['battery_apx_control'] = False
        self.assertEqual(self.c._planning_soc('sensor.soc', absent, now), (None, None))

    def test_missing_soc_preserves_reported_step_and_renews_apx_plan(self):
        from types import SimpleNamespace
        for reload in (False, True):
            with self.subTest(reload=reload):
                self.setUp()
                self.options = {'battery_apx_control': True}
                state = SimpleNamespace(state='90', attributes={'step': 5}, last_changed=self.old)
                self.c._planning_soc('sensor.soc', state, self.start)
                self.c.data = replay_full_plan(timestamp=self.start.isoformat(), soc=90, profit=.02,
                    reserve=60, soc_step=5, isolated_cycles=True, live_battery_replan=True,
                    sample_at=None, instance=self.c, legacy_options=self.options, fixture_data=self.fixture)[2]
                self.assertEqual(self.c.data.battery_strategy, HOME)
                self.assertEqual(self.c.data.planned_battery_mode_schedule[1],
                                 dict(mode=OFF, at=(self.start + timedelta(seconds=960)).isoformat()))
                if reload:
                    self.snapshot(0)
                    self.reload_snapshot(60)
                now = self.start + timedelta(seconds=60)
                soc, sample = self.c._planning_soc('sensor.soc', None, now)
                result = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
                    reserve=60, soc_step=getattr(self.c, '_soc_step', None), isolated_cycles=True,
                    live_battery_replan=True, sample_at=sample, instance=self.c,
                    legacy_options=self.options, fixture_data=self.fixture)[2]
                self.assertEqual(result.planned_battery_mode_schedule[1],
                                 dict(mode=OFF, at=(now + timedelta(seconds=960)).isoformat()))
                self.assertEqual(self.c._soc_step, 5)
                self.assertIsNone(sample)

    def test_inverter_cutoff_requires_opt_in_and_valid_plan(self):
        for options in ({'battery_apx_control': False}, ApxCapacityTest.limits):
            self.near_full()
            self.options = dict(options)
            self.assertEqual(self.tick(0, 94).battery_strategy, OFF)
        self.near_full()
        self.assertEqual(self.tick(0, 94, restored=True).battery_strategy, OFF)
        self.near_full()
        self.c._last_direction = HOME, self.start.timestamp()
        self.assertEqual(self.tick(0, 94).battery_strategy, OFF)

    def test_solar_charge_on_unchanged_soc_and_after_measured_reload(self):
        for measured in (False, True):
            with self.subTest(measured=measured):
                self.setUp()
                self.options = {'battery_apx_control': True}
                self.fixture['estimated_hourly_solar_forecast'] = [
                    dict(self.fixture['estimated_hourly_home_demand'][0], estimated_kwh=6.)]
                for slot in self.fixture['upcoming_energy_price_windows'][:3]:
                    slot['price'] = .10
                if measured:
                    self.c._soc_observation('sensor.soc', 49, self.old, False, self.old)
                report = self.start if measured else self.old
                first = self.tick(0, 50, report)
                self.assertEqual(first.planned_battery_mode_windows[0]['mode'], SUN)
                self.assertEqual(first.battery_strategy, SUN)
                self.snapshot(0)
                expected = self.tick(60, 50, report).planned_battery_mode_schedule
                self.assertEqual([row['mode'] for row in expected], [SUN, OFF])
                self.reload_snapshot(60)
                self.assertEqual(self.tick(60, 50, report).planned_battery_mode_schedule, expected)
                self.assertAlmostEqual(self.c._dispatch_energy[1], 60 * 6 / 3600)
                self.assertEqual(self.c._soc_seen[3], self.start if measured else None)

    def test_upgrade_uses_exposure_not_legacy_permission(self):
        for marker in ('missing', None, 'unknown', ['sensor.soc', 94]):
            with self.subTest(marker=marker):
                self.setUp()
                state = self.stopped_home()
                del state['dispatch_energy']
                if marker != 'missing':
                    state['grid_wake_used'] = marker
                self.reload_snapshot(400)
                result = self.tick(400, 94, self.start)
                self.assertEqual(result.battery_strategy, HOME)
                self.assertAlmostEqual(self.c._dispatch_energy[2], 369 * 6 / 3600)
                self.assertNotIn('grid_wake_used', self.snapshot(400))
                self.reload_snapshot(500)
                self.assertEqual(self.tick(500, 94, self.start).battery_strategy, HOME)

    def test_no_refresh_expires_and_counts_only_possible_runtime_and_tail(self):
        first = self.tick()
        self.assertEqual(first.planned_battery_mode_schedule[1],
                         dict(mode=OFF, at=(self.start + timedelta(seconds=960)).isoformat()))
        self.snapshot(0)
        self.reload_snapshot(1900)
        self.assertEqual(self.tick(1900).battery_strategy, HOME)
        self.assertAlmostEqual(self.c._dispatch_energy[2], 1260 * 6 / 3600)
        self.assertEqual(self.tick(2200).battery_strategy, OFF)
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
                         (HOME, 'forecast_cost'))
        self.snapshot(122)
        self.reload_snapshot(1900)
        self.assertEqual(self.tick(1900, changed=report).battery_strategy, HOME)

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
                         (HOME, 'forecast_cost'))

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

    def test_reload_does_not_restore_spent_energy(self):
        self.assertEqual(self.tick(0, 94).battery_strategy, HOME)
        self.assertEqual(self.tick(900, 94).battery_strategy, HOME)
        self.assertEqual(self.tick(1320, 94).battery_strategy, OFF)
        self.snapshot(1320)
        self.reload_snapshot(1700)
        self.assertEqual(self.tick(1700, 94, self.start).battery_strategy, OFF)
        self.assertEqual(self.tick(1701, 93, self.start + timedelta(seconds=1701)).battery_strategy, HOME)

    def test_invalid_energy_cannot_create_headroom(self):
        for ledger in ([], [0, 0, -1, 6, 6], [0, 0, 0, 0, 6], [0, 0, 'bad', 6, 6]):
            with self.subTest(ledger=ledger):
                self.setUp()
                self.stopped_home()['dispatch_energy'] = ledger
                self.reload_snapshot(400)
                self.assertEqual(self.tick(400, 94, self.start).battery_strategy, OFF)
    def test_idle_snapshot_does_not_debit_energy(self):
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
                    self.assertTrue(0 < seconds <= 960)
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

    snapshot = HomeStandbyTest.snapshot
    reload_snapshot = HomeStandbyTest.reload_snapshot

    def test_winter_grid_keeps_reserve_across_restart(self):
        self.c._soc_seen = None
        result = self.tick(0, soc=60, reserve=60)
        self.assertEqual(result.battery_strategy, GRID)
        self.assertEqual(result.battery_planner_engine_reason, 'forecast_cost')
        self.assertTrue(result.battery_no_charge_reserve_active)
        self.assertEqual(result.battery_no_charge_min_soc_percent, 60)
        predicted_home = [w for w in result.planned_battery_mode_windows if w['mode'] == HOME]
        self.assertTrue(predicted_home)
        for window in predicted_home:
            self.assertEqual(window['execute_until'], window['start'])
        assert self.c._soc_seen is not None
        self.assertIsNone(self.c._soc_seen[3])
        self.assertEqual(self.tick(600, soc=60, reserve=60).battery_strategy, GRID)
        self.snapshot(600)
        self.reload_snapshot(1500)
        self.assertEqual(self.tick(1500, soc=60, reserve=60).battery_strategy, GRID)

    def test_winter_start_requires_confirmed_profile_and_replans_on_policy_change(self):
        self.options['battery_min_soc_percent'] = 40
        self.assertEqual(self.tick(0, soc=60, reserve=60).battery_strategy, OFF)
        self.setUp()
        self.assertEqual(self.tick(0, soc=60, reserve=60).battery_strategy, GRID)
        self.assertEqual(self.tick(60, soc=60, reserve=20).battery_strategy, GRID)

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

    def test_start_across_planned_quarters_renews_with_plan(self):
        for elapsed in (840, 900, 1439):
            if elapsed >= 900:
                self.mode.state = 'Accu laden net'
                self.mode.last_changed = self.start + timedelta(seconds=850)
            result = self.tick(elapsed)
            self.assertEqual(result.battery_strategy, GRID)
            windows = result.planned_battery_mode_windows
            active = [w for w in windows if w['execute_until'] != w['start']]
            self.assertTrue(all(w['mode'] == GRID for w in active))
            self.assertLessEqual(datetime.fromisoformat(active[-1]['execute_until']),
                                 self.start + timedelta(seconds=elapsed + 960))
        self.assertEqual(self.tick(1440).battery_strategy, GRID)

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
                self.c._standby_start(windows, 'waiting_for_battery_soc', self.start,
                                      self.old, 20, 1, 10, 2, (6., 6.), 3., OFF)
                self.assertEqual(windows[0]['execute_until'], windows[0]['end'])
                self.assertEqual(windows[1]['execute_until'], windows[1]['start'])

    def test_grid_respects_reversal_pause(self):
        self.c._last_direction = HOME, self.start.timestamp()
        self.assertEqual(self.tick(0).battery_strategy, OFF)
        self.assertEqual(self.tick(300).battery_strategy, GRID)
        self.assertEqual(self.tick(900).battery_strategy, GRID)

    def test_legacy_plan_settles_at_configured_power_before_releasing_more(self):
        self.options.update(battery_dc_charge_limit_kw=10., battery_dc_discharge_limit_kw=6.)
        self.assertEqual(self.tick(0, soc=40).battery_strategy, GRID)
        state = self.snapshot(0)
        del state['dispatch_energy']
        self.reload_snapshot(1500)
        result = self.tick(1500, soc=40)
        self.assertAlmostEqual(self.c._dispatch_energy[1], 10. * (960 + 300) / 3600)
        start, stop = result.planned_battery_mode_schedule
        self.assertEqual((start['mode'], stop['mode']), (GRID, OFF))
        duration = datetime.fromisoformat(stop['at']) - datetime.fromisoformat(start['at'])
        self.assertLessEqual(4. + self.c._dispatch_energy[1] + 10. * (duration.total_seconds() + 300) / 3600, 10.)

    def test_grid_timer_is_independent_of_feedback(self):
        reference = None
        for feedback in ('Accu laden net', 'Accu uit', 'unavailable'):
            with self.subTest(feedback=feedback):
                self.setUp()
                self.mode.state = feedback
                commands = []
                for elapsed in (0, 300, 599, 600, 601, 899, 900, 901, 1200):
                    result = self.tick(elapsed, changed=self.old+timedelta(seconds=elapsed))
                    self.assertEqual(result.battery_strategy, GRID)
                    commands.append((result.battery_planner_engine_reason, result.planned_battery_mode_schedule))
                if reference is None:
                    reference = commands
                self.assertEqual(commands, reference)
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

    def test_restart_continues_grid_plan(self):
        self.assertEqual(self.tick(0).battery_strategy, GRID)
        self.c._store_battery_cycle_state_snapshot(self.start)
        old, self.c = self.c, coordinator()
        self.c.hass, self.c.config_entry = old.hass, old.config_entry
        clock = self.c._build_plan_for_horizon.__globals__['dt_util']
        with patch.object(clock, 'now', return_value=self.start + timedelta(seconds=1500)):
            self.c._restore_recent_battery_cycle_state()
        self.assertEqual(self.tick(1500).battery_strategy, GRID)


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

    def tick(self, seconds, soc=90, fresh=True, meter_fresh=True, *, reserve=60):
        now = self.start + timedelta(seconds=seconds)
        if fresh:
            self.states['sensor.discharge_power'].last_reported = now
        if meter_fresh:
            self.states['sensor.discharged_energy'].last_reported = now
        stamp = self.c._soc_observation('sensor.soc', soc, now, False, now)
        self.c.data = replay_full_plan(timestamp=now.isoformat(), soc=soc, profit=.02,
            reserve=reserve, soc_step=1, isolated_cycles=True, live_battery_replan=True,
            sample_at=stamp, instance=self.c, legacy_options=self.options)[2]
        return self.c.data

    def test_retained_draw_does_not_change_configured_cutoff_profile(self):
        self.options['battery_max_discharge_kw'] = 6.
        self.assertEqual(self.tick(0, reserve=20).battery_strategy, HOME)
        profile = self.c._discharge_trace[0]
        self.assertTrue(profile[-1])
        self.assertEqual(self.tick(30, reserve=20).battery_strategy, HOME)
        self.assertEqual(self.c._discharge_trace[0], profile)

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

    def test_pending_off_preserves_energy_and_stop(self):
        s = WakeTest()
        s.setup_session()
        s.c.hass.data = {}
        self.assertEqual(s.step(0).battery_strategy, HOME)
        s.c = self.restart(s.c, 30)
        s.proof.state = 'off'
        s.sample = s.c._soc_observation('sensor.soc', 99, s.start, False, s.start)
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
        self.assertAlmostEqual(s.c._dispatch_energy[2], 40 * 6 / 3600)
        self.assertEqual(s.c._last_direction, (HOME, self.start.timestamp() + 40))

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
                inputs = dict(
                    fixture_data=data, timestamp=start.isoformat(), sample_at=start, soc=68, reserve=60,
                    max_charge=2.5, profit=.02, isolated_cycles=True, live_battery_replan=True,
                    legacy_options=dict(battery_dc_charge_limit_kw=2.5,
                                        battery_dc_discharge_limit_kw=3 / ETA),
                    snapshot_exports=bool(data.get('upcoming_export_price_windows')))
                now, slots, result = replay_full_plan(**inputs)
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
                limit = result.battery_no_charge_min_soc_percent / 10
                self.assertGreaterEqual(limit, 2.)
                self.assertLessEqual(limit, 6.)
                if limit < 6. - 1e-8:
                    # Compare the same snapshot with a hard 60% minimum.
                    # Only additional grid charge can fund these releases.
                    inputs['legacy_options']['battery_min_soc_percent'] = 60
                    _, _, protected = replay_full_plan(**inputs)

                    def stored(plan):
                        return sum((datetime.fromisoformat(w['end']) - datetime.fromisoformat(w['start']))
                                   .total_seconds() * 2.5 * ETA / 3600
                                   for w in plan.planned_battery_mode_windows if w['mode'] == GRID)

                    self.assertAlmostEqual(stored(result) - stored(protected), 6. - limit, places=6)
                self.assertGreaterEqual(6.8 - draw, limit - 1e-8)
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
