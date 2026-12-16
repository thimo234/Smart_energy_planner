"""Receipt bounds through publication, live revalidation and JSON reload."""
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import test_battery_bound_cycle_integration as bound
from custom_components.smart_energy_planner import coordinator as module

NOW = bound.NOW


def command(start, end, mode):
    return dict(start=start.isoformat(), end=end.isoformat(), mode=mode)


class WindowBoundsTest(unittest.TestCase):
    def new(self):
        c = bound.BoundCycleIntegrationTest().new()
        c._battery_grid_charge_price = .30
        c._battery_cycle_discharge_floor_kwh = 5.
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id='battery', data={'battery_no_charge_min_soc_percent': 70.}, options={})
        return c

    def adjacent(self, c):
        c._battery_block_timing = {'windows': [command(NOW-timedelta(hours=3), NOW, 'ontladen')]}

    def restart(self, c, at):
        other = self.new()
        other.config_entry = c.config_entry
        other.hass.data = json.loads(json.dumps(c.hass.data))
        with patch.object(module.dt_util, 'now', return_value=at):
            other._restore_recent_battery_cycle_state()
        return other

    def plan(self, c, now, sample, soc, **inputs):
        inputs.setdefault("window_soc_step", 1.)
        slots = inputs.pop("slots", None) or bound.scenario(count=6)
        tariff = inputs.pop('tariff', .15)
        settings = inputs.pop('settings', {})
        for row in slots:
            row['import_price'] = tariff  # no ordinary profitable discharge or refill
        build = c._build_plan
        with patch.object(c, '_build_plan', side_effect=lambda **kw: build(**kw, window_sample_at=sample, **inputs)), \
             patch.object(c, '_start_background_battery_search'):
            c.data = bound.replay(c, slots, soc=soc, now=now, live=True, **settings)
        return [(max(now, datetime.fromisoformat(w['start'])), datetime.fromisoformat(w['end']))
                for w in c.data.planned_battery_mode_windows if w['mode'] == 'ontladen' and not w.get('standby')]

    def earn(self, c, start_energy, end_energy, **kwargs):
        kwargs.setdefault("step_kwh", .1)
        end = NOW - timedelta(hours=3)
        start = end - timedelta(hours=1)
        c._observe_window_energy(start, start_energy, 2.5, [None, 10.], **kwargs)
        c._publish_window_commands(start, [command(start, end, 'laden_van_net'), command(end, NOW, 'ontladen')])
        c._observe_window_energy(end, end_energy, 2.5, [None, 10.], **kwargs)
        self.adjacent(c)

    def test_interruption_preserves_only_proven_stock_until_fresh_expiry_report(self):
        for step, age in ((None, 0), (1., 31)):
            with self.subTest(step=step, age=age):
                c = self.new()
                c.config_entry.data['battery_no_charge_min_soc_percent'] = 60.
                self.earn(c, 6.2, 8.5)
                before = NOW - timedelta(minutes=30)
                settings = dict(reserve=60., profit=.02)
                self.assertEqual(self.plan(c, before, before-timedelta(minutes=age), 85.,
                                           window_soc_step=step, settings=settings), [])
                c = self.restart(c, NOW)
                self.assertEqual(self.plan(c, NOW, NOW-timedelta(minutes=1), 85., settings=settings), [])
                self.assertAlmostEqual(c._released_window_kwh(NOW), 0.)
                home = self.plan(c, NOW, NOW, 85., settings=settings)
                self.assertAlmostEqual(c._released_window_kwh(NOW), 2.2)
                self.assertTrue(home)
                self.assertEqual(home[0][0], NOW)
                self.assertLessEqual(home[-1][1], NOW + timedelta(minutes=44))

    def test_missing_precision_at_start_does_not_move_original_outlet(self):
        c = self.new()
        start = NOW - timedelta(hours=4)
        mid = start + timedelta(minutes=15)
        end = start + timedelta(hours=1)
        c._observe_window_energy(start, 7., 2.5, 'soc')
        c._publish_window_commands(start, [command(start, end, 'laden_van_net'),
                                           command(end, NOW, 'ontladen')])
        c._store_battery_cycle_state_snapshot(start)
        c = self.restart(c, mid)
        c._observe_window_energy(mid, 7.5, 2.5, 'soc', step_kwh=.1)
        c._publish_window_commands(mid, [command(mid, end, 'laden_van_net')])
        c._observe_window_energy(end, 8.5, 2.5, 'soc', step_kwh=.1)
        c._publish_window_commands(end, [])
        c._observe_window_energy(NOW, 8.5, 2.5, 'soc', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(NOW), .9)

    def test_cached_expiry_sample_cannot_extend_published_home(self):
        for restart in (False, True):
            with self.subTest(restart=restart):
                c = self.new()
                self.earn(c, 7.9, 8.5)
                end = NOW + timedelta(minutes=10)
                self.assertEqual(self.plan(c, NOW, NOW, 85.), [(NOW, end)])
                if restart:
                    c = self.restart(c, end)
                self.assertEqual(self.plan(c, end, NOW, 85.), [])

    def test_one_whole_percent_edge_is_not_acquired_energy(self):
        c = self.new()
        # True energy may have moved only from 8.049 to 8.051 kWh.
        self.earn(c, 8., 8.1)
        self.assertEqual(self.plan(c, NOW, NOW, 81), [])
        self.assertEqual(c._released_window_kwh(NOW), 0.)

    def test_small_meter_steps_accumulate_once_and_redemption_survives_reload(self):
        c = self.new()
        end = NOW - timedelta(hours=3)
        start = end - timedelta(hours=1)
        meter = [None, 10.]
        c._observe_window_energy(start, 8., 2.5, meter, step_kwh=.1)
        c._publish_window_commands(start, [command(start, end, 'laden_van_net'), command(end, NOW, 'ontladen')])
        for n in range(1, 8):
            c._observe_window_energy(start + timedelta(hours=n/7), 8.+n/10, 2.5, meter, step_kwh=.1)
        self.adjacent(c)
        # Endpoints can lie at 8.05 and 8.65. Seven steps prove six, not zero or seven.
        self.assertEqual(self.plan(c, NOW, NOW, 87), [(NOW, NOW + timedelta(minutes=12))])
        for minutes in (3, 5):
            tick = NOW + timedelta(minutes=minutes)
            c = self.restart(c, tick)
            home = self.plan(c, tick, tick, 87)
            self.assertEqual(home, [(tick, NOW + timedelta(minutes=12))])
            self.assertAlmostEqual(c._released_window_kwh(tick), .6-3*minutes/60)

    def test_reserve_refill_never_becomes_a_receipt_after_unlinked_charge(self):
        for start_energy, end_energy, shift, expected in (
                (6.5, 7., None, 0.), (6.5, 7.6, None, .55), (7.5, 8.1, 82., 0.)):
            with self.subTest(start=start_energy, shift=shift):
                c = self.new()
                self.earn(c, start_energy, end_energy)
                stop = NOW - timedelta(hours=1)
                if shift is not None:
                    c.config_entry.data['battery_no_charge_min_soc_percent'] = shift
                c._observe_window_energy(stop, end_energy, 2.5, [None, 10.], step_kwh=.1)
                c.config_entry.data['battery_no_charge_min_soc_percent'] = 70.
                c._publish_window_commands(stop, [command(stop, stop+timedelta(hours=1), 'laden_van_net')])
                c._observe_window_energy(stop+timedelta(hours=1), 8.6, 2.5, [None, 10.], step_kwh=.1)
                c._store_battery_cycle_state_snapshot(stop+timedelta(hours=1))
                c = self.restart(c, NOW)
                home = self.plan(c, NOW, NOW, 86.)
                self.assertAlmostEqual(c._released_window_kwh(NOW), expected)
                self.assertEqual(home, [(NOW, NOW+timedelta(hours=expected/3))] if expected else [])

    def test_fractional_source_precision_bounds_receipts_in_capacity_units(self):
        for raw, attrs, expected in [('80.10', {'step': .1}, .09), ('80.10', {'step': 1}, 0.)]:
            with self.subTest(attrs=attrs):
                c = self.new()
                resolution = module.window_receipts.soc_step_percent(raw, attrs)
                self.earn(c, 8.01, 8.11, step_kwh=resolution*10/100)
                self.plan(c, NOW, NOW, 81.1, window_soc_step=resolution)
                self.assertAlmostEqual(c._released_window_kwh(NOW), expected)

    def _released_refill(self, prices):
        c = self.new()
        self.earn(c, 7.4, 8.)
        slots = bound.scenario(count=16, charging=True)
        slots[0].update(demand_kwh=1., net_solar_kwh=-1.)
        for slot, price in zip(slots, prices):
            slot['import_price'] = price
        build = c._build_plan

        def replan(at, soc):
            future = [slot for slot in slots if slot['end'] > at]
            with patch.object(c, '_build_plan', side_effect=lambda **kw: build(
                    **kw, window_sample_at=at, window_soc_step=1.)), patch.object(
                    c, '_start_background_battery_search'):
                c.data = bound.replay(c, future, soc=soc, now=at, live=True, profit=.02)
            return [(w['mode'], datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']))
                    for w in c.data.planned_battery_mode_windows if w['mode'] != 'accu_uit']

        return c, replan

    def test_released_home_does_not_displace_cheaper_immediate_fill(self):
        _, replan = self._released_refill([.01, .21, .21, .21])
        self.assertEqual(replan(NOW, 80.)[0], ('laden_van_net', NOW, NOW + timedelta(minutes=48)))

    def test_expired_home_precedes_independent_refill(self):
        c, replan = self._released_refill([.15, .15, .06, .06])
        active = replan(NOW, 80.)
        self.assertAlmostEqual(c._released_window_kwh(NOW), .5)
        self.assertEqual(active[0], ('ontladen', NOW, NOW + timedelta(minutes=10)))
        refill = NOW + timedelta(hours=2)
        self.assertEqual(active[1], ('laden_van_net', refill, refill + timedelta(minutes=52)))
        peak = NOW + timedelta(hours=4)
        self.assertTrue(any(w['mode'] == 'ontladen' and datetime.fromisoformat(w['start']) == peak
                            for w in c.data.estimated_battery_mode_windows))
        # Rounded SOC can invalidate the exact old charge duration. Keep the
        # running draw bounded and resize the refill once the draw finishes.
        halfway = NOW + timedelta(minutes=5)
        self.assertEqual(replan(halfway, 79.)[0], ('ontladen', halfway, active[0][2]))
        resized = replan(active[0][2], 78.)
        self.assertEqual(resized[0][:2], ('laden_van_net', refill))
        self.assertGreater(resized[0][2], active[1][2])
        # The next draw moves from outlook to execution when the refill starts.
        charging = replan(refill, 78.)
        self.assertEqual(charging[1][:2], ('ontladen', peak))
        self.assertEqual(replan(charging[0][2], 100.)[0][:2], ('ontladen', peak))

    def test_independent_refill_stays_active_with_measured_leftover(self):
        c = self.new()
        self.earn(c, 7.4, 8.)
        slots = bound.scenario(count=16, charging=True)
        build = c._build_plan
        with patch.object(c, '_build_plan', side_effect=lambda **kw: build(**kw, window_sample_at=NOW, window_soc_step=1.)), patch.object(c, '_start_background_battery_search'):
            c.data = bound.replay(c, slots, soc=80., now=NOW, live=True)
            self.assertAlmostEqual(c._released_window_kwh(NOW), .5)
            self.assertEqual(c.data.planned_battery_mode_windows[0]['mode'], 'laden_van_net')
        tick = NOW + timedelta(minutes=5)
        c = self.restart(c, tick)
        with patch.object(c, '_start_background_battery_search'):
            c.data = bound.replay(c, slots, soc=82., now=tick, live=True)
            self.assertEqual(c.data.planned_battery_mode_windows[0]['mode'], 'laden_van_net')

    def test_profitable_home_is_not_clipped_to_expired_receipt(self):
        c = self.new()
        self.earn(c, 7.9, 8.5)
        home = self.plan(c, NOW, NOW, 85, tariff=.8)
        self.assertGreater(sum((b-a).total_seconds() for a,b in home), 600.)

    def test_independent_refill_without_meter_precision(self):
        c = self.new()
        start = NOW-timedelta(hours=4)
        end = NOW-timedelta(hours=3)
        c._battery_block_timing = {'home_discharge_commitment':
            [end.isoformat(), NOW.isoformat(), start.isoformat()]}
        slots = bound.scenario(count=16, charging=True)
        with patch.object(c, '_start_background_battery_search'):
            c.data = bound.replay(c, slots, soc=80., now=NOW, live=True)
        self.assertEqual(c._released_window_kwh(NOW), 0.)
        self.assertEqual(c.data.planned_battery_mode_windows[0]['mode'], 'laden_van_net')

    def test_half_percent_meter_without_declared_precision_cannot_earn(self):
        c = self.new()
        for attrs in ({}, {'suggested_display_precision': 1}, {'restored': True, 'step': .1}, {'step': 0}, {'step': 'nan'}):
            with self.subTest(attrs=attrs):
                resolution = module.window_receipts.soc_step_percent('80.5', attrs)
                self.earn(c, 8.05, 8.15, step_kwh=resolution/10 if resolution else None)
                self.assertEqual(self.plan(c, NOW, NOW, 81.5, window_soc_step=resolution), [])
                self.assertEqual(c._released_window_kwh(NOW), 0.)
        c = self.new()
        self.earn(c, 8.05, 8.15, step_kwh=.05)
        self.assertEqual(self.plan(c, NOW, NOW, 81.5, window_soc_step=.5),
                         [(NOW, NOW+timedelta(minutes=1))])

    def test_restored_unversioned_receipt_and_missing_timestamp_fail_closed(self):
        for legacy in (False, True):
            with self.subTest(legacy=legacy):
                c = self.new()
                self.earn(c, 8., 8.6)
                self.assertEqual(self.plan(c, NOW, NOW, 86), [(NOW, NOW+timedelta(minutes=10))])
                if legacy:
                    c._window_receipts.pop('version', None)
                c._store_battery_cycle_state_snapshot(NOW)
                c = self.restart(c, NOW)
                self.assertEqual(self.plan(c, NOW, NOW if legacy else None, 86), [])

    def test_split_windows_share_worst_case_budget(self):
        c = self.new()
        self.earn(c, 7.1, 9.5)
        slots = bound.scenario(count=21)
        for i,s in enumerate(slots):
            demand = 1/12 if i == 0 or i >= 7 else 0.
            s.update(start=NOW+timedelta(minutes=5*i), end=NOW+timedelta(minutes=5*(i+1)),
                     hours=1/12, demand_kwh=demand, net_solar_kwh=-demand)
        home = self.plan(c, NOW, NOW, 95, slots=slots)
        self.assertGreater(len(home), 1, home)
        self.assertLessEqual(sum((b-a).total_seconds() for a,b in home), 2.3/3*3600+.000001)

    def test_small_waiver_can_start_a_short_independent_block(self):
        c = self.new()
        self.earn(c, 7.9, 8.5)
        c._battery_block_timing = {}
        self.assertEqual(self.plan(c, NOW, NOW, 85), [(NOW, NOW+timedelta(minutes=10))])
