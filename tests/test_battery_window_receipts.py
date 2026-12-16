"""Only measured charge for its original household outlet may become available."""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from datetime import datetime, timedelta, timezone

from test_battery_energy_accounting import coordinator, replay_full_plan
from custom_components.smart_energy_planner import coordinator as module


START = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)


def hour(h):
    return START + timedelta(hours=h)


def window(a, b, mode, **flags):
    return dict(start=hour(a).isoformat(), end=hour(b).isoformat(), mode=mode, **flags)


class WindowReceiptTest(unittest.TestCase):
    def test_missing_soc_in_ordinary_planner_entry_withholds_even_previous_credit(self):
        c = coordinator()
        settings = dict(instance=c, isolated_cycles=True, tax_deduction=1.)
        replay_full_plan(**settings)
        plan = [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')]
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), plan)
        c._observe_window_energy(hour(1), 4.8, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 4.8, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(3)), .7)
        replay_full_plan(**settings, soc=None)
        self.assertEqual(c._released_window_kwh(hour(3)), 0.)

    def test_planner_requires_a_current_report_beyond_expiry_before_releasing(self):
        c = coordinator()
        settings = dict(instance=c, isolated_cycles=True, tax_deduction=1.)
        now, _, _ = replay_full_plan(**settings)
        start = now - timedelta(minutes=30)
        home = start + timedelta(minutes=10)
        expiry = now - timedelta(minutes=1)
        def plan_with_report(sample):
            build = c._build_plan
            with patch.object(c, '_build_plan', side_effect=lambda **kw: build(**kw, window_sample_at=sample, window_soc_step=1.)):
                replay_full_plan(timestamp=now.isoformat(), soc=68., **settings)
        def seed():
            c._window_receipts = None
            c._observe_window_energy(start, 6.6, 3., [None, 10.], step_kwh=.1)
            c._publish_window_commands(start, [dict(start=start.isoformat(), end=home.isoformat(),
                mode='laden_van_net'), dict(start=home.isoformat(), end=expiry.isoformat(), mode='ontladen')])
            c._observe_window_energy(home, 6.8, 3., [None, 10.], step_kwh=.1)
        for report, quantity in ((expiry-timedelta(seconds=1), 0.), (expiry, .1),
                                 (None, 0.), (now+timedelta(seconds=30), 0.),
                                 (now-timedelta(hours=3), 0.)):
            with self.subTest(report=report):
                seed()
                plan_with_report(report)
                self.assertAlmostEqual(c._released_window_kwh(now), quantity)

    def test_delayed_meter_report_across_refresh_is_not_stamped_with_publication_time(self):
        c = coordinator()
        plan = [window(0, 1, 'laden_van_net'), window(1, 2, 'ontladen')]
        c._observe_window_energy(hour(0), 2., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), plan)
        c._observe_window_energy(hour(.2), 2.2, 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(.25), plan)
        c._observe_window_energy(hour(.4), 2.4, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(1), 2.4, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(1.95), 2.4, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(2)), 0.)  # cached report before expiry
        c._observe_window_energy(hour(2.05), 2.4, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(2.05)), .3)

    def test_tampered_pending_headroom_cannot_authorize_an_impossible_meter_jump(self):
        c = coordinator()
        c.config_entry = SimpleNamespace(entry_id='battery')
        c.hass = SimpleNamespace(data={})
        c._observe_window_energy(hour(0), 2., 1., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._observe_window_energy(hour(.01), 2., 1., 'battery', step_kwh=.1)
        c._store_battery_cycle_state_snapshot(hour(.01))
        saved = c.hass.data[module.RUNTIME_STATE]['battery'][module._BATTERY_CYCLE_STATE_KEY]
        saved['window_receipts']['pending'][3] = 10.
        self.restore(c, hour(.02))
        c._observe_window_energy(hour(.02), 3., 1., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 3., 1., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(3)), 0.)

    def test_bad_publication_or_clock_closes_account_without_breaking_planner(self):
        c = coordinator()
        for malformed in (dict(mode='ontladen'), window(2, 3, 'unsupported'),
                          dict(window(2, 3, 'ontladen'), start='not-a-date')):
            with self.subTest(malformed=malformed):
                c._observe_window_energy(hour(0), 2., 3., 'battery', step_kwh=.1)
                c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'),
                                                       window(1, 2, 'ontladen'), malformed])
                c._observe_window_energy(hour(1), 2.5, 3., 'battery', step_kwh=.1)
                c._observe_window_energy(hour(3), 2.5, 3., 'battery', step_kwh=.1)
                self.assertEqual(c._released_window_kwh(hour(3)), 0.)
        c._observe_window_energy(hour(4).replace(tzinfo=None), 3., 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(4)), 0.)

    def test_net_zero_spanning_discharge_and_an_exceptional_refill_cannot_keep_credit(self):
        c = coordinator()
        c._observe_window_energy(hour(0), 2., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'),
            window(2, 3, 'ontladen'), window(3, 4, 'laden_van_net', dynamic_reserve=True)])
        c._observe_window_energy(hour(1), 2.5, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(4), 2.5, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(4)), 0.)

    def test_only_first_real_household_outlet_before_the_next_charge_counts(self):
        c = coordinator()
        c._observe_window_energy(hour(0), 2., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'),
            window(1, 2, 'ontladen', standby=True), window(2, 3, 'ontladen_naar_net'),
            window(3, 4, 'ontladen'), window(5, 6, 'laden_van_net'),
            window(6, 7, 'ontladen_naar_net'), window(7, 8, 'laden_met_zonne_energie'),
            window(8, 9, 'ontladen', dynamic_reserve=True)])
        for h, energy in ((1, 2.5), (2, 2.5), (3, 2.4)):
            c._observe_window_energy(hour(h), energy, 3., 'battery', step_kwh=.1)
            self.assertEqual(c._released_window_kwh(hour(h)), 0.)
        for h, energy, left in ((4, 2.4, .3), (5, 2.4, .3), (6, 3., .3),
                                (7, 3., .2), (8, 3.5, .2), (9, 3.5, .1)):
            c._observe_window_energy(hour(h), energy, 3., 'battery', step_kwh=.1)
            self.assertAlmostEqual(c._released_window_kwh(hour(h)), left)

    def test_long_unobserved_restart_cannot_revive_old_stock(self):
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id='battery')
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._observe_window_energy(hour(1), 4.5, 3., 'battery', step_kwh=.1)
        c._store_battery_cycle_state_snapshot(hour(1))
        self.restore(c, hour(24))
        c._observe_window_energy(hour(24), 4.5, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(24)), 0.)

    def test_running_charge_extension_cannot_change_or_outlive_original_outlet(self):
        c = coordinator()
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 4, 'ontladen')])
        c._observe_window_energy(hour(1), 4.5, 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(1), [window(1, 3, 'laden_van_net'), window(3, 5, 'ontladen')])
        c._observe_window_energy(hour(2), 5., 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 5.5, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(4), 5.5, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(4)), .8)
        c._observe_window_energy(hour(5), 5.5, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(5)), .8)

    def test_idle_without_soc_preserves_only_unused_credit_after_reload(self):
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id='battery')
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._observe_window_energy(hour(1), 5.5, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 5.5, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(3)), 1.4)
        c._publish_window_commands(hour(3), [window(3, 4, 'ontladen')], max_draw=3.)
        c._store_battery_cycle_state_snapshot(hour(3))
        c._async_refresh_plan = AsyncMock(return_value=SimpleNamespace(status='waiting_for_battery_soc'))
        c._async_persist_runtime_state = AsyncMock()
        with patch.object(module.dt_util, 'now', return_value=hour(3.2)):
            asyncio.run(c._async_update_data())
        c._async_persist_runtime_state.assert_awaited_once()
        self.restore(c, hour(3.3))
        self.assertEqual(c._released_window_kwh(hour(3.3)), 0.)
        c._observe_window_energy(hour(3.3), 5.5, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(3.3)), .8)

    def test_continuous_charge_across_gap_keeps_balance_and_high_water_mark(self):
        for resumed, expected in ((5., .9), (4.5, .4), (5.4, .9)):
            with self.subTest(resumed=resumed):
                c = coordinator()
                c.hass = SimpleNamespace(data={})
                c.config_entry = SimpleNamespace(entry_id='battery')
                c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
                plan = [window(0, 2, 'laden_van_net'), window(2, 3, 'ontladen')]
                c._publish_window_commands(hour(0), plan)
                c._observe_window_energy(hour(.5), 5., 3., 'battery', step_kwh=.1)
                c._observe_window_energy(hour(.6), None, 3., 'battery')
                c._publish_window_commands(hour(.6), plan)
                c._store_battery_cycle_state_snapshot(hour(.6))
                self.restore(c, hour(.7))
                c._observe_window_energy(hour(1), resumed, 3., 'battery', step_kwh=.1)
                self.assertAlmostEqual(sum(lot[3] for lot in c._window_receipts['lots']), expected)
                c._observe_window_energy(hour(2), max(5., resumed), 3., 'battery', step_kwh=.1)
                c._observe_window_energy(hour(3), max(5., resumed), 3., 'battery', step_kwh=.1)
                self.assertAlmostEqual(c._released_window_kwh(hour(3)), expected)

    def test_waiting_publication_retires_temporary_reserve_even_without_report(self):
        c = coordinator()
        settings = {'battery_no_charge_min_soc_percent': 70., 'battery_capacity_kwh': 10.}
        c.config_entry = SimpleNamespace(entry_id='battery', data=settings, options={})
        c._observe_window_energy(hour(0), 7., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._observe_window_energy(hour(1), 8., 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._window_receipts['lots'][0][3], .9)
        settings['battery_no_charge_min_soc_percent'] = 82.
        c._hold_window_commands(c._window_receipts, hour(2))
        settings['battery_no_charge_min_soc_percent'] = 70.
        c._observe_window_energy(hour(3), 8., 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(3)), 0.)

    def test_refill_during_gap_cannot_recreate_old_stock_or_inherit_expiry(self):
        c = coordinator()
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._observe_window_energy(hour(1), 5., 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 5., 3., 'battery')
        c._publish_window_commands(hour(3), [window(3, 4, 'laden_van_net'), window(5, 6, 'ontladen')])
        c._observe_window_energy(hour(3.5), 5., 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(4), 6., 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(4)), 0.)
        c._observe_window_energy(hour(6), 6., 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(6)), .9)

    def test_idle_publication_without_measurement_withdraws_unmeasured_charge_on_disk(self):
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id='battery')
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._store_battery_cycle_state_snapshot(hour(0))
        c._async_refresh_plan = AsyncMock(return_value=SimpleNamespace(status='waiting_for_battery_soc'))
        c._async_persist_runtime_state = AsyncMock()
        asyncio.run(c._async_update_data())
        c._async_persist_runtime_state.assert_awaited_once()
        self.restore(c, hour(.25))
        c._observe_window_energy(hour(1), 4.5, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 4.5, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(3)), 0.)

    def test_shortened_outlet_is_not_the_original_and_reductions_survive_two_cycles(self):
        c = coordinator()
        first = [window(0, 1, 'laden_van_net'), window(2, 4, 'ontladen')]
        second = [window(5, 6, 'laden_met_zonne_energie'), window(7, 8, 'ontladen')]
        def measure(h, kwh):
            c._observe_window_energy(hour(h), kwh, 3., 'battery', step_kwh=.1)
            return c._released_window_kwh(hour(h))
        measure(0, 3.)
        c._publish_window_commands(hour(0), first + second)
        measure(.5, 3.3)
        c._publish_window_commands(hour(.5), [window(.5, 1, 'laden_van_net'),
            window(2, 3, 'ontladen')] + second)
        measure(1, 3.6)
        self.assertEqual(measure(3, 3.5), 0.)
        self.assertAlmostEqual(measure(4, 3.5), .4)
        self.assertAlmostEqual(measure(5, 3.4), .3)
        self.assertAlmostEqual(measure(6, 4.4), .3)
        self.assertAlmostEqual(measure(8, 4.2), 1.)
        self.assertEqual(measure(9, 3.), 0.)
        self.assertEqual(measure(10, 4.5), 0.)  # unrelated refill

    def test_corrupt_json_receipt_and_missing_meter_fail_closed(self):
        c = coordinator()
        c.config_entry = SimpleNamespace(entry_id='battery')
        c.hass = SimpleNamespace(data={})
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')])
        c._observe_window_energy(hour(1), 4.6, 3., 'battery', step_kwh=.1)
        c._observe_window_energy(hour(3), 4.6, 3., 'battery', step_kwh=.1)
        c._store_battery_cycle_state_snapshot(hour(3))
        saved = c.hass.data[module.RUNTIME_STATE]['battery'][module._BATTERY_CYCLE_STATE_KEY]
        saved['window_receipts']['lots'][0][3] = 100.
        self.restore(c, hour(3))
        c._observe_window_energy(hour(3.1), 4.6, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(3.1)), 0.)
        c._observe_window_energy(hour(4), None, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(4)), 0.)

    def test_real_replan_restores_quantized_gain_only_once(self):
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        settings = dict(instance=c, isolated_cycles=True, tax_deduction=1.)
        def report(**kwargs):
            at = datetime.fromisoformat(kwargs.get('timestamp', '2026-09-17T12:33:32+02:00'))
            build = c._build_plan
            with patch.object(c, '_build_plan', side_effect=lambda **kw: build(**kw, window_sample_at=at, window_soc_step=1.)):
                return replay_full_plan(**kwargs)
        now, _, initial = report(**settings)
        outlet = next(w for w in initial.planned_battery_mode_windows if w['mode'] == 'ontladen' and not w.get('standby'))
        # The charge meter stays flat over multiple refreshes, then rises by two whole percent (only .1 kWh proven).
        for second in (40, 140):
            report(timestamp=(now + timedelta(seconds=second)).isoformat(), **settings)
        self.restore(c, now + timedelta(seconds=140))
        report(timestamp=(now + timedelta(seconds=300)).isoformat(), soc=70, **settings)
        finish = datetime.fromisoformat(outlet['end'])
        self.assertEqual(c._released_window_kwh(finish), 0.)  # a forecast clock is not SOC feedback
        # Observe the end at unchanged SOC, after the charge was withdrawn.
        c._publish_window_commands(now + timedelta(seconds=300), [])
        report(timestamp=finish.isoformat(), soc=70, **settings)
        self.assertAlmostEqual(c._released_window_kwh(finish), .1)
        self.restore(c, finish)
        report(timestamp=finish.isoformat(), soc=70, **settings)
        self.assertAlmostEqual(c._released_window_kwh(finish), .1)

    def restore(self, c, at):
        data = json.loads(json.dumps(c.hass.data))
        restored = coordinator()
        restored.config_entry = c.config_entry
        restored.hass = SimpleNamespace(data=data)
        with patch.object(module.dt_util, 'now', return_value=at):
            restored._restore_recent_battery_cycle_state()
        c.__dict__.clear()
        c.__dict__.update(restored.__dict__)

    def test_three_adjacent_expensive_hours_keep_one_expiry_across_reload(self):
        c = coordinator()
        c.config_entry = SimpleNamespace(entry_id='battery')
        c.hass = SimpleNamespace(data={})
        home = [window(i, i + 1, 'ontladen') for i in (2, 3, 4)]
        c._observe_window_energy(hour(0), 5., 2., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), *home])
        c._observe_window_energy(hour(1), 6., 2., 'battery', step_kwh=.1)
        for h, energy in ((3, 5.9), (4, 5.8), (4.95, 5.75)):
            c._observe_window_energy(hour(h), energy, 2., 'battery', step_kwh=.1)
            c._publish_window_commands(hour(h), [])  # Lower forecast, not an earlier expiry.
            self.assertEqual(c._released_window_kwh(hour(h)), 0.)
        c._store_battery_cycle_state_snapshot(hour(4.95))
        self.restore(c, hour(5))
        self.assertEqual(c._released_window_kwh(hour(5)), 0.)  # No post-window meter report yet.
        c._observe_window_energy(hour(5), 5.75, 2., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(5)), .65)
        c._observe_window_energy(hour(5.5), 5.5, 2., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(5.5)), .4)

    def partial_receipt(self, *, linked=True):
        c = coordinator()
        c.config_entry = SimpleNamespace(entry_id='battery', data={'battery_no_charge_min_soc_percent': 60.}, options={})
        c.hass = SimpleNamespace(data={})
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_cycle_discharge_floor_kwh = 4.
        c._battery_grid_charge_price = .40
        meter = [None, 10.]
        c._observe_window_energy(hour(0), 7., 3.4, meter, step_kwh=.1)
        home = [window(i, i + 1, 'ontladen') for i in (2, 3, 4)] if linked else []
        c._publish_window_commands(hour(0), [window(0, 1, 'laden_van_net'), *home])
        c._observe_window_energy(hour(1), 8.6, 3.4, meter, step_kwh=.1)
        c._observe_window_energy(hour(3), 8.3, 3.4, meter, step_kwh=.1)
        # A later replan cannot create or move the original link.
        c._publish_window_commands(hour(3), [window(6, 7, 'ontladen')])
        c._observe_window_energy(hour(4.95), 8.3, 3.4, meter, step_kwh=.1)
        c._store_battery_cycle_state_snapshot(hour(4.95))
        self.restore(c, hour(4.99))
        return c

    def published(self, c, at, report, *, step=1., prices=(.15,)*7, demand=(1.,)*7, export=.01):
        def rows(values, key):
            return [dict(start=(at + timedelta(hours=i)).isoformat(),
                         end=(at + timedelta(hours=i+1)).isoformat(), price_known=True, **{key: v})
                    for i, v in enumerate(values)]

        data = dict(upcoming_energy_price_windows=rows(prices, 'price'),
                    upcoming_export_price_windows=rows([export]*7, 'price'),
                    estimated_hourly_solar_forecast=rows([0.]*7, 'estimated_kwh'),
                    estimated_hourly_home_demand=rows(demand, 'estimated_kwh'))
        build = c._build_plan
        with patch.object(c, '_build_plan', side_effect=lambda **kw: build(
                **kw, window_sample_at=report, window_soc_step=step)), patch.object(
                c, '_start_background_battery_search'):
            _, _, c.data = replay_full_plan(timestamp=at.isoformat(), fixture_data=data,
                live_battery_replan=True, soc=83., reserve=60., profit=.02, max_charge=3.4,
                isolated_cycles=True, snapshot_exports=True, optimizer_v2=True, instance=c)
        return [(w['mode'], datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']))
                for w in c.data.planned_battery_mode_windows if w['mode'] != 'accu_uit' and not w.get('standby')]

    def test_single_released_block_keeps_strict_earlier_price_limit(self):
        expiry = hour(5)
        for later, selected in ((.164, expiry), (.165, hour(6)), (.168, hour(6))):
            with self.subTest(later=later):
                active = self.published(self.partial_receipt(), expiry, expiry,
                                        prices=[.15, later] + [.1]*5, demand=[3.]*7)
                self.assertEqual(active, [('ontladen', selected, selected + timedelta(minutes=24))])

    def test_original_expiry_bounds_published_home_after_restart(self):
        expiry = hour(5)
        before = expiry - timedelta(seconds=1)
        after = expiry + timedelta(minutes=31)
        for at, report, step, linked, released in (
                (before, before, 1., True, False), (expiry, before, 1., True, False),
                (expiry, expiry, None, True, False), (after, expiry, 1., True, False),
                (expiry, expiry, 1., False, False), (expiry, expiry, 1., True, True),
                (after, after, 1., True, True)):
            with self.subTest(at=at, report=report, step=step, linked=linked):
                c = self.partial_receipt(linked=linked)
                active = self.published(c, at, report, step=step)
                # 8.55 - 7.05 - .30 measured consumption = 1.20 kWh.
                self.assertAlmostEqual(c._released_window_kwh(at), 1.2 if released else 0.)
                end = at + timedelta(minutes=24)  # 3 kW command, not 1 kW forecast.
                self.assertEqual(active, [('ontladen', at, end)] if released else [])
                if released:
                    # The elapsed command cannot be spent twice, even at unchanged SOC.
                    self.restore(c, end)
                    self.assertEqual(self.published(c, end, end), [])
                    self.assertEqual(c._released_window_kwh(end), 0.)

    def test_expired_home_credit_never_relaxes_export_or_reserve(self):
        at = hour(5)
        for export in (.419, .42):
            with self.subTest(export=export):
                c = self.partial_receipt()
                active = self.published(c, at, at, prices=[.53]*7, demand=[0.]*7, export=export)
                self.assertAlmostEqual(c._released_window_kwh(at), 1.2)
                # Only normal profit permits export, capped at 2.3 kWh above reserve.
                allowed = [('ontladen_naar_net', at, at + timedelta(minutes=46))]
                self.assertEqual(active, allowed if export == .42 else [])

    def test_independent_refill_must_earn_its_own_margin_after_expiry(self):
        at = hour(5)
        # Both peaks justify using the .40 opening stock; only .45 covers .43 + .02.
        for peak in (.449, .45):
            with self.subTest(peak=peak):
                c = self.partial_receipt()
                active = self.published(c, at, at, prices=[.43] + [peak]*6, demand=[0.] + [1.]*6)
                self.assertAlmostEqual(c._released_window_kwh(at), 1.2)
                if peak == .449:
                    self.assertNotIn('laden_van_net', [w[0] for w in active])
                else:
                    # Fill only the 1.7 kWh of headroom, without draining the old stock first.
                    self.assertEqual(active, [
                        ('laden_van_net', at, at + timedelta(minutes=30)),
                        ('ontladen', hour(6), hour(10)),  # 4 kWh down to the 60% reserve.
                    ])

    def test_expiry_releases_only_confirmed_charge_minus_measured_loss(self):
        c = coordinator()
        plan = [window(0, 1, 'laden_van_net'), window(2, 3, 'ontladen')]
        # Four old kWh do not belong to this cycle. Neither does forecast charge.
        c._observe_window_energy(hour(0), 4., 3., 'battery', step_kwh=.1)
        c._publish_window_commands(hour(0), plan)
        c._observe_window_energy(hour(1), 4.8, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(1)), 0.)
        c._publish_window_commands(hour(1), plan[1:])
        c._observe_window_energy(hour(2.75), 4.6, 3., 'battery', step_kwh=.1)
        self.assertEqual(c._released_window_kwh(hour(2.75)), 0.)
        c._observe_window_energy(hour(3), 4.5, 3., 'battery', step_kwh=.1)
        self.assertAlmostEqual(c._released_window_kwh(hour(3)), .4)