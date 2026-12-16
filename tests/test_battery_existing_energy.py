"""Expired household stock and unexpired commitments have different margin rules."""
from datetime import datetime, timedelta
import unittest

from test_battery_cycle_safety import modes, slots_at
from test_battery_energy_accounting import coordinator, energy_trace, replay_full_plan
from custom_components.smart_energy_planner.battery_optimizer import home_discharge_commitment


class ExistingEnergyTest(unittest.TestCase):
    def test_only_a_published_charge_seeds_the_commitment(self):
        now = datetime(2026, 9, 29, 10)
        def window(a, b, mode):
            return dict(start=(now + timedelta(hours=a)).isoformat(),
                        end=(now + timedelta(hours=b)).isoformat(), mode=mode)
        home = window(3, 5, 'ontladen')
        charge = window(1, 2, 'laden_van_net')
        self.assertIsNone(home_discharge_commitment({}, [home], now))
        plan = [window(0, 1, 'ontladen'), charge, home, window(6, 7, 'ontladen')]
        original = home_discharge_commitment({}, plan, now)
        self.assertEqual(original, [home['start'], home['end'], charge['start']])
        state = {'windows': plan, 'home_discharge_commitment': original}
        self.assertIsNone(home_discharge_commitment(state, [home], now))
        self.assertEqual(home_discharge_commitment(state, [], now + timedelta(hours=4)), original)
        new_charge = window(2, 2.5, 'laden_met_zonne_energie')
        new_home = window(2.5, 3, 'ontladen')
        state['windows'] = [new_charge, new_home]
        self.assertEqual(home_discharge_commitment(state, [new_home], now + timedelta(hours=2.5)),
                         [new_home['start'], new_home['end'], new_charge['start']])

    def test_published_home_block_gets_priority_then_only_later_positive_prices(self):
        now = datetime(2026, 9, 29, 10)
        slots = slots_at(now)
        for i, slot in enumerate(slots):
            slot.update(net_solar_kwh=-.5 if i != 3 else 0., solar_kwh=0.,
                        import_price=(.95, .95, .20, .20, .80, .80, .81, .81)[min(i, 7)],
                        export_price=.02, price_known=True)
        c = self.instance(.10)  # The still-linked outlet must independently meet margin.
        start, end = slots[2]['start'], slots[3]['end']
        # Retain the original boundary even after a refresh shortened the
        # actionable part of that block because of lower household demand.
        c._battery_block_timing = {
            'windows': [dict(start=start.isoformat(), end=end.isoformat(), mode='ontladen')],
            'home_discharge_commitment': [start.isoformat(), end.isoformat(), now.isoformat()],
        }
        windows, _ = c._build_mode_windows_from_hourly_plan(
            slots=slots, now=now, planned_solar_charge_windows=[],
            planned_grid_charge_windows=[], initial_usable_energy_kwh=5.5,
            usable_capacity_kwh=8., no_charge_reserve_kwh=4.,
            battery_min_profit=.08, average_price=.4, average_export_price=.02,
            max_charge_kw=2., max_discharge_kw=2.)
        home = [w for w in windows if w['mode'] == 'ontladen']
        self.assertTrue(home)
        self.assertEqual(datetime.fromisoformat(home[0]['start']), start)
        self.assertEqual(datetime.fromisoformat(home[0]['end']), slots[2]['end'])
        self.assertEqual(datetime.fromisoformat(home[1]['start']), end)
        self.assertEqual(datetime.fromisoformat(home[-1]['end']), slots[5]['end'])
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows))
        trace = energy_trace(now, slots, windows, initial=7.5, max_charge=2.)
        self.assertAlmostEqual(trace[-1][1], 6., delta=.005)

    def test_only_surplus_after_household_commitment_can_be_exported(self):
        now = datetime(2026, 9, 29, 10)
        for tariff, expected in ((.60, True), (.57, False)):
            with self.subTest(tariff=tariff):
                slots = slots_at(now)
                for i, slot in enumerate(slots):
                    slot.update(net_solar_kwh=-.5 if i in (0, 2, 4) else 0., solar_kwh=0.,
                                import_price=.75, export_price=tariff, price_known=True)
                c = self.instance(.50)
                c._cycle_export_planning = True
                start, end = slots[2]['start'], slots[2]['end']
                c._battery_block_timing = {'home_discharge_commitment': [
                    start.isoformat(), end.isoformat(), now.isoformat()]}
                windows, _ = c._build_mode_windows_from_hourly_plan(
                    slots=slots, now=now, planned_solar_charge_windows=[],
                    planned_grid_charge_windows=[], initial_usable_energy_kwh=6.,
                    usable_capacity_kwh=8., no_charge_reserve_kwh=4.,
                    battery_min_profit=.08, average_price=.75, average_export_price=tariff,
                    max_charge_kw=2., max_discharge_kw=2.)
                self.assertEqual(next(w['start'] for w in windows if w['mode'] == 'ontladen'), start.isoformat())
                exports = [w for w in windows if w['mode'] == 'ontladen_naar_net']
                self.assertEqual(bool(exports), expected)
                self.assertTrue(all(datetime.fromisoformat(w['start']) >= end for w in exports))
                trace = energy_trace(now, slots, windows, initial=8., max_charge=2., max_discharge=2.)
                self.assertAlmostEqual(trace[-1][1], 6. if expected else 7., delta=.005)

    def test_existing_stock_can_move_below_cost_but_not_to_negative_import(self):
        now = datetime(2026, 9, 29, 10)
        for price, expected in ((.322, True), (.20, True), (-.01, False)):
            with self.subTest(price=price):
                slots = slots_at(now)
                for slot in slots:
                    slot.update(net_solar_kwh=-1., solar_kwh=0., import_price=price,
                                export_price=.02)
                c = self.instance()
                c._released_window_kwh = lambda now: 1.
                c._battery_cycle_discharge_floor_kwh = 4.
                windows, _ = c._build_mode_windows_from_hourly_plan(
                    slots=slots, now=now, planned_solar_charge_windows=[],
                    planned_grid_charge_windows=[], initial_usable_energy_kwh=5.,
                    usable_capacity_kwh=8., no_charge_reserve_kwh=4.,
                    battery_min_profit=.08, average_price=price, average_export_price=.02,
                    max_charge_kw=2., max_discharge_kw=2.)
                self.assertEqual(any(w['mode'] == 'ontladen' for w in windows), expected)
                self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows))
                trace = energy_trace(now, slots, windows, initial=7., max_charge=2.)
                self.assertAlmostEqual(trace[-1][1], 6.5 if expected else 7., delta=.005)
                max_load = [dict(s, net_solar_kwh=-2.*s['hours']) for s in slots]
                physical = energy_trace(now, max_load, windows, initial=7., max_discharge=2.)
                self.assertAlmostEqual(physical[-1][1], 6. if expected else 7., delta=.005)
                self.assertEqual(c._battery_grid_charge_price, .322)

    def instance(self, cost=.322):
        c = coordinator()
        c._charge_session_started = False
        c._discharge_session_started = True
        c._battery_grid_charge_price = cost
        return c

    def test_unprofitable_existing_stock_cannot_unlock_a_profitable_refill(self):
        now = datetime(2026, 9, 29, 10)
        slots = slots_at(now)
        for i, slot in enumerate(slots):
            slot.update(net_solar_kwh=-1., solar_kwh=0.,
                        import_price=.20 if i < 4 else .80)
        window = dict(start=(now+timedelta(hours=3)).isoformat(),
                      end=(now+timedelta(hours=4)).isoformat(), charge_kwh=2., usable_hours=1.)
        windows, _ = modes(self.instance(.5), now, slots, 2., [], [window])
        self.assertFalse(any(w['mode'] == 'laden_van_net' for w in windows))
        before_profitable = [w for w in windows
                             if datetime.fromisoformat(w['start']) < slots[4]['start']]
        self.assertFalse(any(w['mode'].startswith('ontladen') for w in before_profitable))
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows))
        trace = energy_trace(now, slots, windows, initial=4., max_charge=2.)
        self.assertAlmostEqual(trace[3][1], 4., delta=.005)
        self.assertAlmostEqual(trace[-1][1], 2., delta=.005)
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows))

    def test_feedback_reserve_cycle_uses_below_cost_home_and_guards_loss_export(self):
        acquisition_price = .50
        c = self.instance(acquisition_price)
        c._released_window_kwh = lambda now: 1.5
        args = dict(soc=75, reserve=60, max_charge=2.5, tax_deduction=.11, isolated_cycles=True)
        # No published discharge is running. The first morning price (.389)
        # is outside the earlier-use band of the .429 evening peak.
        snapshot = '2026_09_29_blocked_cycle'
        timestamp = '2026-09-29T09:02:57.501039+02:00'
        start, slots, result = replay_full_plan(snapshot, timestamp, instance=c, **args)
        self.assertEqual(result.battery_strategy, 'accu_uit')
        self.assertIsNone(result.next_charge_window_start)
        windows = result.planned_battery_mode_windows
        self.assertEqual([w['mode'] for w in windows], ['accu_uit', 'ontladen'])
        self.assertEqual(windows[1]['start'], '2026-09-29T18:45:00+02:00')
        self.assertEqual(windows[1]['end'], '2026-09-29T19:15:00+02:00')
        physical = energy_trace(start, [dict(s, net_solar_kwh=-3.*s['hours']) for s in slots],
                                windows, initial=7.5)
        self.assertAlmostEqual(min(e for _, e, _ in physical), 6., places=6)

        # Put just the current quarter in the top band to require a split.
        # Both short commands must draw from one measured 1.5 kWh allowance.
        import json
        from pathlib import Path
        data = json.loads((Path(__file__).parent / f'fixtures/battery_{snapshot}.json').read_text())
        current = next(w for w in data['upcoming_energy_price_windows']
                       if w['start'] <= timestamp < w['end'])
        current['price'] = .430
        c = self.instance(acquisition_price)
        c._released_window_kwh = lambda now: 1.5
        start, early_slots, early = replay_full_plan(
            snapshot, timestamp, instance=c, fixture_data=data, **args)
        self.assertEqual(early.battery_strategy, 'ontladen')
        self.assertIsNone(early.next_charge_window_start)
        commands = early.planned_battery_mode_windows
        self.assertEqual([w['mode'] for w in commands], ['ontladen', 'accu_uit', 'ontladen'])
        durations = [datetime.fromisoformat(w['end']) - datetime.fromisoformat(w['start'])
                     for w in commands]
        self.assertGreaterEqual(durations[1], timedelta(minutes=30))
        self.assertTrue(all(timedelta() < d < timedelta(minutes=30) for d in durations[::2]))
        self.assertEqual(durations[0] + durations[2], timedelta(minutes=30))
        max_load = [dict(s, net_solar_kwh=-3.*s['hours']) for s in early_slots]
        physical = energy_trace(start, max_load, commands, initial=7.5)
        self.assertAlmostEqual(min(e for _, e, _ in physical), 6., places=6)
        c = self.instance(acquisition_price)
        c._released_window_kwh = lambda now: 1.5
        now, slots, result = replay_full_plan(
            '2026_09_29_blocked_cycle', '2026-09-29T09:30:00+02:00', instance=c, **args,
        )
        windows = result.planned_battery_mode_windows
        self.assertEqual(result.battery_strategy, 'accu_uit')
        # Redispatched household use cannot admit a new refill or loss export.
        self.assertIsNone(result.next_charge_window_start)
        self.assertTrue(result.battery_no_charge_reserve_active)
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows))
        trace = energy_trace(now, slots, windows, initial=7.5, max_charge=2.5)
        self.assertTrue(any(w['mode'] == 'ontladen' for w in windows))
        discharge_prices = []
        for slot in slots:
            for window in windows:
                if (window['mode'] == 'ontladen'
                        and datetime.fromisoformat(window['start']) < slot['end']
                        and datetime.fromisoformat(window['end']) > slot['start']):
                    discharge_prices.append(slot['import_price'])
        self.assertEqual(discharge_prices, [.429, .426])
        self.assertTrue(all(price > 0 for price in discharge_prices))
        self.assertLess(min(discharge_prices), acquisition_price)
        minimum_energy = min(e for _, e, _ in trace)
        self.assertGreaterEqual(minimum_energy, 6. - .005)
        self.assertLess(minimum_energy, 7.5)
        physical = energy_trace(now, [dict(s, net_solar_kwh=-3.*s['hours']) for s in slots],
                                windows, initial=7.5)
        self.assertAlmostEqual(min(e for _, e, _ in physical), 6., places=6)
        self.assertLessEqual(max(e for _, e, _ in trace), 10.005)

    def test_full_replan_rejects_below_margin_unexpired_home_block(self):
        c = self.instance(.50)
        timestamp = '2026-09-29T09:02:57.501039+02:00'
        now = datetime.fromisoformat(timestamp)
        # The captured forecast has PV surplus before 18:00; 19:00 has
        # household demand and is later than the uncommitted plan's start.
        start = now.replace(hour=19, minute=0, second=0, microsecond=0)
        end = start + timedelta(minutes=45)
        c._battery_block_timing = {'home_discharge_commitment': [
            start.isoformat(), end.isoformat(), (now - timedelta(hours=5)).isoformat()]}
        _, slots, result = replay_full_plan(
            '2026_09_29_blocked_cycle', timestamp, soc=75, instance=c,
            reserve=60, max_charge=2.5, tax_deduction=.11, isolated_cycles=True,
        )
        windows = result.planned_battery_mode_windows
        home = [w for w in windows if w['mode'] == 'ontladen' and not w.get('standby')]
        self.assertFalse(home, windows)
        self.assertIsNone(result.next_charge_window_start)
        self.assertFalse(any(w['mode'] == 'ontladen_naar_net' for w in windows))
        self.assertGreaterEqual(min(e for _, e, _ in energy_trace(now, slots, windows,
                                     initial=7.5, max_charge=2.5)), 5.995)

    def test_repeated_updates_preserve_stock_and_historical_cost_at_unprofitable_prices(self):
        c = self.instance()
        now = datetime.fromisoformat('2026-09-29T09:02:57.501039+02:00')
        energy = 7.5
        for _ in range(8):
            _, slots, result = replay_full_plan(
                '2026_09_29_blocked_cycle', now.isoformat(), soc=energy*10,
                instance=c, reserve=60, max_charge=2.5,
                tax_deduction=.11, isolated_cycles=True,
            )
            self.assertIn(result.battery_strategy, ('ontladen', 'ontladen_naar_net', 'accu_uit'))
            self.assertEqual(c._battery_grid_charge_price, .322)
            until = now + timedelta(minutes=5)
            commands = [{**w, 'end': min(datetime.fromisoformat(w['end']), until).isoformat()}
                        for w in result.planned_battery_mode_windows if datetime.fromisoformat(w['start']) < until]
            trace = energy_trace(now, slots, commands, initial=energy, max_charge=2.5)
            energy = trace[-1][1]
            self.assertGreaterEqual(energy, 6-.005)
            self.assertAlmostEqual(energy, 7.5, delta=.005)
            now = until
