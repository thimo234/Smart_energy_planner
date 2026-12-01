"""Reserve redispatch may use measured stock below cost without admitting a new cycle."""
from datetime import datetime, timedelta
import unittest

from test_battery_cycle_safety import modes, slots_at
from test_battery_energy_accounting import coordinator, energy_trace, replay_full_plan


class ExistingEnergyTest(unittest.TestCase):
    def test_existing_stock_can_move_below_cost_but_not_to_negative_import(self):
        now = datetime(2026, 9, 29, 10)
        for price, expected in ((.322, True), (.20, True), (-.01, False)):
            with self.subTest(price=price):
                slots = slots_at(now)
                for slot in slots:
                    slot.update(net_solar_kwh=-1., solar_kwh=0., import_price=price,
                                export_price=.02)
                c = self.instance()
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
                self.assertAlmostEqual(trace[-1][1], 6. if expected else 7., delta=.005)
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
        now, slots, result = replay_full_plan(
            '2026_09_29_blocked_cycle', '2026-09-29T09:02:57.501039+02:00',
            soc=75, instance=self.instance(acquisition_price), reserve=60, max_charge=2.5,
            tax_deduction=.11, isolated_cycles=True,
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
        self.assertTrue(all(price > 0 for price in discharge_prices))
        self.assertLess(min(discharge_prices), acquisition_price)
        minimum_energy = min(e for _, e, _ in trace)
        self.assertGreaterEqual(minimum_energy, 6. - .005)
        self.assertLess(minimum_energy, 6.05)
        self.assertLessEqual(max(e for _, e, _ in trace), 10.005)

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
