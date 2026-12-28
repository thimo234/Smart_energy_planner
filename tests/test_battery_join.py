"""Charge sessions stay together when the price difference is small."""
from datetime import datetime, timedelta
from random import Random
import unittest

import test_battery_energy_accounting  # noqa: F401  (Home Assistant stubs)
from custom_components.smart_energy_planner import battery_dispatch as bd
from custom_components.smart_energy_planner.battery_dispatch import dispatch, GRID, SUN, HOME, OFF

T0 = datetime.fromisoformat('2026-12-28T03:00:00+01:00')
# Recorded tariffs, 28 December 03:00-07:45.
NIGHT = [.133, .133, .133, .133, .134, .135, .133, .133, .135, .137, .133, .133,
         .139, .140, .136, .138, .142, .142, .145, .150]


def slots(prices, net=-.6):
    nets = net if isinstance(net, list) else [net] * len(prices)
    return [dict(start=T0 + timedelta(minutes=15*i), end=T0 + timedelta(minutes=15*i+15), import_price=p,
                 net_kw=n, export_price=.05, export_price_floor=.05, price_known=True, demand_known=True)
            for i, (p, n) in enumerate(zip(prices, nets))]


def plan(prices, stock, net=-.6, **kw):
    now = kw.pop('now', T0)
    return dispatch(slots(prices, net), now, stock, 10., kw.pop('floor', 2.), 3., 3., .02,
                    sample_at=now, soc_step=1, dc_limits=(4., 6.), **kw)[0]


def sessions(commands):
    out = []
    for c in commands:
        if c['mode'] not in (GRID, SUN):
            continue
        if out and out[-1][1] == c['start']:
            out[-1][1] = c['end']
        else:
            out.append([c['start'], c['end']])
    return out


class JoinTest(unittest.TestCase):
    def test_recorded_night_is_one_session(self):
        for stock in (2.8, 3.5, 4., 5., 6., 7., 8.):
            with self.subTest(stock=stock):
                self.assertEqual(len(sessions(plan(NIGHT + [.32]*20, stock, -2.))), 1)

    def test_large_difference_stays_split(self):
        split = [.10]*4 + [.20]*4 + [.10]*4 + [.40]*24
        near = [.10]*4 + [.112]*4 + [.10]*4 + [.40]*24
        self.assertEqual(len(sessions(plan(split, 5., -2.))), 2)
        self.assertEqual(len(sessions(plan(near, 5., -2.))), 1)

    def test_running_charge_does_not_pause(self):
        now = T0 + timedelta(minutes=5)
        commands = plan([.137, .133, .133, .135, .133, .133] + [.32]*20, 6.9, -2., now=now, continuing=GRID)
        self.assertEqual((commands[0]['mode'], commands[0]['start']), (GRID, now.isoformat()))
        self.assertEqual(len(sessions(commands)), 1)

    def test_no_lone_top_up_of_minutes(self):
        self.assertEqual(sessions(plan([.18, .17, .18, .20] + [.31]*16, 9.7)), [])

    def test_sun_is_not_replaced_by_grid(self):
        prices, net = [.18]*8 + [.32]*16, [-.5]*2 + [2.]*4 + [-.5]*2 + [-2.]*16
        def sun(commands):
            return sum(c['charge_kwh'] for c in commands if c['mode'] == SUN)
        joined = sun(plan(prices, 5., net))
        original, bd._join_charges = bd._join_charges, lambda *a, **k: None
        try:
            separate = sun(plan(prices, 5., net))
        finally:
            bd._join_charges = original
        self.assertAlmostEqual(joined, separate, places=5)

    def test_random_plans_keep_energy_and_bounded_cost(self):
        rng = Random(7)
        def steps_of(commands):
            return [c for c in commands if c['mode'] in (GRID, SUN)]
        original = bd._join_charges
        for case in range(60):
            prices = [round(rng.uniform(.12, .17), 3) for _ in range(24)] + [round(rng.uniform(.25, .35), 3) for _ in range(20)]
            net = [rng.choice([-.5, -.5, -1., 1.]) for _ in prices]
            stock = rng.uniform(2., 9.5)
            after = plan(prices, stock, net)
            bd._join_charges = lambda *a, **k: None
            try:
                before = plan(prices, stock, net)
            finally:
                bd._join_charges = original
            with self.subTest(case=case):
                kwh = [sum(c['charge_kwh'] for c in steps_of(x)) for x in (before, after)]
                self.assertAlmostEqual(*kwh, places=4)
                self.assertLessEqual(len(sessions(after)), len(sessions(before)))
                use = [[(c['start'], c['end']) for c in x if c['mode'] == HOME] for x in (before, after)]
                self.assertEqual(*use)
                level = stock
                for c in after:
                    if c['mode'] in (GRID, SUN):
                        level += c['charge_kwh'] * bd.ETA
                        self.assertLessEqual(level, 10.001)
                    elif c['mode'] == HOME:
                        break


class ReservePreviewTest(unittest.TestCase):
    prices = [.17]*8 + [round(.33 - .002*i, 3) for i in range(20)] + [.14]*24 + [.30]*8

    def plan(self, now=T0, stock=9.7, reserve=None, **kw):
        return plan(self.prices, stock, -1.4, now=now, floor=6., minimum=2.,
                    reserve={} if reserve is None else reserve, **kw)

    @staticmethod
    def drawn(commands):
        end = next(c['start'] for c in commands if c['mode'] == GRID)
        return sum((datetime.fromisoformat(c['end']) - datetime.fromisoformat(c['start'])).total_seconds()
                   for c in commands if c['mode'] == HOME and c['start'] < end) / 3600 * 1.4 / bd.ETA

    def test_release_is_visible_before_the_window(self):
        reserve = {}
        commands = self.plan(reserve=reserve)
        self.assertEqual(commands[0]['mode'], OFF)
        self.assertGreater(self.drawn(commands), 5.)
        self.assertEqual(reserve, {})
        self.assertEqual(len(sessions(commands)), 1)

    def test_preview_matches_release_and_keeps_command_budgets(self):
        start = T0 + timedelta(hours=2)
        reserve = {}
        live = self.plan(now=start, reserve=reserve)
        self.assertGreater(reserve['amount'], 1.)
        self.assertAlmostEqual(self.drawn(live), self.drawn(self.plan()), delta=.4)
        original = bd._preview_reserve
        for now in (T0, start - timedelta(minutes=10)):
            after = self.plan(now=now)
            bd._preview_reserve = lambda *a: None
            try:
                before = self.plan(now=now)
            finally:
                bd._preview_reserve = original
            def released(commands):
                return [(c['mode'], c['start'], c['execute_until']) for c in commands if c['execute_until'] != c['start']]
            self.assertEqual(released(before), released(after))

    def test_idle_battery_with_old_reading_still_shows_release(self):
        fresh = self.drawn(self.plan())
        for sample in (T0 - timedelta(hours=3), None):
            reserve = {}
            commands = dispatch(slots(self.prices, -1.4), T0, 9.7, 10., 6., 3., 3., .02, sample_at=sample,
                                soc_step=1, dc_limits=(4., 6.), minimum=2., reserve=reserve)[0]
            self.assertAlmostEqual(self.drawn(commands), fresh, places=5)
            self.assertEqual(reserve, {})
            self.assertTrue(all(c['execute_until'] == c['start'] for c in commands))


if __name__ == '__main__':
    unittest.main()
