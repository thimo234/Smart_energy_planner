"""Minimum time between executable battery commands, not between tariffs."""
from copy import copy
from datetime import datetime, timedelta, timezone
import json
import unittest

from test_support import install_package_stub
from test_battery_bound_cycle_integration import NOW, replay, scenario
from test_battery_energy_accounting import coordinator

install_package_stub()

from custom_components.smart_energy_planner.battery_optimizer import (
    GRID, SOLAR, HOME, EXPORT, IDLE, battery_timing_context, enforce_battery_block_timing,
    next_battery_timing_state,
)


class BatteryBlockTimingTest(unittest.TestCase):
    now = datetime(2026, 11, 28, 10, tzinfo=timezone.utc)

    def window(self, start, end, mode, **extra):
        return dict(start=(self.now + timedelta(minutes=start)).isoformat(),
                    end=(self.now + timedelta(minutes=end)).isoformat(), mode=mode, **extra)

    def active(self, windows, *, previous=(), wait_until=None):
        context = battery_timing_context(previous, self.now, wait_until)
        return [w for w in enforce_battery_block_timing(windows, now=self.now, context=context)
                if w['mode'] != IDLE]

    def test_short_commands_omitted_without_filling_a_gap(self):
        for mode in (GRID, SOLAR, HOME, EXPORT):
            with self.subTest(mode=mode):
                self.assertEqual(self.active([self.window(0, 15, mode), self.window(16, 31, mode)]), [])
        self.assertEqual(self.active([self.window(0, 15, HOME, standby=True)]), [])

    def test_adjacent_quarters_and_source_changes_count_as_same_block(self):
        commands = [self.window(0, 15, SOLAR), self.window(15, 30, GRID),
                    self.window(60, 75, HOME), self.window(75, 90, EXPORT)]
        self.assertEqual(self.active(commands), commands)

    def test_half_hour_rest_after_entering_idle(self):
        for first in (GRID, HOME):
            for next_start in (75, 90):
                with self.subTest(first=first, next_start=next_start):
                    kept = self.active([self.window(0, 60, first), self.window(next_start, 120, HOME)])
                    self.assertEqual(kept[0], self.window(0, 60, first))
                    self.assertEqual(kept[1]['start'], self.window(90, 120, HOME)['start'])
                    self.assertEqual(kept[1]['end'], self.window(90, 120, HOME)['end'])
        self.assertEqual(self.active([self.window(0, 60, HOME), self.window(75, 105, GRID)]),
                         [self.window(0, 60, HOME)])

    def test_direct_switch_keeps_both_half_hour_blocks(self):
        for first, second in ((GRID, HOME), (HOME, GRID)):
            with self.subTest(first=first, second=second):
                commands = [self.window(0, 30, first), self.window(30, 60, second)]
                self.assertEqual(self.active(commands), commands)
                self.assertEqual(self.active([self.window(0, 30, first),
                                              self.window(30, 45, second)]), commands[:1])

    def test_exact_end_allows_direct_switch_and_preserves_new_block_on_refresh(self):
        previous = [self.window(-60, 0, GRID)]
        context = battery_timing_context(previous, self.now)
        discharge = self.window(0, 30, HOME)
        windows = enforce_battery_block_timing([discharge], now=self.now, context=context)
        self.assertEqual(windows, [discharge])
        state = json.loads(json.dumps(next_battery_timing_state(windows, self.now, context)))
        after = self.now + timedelta(minutes=10)
        context = battery_timing_context(state['windows'], after, state['wait_until'])
        remaining = self.window(10, 30, HOME)
        self.assertEqual(enforce_battery_block_timing([remaining], now=after, context=context),
                         [remaining])

    def test_direct_switch_does_not_leave_a_stale_cooldown(self):
        previous = [self.window(-60, 10, GRID)]
        context = battery_timing_context(previous, self.now)
        state = next_battery_timing_state([self.window(0, 30, HOME)], self.now, context)
        self.assertEqual(state['wait_until'], self.now.isoformat())

    def test_new_short_partial_hour_is_not_a_running_block(self):
        self.assertEqual(self.active([self.window(0, 20, HOME)]), [])
        tail = self.window(0, 20, HOME)
        previous = [self.window(-40, 20, HOME)]
        self.assertEqual(self.active([tail], previous=previous), [tail])
        self.assertEqual(self.active([self.window(0, 20, EXPORT)], previous=previous),
                         [self.window(0, 20, EXPORT)])
        self.assertEqual(self.active([self.window(1, 20, HOME)], previous=previous), [])
        switch = self.window(0, 30, SOLAR)
        self.assertEqual(self.active([switch], previous=previous), [switch])
        self.assertEqual(self.active([tail], previous=[self.window(0, 60, HOME)]), [])

    def test_running_tail_not_extended_by_short_candidate(self):
        previous = [self.window(-40, 10, HOME)]
        self.assertEqual(self.active([self.window(0, 25, HOME)], previous=previous),
                         [dict(self.window(0, 10, HOME), usable_hours=1/6)])

    def test_rest_across_a_replan_with_no_elapsed_active_commands(self):
        previous = [self.window(-60, -10, GRID), self.window(20, 60, HOME)]
        commands = [self.window(0, 60, HOME)]
        resumed = self.active(commands, previous=previous)
        self.assertEqual(resumed[0]['start'], self.window(20, 60, HOME)['start'])
        wait_until = self.now + timedelta(minutes=20)
        self.assertEqual(self.active(commands, wait_until=wait_until), resumed)

    def test_repeated_refresh_retains_elapsed_time_and_then_rest(self):
        previous = [self.window(-25, 15, GRID)]
        context = battery_timing_context(previous, self.now)
        windows = enforce_battery_block_timing([self.window(0, 15, GRID)], now=self.now, context=context)
        state = json.loads(json.dumps(next_battery_timing_state(windows, self.now, context)))
        self.assertEqual(state['windows'], previous)
        after = self.now + timedelta(minutes=20)
        context = battery_timing_context(state['windows'], after, state['wait_until'])
        windows = enforce_battery_block_timing([self.window(20, 90, HOME)], now=after, context=context)
        self.assertEqual([w['start'] for w in windows if w['mode'] == HOME],
                         [self.window(45, 90, HOME)['start']])

    def test_hourly_and_quarter_hour_plans_publish_only_valid_charge_and_discharge(self):
        for minutes in (60, 15):
            with self.subTest(minutes=minutes):
                slots = []
                for slot in scenario(charging=True):
                    for offset in range(0, 60, minutes):
                        start = slot['start'] + timedelta(minutes=offset)
                        slots.append({**slot, 'start': start, 'end': start + timedelta(minutes=minutes),
                                      'hours': minutes / 60, 'demand_kwh': slot['demand_kwh'] * minutes / 60,
                                      'net_solar_kwh': slot['net_solar_kwh'] * minutes / 60})
                c = coordinator()
                c._charge_session_started = True
                result = replay(c, slots, soc=20.)
                active = [w for w in result.planned_battery_mode_windows if w['mode'] != IDLE]
                self.assertTrue(any(w['mode'] == GRID for w in active))
                self.assertTrue(any(w['mode'] == HOME for w in active))
                self.assertEqual(enforce_battery_block_timing(result.planned_battery_mode_windows,
                    now=NOW, context=battery_timing_context([], NOW)), result.planned_battery_mode_windows)

                # With six minutes left in the old forecast, the measured SOC
                # requires either a short extension or charging until discharge.
                now = NOW + timedelta(hours=3, minutes=6)
                for soc, missing_kwh, idle in ((91., .9, timedelta(minutes=32, seconds=24)),
                                               (77.5, 2.25, timedelta())):
                    with self.subTest(soc=soc):
                        refreshed = replay(copy(c), slots, soc=soc, now=now)
                        active = [w for w in refreshed.planned_battery_mode_windows if w['mode'] != IDLE]
                        self.assertEqual([w['mode'] for w in active], [GRID, HOME])
                        self.assertEqual(datetime.fromisoformat(str(active[0]['start'])), now)
                        new_end = datetime.fromisoformat(str(active[0]['end']))
                        old_end = datetime.fromisoformat(str(result.planned_battery_mode_windows[0]['end']))
                        self.assertGreater(new_end, old_end)
                        self.assertAlmostEqual((new_end - now).total_seconds() * 2.5 / 3600, missing_kwh, places=3)
                        self.assertEqual(active[1]['start'], result.planned_battery_mode_windows[-1]['start'])
                        self.assertEqual(datetime.fromisoformat(str(active[1]['start'])) - new_end, idle)
