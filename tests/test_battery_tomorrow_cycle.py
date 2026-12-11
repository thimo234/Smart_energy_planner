"""A nearly full afternoon battery must not erase tomorrow's charge cycle."""

from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from test_battery_energy_accounting import coordinator, energy_trace, replay_full_plan


class TomorrowCycleTest(unittest.TestCase):
    def test_full_feedback_has_executable_discharge_then_recharge(self):
        for previously_charging in (False, True):
            with self.subTest(previously_charging=previously_charging):
                instance = coordinator()
                instance._charge_session_started = previously_charging
                instance._discharge_session_started = not previously_charging
                if previously_charging:
                    replay_full_plan(
                        snapshot="2026_09_25_afternoon",
                        timestamp="2026-09-25T15:17:12.932148+02:00",
                        soc=99, reserve=60, tax_deduction=.11,
                        instance=instance, isolated_cycles=True,
                    )
                now, slots, result = replay_full_plan(
                    snapshot="2026_09_25_full",
                    timestamp="2026-09-25T15:43:02.916946+02:00",
                    soc=100, reserve=60, tax_deduction=.11,
                    instance=instance, isolated_cycles=True,
                )
                live = result.planned_battery_mode_windows
                charge = [w for w in live if w["mode"].startswith("laden_")]
                self.assertTrue(charge, "second executable cycle must contain tomorrow's refill")
                self.assertTrue(charge[0]["start"].startswith("2026-09-26"))
                self.assertEqual(result.next_charge_window_start, charge[0]["start"])
                self.assertGreater(result.next_charge_window_hours, 0)
                self.assertGreater(result.next_discharge_window_hours, 0)
                self.assertTrue(result.battery_no_charge_reserve_active)
                self.assertFalse(instance._charge_session_started)
                self.assertTrue(instance._discharge_session_started)
                before = [w for w in live if w["end"] <= charge[0]["start"]]
                self.assertAlmostEqual(energy_trace(now, slots, before, initial=10)[-1][1], 2, delta=.05)
                trace = energy_trace(now, slots, live, initial=10)
                gained = sum(energy_trace(now, slots, [w], initial=0)[-1][1] for w in charge)
                self.assertAlmostEqual(trace[-1][1], 2 + gained, delta=.005)
                self.assertAlmostEqual(trace[-1][1], 10., delta=.005)
                self.assertGreaterEqual(min(e for _, e, _ in trace), 2 - 1e-6)
                self.assertLessEqual(max(e for _, e, _ in trace), 10 + 1e-6)
                preview = result.estimated_battery_mode_windows
                self.assertTrue(preview)
                self.assertEqual(preview[0]["start"], charge[-1]["end"])
                self.assertTrue(any(w['mode'].startswith('ontladen') for w in preview))
                # The successor can reach its higher reserve and admit another
                # physical solar fill, but never a premature direction switch.
                for window in preview:
                    if window['mode'].startswith('laden_'):
                        prior = [w for w in preview if w['end'] <= window['start']]
                        energy = energy_trace(now, slots, prior, initial=10.)[-1][1]
                        self.assertAlmostEqual(energy, 6., delta=.005)

    def test_cycle_boundary_ignores_pauses_and_charging_source_changes(self):
        modes = ["laden_met_zonne_energie", "accu_uit", "laden_van_net",
                 "ontladen", "accu_uit", "ontladen_naar_net", "laden_van_net"]
        windows = [{"start": f"2026-09-25T{hour:02d}:00:00+02:00",
                    "end": f"2026-09-25T{hour+1:02d}:00:00+02:00", "mode": mode}
                   for hour, mode in enumerate(modes, start=10)]
        self.assertEqual(coordinator()._two_cycle_end(windows),
                         datetime.fromisoformat("2026-09-25T16:00:00+02:00"))

    def test_tomorrow_inputs_and_preview_cannot_change_live_plan_or_state(self):
        timestamp = "2026-09-25T15:17:12.932148+02:00"
        options = dict(timestamp=timestamp, soc=99, reserve=60, tax_deduction=.11, isolated_cycles=True)
        fixture = Path(__file__).parent / "fixtures/battery_2026_09_25_afternoon.json"
        data = json.loads(fixture.read_text())
        # A known peak inside the executable horizon keeps the discharge running
        # past midnight; tomorrow's date alone does not make a price speculative.
        for w in data["upcoming_energy_price_windows"]:
            if w["start"].startswith("2026-09-26T01:"):
                w["price"] = .55

        def running_charge():
            c = coordinator()
            # At 99% the remaining PV fill lasts only three minutes. It can
            # finish an established charge block, not start a new one.
            c._battery_charge_source = "laden_van_net"
            c._battery_block_timing = {"windows": [{"mode": "laden_van_net",
                "start": "2026-09-25T14:30:00+02:00", "end": timestamp}]}
            return c

        live = running_charge()
        now, slots, baseline = replay_full_plan(**options, fixture_data=data, instance=live)
        self.assertTrue(baseline.planned_battery_mode_windows, baseline.battery_planner_engine_reason)
        preview = baseline.estimated_battery_mode_windows
        self.assertTrue(preview, "the comparison requires a real successor preview")
        trace = energy_trace(now, slots, baseline.planned_battery_mode_windows, initial=9.9)
        self.assertAlmostEqual(max(e for _, e, _ in trace), 10., places=5)
        self.assertAlmostEqual(trace[-1][1], 6., places=5)
        for change in ("tomorrow_pv", "tomorrow_price", "preview_disabled"):
            with self.subTest(change=change):
                other = running_charge()
                changed = deepcopy(data)
                if change == "preview_disabled":
                    with patch.object(type(other), "_estimate_unknown_price_plan", return_value=[]):
                        _, _, result = replay_full_plan(**options, fixture_data=changed, instance=other)
                    self.assertEqual(result.estimated_battery_mode_windows, [])
                else:
                    # Change raw inputs, not the slots passed to the preview:
                    # the live planner sees the same perturbation as the preview.
                    if change == "tomorrow_pv":
                        for w in changed["estimated_hourly_solar_forecast"]:
                            if w["start"] >= preview[0]["start"]:
                                w["estimated_kwh"] = 0.
                    else:
                        for w in changed["upcoming_energy_price_windows"]:
                            if w["start"] >= "2026-09-26T17:00:00+02:00":
                                w["price"] = .22
                    _, _, result = replay_full_plan(**options, fixture_data=changed, instance=other)
                    self.assertTrue(result.estimated_battery_mode_windows)
                    self.assertNotEqual(preview, result.estimated_battery_mode_windows)
                for key in ("battery_strategy", "planned_battery_mode_windows", "planned_battery_mode_schedule",
                            "battery_reserved_energy_kwh", "battery_no_charge_reserve_active",
                            "next_charge_window_start", "next_discharge_window_start", "current_price", "price_spread"):
                    self.assertEqual(getattr(baseline, key), getattr(result, key), key)
                for key in ("_charge_session_started", "_discharge_session_started", "_battery_charge_source",
                            "_active_charge_phase_end", "_active_charge_phase_mode", "_battery_grid_charge_price",
                            "_battery_cycle_discharge_floor_kwh", "_battery_block_timing", "_battery_margin_state"):
                    self.assertEqual(getattr(live, key, None), getattr(other, key, None), key)
        self.assertTrue(all(w["planning_estimated"] and not w["price_estimated"] for w in preview))
        self.assertEqual(baseline.planned_battery_mode_windows[-1]["end"],
                         baseline.estimated_battery_mode_windows[0]["start"])
        families = []
        for w in baseline.planned_battery_mode_windows:
            if w["mode"] == "accu_uit":
                continue
            family = "charge" if w["mode"].startswith("laden_") else "discharge"
            if not families or families[-1] != family:
                families.append(family)
        self.assertEqual(families, ["charge", "discharge"])
        self.assertGreater(baseline.planned_battery_mode_windows[-1]["end"],
                           "2026-09-26T00:00:00+02:00")

    def test_known_tomorrow_prices_keep_a_complete_cycle(self):
        for soc in (95, 99, 100):
            with self.subTest(soc=soc):
                now, slots, result = replay_full_plan(
                    snapshot="2026_09_25_afternoon",
                    timestamp="2026-09-25T15:17:12.932148+02:00",
                    soc=soc, reserve=60, tax_deduction=.11, isolated_cycles=True,
                )
                windows = result.planned_battery_mode_windows + result.estimated_battery_mode_windows
                tomorrow = [w for w in windows if w["start"].startswith("2026-09-26")]
                charge = [w for w in tomorrow if w["mode"] == "laden_met_zonne_energie"]
                self.assertTrue(charge)
                after_fill = [w for w in tomorrow if w['start'] >= charge[0]['end']]
                self.assertTrue(any(w['mode'].startswith('ontladen') for w in after_fill))
                before = [w for w in windows if w["end"] <= charge[0]["start"]]
                before_trace = energy_trace(now, slots, before, initial=soc / 10)
                self.assertAlmostEqual(before_trace[-1][1], 2, delta=.05)
                trace = energy_trace(now, slots, windows, initial=soc / 10)
                self.assertGreaterEqual(min(e for _, e, _ in trace), 2 - 1e-6)
                self.assertLessEqual(max(e for _, e, _ in trace), 10 + 1e-6)
                tomorrow_peak = max(e for t, e, _ in trace if t.startswith('2026-09-26'))
                # Later reserve-bound solar top-ups are separate fills, not
                # extra capacity in the first refill.
                self.assertAlmostEqual(tomorrow_peak, 10, delta=.005)
                # Sunk stock uses any remaining executable high-price slot,
                # not the historical eight-hour profitable-export interval.
                exports = [w for w in windows if w["mode"] == "ontladen_naar_net"]
                self.assertTrue(exports)  # Profitable export completes the normal-minimum cycle.
                for window in exports:
                    self.assertGreaterEqual(datetime.fromisoformat(window["start"]), now)
                    self.assertTrue(window['end'] <= charge[0]['start']
                                    or window['start'] >= charge[0]['end'])
