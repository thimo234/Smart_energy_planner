"""Replay sensor feedback and independently integrate the emitted commands."""

import json
from datetime import datetime, timedelta
from pathlib import Path
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from test_battery_planner import SmartEnergyPlannerCoordinator
from custom_components.smart_energy_planner.battery_forecast import build_energy_balance_slots
from custom_components.smart_energy_planner.battery_models import SolarWindow
from custom_components.smart_energy_planner.price_models import PlannerWindow
from custom_components.smart_energy_planner.price_helpers import extend_price_window_tail


def feedback_slots(snapshot="2026_09_17", timestamp="2026-09-17T12:33:32+02:00", *, data=None):
    if data is None:
        data = json.loads((Path(__file__).parent / f"fixtures/battery_{snapshot}.json").read_text())
    parse = datetime.fromisoformat
    now = parse(timestamp)
    prices = [PlannerWindow(parse(w["start"]), parse(w["end"]), w["price"], w["price_known"])
              for w in data["upcoming_energy_price_windows"]]
    solar = [SolarWindow(parse(w["start"]), parse(w["end"]), w["estimated_kwh"], None, None)
             for w in data["estimated_hourly_solar_forecast"]]
    # Export tariff is absent from the supplied snapshot. Use import minus 0.10
    # as an explicit replay assumption; it does not affect today's net deficit.
    exports = [PlannerWindow(w.start, w.end, w.price - 0.10, w.price_known) for w in prices]
    slots = build_energy_balance_slots(
        price_windows=prices, export_price_windows=exports, solar_windows=solar,
        hourly_demand=data["estimated_hourly_home_demand"], horizon_start=now, demand_safety_margin=0,
    )
    return now, slots


def coordinator():
    c = SmartEnergyPlannerCoordinator.__new__(SmartEnergyPlannerCoordinator)
    c._active_charge_phase_end = None
    c._active_charge_phase_mode = "accu_uit"
    c._charge_session_started = True
    c._discharge_session_started = False
    c._battery_cycle_state_initialized = True
    return c


def replay_full_plan(snapshot="2026_09_17", timestamp="2026-09-17T12:33:32+02:00", soc=68,
                     discharging=False, reserve=20, max_charge=3, profit=.08, instance=None,
                     solar_margin=0, tax_deduction=.10, estimate_tomorrow=False, isolated_cycles=False,
                     snapshot_exports=False, external_demand=None, demand_margin=0,
                     optimizer_v2=False, optimizer_solar_only=False, fixture_data=None, legacy_options=None,
                     live_battery_replan=False, sample_at=None, soc_step=None):
    """Exercise final sensor scheduling with the already computed demand input."""
    data = fixture_data if fixture_data is not None else json.loads(
        (Path(__file__).parent / f"fixtures/battery_{snapshot}.json").read_text())
    now, slots = feedback_slots(snapshot, timestamp, data=data)
    prices = [PlannerWindow(s["start"], s["end"], s["import_price"], s["price_known"]) for s in slots]
    if estimate_tomorrow:
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        # Include the full known day, including prices before the replay time.
        prices = [PlannerWindow(datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']),
                                w['price'], w['price_known']) for w in data['upcoming_energy_price_windows']
                  if datetime.fromisoformat(w['start']) < midnight]
        prices = extend_price_window_tail(windows=prices, horizon_end=midnight+timedelta(days=1), fallback_price=None)
    exports = [PlannerWindow(w.start, w.end, w.price-tax_deduction, w.price_known) for w in prices]
    if snapshot_exports:
        exports = [PlannerWindow(datetime.fromisoformat(w['start']), datetime.fromisoformat(w['end']),
                                 w['price'], w['price_known']) for w in data['upcoming_export_price_windows']]
    solar = [SolarWindow(datetime.fromisoformat(w["start"]), datetime.fromisoformat(w["end"]),
                         w["estimated_kwh"], None, None) for w in data["estimated_hourly_solar_forecast"]]
    if estimate_tomorrow:
        slots = build_energy_balance_slots(price_windows=prices, export_price_windows=exports,
                                          solar_windows=solar, hourly_demand=data['estimated_hourly_home_demand'],
                                          horizon_start=now, demand_safety_margin=0)
    c = instance if instance is not None else coordinator()
    if instance is None:
        c._charge_session_started = not discharging
        c._discharge_session_started = discharging
    c.config_entry = SimpleNamespace(entry_id='battery', data={"battery_enabled": True, "battery_capacity_kwh": 10, "battery_min_soc_percent": 20,
                                          "battery_max_charge_kw": max_charge, "battery_max_discharge_kw": 3,
                                          "battery_min_profit_per_kwh": profit,
                                          "battery_demand_safety_margin": demand_margin,
                                          "battery_charge_safety_margin": solar_margin,
                                          "battery_optimizer_v2_full": optimizer_v2,
                                          "battery_optimizer_v2": optimizer_solar_only,
                                          "battery_no_charge_min_soc_percent": reserve}, options=legacy_options or {})
    namespace = c._build_plan_for_horizon.__globals__
    with patch.object(namespace["dt_util"], "now", return_value=now), patch.dict(namespace, {
        "build_hourly_home_demand_forecast": lambda **kwargs: data["estimated_hourly_home_demand"],
        "align_price_responsive_demand_to_cheap_hours": lambda demand, prices, **kwargs: demand,
    }):
        # Existing tests exercise the horizon algorithm; isolation is tested
        # separately through the production entry point.
        build = c._build_plan if isolated_cycles else c._build_plan_for_horizon
        result = build(
            external_hourly_demand=external_demand,
            planner_kind="battery", windows=[p for p in prices if p.price_known], all_windows=prices,
            export_windows=exports, all_export_windows=exports, battery_switch_windows=prices,
            price_average=None, export_price_average=None, current_price=prices[0].price,
            solar_forecast_kwh=sum(w.forecast_kwh for w in solar if w.start.date() == now.date()),
            solar_windows=solar, all_solar_windows=solar, solcast_confidence=None,
            lookback_average_kwh=20, total_energy_daily_average_kwh=20,
            non_heating_daily_average_kwh=20, hourly_demand_table={}, demand_adjustment_factor=1,
            battery_soc_percent=soc,
            price_resolution="quarter_hourly", source_status={"price_sensor": "ok"}, source_errors=[],
            **({"window_sample_at": sample_at} if sample_at is not None else {}),
            **({"window_soc_step": soc_step} if soc_step is not None else {}),
            **({"live_battery_replan": True} if live_battery_replan else {}),
        )
    return now, slots, result


def energy_trace(now, slots, windows, initial=6.8, max_charge=3, max_discharge=3):
    """Integrate mode duration and forecast power without clamping to capacity."""
    energy = initial
    trace = []
    for window in windows:
        for slot in slots:
            start = max(now, datetime.fromisoformat(window["start"]), slot["start"])
            end = min(datetime.fromisoformat(window["end"]), slot["end"])
            hours = max(0, (end - start).total_seconds() / 3600)
            net_kw = slot["net_solar_kwh"] / slot["hours"]
            rate = {"laden_van_net": max_charge, "laden_met_zonne_energie": min(max_charge, max(0, net_kw)),
                    "ontladen": -min(max_discharge, max(0, -net_kw)), "ontladen_naar_net": -max_discharge,
                    "accu_uit": 0}[window["mode"]]
            energy += hours * rate
            if hours:
                trace.append((end.isoformat(), energy, window["mode"]))
    return trace


class EnergyAccountingTest(unittest.TestCase):
    def test_removed_battery_controls_do_not_change_forecast_or_dispatch(self):
        options = dict(battery_enabled=False, battery_charge_safety_margin=50,
                       battery_demand_safety_margin=100, battery_solar_transition_buffer_minutes=30)
        _, _, expected = replay_full_plan(isolated_cycles=True)
        _, _, actual = replay_full_plan(isolated_cycles=True, legacy_options=options)
        self.assertTrue(expected.estimated_hourly_solar_forecast)
        self.assertTrue(expected.estimated_hourly_home_demand)
        self.assertTrue(expected.planned_battery_mode_windows)
        self.assertEqual(actual.estimated_hourly_solar_forecast, expected.estimated_hourly_solar_forecast)
        self.assertEqual(actual.estimated_hourly_home_demand, expected.estimated_hourly_home_demand)
        self.assertEqual(actual.planned_battery_mode_windows, expected.planned_battery_mode_windows)

    def test_grid_purchase_floor_survives_restart_even_when_cycle_latch_expires(self):
        now = datetime.now()
        c = coordinator()
        c.hass = SimpleNamespace(data={})
        c.config_entry = SimpleNamespace(entry_id="battery")
        c._battery_grid_charge_price = .131
        c._store_battery_cycle_state_snapshot(now - timedelta(days=1))
        restarted = coordinator()
        restarted.hass = c.hass
        restarted.config_entry = c.config_entry
        restarted._restore_recent_battery_cycle_state()
        self.assertEqual(restarted._battery_grid_charge_price, .131)
