"""Planner result model shared by coordinator and sensors."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(slots=True)
class PlannerResult:
    planner_kind: str
    status: str
    score: int
    recommendation: str
    battery_strategy: str
    solar_forecast_kwh: float
    current_price: float | None
    price_spread: float
    next_window_start: str | None
    next_window_end: str | None
    next_window_price: float | None
    best_solar_window_start: str | None
    best_solar_window_end: str | None
    best_solar_window_kwh: float | None
    solcast_confidence: float | None
    lookback_daily_average_kwh: float
    total_energy_daily_average_kwh: float
    non_heating_daily_average_kwh: float
    upcoming_energy_price_windows: list[dict[str, str | float | bool]]
    estimated_total_home_demand_kwh: float
    estimated_hourly_home_demand: list[dict[str, str | float]]
    estimated_hourly_solar_forecast: list[dict[str, str | float]]
    projected_remaining_solar_until_sunset_kwh: float
    projected_remaining_home_demand_until_sunset_kwh: float
    projected_solar_surplus_until_sunset_kwh: float
    grid_charge_needed_until_sunset_kwh: float
    battery_charge_hours_needed_until_sunset: float
    target_battery_full_by_sunset: bool
    planned_grid_charge_windows: list[dict[str, str | float]]
    planned_solar_charge_windows: list[dict[str, str | float]]
    planned_battery_mode_schedule: list[dict[str, str]]
    planned_battery_mode_windows: list[dict[str, str | float]]
    battery_soc_percent: float | None
    battery_min_soc_percent: float
    battery_total_energy_kwh: float
    battery_energy_available_kwh: float
    battery_remaining_capacity_kwh: float
    next_charge_opportunity_start: str | None
    next_charge_window_start: str | None
    next_charge_window_end: str | None
    next_charge_window_hours: float
    following_charge_window_start: str | None
    following_charge_window_end: str | None
    following_charge_window_hours: float
    next_discharge_window_start: str | None
    next_discharge_window_end: str | None
    next_discharge_window_hours: float
    next_idle_window_start: str | None
    current_relevant_battery_window_start: str | None
    current_relevant_battery_window_end: str | None
    current_relevant_battery_window_mode: str | None
    current_relevant_battery_window_expected_demand_kwh: float
    current_relevant_battery_window_expected_solar_kwh: float
    battery_charge_cycle_active: bool
    battery_discharge_cycle_active: bool
    home_demand_until_next_charge_kwh: float
    battery_reserved_energy_kwh: float
    battery_energy_available_for_discharge_kwh: float
    battery_exportable_energy_kwh: float
    battery_room_needed_for_solar_kwh: float
    battery_charge_hours_needed_total: float
    battery_full_discharge_hours: float
    battery_simulated_remaining_kwh_after_discharge: float
    next_high_price_window_start: str | None
    next_high_price_window_price: float | None
    selected_price_window: dict[str, str | float] | None
    price_window_type: str | None
    cheapest_price_window: dict[str, str | float] | None
    tomorrow_cheapest_price_window: dict[str, str | float] | None
    most_expensive_price_window: dict[str, str | float] | None
    battery_min_profit_per_kwh: float
    price_resolution: str
    source_status: dict[str, str]
    source_errors: list[str]
    rationale: str
    battery_no_charge_min_soc_percent: float = 20.0
    battery_no_charge_reserve_active: bool = False
    current_export_price: float | None = None
    estimated_battery_mode_windows: list[dict] | None = None
    upcoming_export_price_windows: list[dict[str, str | float | bool]] | None = None
    planned_price_peak_windows: list[dict] | None = None
    overview_metrics: dict[str, datetime | float | None] = field(default_factory=dict)
    demand_components: dict | None = None
    demand_accuracy: dict | None = None
    demand_weather_sources: dict | None = None
    forecast_generated_at: str | None = None
    battery_planner_engine: str | None = None
    battery_planner_engine_reason: str = "disabled"
    battery_plan_rejection_reasons: tuple[str, ...] = ()
