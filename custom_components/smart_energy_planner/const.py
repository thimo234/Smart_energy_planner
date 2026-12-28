"""Constants for Smart Energy Planner."""

from __future__ import annotations

from datetime import timedelta

DOMAIN = "smart_energy_planner"
RUNTIME_STATE = f"{DOMAIN}_runtime"
STORAGE_VERSION = 1
STORAGE_KEY = f"{DOMAIN}_runtime_store"

PLANNER_KIND_HOUSEHOLD = "household"
PRICE_SOURCE_KEYS = frozenset({"price_sensor", "export_price_sensor", "export_price_tax_deduction"})
# Only the household owns these keys; planner policy remains child-local.
SHARED_SOURCE_KEYS = frozenset({
    "price_sensor", "export_price_sensor", "export_price_tax_deduction",
    "total_energy_sensor", "weather_entity", "price_resolution",
})
CONF_PLANNER_NAME = "planner_name"
CONF_PLANNER_KIND = "planner_kind"
CONF_PRICE_SENSOR = "price_sensor"
CONF_EXPORT_PRICE_SENSOR = "export_price_sensor"
CONF_EXPORT_PRICE_TAX_DEDUCTION = "export_price_tax_deduction"
DEFAULT_EXPORT_PRICE_TAX_DEDUCTION = 0.11
CONF_SOLCAST_TODAY_SENSOR = "solcast_today_sensor"
CONF_SOLCAST_TOMORROW_SENSOR = "solcast_tomorrow_sensor"
CONF_TOTAL_ENERGY_SENSOR = "total_energy_sensor"
CONF_WEATHER_ENTITY = "weather_entity"
CONF_TEMPERATURE_HISTORY_SENSOR = "temperature_history_sensor"
CONF_SOLAR_ENERGY_SENSOR = "solar_energy_sensor"
LEGACY_DC_KEYS = ('battery_dc_charge_limit_kw', 'battery_dc_discharge_limit_kw')
RETIRED_CONFIG_KEYS = frozenset({
    CONF_TEMPERATURE_HISTORY_SENSOR, "outdoor_temperature_sensor", "battery_enabled", "battery_charge_safety_margin",
    "battery_demand_safety_margin", "battery_solar_transition_buffer_minutes",
    'battery_running_status_sensor', 'battery_home_cutoff_mode', 'battery_grid_cutoff_mode',
    'battery_fault_sensor', 'battery_solar_export',
})
CONF_PRICE_RESOLUTION = "price_resolution"
CONF_PRICE_WINDOW_TYPE = "price_window_type"
CONF_PRICE_WINDOW_DURATION_HOURS = "price_window_duration_hours"
CONF_PRICE_WINDOW_WHOLE_HOUR_START = "price_window_whole_hour_start"
CONF_PRICE_PEAK_MIN_DURATION_MINUTES = "price_peak_min_duration_minutes"
DEFAULT_PRICE_PEAK_MIN_DURATION_MINUTES = 60.0
CONF_PRICE_PEAK_MIN_GAP_HOURS = "price_peak_min_gap_hours"
DEFAULT_PRICE_PEAK_MIN_GAP_HOURS = 1.0
CONF_PRICE_PEAK_MIN_PROMINENCE_PERCENT = "price_peak_min_prominence_percent"
DEFAULT_PRICE_PEAK_MIN_PROMINENCE_PERCENT = 10.0
CONF_BATTERY_ENABLED = "battery_enabled"
CONF_BATTERY_SOC_SENSOR = "battery_soc_sensor"
CONF_BATTERY_APX_CONTROL = "battery_apx_control"
CONF_BATTERY_DISCHARGE_POWER_SENSOR = "battery_discharge_power_sensor"
CONF_BATTERY_DISCHARGED_ENERGY_SENSOR = "battery_discharged_energy_sensor"
CONF_BATTERY_CAPACITY_KWH = "battery_capacity_kwh"
CONF_BATTERY_MIN_SOC_PERCENT = "battery_min_soc_percent"
CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT = "battery_no_charge_min_soc_percent"
CONF_BATTERY_RESERVE_DAY_PREMIUM_PERCENT = "battery_reserve_day_premium_percent"
DEFAULT_BATTERY_RESERVE_DAY_PREMIUM_PERCENT = 50
CONF_BATTERY_MIN_PROFIT_PER_KWH = "battery_min_profit_per_kwh"
CONF_BATTERY_MAX_CHARGE_KW = "battery_max_charge_kw"
CONF_BATTERY_MAX_DISCHARGE_KW = "battery_max_discharge_kw"
CONF_BATTERY_CHARGE_SAFETY_MARGIN = "battery_charge_safety_margin"
CONF_BATTERY_SOLAR_TRANSITION_BUFFER_MINUTES = "battery_solar_transition_buffer_minutes"
CONF_BATTERY_DEMAND_SAFETY_MARGIN = "battery_demand_safety_margin"

PLANNER_KIND_BATTERY = "battery"
PLANNER_KIND_PRICE_WINDOW = "price_window"
PLANNER_KIND_DEMAND = "demand"
CONF_DEMAND_FORECAST_SENSOR = "demand_forecast_sensor"
CONF_DEMAND_ENERGY_SENSORS = "demand_energy_sensors"
CONF_DEMAND_DEVICES = "demand_devices"


PRICE_RESOLUTION_HOURLY = "hourly"
PRICE_RESOLUTION_QUARTER_HOURLY = "quarter_hourly"
PRICE_WINDOW_TYPE_CHEAPEST = "cheapest"
PRICE_WINDOW_TYPE_MOST_EXPENSIVE = "most_expensive"

DEFAULT_NAME = "Smart Energy Planner"
DEFAULT_PLANNER_KIND = PLANNER_KIND_BATTERY
DEFAULT_PRICE_RESOLUTION = PRICE_RESOLUTION_HOURLY
DEFAULT_PRICE_WINDOW_TYPE = PRICE_WINDOW_TYPE_CHEAPEST
DEFAULT_PRICE_WINDOW_DURATION_HOURS = 3
DEFAULT_PRICE_WINDOW_WHOLE_HOUR_START = True
DEFAULT_BATTERY_ENABLED = False
DEFAULT_BATTERY_CAPACITY_KWH = 10.0
DEFAULT_BATTERY_MIN_SOC_PERCENT = 20.0
DEFAULT_BATTERY_MIN_PROFIT_PER_KWH = 0.08
DEFAULT_BATTERY_MAX_CHARGE_KW = 2.5
DEFAULT_BATTERY_MAX_DISCHARGE_KW = 2.5
DEFAULT_BATTERY_CHARGE_SAFETY_MARGIN = 20.0
DEFAULT_BATTERY_SOLAR_TRANSITION_BUFFER_MINUTES = 0.0
MAX_BATTERY_SOLAR_TRANSITION_BUFFER_MINUTES = 180
DEFAULT_BATTERY_DEMAND_SAFETY_MARGIN = 20.0

COORDINATOR_UPDATE_INTERVAL = timedelta(minutes=15)


def battery_control_limits(config):
    """Return model bounds, not measured power; never activate a preview on upgrade."""
    if CONF_BATTERY_APX_CONTROL in config:
        if (config[CONF_BATTERY_APX_CONTROL] is True
                and config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH) == 10
                and config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT) == 20):
            return (6., 6.)
        return None
    # Read pre-upgrade limits only until the options form has been saved.
    legacy = tuple(config.get(key) for key in LEGACY_DC_KEYS)
    if all(type(v) in (float, int) and 0 < v < float('inf') for v in legacy):
        return legacy
    return None
