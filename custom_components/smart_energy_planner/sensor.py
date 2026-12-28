"""Sensor platform for Smart Energy Planner."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone

from homeassistant.components.sensor import SensorDeviceClass, SensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import UnitOfEnergy
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_point_in_time
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import dt as dt_util

from .command_resume import ResumedCommand, command_record, is_pending
from .battery_planner import normalize_full_battery_charge_mode
from .const import (
    DOMAIN,
    PLANNER_KIND_BATTERY,
    PLANNER_KIND_PRICE_WINDOW,
    RUNTIME_STATE,
)
from .coordinator import SmartEnergyPlannerCoordinator
from .planner_result import PlannerResult
from .const import PLANNER_KIND_DEMAND

_LOGGER = logging.getLogger(__name__)

_BATTERY_STRATEGY_OPTIONS = [
    "accu_uit",
    "laden_van_net",
    "laden_met_zonne_energie",
    "ontladen",
    "ontladen_naar_net",
]


def _planner_entity_name(entry: ConfigEntry, suffix: str) -> str:
    """Build a readable entity name from the planner entry title."""
    return f"{entry.title} {suffix}".strip()


def _parse_datetime(value) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.astimezone()


def _hourly_demand(intervals):
    """Aggregate published kWh by local clock hour, keeping repeated hours distinct."""
    hour = timedelta(hours=1)
    totals = {}
    for row in intervals:
        start = _parse_datetime(row.get('start'))
        end = _parse_datetime(row.get('end'))
        if start is None or end is None:
            continue
        local_start = dt_util.as_local(start)
        bucket = local_start.replace(minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
        duration = (end - start).total_seconds()
        if duration <= 0:
            continue
        while bucket < end:
            next_bucket = bucket + hour
            overlap = (min(end, next_bucket) - max(start, bucket)).total_seconds()
            totals[bucket] = totals.get(bucket, 0.) + row['estimated_kwh'] * overlap / duration
            bucket = next_bucket
    return [dict(start=dt_util.as_local(start).isoformat(),
                 end=dt_util.as_local(start + hour).isoformat(), estimated_kwh=round(kwh, 6))
            for start, kwh in sorted(totals.items())]


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Smart Energy Planner sensors."""
    from .household import async_setup_platform
    await async_setup_platform(hass, entry, async_add_entities, _async_setup_planner_sensors)
    source = hass.data.get(f'{DOMAIN}_solar', {}).get(entry.entry_id)
    if source:
        async_add_entities([LocalSolarSensor(entry.entry_id, source, *description) for description in (
            ('power', 'Verwacht zonnevermogen', 'W'),
            ('today', 'Verwachte zonneopbrengst vandaag', 'kWh'),
            ('remaining', 'Resterende zonneopbrengst vandaag', 'kWh'),
            ('tomorrow', 'Verwachte zonneopbrengst morgen', 'kWh'),
            ('day_after', 'Verwachte zonneopbrengst overmorgen', 'kWh'), ('factor', 'Leerfactor', None),
            ('samples', 'Leeruren', 'h'),
            ('mae', 'Gemiddelde absolute uurfout', 'kWh'), ('reliability', 'Kwaliteitsscore', '%'),
        )], config_subentry_id=source.subentry_id)


class LocalSolarSensor(SensorEntity):
    _attr_has_entity_name = True
    _attr_should_poll = False
    _attr_attribution = 'Weather data by Open-Meteo.com (CC BY 4.0)'

    def __init__(self, entry_id, source, key, name, unit):
        self.source = source
        self.key = key
        self._attr_name = name
        self._attr_native_unit_of_measurement = unit
        self._attr_unique_id = f'{entry_id}_solar_{key}'
        self._attr_device_info = {
            'identifiers': {(DOMAIN, entry_id + '_solar')}, 'name': source.title,
            'manufacturer': 'Smart Energy Planner', 'via_device': (DOMAIN, entry_id),
        }

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        self.source.listeners.add(self.async_write_ha_state)
        self.async_on_remove(lambda: self.source.listeners.discard(self.async_write_ha_state))

    @property
    def available(self):
        return self.source.current(dt_util.now()) is not None

    @property
    def native_value(self):
        data = self.source.current(dt_util.now())
        value = data.get(self.key) if data else None
        return None if value is None else round(value, 3)

    @property
    def extra_state_attributes(self):
        now = dt_util.now()
        data = self.source.current(now)
        if not data:
            return {}
        attrs = dict(samples=data['samples'], used_for_planning=self.source.primary,
                     weather_updated=datetime.fromtimestamp(self.source.fetched, now.tzinfo).isoformat())
        if self.key == 'factor':
            # What was learned per variable, for the weather and sun right now.
            attrs.update({name: round(value, 3) for name, value in data['factors'].items()})
            attrs['archive_hours'] = len(self.source.log.get('archive', {}))
        days = ('today', 'tomorrow', 'day_after')
        if self.key in days:
            day = now.date() + timedelta(days=days.index(self.key))
            attrs['quarters'] = [dict(start=at.isoformat(), kwh=round(value, 6))
                                 for t, value in data['quarters'].items()
                                 if (at := datetime.fromtimestamp(t, now.tzinfo)).date() == day]
        return attrs


async def _async_setup_planner_sensors(hass, entry, async_add_entities):
    coordinator: SmartEnergyPlannerCoordinator = hass.data[DOMAIN][entry.entry_id]
    planner_kind = coordinator._config.get('planner_kind', 'battery')
    entities: list[PlannerSensor] = []

    if planner_kind == PLANNER_KIND_BATTERY:
        registry = er.async_get(hass)
        old_score = registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_score")
        if old_score is not None:
            registry.async_remove(old_score)
        entities.extend(
            [
                BatteryStrategySensor(coordinator, entry),
                BatteryProfitSensor(
                    coordinator,
                    entry,
                    "battery_profit_total_eur",
                    "Battery Profit Total",
                ),
                HomeDemandSensor(coordinator, entry),
            ]
        )

    if planner_kind == PLANNER_KIND_PRICE_WINDOW:
        entities.append(CheapestPriceWindowStartSensor(coordinator, entry))
    if planner_kind == PLANNER_KIND_DEMAND:
        entities.append(DemandForecastSensor(coordinator, entry))
        from .household import HouseholdOverview
        if isinstance(entry, HouseholdOverview):
            entities.extend(OverviewSensor(coordinator, entry, *item) for item in _OVERVIEW_SENSORS)

    async_add_entities(entities)


class PlannerSensor(CoordinatorEntity[SmartEnergyPlannerCoordinator], SensorEntity):
    """Representation of a Smart Energy Planner sensor."""

    _attr_has_entity_name = True

    def __init__(
        self,
        coordinator: SmartEnergyPlannerCoordinator,
        entry: ConfigEntry,
        key: str,
        name: str,
        value_key: str,
        *,
        native_unit_of_measurement: str | None = None,
    ) -> None:
        super().__init__(coordinator)
        self._value_key = value_key
        self._entry_id = entry.entry_id
        self._attr_name = _planner_entity_name(entry, name)
        self._attr_unique_id = f"{entry.entry_id}_{key}"
        self._attr_native_unit_of_measurement = native_unit_of_measurement
        self._attr_icon = "mdi:home-lightning-bolt-outline"
        from .household import HouseholdOverview
        if isinstance(entry, HouseholdOverview):
            self._attr_name = name
            self._attr_device_info = {'identifiers': {(DOMAIN, entry.parent.entry_id)}}
        elif hasattr(entry, 'subentry_id'):
            self._attr_device_info = {
                'identifiers': {(DOMAIN, entry.entry_id)}, 'name': entry.title,
                'manufacturer': 'Smart Energy Planner', 'model': coordinator._config['planner_kind'],
                'via_device': (DOMAIN, entry.parent.entry_id),
            }

    @property
    def native_value(self):
        return getattr(self.coordinator.data, self._value_key)

    @property
    def extra_state_attributes(self) -> dict[str, str | float | int | None]:
        return {
            "planner_kind": self.coordinator.data.planner_kind,
            self._value_key: self.native_value,
            "source_status": self.coordinator.data.source_status,
            "source_errors": self.coordinator.data.source_errors,
        }


_OVERVIEW_SENSORS = (
    ('cheapest_hour', 'Goedkoopste uur vandaag', None),
    ('most_expensive_hour', 'Duurste uur vandaag', None),
    ('lowest_price', 'Laagste prijs vandaag', 'EUR/kWh'),
    ('highest_price', 'Hoogste prijs vandaag', 'EUR/kWh'),
    ('average_price', 'Gemiddelde prijs vandaag', 'EUR/kWh'),
    ('average_week_price', 'Gemiddelde prijs afgelopen zeven dagen', 'EUR/kWh'),
    ('estimated_solar_today', 'Geschatte zonneopbrengst vandaag', 'kWh'),
    ('estimated_home_demand_today', 'Geschat huisverbruik vandaag', 'kWh'),
    ('estimated_grid_remaining', 'Geschatte netafname rest van vandaag', 'kWh'),
    ('estimated_cost_remaining', 'Geschatte stroomkosten rest van vandaag', 'EUR'),
)


class OverviewSensor(PlannerSensor):
    """Publish individual metrics without coupling source availability."""

    def __init__(self, coordinator, entry, key, name, unit):
        super().__init__(coordinator, entry, key, name, key, native_unit_of_measurement=unit)
        self._attr_unique_id = f'{entry.parent.entry_id}_overview_{key}'
        if unit is None:
            self._attr_device_class = SensorDeviceClass.TIMESTAMP
        elif unit == 'kWh':
            self._attr_device_class = SensorDeviceClass.ENERGY

    @property
    def native_value(self):
        data = self.coordinator.data
        value = data.overview_metrics.get(self._value_key) if data is not None else None
        return round(value, 6) if isinstance(value, float) else value

    @property
    def available(self):
        return super().available and self.native_value is not None

    @property
    def extra_state_attributes(self):
        return None


class CheapestPriceWindowStartSensor(PlannerSensor):
    """Timestamp at which the selected price block starts (legacy entity ID)."""

    _attr_device_class = SensorDeviceClass.TIMESTAMP

    def __init__(
        self,
        coordinator: SmartEnergyPlannerCoordinator,
        entry: ConfigEntry,
    ) -> None:
        super().__init__(
            coordinator,
            entry,
            "cheapest_price_window_start",
            "Price Window Start",
            "cheapest_price_window_start",
        )
        self._attr_icon = "mdi:clock-start"

    @property
    def native_value(self) -> datetime | None:
        return _parse_datetime(self._window.get("start"))

    @property
    def extra_state_attributes(self) -> dict:
        window = self._window
        following = self._following_window
        return super().extra_state_attributes | {
            "price_window_type": getattr(self.coordinator.data, "price_window_type", None),
            "selected_price_window_start": window.get("start"),
            "end": window.get("end"),
            "average_price": window.get("average_price"),
            "duration_hours": window.get("duration_hours"),
            "next_price_window_start": following.get("start"),
            "next_price_window_end": following.get("end"),
        }

    @property
    def _following_window(self) -> dict:
        end = _parse_datetime(self._window.get("end"))
        if end is None:
            return {}
        data = self.coordinator.data
        candidates = list(getattr(data, "planned_price_peak_windows", None) or [])
        if getattr(data, "price_window_type", None) != "most_expensive":
            candidates = [getattr(data, "tomorrow_cheapest_price_window", None)]
        following = [w for w in candidates if isinstance(w, dict)
                     and (start := _parse_datetime(w.get("start"))) is not None and start >= end]
        return min(following, key=lambda w: _parse_datetime(w["start"])) if following else {}

    @property
    def _window(self) -> dict:
        value = getattr(self.coordinator.data, "selected_price_window", None)
        return value if isinstance(value, dict) else {}


class BatteryPlannerSensor(PlannerSensor):
    """Battery planner sensor with battery-only attributes."""

    # Keep forecast series available to cards and automations, but do not
    # duplicate the entire changing forecast in Recorder on every update.
    _unrecorded_attributes = frozenset(
        {
            "upcoming_energy_price_windows",
            "upcoming_export_price_windows",
            "estimated_battery_mode_windows",
            "estimated_hourly_home_demand",
            "estimated_hourly_solar_forecast",
            "planned_battery_mode_schedule",
            "planned_battery_mode_windows",
        }
    )

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)

    @property
    def extra_state_attributes(self) -> dict[str, str | float | int | None]:
        data: PlannerResult = self.coordinator.data
        return super().extra_state_attributes | {
            "current_price": data.current_price,
            "price_spread": data.price_spread,
            "next_cheap_window_start": data.next_window_start,
            "next_cheap_window_end": data.next_window_end,
            "battery_planner_engine": getattr(data, "battery_planner_engine", None),
            "battery_planner_engine_reason": getattr(data, "battery_planner_engine_reason", "disabled"),
            "battery_plan_rejection_reasons": list(getattr(data, "battery_plan_rejection_reasons", ())),
            "battery_soc_percent": getattr(data, "battery_soc_percent", None),
            "battery_total_energy_kwh": getattr(data, "battery_total_energy_kwh", 0.0),
            "battery_energy_available_kwh": getattr(data, "battery_energy_available_kwh", 0.0),
            "battery_remaining_capacity_kwh": getattr(data, "battery_remaining_capacity_kwh", 0.0),
            "next_charge_opportunity_start": getattr(data, "next_charge_opportunity_start", None),
            "next_charge_window_start": getattr(data, "next_charge_window_start", None),
            "next_charge_window_end": getattr(data, "next_charge_window_end", None),
            "next_charge_window_hours": getattr(data, "next_charge_window_hours", 0.0),
            "following_charge_window_start": getattr(data, "following_charge_window_start", None),
            "following_charge_window_end": getattr(data, "following_charge_window_end", None),
            "following_charge_window_hours": getattr(data, "following_charge_window_hours", 0.0),
            "next_discharge_window_start": getattr(data, "next_discharge_window_start", None),
            "next_discharge_window_end": getattr(data, "next_discharge_window_end", None),
            "next_discharge_window_hours": getattr(data, "next_discharge_window_hours", 0.0),
            "next_idle_window_start": getattr(data, "next_idle_window_start", None),
            "current_relevant_battery_window_start": getattr(
                data, "current_relevant_battery_window_start", None
            ),
            "current_relevant_battery_window_end": getattr(data, "current_relevant_battery_window_end", None),
            "current_relevant_battery_window_mode": getattr(data, "current_relevant_battery_window_mode", None),
            "current_relevant_battery_window_expected_demand_kwh": getattr(
                data, "current_relevant_battery_window_expected_demand_kwh", 0.0
            ),
            "current_relevant_battery_window_expected_solar_kwh": getattr(
                data, "current_relevant_battery_window_expected_solar_kwh", 0.0
            ),
            "battery_charge_cycle_active": getattr(data, "battery_charge_cycle_active", False),
            "battery_discharge_cycle_active": getattr(data, "battery_discharge_cycle_active", False),
            "home_demand_until_next_charge_kwh": getattr(data, "home_demand_until_next_charge_kwh", 0.0),
            "battery_reserved_energy_kwh": getattr(data, "battery_reserved_energy_kwh", 0.0),
            "battery_no_charge_min_soc_percent": getattr(data, "battery_no_charge_min_soc_percent", 20.0),
            "battery_no_charge_reserve_active": getattr(data, "battery_no_charge_reserve_active", False),
            "battery_energy_available_for_discharge_kwh": getattr(
                data, "battery_energy_available_for_discharge_kwh", 0.0
            ),
            "battery_exportable_energy_kwh": getattr(data, "battery_exportable_energy_kwh", 0.0),
            "battery_room_needed_for_solar_kwh": getattr(data, "battery_room_needed_for_solar_kwh", 0.0),
            "battery_charge_hours_needed_total": getattr(data, "battery_charge_hours_needed_total", 0.0),
            "battery_full_discharge_hours": getattr(data, "battery_full_discharge_hours", 0.0),
            "next_high_price_window_start": getattr(data, "next_high_price_window_start", None),
            "next_high_price_window_price": getattr(data, "next_high_price_window_price", None),
            "battery_min_profit_per_kwh": data.battery_min_profit_per_kwh,
            "upcoming_energy_price_windows": getattr(data, "upcoming_energy_price_windows", []),
            "current_export_price": getattr(data, "current_export_price", None),
            "upcoming_export_price_windows": getattr(data, "upcoming_export_price_windows", None) or [],
            "estimated_battery_mode_windows": getattr(data, "estimated_battery_mode_windows", None) or [],
            "estimated_hourly_home_demand": _hourly_demand(getattr(data, "estimated_hourly_home_demand", [])),
            "estimated_hourly_solar_forecast": getattr(data, "estimated_hourly_solar_forecast", []),
            "planned_battery_mode_schedule": getattr(data, "planned_battery_mode_schedule", []),
            "planned_battery_mode_windows": getattr(data, "planned_battery_mode_windows", []),
            "price_resolution": data.price_resolution,
            "rationale": data.rationale,
        }


class HomeDemandSensor(PlannerSensor):
    """Sensor exposing estimated total and hourly home demand for diagnostics."""

    _unrecorded_attributes = frozenset({"estimated_hourly_home_demand"})

    @property
    def available(self):
        return (getattr(self.coordinator, 'last_update_success', True)
                and self.coordinator.data.status != 'waiting_for_demand_forecast')

    def __init__(
        self,
        coordinator: SmartEnergyPlannerCoordinator,
        entry: ConfigEntry,
    ) -> None:
        super().__init__(
            coordinator,
            entry,
            "estimated_home_demand_today",
            "Estimated Home Demand Today",
            "estimated_total_home_demand_kwh",
            native_unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
        )

    @property
    def extra_state_attributes(self) -> dict:
        data = self.coordinator.data
        today = dt_util.now().date()
        return {
            "estimated_total_home_demand_kwh": self.native_value,
            "forecast_date": today.isoformat(),
            "estimated_hourly_home_demand": [w for w in _hourly_demand(data.estimated_hourly_home_demand)
                if datetime.fromisoformat(w['start']).date() == today],
            "source_status": {k: v for k, v in data.source_status.items()
                              if k in ("total_energy_sensor", "demand_forecast_sensor")},
            "source_errors": [error for error in data.source_errors
                              if str(error).startswith(("total_energy_sensor:", "demand_forecast_sensor:"))],
        }


class DemandForecastSensor(PlannerSensor):
    """Full-horizon, versioned demand input for a separately configured battery."""

    _unrecorded_attributes = frozenset({'estimated_hourly_home_demand', 'demand_components',
                                        'demand_forecast_intervals'})

    def __init__(self, coordinator, entry):
        super().__init__(coordinator, entry, 'demand_forecast', 'Forecast',
                         'estimated_total_home_demand_kwh', native_unit_of_measurement='kWh')

    @property
    def available(self):
        return (getattr(self.coordinator, 'last_update_success', True)
                and self.coordinator.data is not None)

    @property
    def native_value(self):
        # Unknown keeps diagnostics visible in HA; never publish pending zero
        # or an old forecast as a usable prediction.
        data = self.coordinator.data
        if not self.available or data.status not in ('ready', 'ready_with_warnings'):
            return None
        return data.estimated_total_home_demand_kwh

    @property
    def extra_state_attributes(self):
        data = self.coordinator.data
        ready = data.status in ('ready', 'ready_with_warnings')
        intervals = data.estimated_hourly_home_demand if ready else []
        return dict(status=data.status, forecast_version=1,
                    forecast_generated_at=data.forecast_generated_at if ready else None,
                    estimated_hourly_home_demand=_hourly_demand(intervals),
                    demand_forecast_intervals=intervals,
                    demand_components={key: _hourly_demand(rows)
                                       for key, rows in data.demand_components.items()} if ready else {},
                    demand_accuracy=getattr(data, 'demand_accuracy', None) if ready else {},
                    demand_weather_sources=getattr(data, 'demand_weather_sources', None),
                    source_entities={
                        'total_energy_sensor': _configured_source_entity(self.coordinator, 'total_energy_sensor'),
                    },
                    source_status=data.source_status, source_errors=data.source_errors)


def _configured_source_entity(coordinator, key):
    value = getattr(coordinator, '_config', {}).get(key)
    return value.get('entity_id') if isinstance(value, dict) else value


class BatteryStrategySensor(BatteryPlannerSensor):
    """Battery strategy sensor with ENUM device class for automation state picker."""

    _attr_device_class = "enum"
    _attr_options = _BATTERY_STRATEGY_OPTIONS

    @property
    def extra_state_attributes(self):
        resumed = self._resumed_command()
        if resumed is not None:
            return {"status": "resuming_after_restart", "resumed_until": resumed.until.isoformat(),
                    "planned_battery_mode_windows": [], "planned_battery_mode_schedule": []}
        if not getattr(self.coordinator, "last_update_success", True) or not self.available:
            return {"status": "refresh_failed", "planned_battery_mode_windows": [], "planned_battery_mode_schedule": []}
        if self._command_revoked():
            return {"status": self._stop_status, "planned_battery_mode_windows": [],
                    "planned_battery_mode_schedule": [dict(at=self._stopped_at, mode="accu_uit")]}
        keys = ('price_sensor', 'export_price_sensor', 'solcast_today_sensor',
                'solcast_tomorrow_sensor', 'solar_energy_sensor', 'total_energy_sensor', 'demand_forecast_sensor',
                'battery_soc_sensor')
        sources = {key: value for key in keys
                   if (value := _configured_source_entity(self.coordinator, key))}
        if getattr(self.coordinator, '_config', {}).get('solar_subentry_id'):
            sources.pop('solcast_today_sensor', None)
            sources.pop('solcast_tomorrow_sensor', None)
        attributes = super().extra_state_attributes | {
            'status': getattr(self.coordinator.data, 'status', None),
            'source_entities': sources,
        }
        source = sources.get('demand_forecast_sensor')
        hass = getattr(self.coordinator, 'hass', None)
        state = hass.states.get(source) if source and hass else None
        if source:
            details = state.attributes if state else {}
            attributes['demand_forecast_source'] = {
                'entity_id': source, 'state': state.state if state else 'missing',
                'status': details.get('status'),
                'forecast_generated_at': details.get('forecast_generated_at'),
                'source_status': details.get('source_status', {}),
                'source_errors': details.get('source_errors', []),
            }
        return attributes

    def __init__(
        self,
        coordinator: SmartEnergyPlannerCoordinator,
        entry: ConfigEntry,
    ) -> None:
        super().__init__(coordinator, entry, "battery_strategy", "Battery Strategy", "battery_strategy")
        self._boundary_unsub: Callable[[], None] | None = None
        self._boundary_generation = 0
        self._revoked_plan = None
        self._stopped_at = None
        self._resumed: ResumedCommand | None = None
        self._command_store = None
        self._saved_command = None

    async def async_added_to_hass(self) -> None:
        # Before the first published state, which already drives the inverter.
        await self._load_last_command()
        await super().async_added_to_hass()
        self.async_on_remove(self._cancel_boundary)
        source = _configured_source_entity(self.coordinator, 'battery_soc_sensor')
        if isinstance(source, str) and source:
            from homeassistant.helpers.event import async_track_state_change_event
            self.async_on_remove(async_track_state_change_event(self.hass, [source], self._soc_changed))
        self._schedule_boundary()
        self._remember_command()

    async def _load_last_command(self) -> None:
        try:
            from homeassistant.helpers.storage import Store
            store = Store(self.hass, 1, f"{DOMAIN}.last_command.{self._entry_id}")
            self._saved_command = await store.async_load()
            self._command_store = store
        except Exception:  # Storage trouble must not take the battery sensor down.
            _LOGGER.warning("Last battery command could not be read", exc_info=True)
            return
        self._resumed = ResumedCommand.restore(
            self._saved_command, dt_util.now().astimezone(timezone.utc), _BATTERY_STRATEGY_OPTIONS)

    def _resumed_command(self) -> ResumedCommand | None:
        """Return the pre-restart command until the first real plan arrives."""
        resumed = self._resumed
        if resumed is None:
            return None
        if getattr(self.coordinator, "last_update_success", True) and not is_pending(self.coordinator.data):
            self._resumed = None
            return None
        source = _configured_source_entity(self.coordinator, 'battery_soc_sensor')
        state = self.hass.states.get(source) if isinstance(source, str) and source else None
        if not resumed.allows(state, dt_util.now().astimezone(timezone.utc)):
            _LOGGER.warning("Battery command %s from before the restart ended without a new plan", resumed.mode)
            self._resumed = None
        return self._resumed

    @callback
    def _remember_command(self) -> None:
        """Store the published command, except while resuming or shutting down."""
        if (self._command_store is None or not self.available or self._resumed_command() is not None
                or self.hass.is_stopping):
            return
        record = command_record(self.native_value, self.coordinator.data, dt_util.now().astimezone(timezone.utc))
        if record != self._saved_command:
            self._saved_command = record
            self._command_store.async_delay_save(lambda: record, 1)

    @callback
    def _soc_changed(self, event) -> None:
        # Invalidate an older standby level even between commands or before
        # a debounced replan. The next accepted observation replaces it.
        state = event.data.get('new_state')
        source = _configured_source_entity(self.coordinator, 'battery_soc_sensor')
        if isinstance(source, str) and source:
            self.coordinator.revoke_standby_soc(source, state)
        if self._resumed is not None and self._resumed_command() is None:
            self._schedule_boundary()
            self.async_write_ha_state()
            self._remember_command()
        if self.available and self._revoked_plan is not self.coordinator.data:
            if self._stop_at_limit(state):
                self._cancel_boundary()
                self.async_write_ha_state()
                self._remember_command()

    def _stop_at_limit(self, state) -> bool:
        data = self.coordinator.data
        now = dt_util.now().astimezone(timezone.utc)
        first = next((mode for _, end, mode in self._authorized_windows() if end > now), None)
        charging = first in ('laden_van_net', 'laden_met_zonne_energie')
        if not charging and first not in ('ontladen', 'ontladen_naar_net'):
            return False
        source = _configured_source_entity(self.coordinator, 'battery_soc_sensor')
        standby = self.coordinator.standby_soc(source, state, now) if isinstance(source, str) else None
        try:
            if standby is not None and standby == data.battery_soc_percent:
                # A sleeping inverter need not confirm a still-valid command.
                readings = (standby, standby)
            elif state and not state.attributes.get('restored'):
                readings = (float(state.state), float(data.battery_soc_percent))
            else:
                readings = ()
            if readings:
                floor = max(float(getattr(data, key, 0) or 0) for key in (
                    'battery_min_soc_percent', 'battery_no_charge_min_soc_percent'))
                if (all(0 <= v < 100 for v in readings) if charging
                        else all(floor < v <= 100 for v in readings)):
                    return False
        except (ValueError, TypeError):
            pass  # An invalid SOC cannot authorize a command.
        if isinstance(source, str) and source:
            self.coordinator.revoke_standby_soc(source, state)
        self._stop_status = 'battery_charge_stopped' if charging else 'battery_discharge_stopped'
        self._revoked_plan = data
        self._stopped_at = now.isoformat()
        return True

    def _command_revoked(self) -> bool:
        if not self.available:
            return False
        if self._revoked_plan is self.coordinator.data:
            return True
        source = _configured_source_entity(self.coordinator, 'battery_soc_sensor')
        if isinstance(source, str) and source and getattr(self, 'hass', None):
            return self._stop_at_limit(self.hass.states.get(source))
        return False

    @callback
    def _cancel_boundary(self) -> None:
        self._boundary_generation += 1
        if self._boundary_unsub is not None:
            self._boundary_unsub()
            self._boundary_unsub = None

    @property
    def available(self):
        # An unavailable state would leave the last inverter command active.
        return self.coordinator.data is not None

    def _execution_windows(self) -> Iterator[tuple[datetime, datetime, str]]:
        if not self._command_revoked():
            yield from self._authorized_windows()

    def _authorized_windows(self) -> Iterator[tuple[datetime, datetime, str]]:
        """Yield only executable, known-price commands, not the graph forecast."""
        data = self.coordinator.data
        if not getattr(self.coordinator, "last_update_success", True) or getattr(data, "battery_soc_percent", None) is None:
            return
        for window in data.planned_battery_mode_windows:
            mode = window.get("mode")
            if not isinstance(mode, str) or mode == "accu_uit" or mode not in _BATTERY_STRATEGY_OPTIONS:
                continue
            start = _parse_datetime(window.get("start"))
            end = _parse_datetime(window.get("end"))
            if getattr(data, "battery_planner_engine", None) == "dispatch_v3":
                expiry = _parse_datetime(window.get("execute_until"))
                if expiry is None or end is None:
                    continue
                end = min(end, expiry)
            if start is None or end is None:
                continue
            start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
            if start < end:
                yield start, end, mode

    def _next_preview_start(self, now: datetime) -> datetime | None:
        """Reassess a new forecast action on time; never use it as a command."""
        data = self.coordinator.data
        if (getattr(data, "battery_planner_engine", None) != "dispatch_v3"
                or not self.coordinator.last_update_success or self._command_revoked()):
            return None
        recheck = None
        if (getattr(data, "battery_planner_engine_reason", None) == "battery_home_settling"
                and data.planned_battery_mode_windows):
            at = _parse_datetime(data.planned_battery_mode_windows[0].get("recheck_at"))
            if at and at > now:
                recheck = at.astimezone(timezone.utc)
        previous = None
        for window in data.planned_battery_mode_windows:
            mode = window.get("mode")
            new_action = mode != previous
            previous = mode
            if (not new_action or not isinstance(mode, str) or mode == "accu_uit"
                    or mode not in _BATTERY_STRATEGY_OPTIONS):
                continue
            start = _parse_datetime(window.get("start"))
            end = _parse_datetime(window.get("end"))
            if (start and end and now < start < end
                    and _parse_datetime(window.get("execute_until")) == start):
                start = start.astimezone(timezone.utc)
                return min(start, recheck) if recheck else start
        return recheck

    @callback
    def _schedule_boundary(self, now: datetime | None = None) -> None:
        self._cancel_boundary()
        if not self.available:
            return
        now = now or dt_util.now().astimezone(timezone.utc)
        boundary = min(
            (at for start, end, _ in self._execution_windows() for at in (start, end) if at > now),
            default=None,
        )
        resumed = self._resumed_command()
        if resumed is not None:
            boundary = resumed.until
        preview = self._next_preview_start(now)
        if preview is not None and (boundary is None or preview < boundary):
            boundary = preview
        if boundary is None:
            return
        generation = self._boundary_generation

        @callback
        def boundary_reached(_now: datetime) -> None:
            if generation != self._boundary_generation:
                return
            self._boundary_unsub = None
            # A delayed execution timer can also cross the next preview.
            reached = dt_util.now().astimezone(timezone.utc)
            self._schedule_boundary(reached)
            self.async_write_ha_state()
            self._remember_command()
            if (preview is not None and preview <= reached and self.available
                    and self.coordinator.last_update_success and not self._command_revoked()):
                self.hass.async_create_task(self.coordinator.async_request_refresh())

        self._boundary_unsub = async_track_point_in_time(self.hass, boundary_reached, boundary)

    @callback
    def _handle_coordinator_update(self) -> None:
        self._schedule_boundary()
        super()._handle_coordinator_update()
        self._remember_command()

    @property
    def native_value(self):
        resumed = self._resumed_command()
        if resumed is not None:
            return resumed.mode
        now = dt_util.now().astimezone(timezone.utc)
        mode = next(
            (mode for start, end, mode in self._execution_windows() if start <= now < end),
            "accu_uit",
        )
        if mode != "laden_van_net":
            return mode

        data: PlannerResult = self.coordinator.data
        usable_energy_kwh = getattr(data, "battery_energy_available_kwh", 0.0)
        usable_capacity_kwh = max(
            0.0,
            getattr(data, "battery_total_energy_kwh", 0.0)
            + getattr(data, "battery_remaining_capacity_kwh", 0.0)
            - (getattr(data, "battery_total_energy_kwh", 0.0) - usable_energy_kwh),
        )
        return normalize_full_battery_charge_mode(
            mode=mode,
            usable_energy_kwh=usable_energy_kwh,
            usable_capacity_kwh=usable_capacity_kwh,
        )


class BatteryProfitSensor(PlannerSensor):
    """Cumulative realized battery profit sensor."""

    _attr_device_class = SensorDeviceClass.MONETARY

    def __init__(
        self,
        coordinator: SmartEnergyPlannerCoordinator,
        entry: ConfigEntry,
        key: str,
        name: str,
    ) -> None:
        super().__init__(
            coordinator,
            entry,
            key,
            name,
            value_key="score",
            native_unit_of_measurement="EUR",
        )
        self._attr_icon = "mdi:cash-multiple"

    @property
    def native_value(self):
        runtime_state = self.coordinator.hass.data.get(RUNTIME_STATE, {}).get(self._entry_id, {})
        value = runtime_state.get("battery_profit_total_eur", 0.0)
        try:
            return round(float(value), 4)
        except (TypeError, ValueError):
            return 0.0

    @property
    def extra_state_attributes(self) -> dict[str, str | float | int | None]:
        runtime_state = self.coordinator.hass.data.get(RUNTIME_STATE, {}).get(self._entry_id, {})
        tracked_energy = runtime_state.get("battery_profit_tracked_energy_kwh", 0.0)
        cost_basis = runtime_state.get("battery_profit_cost_basis_eur", 0.0)
        average_cost = None
        try:
            tracked_energy_float = float(tracked_energy)
            cost_basis_float = float(cost_basis)
            if tracked_energy_float > 0:
                average_cost = round(cost_basis_float / tracked_energy_float, 4)
        except (TypeError, ValueError, ZeroDivisionError):
            average_cost = None
        return super().extra_state_attributes | {
            "tracked_battery_energy_kwh": tracked_energy,
            "tracked_cost_basis_eur": cost_basis,
            "tracked_average_cost_per_kwh": average_cost,
            "last_tracked_battery_energy_kwh": runtime_state.get("battery_profit_last_energy_kwh"),
            "last_profit_update": runtime_state.get("battery_profit_last_updated"),
        }
