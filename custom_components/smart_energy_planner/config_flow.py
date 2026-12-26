"""Config flow for Smart Energy Planner."""

from __future__ import annotations

from typing import Any
import math
import re
from uuid import uuid4

import voluptuous as vol

from homeassistant.components.sensor import SensorDeviceClass
from homeassistant.config_entries import ConfigFlow, ConfigFlowResult, ConfigSubentryFlow, OptionsFlow
from homeassistant.const import UnitOfEnergy
from homeassistant.core import HomeAssistant
from homeassistant.helpers import selector
from .const import (PLANNER_KIND_DEMAND, CONF_DEMAND_DEVICES, CONF_DEMAND_ENERGY_SENSORS,
                    CONF_DEMAND_FORECAST_SENSOR)
from .const import (PLANNER_KIND_HOUSEHOLD, SHARED_SOURCE_KEYS,
                    CONF_SOLAR_ENERGY_SENSOR, CONF_WEATHER_ENTITY, CONF_TEMPERATURE_HISTORY_SENSOR, LEGACY_DC_KEYS, RETIRED_CONFIG_KEYS)
from .solar_source import reference as solcast_reference
from .household import (adoption_conflicts, child_data, is_self_forecast, legacy_available, merged_data,
                        PRICE_WINDOW_MEMBERS, SOLAR_MIGRATED, price_window_members, price_window_source_retired,
                        CONF_HOME_CONSUMPTION_ENERGY_SENSOR, DEMAND_SETTINGS, household_overview, solar_device)


def _build_household_schema(hass, data=None):
    fields = {}
    for marker, value in _build_battery_schema(hass, data).schema.items():
        key = marker.schema
        if key == CONF_TOTAL_ENERGY_SENSOR or (key not in SHARED_SOURCE_KEYS and key != CONF_PLANNER_NAME):
            continue
        if key in SHARED_SOURCE_KEYS - {CONF_PRICE_SENSOR, CONF_EXPORT_PRICE_TAX_DEDUCTION, CONF_PRICE_RESOLUTION}:
            current = (data or {}).get(key)
            marker = vol.Optional(key, **({'default': current} if current else {}))
        fields[marker] = value
    weather = (data or {}).get(CONF_WEATHER_ENTITY)
    fields[vol.Optional(CONF_WEATHER_ENTITY, **({'default': weather} if weather else {}))] = selector.EntitySelector(
        selector.EntitySelectorConfig(domain='weather'))
    fields[_optional_sensor(CONF_TEMPERATURE_HISTORY_SENSOR,
                            (data or {}).get(CONF_TEMPERATURE_HISTORY_SENSOR))] = selector.EntitySelector(
        selector.EntitySelectorConfig(domain='sensor', device_class='temperature'))
    data = data or {}
    meter = data.get(CONF_HOME_CONSUMPTION_ENERGY_SENSOR)
    fields[_optional_sensor(CONF_HOME_CONSUMPTION_ENERGY_SENSOR, meter)] = (
        _demand_meter_selector(hass, current=[meter] if meter else []))
    meters = data.get(CONF_DEMAND_ENERGY_SENSORS) or []
    fields[vol.Optional(CONF_DEMAND_ENERGY_SENSORS, default=meters)] = (
        _demand_meter_selector(hass, multiple=True, current=meters))
    for key, default, field in (
        (CONF_PRICE_WINDOW_DURATION_HOURS, 5, selector.NumberSelector(selector.NumberSelectorConfig(
            min=1, max=24, step=1, mode=selector.NumberSelectorMode.BOX))),
        (CONF_PRICE_WINDOW_WHOLE_HOUR_START, True, selector.BooleanSelector()),
    ):
        fields[vol.Optional(key, default=data.get(key, default))] = field
    return vol.Schema(fields)


from .const import (
    CONF_PRICE_PEAK_MIN_DURATION_MINUTES, DEFAULT_PRICE_PEAK_MIN_DURATION_MINUTES,
    CONF_PRICE_PEAK_MIN_GAP_HOURS,
    DEFAULT_PRICE_PEAK_MIN_GAP_HOURS,
    CONF_PRICE_PEAK_MIN_PROMINENCE_PERCENT,
    DEFAULT_PRICE_PEAK_MIN_PROMINENCE_PERCENT,
    CONF_BATTERY_CAPACITY_KWH,
    CONF_BATTERY_MAX_CHARGE_KW,
    CONF_BATTERY_MAX_DISCHARGE_KW,
    CONF_BATTERY_MIN_SOC_PERCENT,
    CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT,
    CONF_BATTERY_MIN_PROFIT_PER_KWH,
    CONF_BATTERY_RESERVE_DAY_PREMIUM_PERCENT,
    DEFAULT_BATTERY_RESERVE_DAY_PREMIUM_PERCENT,
    CONF_BATTERY_SOC_SENSOR,
    CONF_BATTERY_APX_CONTROL,
    battery_control_limits,
    CONF_BATTERY_DISCHARGE_POWER_SENSOR,
    CONF_BATTERY_DISCHARGED_ENERGY_SENSOR,
    CONF_EXPORT_PRICE_SENSOR,
    CONF_EXPORT_PRICE_TAX_DEDUCTION,
    DEFAULT_EXPORT_PRICE_TAX_DEDUCTION,
    CONF_PLANNER_NAME,
    CONF_PLANNER_KIND,
    CONF_PRICE_SENSOR,
    CONF_PRICE_RESOLUTION,
    CONF_PRICE_WINDOW_TYPE,
    CONF_PRICE_WINDOW_DURATION_HOURS,
    CONF_PRICE_WINDOW_WHOLE_HOUR_START,
    CONF_SOLCAST_TODAY_SENSOR,
    CONF_SOLCAST_TOMORROW_SENSOR,
    CONF_TOTAL_ENERGY_SENSOR,
    DEFAULT_BATTERY_CAPACITY_KWH,
    DEFAULT_BATTERY_MAX_CHARGE_KW,
    DEFAULT_BATTERY_MAX_DISCHARGE_KW,
    DEFAULT_BATTERY_MIN_SOC_PERCENT,
    DEFAULT_BATTERY_MIN_PROFIT_PER_KWH,
    DEFAULT_NAME,
    DEFAULT_PLANNER_KIND,
    DEFAULT_PRICE_RESOLUTION,
    DEFAULT_PRICE_WINDOW_TYPE,
    DEFAULT_PRICE_WINDOW_DURATION_HOURS,
    DEFAULT_PRICE_WINDOW_WHOLE_HOUR_START,
    DOMAIN,
    PLANNER_KIND_BATTERY,
    PLANNER_KIND_PRICE_WINDOW,
    PRICE_RESOLUTION_HOURLY,
    PRICE_RESOLUTION_QUARTER_HOURLY,
    PRICE_WINDOW_TYPE_CHEAPEST,
    PRICE_WINDOW_TYPE_MOST_EXPENSIVE,
)


def _sensor_options(hass: HomeAssistant) -> list[Any]:
    """Return all sensor states."""
    return list(hass.states.async_all("sensor"))


def _filter_price_sensors(hass: HomeAssistant) -> list[str]:
    """Return Nord Pool compatible price sensors."""
    return [
        state.entity_id
        for state in _sensor_options(hass)
        if state.attributes.get("raw_today")
    ]


def _filter_solcast_sensors(hass: HomeAssistant) -> list[str]:
    """Planning can distribute a daily estimate; comparison needs actual rows."""
    def usable(state):
        if state.state in ('unknown', 'unavailable', ''):
            return False
        estimate = state.attributes.get('estimate')
        if estimate is not None and not isinstance(estimate, bool):
            try:
                value = float(estimate)
            except (TypeError, ValueError, OverflowError):
                pass
            else:
                if math.isfinite(value) and value >= 0:
                    return True
        return bool(solcast_reference(state))

    return [state.entity_id for state in _sensor_options(hass) if usable(state)]


def _solcast_selector(candidates, current):
    if candidates or current:
        return _entity_selector(candidates, current_value=current)
    # Empty entity filters would open the picker to every sensor.
    return selector.SelectSelector(selector.SelectSelectorConfig(options=[], custom_value=False))



def _filter_energy_sensors(hass: HomeAssistant) -> list[str]:
    """Return likely cumulative energy sensors."""
    return [
        state.entity_id
        for state in _sensor_options(hass)
        if state.attributes.get("device_class")
        in (SensorDeviceClass.ENERGY, SensorDeviceClass.ENERGY.value)
        or state.attributes.get("unit_of_measurement") == UnitOfEnergy.KILO_WATT_HOUR
    ]


def _filter_battery_soc_sensors(hass: HomeAssistant) -> list[str]:
    """Return likely battery state-of-charge percentage sensors."""
    return [
        state.entity_id
        for state in _sensor_options(hass)
        if state.attributes.get("device_class")
        in (SensorDeviceClass.BATTERY, SensorDeviceClass.BATTERY.value)
        or state.attributes.get("unit_of_measurement") == "%"
    ]


def _entity_selector(
    include_entities: list[str],
    *,
    current_value: str | None,
    domain: str | None = "sensor",
) -> selector.EntitySelector:
    """Build an entity selector and keep the current entity selectable."""
    include_entities = list(dict.fromkeys(include_entities))
    if current_value and current_value not in include_entities:
        include_entities = [*include_entities, current_value]

    config: dict[str, Any] = {}
    if domain:
        config["domain"] = domain
    if include_entities:
        config["include_entities"] = include_entities

    return selector.EntitySelector(selector.EntitySelectorConfig(**config))


def _base_defaults(user_input: dict[str, Any] | None) -> dict[str, Any]:
    return _normalize_selector_values(user_input or {})


def _normalize_selector_value(value: Any) -> Any:
    if isinstance(value, dict) and "entity_id" in value:
        return value["entity_id"]
    return value


def _normalize_selector_values(data: dict[str, Any]) -> dict[str, Any]:
    return {
        key: _normalize_selector_value(value)
        for key, value in data.items()
    }


def _merge_options_data(
    existing: dict[str, Any],
    user_input: dict[str, Any],
    *,
    planner_kind: str,
) -> dict[str, Any]:
    """Preserve existing option values that Home Assistant did not resubmit."""

    retired = RETIRED_CONFIG_KEYS
    if CONF_BATTERY_APX_CONTROL in user_input:
        retired = retired.union(LEGACY_DC_KEYS)
    return {
        **{k: v for k, v in existing.items() if k not in retired},
        **user_input,
        CONF_PLANNER_KIND: planner_kind,
    }



def _optional_sensor(key, current):
    # Suggest the stored selection without reinstating it when the picker is cleared.
    return vol.Optional(key, description={'suggested_value': current} if current else {})


def _build_battery_schema(hass: HomeAssistant, user_input: dict[str, Any] | None = None) -> vol.Schema:
    """Build the battery planner schema."""
    user_input = _base_defaults(user_input)
    solcast = _filter_solcast_sensors(hass)
    return vol.Schema(
        {
            vol.Required(
                CONF_PLANNER_NAME,
                default=user_input.get(CONF_PLANNER_NAME, f"{DEFAULT_NAME} Battery"),
            ): selector.TextSelector(),
            vol.Required(
                CONF_PRICE_SENSOR, default=user_input.get(CONF_PRICE_SENSOR)
            ): _entity_selector(_filter_price_sensors(hass), current_value=user_input.get(CONF_PRICE_SENSOR)),
            vol.Optional(
                CONF_EXPORT_PRICE_SENSOR,
                default=user_input.get(CONF_EXPORT_PRICE_SENSOR),
            ): _entity_selector(
                _filter_price_sensors(hass),
                current_value=user_input.get(CONF_EXPORT_PRICE_SENSOR),
            ),
            vol.Optional(
                CONF_EXPORT_PRICE_TAX_DEDUCTION,
                default=user_input.get(CONF_EXPORT_PRICE_TAX_DEDUCTION, DEFAULT_EXPORT_PRICE_TAX_DEDUCTION),
            ): selector.NumberSelector(
                # HA rejects numeric steps below 0.001; allow precise tax values.
                selector.NumberSelectorConfig(min=0, max=1, step="any", mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_SOLCAST_TODAY_SENSOR, default=user_input.get(CONF_SOLCAST_TODAY_SENSOR)
            ): _solcast_selector(solcast, user_input.get(CONF_SOLCAST_TODAY_SENSOR)),
            _optional_sensor(CONF_SOLCAST_TOMORROW_SENSOR, user_input.get(CONF_SOLCAST_TOMORROW_SENSOR)):
                _solcast_selector(solcast, user_input.get(CONF_SOLCAST_TOMORROW_SENSOR)),
            vol.Optional(
                CONF_TOTAL_ENERGY_SENSOR, default=user_input.get(CONF_TOTAL_ENERGY_SENSOR)
            ): _entity_selector(
                _filter_energy_sensors(hass), current_value=user_input.get(CONF_TOTAL_ENERGY_SENSOR)
            ),
            vol.Optional(CONF_DEMAND_FORECAST_SENSOR,
                         default=user_input.get(CONF_DEMAND_FORECAST_SENSOR)): _entity_selector(
                [s.entity_id for s in _sensor_options(hass) if s.attributes.get('forecast_version') == 1],
                current_value=user_input.get(CONF_DEMAND_FORECAST_SENSOR)),
            vol.Required(
                CONF_BATTERY_SOC_SENSOR, default=user_input.get(CONF_BATTERY_SOC_SENSOR)
            ): _entity_selector(
                _filter_battery_soc_sensors(hass), current_value=user_input.get(CONF_BATTERY_SOC_SENSOR)
            ),
            vol.Optional(
                CONF_BATTERY_DISCHARGE_POWER_SENSOR,
                **({'default': user_input[CONF_BATTERY_DISCHARGE_POWER_SENSOR]} if user_input.get(CONF_BATTERY_DISCHARGE_POWER_SENSOR) else {}),
            ): selector.EntitySelector(selector.EntitySelectorConfig(domain='sensor')),
            vol.Optional(
                CONF_BATTERY_DISCHARGED_ENERGY_SENSOR,
                **({'default': user_input[CONF_BATTERY_DISCHARGED_ENERGY_SENSOR]} if user_input.get(CONF_BATTERY_DISCHARGED_ENERGY_SENSOR) else {}),
            ): selector.EntitySelector(selector.EntitySelectorConfig(domain='sensor')),
            vol.Required(
                CONF_BATTERY_APX_CONTROL, default=bool(battery_control_limits(user_input)),
            ): selector.BooleanSelector(),
            vol.Required(
                CONF_PRICE_RESOLUTION,
                default=user_input.get(CONF_PRICE_RESOLUTION, DEFAULT_PRICE_RESOLUTION),
            ): selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=[
                        selector.SelectOptionDict(value=PRICE_RESOLUTION_HOURLY, label="Hourly contract"),
                        selector.SelectOptionDict(
                            value=PRICE_RESOLUTION_QUARTER_HOURLY, label="Quarter-hour contract"
                        ),
                    ],
                    mode=selector.SelectSelectorMode.DROPDOWN,
                )
            ),
            vol.Required(
                CONF_BATTERY_CAPACITY_KWH,
                default=user_input.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=100, step=0.1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_BATTERY_MIN_SOC_PERCENT,
                default=user_input.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=100, step=1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT,
                default=user_input.get(
                    CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT,
                    user_input.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT),
                ),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=100, step=1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_BATTERY_RESERVE_DAY_PREMIUM_PERCENT,
                default=user_input.get(CONF_BATTERY_RESERVE_DAY_PREMIUM_PERCENT,
                                       DEFAULT_BATTERY_RESERVE_DAY_PREMIUM_PERCENT),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=1000, step=1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_BATTERY_MIN_PROFIT_PER_KWH,
                default=user_input.get(
                    CONF_BATTERY_MIN_PROFIT_PER_KWH, DEFAULT_BATTERY_MIN_PROFIT_PER_KWH
                ),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=1, step=0.01, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_BATTERY_MAX_CHARGE_KW,
                default=user_input.get(CONF_BATTERY_MAX_CHARGE_KW, DEFAULT_BATTERY_MAX_CHARGE_KW),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=50, step=0.1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_BATTERY_MAX_DISCHARGE_KW,
                default=user_input.get(
                    CONF_BATTERY_MAX_DISCHARGE_KW, DEFAULT_BATTERY_MAX_DISCHARGE_KW
                ),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=50, step=0.1, mode=selector.NumberSelectorMode.BOX)
            ),
        }
    )


def _build_price_window_schema(hass: HomeAssistant, user_input: dict[str, Any] | None = None) -> vol.Schema:
    """Build the price window planner schema."""
    user_input = _base_defaults(user_input)
    return vol.Schema(
        {
            vol.Required(
                CONF_PLANNER_NAME,
                default=user_input.get(CONF_PLANNER_NAME, f"{DEFAULT_NAME} Price Windows"),
            ): selector.TextSelector(),
            vol.Required(
                CONF_PRICE_SENSOR, default=user_input.get(CONF_PRICE_SENSOR)
            ): _entity_selector(_filter_price_sensors(hass), current_value=user_input.get(CONF_PRICE_SENSOR)),
            vol.Required(
                CONF_PRICE_WINDOW_TYPE,
                default=user_input.get(CONF_PRICE_WINDOW_TYPE, DEFAULT_PRICE_WINDOW_TYPE),
            ): selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=[
                        selector.SelectOptionDict(value=PRICE_WINDOW_TYPE_CHEAPEST, label="Cheapest window"),
                        selector.SelectOptionDict(value=PRICE_WINDOW_TYPE_MOST_EXPENSIVE, label="Successive price peaks"),
                    ],
                    mode=selector.SelectSelectorMode.DROPDOWN,
                )
            ),
            vol.Required(
                CONF_PRICE_WINDOW_DURATION_HOURS,
                default=user_input.get(CONF_PRICE_WINDOW_DURATION_HOURS, DEFAULT_PRICE_WINDOW_DURATION_HOURS),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=1, max=24, step=1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_PRICE_PEAK_MIN_PROMINENCE_PERCENT,
                default=user_input.get(CONF_PRICE_PEAK_MIN_PROMINENCE_PERCENT, DEFAULT_PRICE_PEAK_MIN_PROMINENCE_PERCENT),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=100, step=1, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_PRICE_PEAK_MIN_DURATION_MINUTES,
                default=user_input.get(CONF_PRICE_PEAK_MIN_DURATION_MINUTES, DEFAULT_PRICE_PEAK_MIN_DURATION_MINUTES),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=1440, step=15, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_PRICE_PEAK_MIN_GAP_HOURS,
                default=user_input.get(CONF_PRICE_PEAK_MIN_GAP_HOURS, DEFAULT_PRICE_PEAK_MIN_GAP_HOURS),
            ): selector.NumberSelector(
                selector.NumberSelectorConfig(min=0.25, max=48, step=0.25, mode=selector.NumberSelectorMode.BOX)
            ),
            vol.Required(
                CONF_PRICE_WINDOW_WHOLE_HOUR_START,
                default=user_input.get(
                    CONF_PRICE_WINDOW_WHOLE_HOUR_START,
                    DEFAULT_PRICE_WINDOW_WHOLE_HOUR_START,
                ),
            ): selector.BooleanSelector(),
            vol.Required(
                CONF_PRICE_RESOLUTION,
                default=user_input.get(CONF_PRICE_RESOLUTION, DEFAULT_PRICE_RESOLUTION),
            ): selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=[
                        selector.SelectOptionDict(value=PRICE_RESOLUTION_HOURLY, label="Hourly contract"),
                        selector.SelectOptionDict(
                            value=PRICE_RESOLUTION_QUARTER_HOURLY, label="Quarter-hour contract"
                        ),
                    ],
                    mode=selector.SelectSelectorMode.DROPDOWN,
                )
            ),
        }
    )


def _schema_for_kind(
    hass: HomeAssistant,
    planner_kind: str,
    user_input: dict[str, Any] | None = None,
) -> vol.Schema:
    if planner_kind == PLANNER_KIND_BATTERY:
        return _build_battery_schema(hass, user_input)
    if planner_kind == PLANNER_KIND_PRICE_WINDOW:
        return _build_price_window_schema(hass, user_input)
    if planner_kind == PLANNER_KIND_DEMAND:
        return _build_demand_schema(hass, user_input)
    raise ValueError(f"Unsupported planner kind: {planner_kind}")


def _title_for_kind(planner_kind: str) -> str:
    if planner_kind == PLANNER_KIND_BATTERY:
        return f"{DEFAULT_NAME} Battery"
    if planner_kind == PLANNER_KIND_PRICE_WINDOW:
        return f"{DEFAULT_NAME} Price Windows"
    if planner_kind == PLANNER_KIND_DEMAND:
        return f"{DEFAULT_NAME} Consumption"
    return f"{DEFAULT_NAME} Battery"


def _build_demand_schema(hass, user_input=None):
    data = _base_defaults(user_input)
    return vol.Schema({
        vol.Required(CONF_PLANNER_NAME, default=data.get(CONF_PLANNER_NAME, 'Home Consumption')): selector.TextSelector(),
        vol.Optional(CONF_TOTAL_ENERGY_SENSOR, default=data.get(CONF_TOTAL_ENERGY_SENSOR)):
            _demand_meter_selector(hass),
        vol.Required(CONF_DEMAND_ENERGY_SENSORS, default=data.get(CONF_DEMAND_ENERGY_SENSORS, [])):
            _demand_meter_selector(hass, multiple=True),
        vol.Optional(CONF_PRICE_SENSOR, default=data.get(CONF_PRICE_SENSOR)):
            _entity_selector(_filter_price_sensors(hass), current_value=data.get(CONF_PRICE_SENSOR)),
        vol.Required(CONF_PRICE_WINDOW_DURATION_HOURS, default=data.get(CONF_PRICE_WINDOW_DURATION_HOURS, 5)):
            selector.NumberSelector(selector.NumberSelectorConfig(min=1, max=24, step=1, mode=selector.NumberSelectorMode.BOX)),
        vol.Required(CONF_PRICE_WINDOW_WHOLE_HOUR_START, default=data.get(CONF_PRICE_WINDOW_WHOLE_HOUR_START, True)):
            selector.BooleanSelector(),
    })


def _demand_meter_ids(hass):
    """Only meters with the units and counter semantics accepted by learning."""
    result = []
    for state in _sensor_options(hass):
        if (state.attributes.get('unit_of_measurement') not in ('Wh', 'kWh')
                or state.attributes.get('state_class') not in ('total', 'total_increasing')):
            continue
        try:
            if not math.isfinite(float(state.state)):
                continue
        except (TypeError, ValueError):
            continue
        result.append(state.entity_id)
    return result


# HA energy metadata describes units and aggregation, not the energy source.
# Match both the entity ID and display name, rejecting known non-production counters.
_PV_SOURCE = re.compile(r'^(pv[0-9]*|solar.*|zonne.*|zon|omvormer|inverter|opwek.*|photovoltaic.*|yield)$')
# Keep short words like "net" token-bound so SolarNet remains a valid source.
_NOT_PV_TOTAL = re.compile(
    r'^(day|hourly|weekly|monthly|yearly|annual|month|year|week|hour|'
    r'dag.*|uur|maand.*|jaar.*|forecast.*|predicted|prognose|verwacht.*|solcast|'
    r'grid|net|feedin|feed|levering|consumed|battery|accu|batterij|charge|discharge|load|self|kosten|cost)$')
_NOT_PV_COMPOUND = re.compile(
    r'today|yesterday|daily|vandaag|gisteren|etmaal|(?<!\d)24[\s_-]*(?:h|hrs?|hours?|uur)(?![a-z0-9])|'
    r'import|export|teruglever|netlevering|verbruik|consumption')


def _solar_meter_ids(hass):
    """Return available, cumulative gross PV generation meters only."""
    result = []
    for entity in _demand_meter_ids(hass):
        state = hass.states.get(entity)
        if state is None:
            continue
        attrs = state.attributes
        if (attrs.get('device_class') not in (None, 'energy') or float(state.state) < 0
                or attrs.get('last_reset') or 'last_period' in attrs or 'next_reset' in attrs):
            continue
        name = f"{entity} {attrs.get('friendly_name', '')}".lower()
        if _NOT_PV_COMPOUND.search(name):
            continue
        words = re.findall(r'[a-z0-9]+', name)
        if any(map(_PV_SOURCE.match, words)) and not any(map(_NOT_PV_TOTAL.match, words)):
            result.append(entity)
    return result


def _demand_meter_selector(hass, multiple=False, current=(), *, allowed=None):
    # A closed select also stays closed when no meters match. An empty entity
    # include_entities list otherwise permits all entities in HA.
    options = []
    meters = _demand_meter_ids(hass) if allowed is None else allowed
    for entity in dict.fromkeys([*meters, *current]):
        state = hass.states.get(entity)
        name = state.attributes.get('friendly_name', entity) if state else entity
        options.append(selector.SelectOptionDict(value=entity, label=f'{name} ({entity})'))
    return selector.SelectSelector(selector.SelectSelectorConfig(
        options=options, multiple=multiple, custom_value=False,
        mode=selector.SelectSelectorMode.DROPDOWN))


class DemandDeviceFlow:
    """Configure each selected meter with normal HA selectors, also in options."""

    async def _start_demand_devices(self, data, finish_step, household=False):
        self._demand_data = dict(data)
        self._demand_finish_step = finish_step
        self._demand_queue = list(data.get(CONF_DEMAND_ENERGY_SENSORS, []))
        self._demand_rules = []
        total = data.get(CONF_HOME_CONSUMPTION_ENERGY_SENSOR if household else CONF_TOTAL_ENERGY_SENSOR)
        if household:
            # Both overview learning and existing planner bindings use this one selection.
            self._demand_data[CONF_TOTAL_ENERGY_SENSOR] = total
        error = ('duplicate_energy_source' if total in self._demand_queue or len(set(self._demand_queue)) != len(self._demand_queue)
                 else 'no_energy_sources' if not household and not total and not self._demand_queue else None)
        selected = self._demand_queue + ([total] if total else [])
        previous = set(getattr(self, '_previous_demand_meters', [])) if household else set()
        if not error and any(entity not in _demand_meter_ids(self.hass) and entity not in previous
                             for entity in selected):
            error = 'unsupported_energy_meter'
        if error:
            if household:
                schema = _build_household_schema(self.hass, data)
            else:
                schema = self._child_schema(data) if hasattr(self, '_child_schema') else _build_demand_schema(self.hass, data)
            return self.async_show_form(step_id=finish_step, data_schema=schema, errors={'base': error})
        return await self.async_step_device()

    async def _save_demand_device(self, rule):
        rule['entity_id'] = self._demand_queue.pop(0)
        self._demand_rules.append(rule)
        return await self.async_step_device()

    async def async_step_device(self, user_input=None):
        errors = {}
        if user_input is not None:
            timing = user_input['timing']
            if timing == 'cheap' and not self._demand_data.get(CONF_PRICE_SENSOR):
                errors['base'] = 'price_sensor_required'
            elif timing == 'learned':
                return await self._save_demand_device({'timing': timing})
            else:
                self._demand_timing = timing
                return await self.async_step_device_schedule()
        if not self._demand_queue:
            self._demand_data[CONF_DEMAND_DEVICES] = self._demand_rules
            self._demand_devices_complete = True
            return await getattr(self, 'async_step_'+self._demand_finish_step)(self._demand_data)
        entity = self._demand_queue[0]
        defaults = user_input if errors else next((r for r in self._demand_data.get(CONF_DEMAND_DEVICES, [])
                                                 if r['entity_id'] == entity), {})
        schema = vol.Schema({
            vol.Required('timing', default=defaults.get('timing', 'learned')): selector.SelectSelector(
                selector.SelectSelectorConfig(options=[
                    selector.SelectOptionDict(value='learned', label='Learn clock time and weekly routine'),
                    selector.SelectOptionDict(value='fixed', label='Fixed start time'),
                    selector.SelectOptionDict(value='cheap', label='Start relative to cheapest block')],
                    mode=selector.SelectSelectorMode.DROPDOWN)),
        })
        return self.async_show_form(step_id='device', data_schema=schema, errors=errors,
                                   description_placeholders={'entity': entity})

    async def async_step_device_schedule(self, user_input=None):
        timing = self._demand_timing
        if user_input is not None:
            if timing == 'fixed':
                rule = dict(timing=timing, start_time=user_input['start_time'],
                            weekdays=[int(d) for d in user_input['weekdays']])
            else:
                rule = dict(timing=timing, offset_hours=user_input['offset_hours'],
                            shiftable_fraction=user_input.get('shiftable_fraction', 1))
            return await self._save_demand_device(rule)
        entity = self._demand_queue[0]
        defaults = next((r for r in self._demand_data.get(CONF_DEMAND_DEVICES, [])
                         if r['entity_id'] == entity), {})
        fields = {}
        if timing == 'fixed':
            fields[vol.Required('start_time', default=defaults.get('start_time', '17:30:00'))] = selector.TimeSelector()
            fields[vol.Required('weekdays', default=[str(d) for d in defaults.get('weekdays', range(7))])] = selector.SelectSelector(
                selector.SelectSelectorConfig(options=[selector.SelectOptionDict(value=str(i), label=d)
                    for i,d in enumerate(['Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday'])], multiple=True))
        else:
            fields[vol.Required('offset_hours', default=defaults.get('offset_hours', 0))] = selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=23, step=.25, mode=selector.NumberSelectorMode.BOX))
            fields[vol.Required('shiftable_fraction', default=defaults.get('shiftable_fraction', 1))] = selector.NumberSelector(
                selector.NumberSelectorConfig(min=0, max=1, step=.05, mode=selector.NumberSelectorMode.BOX))
        return self.async_show_form(step_id='device_schedule', data_schema=vol.Schema(fields),
                                   description_placeholders={'entity': entity})


class PlannerSubentryFlow(DemandDeviceFlow, ConfigSubentryFlow):
    """Add, explicitly adopt, or reconfigure a planner under its household."""

    def _solar_schema(self, data):
        fields = {vol.Required(CONF_PLANNER_NAME, default=data.get(CONF_PLANNER_NAME, 'Zonneprognose')):
                  selector.TextSelector()}
        allowed = self._solar_meters()
        meter = data.get(CONF_SOLAR_ENERGY_SENSOR)
        default = {'default': meter} if meter in allowed else {}
        fields[vol.Required(CONF_SOLAR_ENERGY_SENSOR, **default)] = _demand_meter_selector(
            self.hass, allowed=allowed)
        # Keep the unit visible even with a cached form translation.
        language = getattr(getattr(self.hass, 'config', None), 'language', 'nl')
        planes = 'dakvlakken' if language.startswith('nl') else 'roof planes'
        for key, low, high, unit in (('pv_count', 1, 8, planes), ('pv_limit', 0, 1000000, 'W')):
            fields[vol.Required(key, default=data.get(key, low))] = selector.NumberSelector(
                selector.NumberSelectorConfig(min=low, max=high, step=1, unit_of_measurement=unit,
                                              mode=selector.NumberSelectorMode.BOX))
        return vol.Schema(fields)

    def _solar_meters(self):
        meters = _solar_meter_ids(self.hass)
        offline = self._offline_meter(CONF_SOLAR_ENERGY_SENSOR)
        if offline:
            meters.append(offline)
        return meters

    def _offline_meter(self, key):
        editing = getattr(self, '_editing', None)
        meter = _normalize_selector_value(editing.data.get(key)) if editing else None
        state = self.hass.states.get(meter) if meter else None
        return meter if state is None or state.state in ('unknown', 'unavailable') else None

    def _solar_choices(self):
        choices = {}
        device = solar_device(self._get_entry())
        if device:
            choices['local:' + device.subentry_id] = device.title or 'Zonneprognose'
        for entity in _filter_solcast_sensors(self.hass):
            state = self.hass.states.get(entity)
            choices[entity] = state.attributes.get('friendly_name') or entity
        editing = getattr(self, '_editing', None)
        saved = _normalize_selector_value(editing.data.get(CONF_SOLCAST_TODAY_SENSOR)) if editing else None
        if saved and not editing.data.get('solar_subentry_id') and saved not in choices:
            state = self.hass.states.get(saved)
            if state is None or state.state in ('unknown', 'unavailable'):
                choices[saved] = saved
        return choices

    def _child_schema(self, data=None):
        if self._subentry_type in ('solar', PLANNER_KIND_BATTERY):
            data = _normalize_selector_values(data or {})
        if self._subentry_type == 'solar':
            return self._solar_schema(data)
        schema = _schema_for_kind(self.hass, self._subentry_type, data).schema
        fields = {k: v for k, v in schema.items() if k.schema not in SHARED_SOURCE_KEYS}
        if self._subentry_type != PLANNER_KIND_BATTERY:
            return vol.Schema(fields)
        choices = self._solar_choices()
        selected = data.get('solar_forecast') or data.get(CONF_SOLCAST_TODAY_SENSOR)
        if data.get('solar_subentry_id'):
            selected = 'local:' + data['solar_subentry_id']
        default = {'default': selected} if selected in choices else {}
        result = {}
        for key, value in fields.items():
            if key.schema in (CONF_SOLCAST_TODAY_SENSOR, CONF_SOLCAST_TOMORROW_SENSOR):
                continue
            result[key] = value
            if key.schema == CONF_DEMAND_FORECAST_SENSOR:
                result[vol.Required('solar_forecast', **default)] = selector.SelectSelector(
                    selector.SelectSelectorConfig(options=[selector.SelectOptionDict(value=x, label=y)
                                                           for x, y in choices.items()], custom_value=False,
                                                  mode=selector.SelectSelectorMode.DROPDOWN))
                result.update((k, v) for k, v in fields.items() if k.schema == CONF_SOLCAST_TOMORROW_SENSOR)
        return vol.Schema(result)

    async def _configure_solar(self, user_input):
        if not getattr(self, '_editing', None) and solar_device(self._get_entry()):
            return self.async_abort(reason='already_configured')
        errors = {}
        if user_input is not None:
            data = _normalize_selector_values(user_input)
            meter = data.get(CONF_SOLAR_ENERGY_SENSOR)
            if data.get('pv_count') not in range(1, 9):
                errors['base'] = 'pv_count_invalid'
            elif meter not in self._solar_meters():
                errors['base'] = 'unsupported_energy_meter'
            else:
                settings = {k: data[k] for k in (CONF_PLANNER_NAME, 'pv_count', 'pv_limit') if k in data}
                self._solar_data = {**settings, CONF_SOLAR_ENERGY_SENSOR: meter, 'pv_roofs': []}
                return await self.async_step_roof()
        return self.async_show_form(step_id='configure', data_schema=self._child_schema(user_input), errors=errors)

    async def async_step_roof(self, user_input=None):
        editing = getattr(self, '_editing', None)
        roofs = self._solar_data['pv_roofs']
        if user_input is not None:
            roofs.append(dict(user_input))
            if len(roofs) == self._solar_data['pv_count']:
                title = self._solar_data.get(CONF_PLANNER_NAME) or 'Zonneprognose'
                if editing:
                    return self.async_update_and_abort(self._get_entry(), editing, title=title, data=self._solar_data)
                if solar_device(self._get_entry()):
                    return self.async_abort(reason='already_configured')
                return self.async_create_entry(title=title, data=self._solar_data)
        previous = editing.data.get('pv_roofs', []) if editing else []
        defaults = previous[len(roofs)] if len(roofs) < len(previous) else {}
        fields = {}
        for name, low, high, default in (('panels', 1, 1000, 10), ('wp', 1, 1500, 400),
                                         ('tilt', 0, 90, 35), ('orientation', 0, 359, 180)):
            fields[vol.Required(name, default=defaults.get(name, default))] = selector.NumberSelector(
                selector.NumberSelectorConfig(min=low, max=high, step=1, mode=selector.NumberSelectorMode.BOX))
        return self.async_show_form(step_id='roof', data_schema=vol.Schema(fields),
                                    description_placeholders={'index': str(len(roofs) + 1)})

    def _legacy_choices(self):
        result = []
        for entry in self.hass.config_entries.async_entries(DOMAIN):
            if (merged_data(entry).get(CONF_PLANNER_KIND, PLANNER_KIND_BATTERY) == self._subentry_type
                    and legacy_available(self.hass, entry)):
                result.append(entry)
        return result

    async def async_step_user(self, user_input=None):
        if self._subentry_type == PLANNER_KIND_PRICE_WINDOW:
            self._price_group()
        if merged_data(self._get_entry()).get(CONF_PLANNER_KIND) != PLANNER_KIND_HOUSEHOLD:
            return self.async_abort(reason='unsupported_planner_kind')
        if self._subentry_type == 'solar':
            return await self.async_step_configure(user_input)
        if user_input is not None:
            identity = user_input.get('legacy_entry_id', 'new')
            if identity == 'new':
                return await self.async_step_configure()
            legacy = next((e for e in self._legacy_choices() if e.entry_id == identity), None)
            if legacy is None:
                return self.async_abort(reason='legacy_unavailable')
            conflicts = adoption_conflicts(self._get_entry(), legacy)
            if conflicts:
                return self.async_abort(reason='shared_source_conflict',
                    description_placeholders={'sources': ', '.join(sorted(conflicts))})
            self._legacy_id = identity
            return await self.async_step_adopt()
        choices = [selector.SelectOptionDict(value='new', label='New planner')]
        choices.extend(selector.SelectOptionDict(value=e.entry_id, label=e.title) for e in self._legacy_choices())
        return self.async_show_form(step_id='user', data_schema=vol.Schema({
            vol.Required('legacy_entry_id', default='new'): selector.SelectSelector(
                selector.SelectSelectorConfig(options=choices))}))

    async def async_step_adopt(self, user_input=None):
        legacy = self.hass.config_entries.async_get_entry(self._legacy_id)
        if legacy is None or not legacy_available(self.hass, legacy):
            return self.async_abort(reason='legacy_unavailable')
        conflicts = adoption_conflicts(self._get_entry(), legacy)
        if conflicts:
            return self.async_abort(reason='shared_source_conflict',
                description_placeholders={'sources': ', '.join(sorted(conflicts))})
        errors = {}
        home = merged_data(legacy)
        if self._subentry_type == PLANNER_KIND_BATTERY:
            home = _normalize_selector_values(home)
        # Only an unclaimed archive passed legacy_available above. Recover its
        # identity even if the old setup predates the solar requirement.
        restoring_without_source = (legacy.data.get('_adopted_by')
                                    and not home.get(CONF_SOLCAST_TODAY_SENSOR))
        if (self._subentry_type == PLANNER_KIND_BATTERY and not restoring_without_source
                and home.get(CONF_SOLCAST_TODAY_SENSOR) not in _filter_solcast_sensors(self.hass)):
            errors['base'] = 'solar_source_required'
        if not errors and user_input is not None and user_input.get('confirm'):
            data = {**child_data(home), '_legacy_entry_id': legacy.entry_id}
            if self._subentry_type == PLANNER_KIND_BATTERY:
                data[SOLAR_MIGRATED] = True
            data.pop('_adopted_by', None)
            if self._subentry_type == PLANNER_KIND_PRICE_WINDOW:
                return self._save_price_member(data, legacy.entry_id)
            return self.async_create_entry(title=legacy.title, data=data)
        return self.async_show_form(step_id='adopt', errors=errors, data_schema=vol.Schema({
            vol.Required('confirm', default=False): selector.BooleanSelector()}),
            description_placeholders={'planner': legacy.title, 'household': self._get_entry().title})

    def _price_group(self):
        # Bind the flow to its original group, not whichever group exists later.
        entries = self._get_entry().subentries
        if not hasattr(self, '_price_group_id'):
            group = next((s for s in entries.values()
                          if s.subentry_type == PLANNER_KIND_PRICE_WINDOW), None)
            self._price_group_id = self.context.get('subentry_id') or (group.subentry_id if group else None)
        group = entries.get(self._price_group_id)
        if group is None or group.subentry_type != PLANNER_KIND_PRICE_WINDOW:
            return None
        # Journaled sources are no longer authoritative after snapshotting.
        if price_window_source_retired(self._get_entry(), group.subentry_id):
            return None
        return group

    def _save_price_member(self, payload, identity=None):
        group = self._price_group()
        if group is None:
            if self._price_group_id is not None or any(
                    s.subentry_type == PLANNER_KIND_PRICE_WINDOW
                    for s in self._get_entry().subentries.values()):
                return self.async_abort(reason='legacy_unavailable')
            return self.async_create_entry(title=payload[CONF_PLANNER_NAME], data=payload)
        # Re-read current data at submission; concurrent flows must not erase peers.
        members = price_window_members(group)
        identity = identity or payload.get('_legacy_entry_id') or uuid4().hex
        if getattr(self, '_member_id', None) and identity not in members:
            return self.async_abort(reason='legacy_unavailable')
        if identity in members and not getattr(self, '_member_id', None):
            return self.async_abort(reason='legacy_unavailable')
        members[identity] = {**payload, '_legacy_entry_id': identity}
        self.hass.config_entries.async_update_subentry(self._get_entry(), group,
            title='Price Windows', data={**group.data, PRICE_WINDOW_MEMBERS: members})
        return self.async_abort(reason='reconfigure_successful', translation_domain='homeassistant')

    async def async_step_members(self, user_input=None):
        group = self._price_group()
        if group is None:
            return self.async_abort(reason='legacy_unavailable')
        members = price_window_members(group)
        if not members:
            return await self.async_step_configure()
        if user_input is not None:
            if user_input.get('action') == 'add':
                self._member_id = None
                return await self.async_step_user()
            identity = user_input.get('member_id')
            if identity not in members:
                return self.async_abort(reason='legacy_unavailable')
            self._member_id = identity
            if user_input.get('action') == 'remove':
                return await self.async_step_remove_member()
            return self.async_show_form(step_id='configure', data_schema=self._child_schema(members[identity]))
        return self.async_show_form(step_id='members', data_schema=vol.Schema({
            vol.Required('member_id', default=next(iter(members))): selector.SelectSelector(
                selector.SelectSelectorConfig(options=[selector.SelectOptionDict(
                    value=identity, label=data.get(CONF_PLANNER_NAME, identity))
                    for identity, data in members.items()])),
            vol.Required('action', default='edit'): selector.SelectSelector(
                selector.SelectSelectorConfig(options=['edit', 'add', 'remove'],
                    translation_key='price_window_action'))}))

    async def async_step_remove_member(self, user_input=None):
        group = self._price_group()
        if group is None or self._member_id not in price_window_members(group):
            return self.async_abort(reason='legacy_unavailable')
        if user_input is not None and user_input.get('confirm'):
            members = price_window_members(group)
            del members[self._member_id]
            self.hass.config_entries.async_update_subentry(self._get_entry(), group,
                title='Price Windows', data={**group.data, PRICE_WINDOW_MEMBERS: members,
                    '_removed_price_window_planners': list(dict.fromkeys([
                        *group.data.get('_removed_price_window_planners', []), self._member_id]))})
            return self.async_abort(reason='reconfigure_successful', translation_domain='homeassistant')
        return self.async_show_form(step_id='remove_member', data_schema=vol.Schema({
            vol.Required('confirm', default=False): selector.BooleanSelector()}))

    async def async_step_reconfigure(self, user_input=None):
        if self._subentry_type == PLANNER_KIND_PRICE_WINDOW:
            if self._price_group() is None:
                return self.async_abort(reason='legacy_unavailable')
            return await self.async_step_members(user_input)
        self._editing = self._get_reconfigure_subentry()
        if user_input is None:
            return self.async_show_form(step_id='configure', data_schema=self._child_schema(self._editing.data))
        return await self.async_step_configure(user_input)

    async def async_step_configure(self, user_input=None):
        if self._subentry_type == 'solar':
            return await self._configure_solar(user_input)
        if self._subentry_type == PLANNER_KIND_PRICE_WINDOW:
            self._price_group()
        errors = {}
        if user_input is not None:
            data = _normalize_selector_values(user_input)
            # Never let stale child values override the shared household sources.
            data = {**child_data(data), **{k: v for k, v in merged_data(self._get_entry()).items()
                                         if k in SHARED_SOURCE_KEYS}, CONF_PLANNER_KIND: self._subentry_type}
            if self._subentry_type == PLANNER_KIND_DEMAND and not getattr(self, '_demand_devices_complete', False):
                return await self._start_demand_devices(data, 'configure')
            if self._subentry_type == PLANNER_KIND_BATTERY:
                if not (data.get(CONF_TOTAL_ENERGY_SENSOR) or data.get(CONF_DEMAND_FORECAST_SENSOR)):
                    errors['base'] = 'demand_source_required'
                editing = getattr(self, '_editing', None)
                # A pending parent cleanup must not overwrite an explicit edit.
                data[SOLAR_MIGRATED] = True
                choice = data.pop('solar_forecast', None)
                data.pop(CONF_SOLAR_ENERGY_SENSOR, None)
                data.pop('solar_subentry_id', None)
                data.pop(CONF_SOLCAST_TODAY_SENSOR, None)
                if not data.get(CONF_SOLCAST_TOMORROW_SENSOR):
                    data.pop(CONF_SOLCAST_TOMORROW_SENSOR, None)
                if choice not in self._solar_choices():
                    errors['base'] = 'solar_source_required'
                elif choice.startswith('local:'):
                    data['solar_subentry_id'] = choice.removeprefix('local:')
                    data.pop(CONF_SOLCAST_TOMORROW_SENSOR, None)
                else:
                    data[CONF_SOLCAST_TODAY_SENSOR] = choice
                    if (editing and not solar_device(self._get_entry())
                            and (meter := editing.data.get(CONF_SOLAR_ENERGY_SENSOR))):
                        data[CONF_SOLAR_ENERGY_SENSOR] = _normalize_selector_value(meter)
                forecast = data.get(CONF_DEMAND_FORECAST_SENSOR)
                if forecast:
                    identity = editing.data.get('_legacy_entry_id', editing.subentry_id) if editing else None
                    if is_self_forecast(self.hass, identity, forecast):
                        errors['base'] = 'self_forecast'
            if not errors:
                title = str(data.get(CONF_PLANNER_NAME) or _title_for_kind(self._subentry_type))
                payload = child_data(data)
                if self._subentry_type == PLANNER_KIND_PRICE_WINDOW:
                    return self._save_price_member(payload, getattr(self, '_member_id', None))
                editing = getattr(self, '_editing', None)
                if editing:
                    # Persist adoption identity through every edit and HA restart.
                    if '_legacy_entry_id' in editing.data:
                        payload['_legacy_entry_id'] = editing.data['_legacy_entry_id']
                    return self.async_update_and_abort(self._get_entry(), editing, title=title, data=payload)
                return self.async_create_entry(title=title, data=payload)
        return self.async_show_form(step_id='configure', data_schema=self._child_schema(user_input), errors=errors)


class SmartEnergyPlannerConfigFlow(DemandDeviceFlow, ConfigFlow, domain=DOMAIN):
    """Handle a config flow for Smart Energy Planner."""

    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Create the household; planners are real HA config subentries."""
        if user_input is not None:
            if user_input.get(CONF_PLANNER_KIND, 'household') != 'household':
                return self.async_abort(reason="unsupported_planner_kind")
            data = {**_normalize_selector_values(user_input), CONF_PLANNER_KIND: PLANNER_KIND_HOUSEHOLD}
            if not getattr(self, "_demand_devices_complete", False):
                return await self._start_demand_devices(data, "user", household=True)
            return self.async_create_entry(title=data[CONF_PLANNER_NAME], data=data)

        return self.async_show_form(step_id="user", data_schema=_build_household_schema(self.hass))

    @classmethod
    def async_get_supported_subentry_types(cls, config_entry):
        if merged_data(config_entry).get(CONF_PLANNER_KIND) != PLANNER_KIND_HOUSEHOLD:
            return {}
        return {kind: PlannerSubentryFlow for kind in (
            PLANNER_KIND_BATTERY, PLANNER_KIND_PRICE_WINDOW, 'solar',
        )}

    async def async_step_configure(self, user_input=None):
        """Abort stale pre-household flows without creating a duplicate planner."""
        return self.async_abort(reason="unsupported_planner_kind")

    @staticmethod
    def async_get_options_flow(config_entry):
        """Return the options flow."""
        return SmartEnergyPlannerOptionsFlow()


class SmartEnergyPlannerOptionsFlow(DemandDeviceFlow, OptionsFlow):
    """Handle Smart Energy Planner options."""

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Manage the options."""
        merged = {**self.config_entry.data, **self.config_entry.options}
        planner_kind = merged.get(CONF_PLANNER_KIND, DEFAULT_PLANNER_KIND)
        if planner_kind == PLANNER_KIND_HOUSEHOLD:
            current = household_overview(self.config_entry).data
            merged.update({k: current[k] for k in DEMAND_SETTINGS if k in current and k != CONF_TOTAL_ENERGY_SENSOR})
            merged[CONF_HOME_CONSUMPTION_ENERGY_SENSOR] = _normalize_selector_value(
                current.get(CONF_TOTAL_ENERGY_SENSOR) or merged.get(CONF_TOTAL_ENERGY_SENSOR))
            if user_input is not None:
                data = {**{key: None for key in SHARED_SOURCE_KEYS},
                        CONF_DEMAND_ENERGY_SENSORS: [],
                        CONF_HOME_CONSUMPTION_ENERGY_SENSOR: None,
                        CONF_EXPORT_PRICE_TAX_DEDUCTION: DEFAULT_EXPORT_PRICE_TAX_DEDUCTION,
                        **_normalize_selector_values(user_input), CONF_PLANNER_KIND: PLANNER_KIND_HOUSEHOLD}
                if not getattr(self, '_demand_devices_complete', False):
                    data[CONF_DEMAND_DEVICES] = current.get(CONF_DEMAND_DEVICES, [])
                    self._previous_demand_meters = [merged[CONF_HOME_CONSUMPTION_ENERGY_SENSOR],
                                                   *current.get(CONF_DEMAND_ENERGY_SENSORS, [])]
                    return await self._start_demand_devices(data, 'init', household=True)
                # Publish one consistent snapshot to the reload listener. The options
                # manager's subsequent write of identical options is a no-op in HA.
                self.hass.config_entries.async_update_entry(
                    self.config_entry, title=data[CONF_PLANNER_NAME], options=data)
                return self.async_create_entry(title='', data=data)
            return self.async_show_form(step_id='init', data_schema=_build_household_schema(self.hass, merged))
        if planner_kind not in (PLANNER_KIND_BATTERY, PLANNER_KIND_PRICE_WINDOW, PLANNER_KIND_DEMAND):
            return self.async_abort(reason="unsupported_planner_kind")

        if user_input is not None:
            user_input = _normalize_selector_values(user_input)
            if planner_kind == PLANNER_KIND_BATTERY:
                user_input[CONF_SOLCAST_TOMORROW_SENSOR] = user_input.get(CONF_SOLCAST_TOMORROW_SENSOR) or None
            options_data = _merge_options_data(
                merged,
                user_input,
                planner_kind=planner_kind,
            )
            if planner_kind == PLANNER_KIND_DEMAND and not getattr(self, '_demand_devices_complete', False):
                return await self._start_demand_devices(options_data, 'init')
            if planner_kind == PLANNER_KIND_BATTERY and not (options_data.get(CONF_TOTAL_ENERGY_SENSOR) or options_data.get(CONF_DEMAND_FORECAST_SENSOR)):
                return self.async_show_form(step_id='init', data_schema=_build_battery_schema(self.hass, options_data), errors={'base': 'demand_source_required'})
            title = str(options_data.get(CONF_PLANNER_NAME) or self.config_entry.title)
            self.hass.config_entries.async_update_entry(self.config_entry, title=title)
            return self.async_create_entry(title="", data=options_data)

        return self.async_show_form(
            step_id="init",
            data_schema=_schema_for_kind(self.hass, planner_kind, merged),
        )
