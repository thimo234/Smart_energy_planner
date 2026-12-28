"""Recorder-backed standalone consumption prediction, independent of batteries."""
import asyncio
from datetime import date, timedelta, timezone
from functools import partial
import logging
from urllib.parse import quote

from homeassistant.components.recorder import get_instance, history
from homeassistant.helpers.storage import Store

from .const import (
    CONF_TOTAL_ENERGY_SENSOR, CONF_DEMAND_DEVICES, CONF_WEATHER_ENTITY,
    DOMAIN, PLANNER_KIND_DEMAND,
)
from .demand_forecast import build_demand_forecast
from .demand_weather import (
    HISTORY_WINDOW, MAX_OBSERVATION_GAP, forecast_temperatures, observed_hours,
    restored_temperatures, temperature_points,
)

_LOGGER = logging.getLogger(__name__)


class _WeatherHistory:
    """Keep measured hours across Recorder purges and integration reloads."""

    def __init__(self, entry_id, weather):
        self.source = (entry_id, weather)
        self.hour = None
        self.observed = {}
        self.points = {}
        self.store = None
        self.saved = None
        self.storage_error = None
        self.recorder_error = None

    async def async_update(self, hass, now, hour, live):
        # A provider update just after the boundary can close the preceding
        # hour. Polling an unchanged state must never extend its coverage.
        changed = not live.items() <= self.points.items()
        self.points.update(live)
        if hour != self.hour:
            await self._async_refresh(hass, now, hour)
        elif changed and hour - timedelta(hours=1) not in self.observed:
            completed = observed_hours(self.points, now=now)
            if completed.keys() <= self.observed.keys():
                return
            self.observed = {**completed, **self.observed}
        else:
            return
        await self._async_save()

    async def _async_refresh(self, hass, now, hour):
        self.hour = hour
        entry_id, weather = self.source
        start = hour - HISTORY_WINDOW
        self.storage_error = self.recorder_error = None
        if entry_id and self.saved is None:
            try:
                key = f'{DOMAIN}.demand_temperature.{entry_id}.{quote(weather, safe="")}'
                self.store = Store(hass, 1, key)
                data = await self.store.async_load()
                self.saved = data if isinstance(data, dict) else {}
                self.observed = {**restored_temperatures(self.saved, hour), **self.observed}
            except Exception as err:
                self.storage_error = f'unavailable: {type(err).__name__}'

        def load():
            rows = history.get_significant_states(
                hass, start - MAX_OBSERVATION_GAP, now, [weather],
                include_start_time_state=False, significant_changes_only=False, no_attributes=False)
            points = {**self.points, **temperature_points(rows.get(weather, []), now=now)}
            return observed_hours(points, now=now), points

        try:
            completed, points = await get_instance(hass).async_add_executor_job(load)
        except Exception as err:
            self.recorder_error = f'unavailable: {type(err).__name__}'
            points = self.points
            completed = observed_hours(points, now=now)
        # Raw readings stay in memory only, just long enough to finish open hours.
        cutoff = hour - timedelta(hours=1) - MAX_OBSERVATION_GAP
        self.points = {t: v for t, v in points.items() if cutoff <= t <= now}
        self.observed = {t: v for t, v in self.observed.items() if start <= t < hour}
        self.observed.update(completed)

    async def _async_save(self):
        # Never overwrite an unreadable history. Retry optional storage next hour.
        if self.saved is not None:
            data = {t.isoformat(): v for t, v in self.observed.items()}
            if data != self.saved:
                try:
                    await self.store.async_save(data)
                    self.saved = data
                except Exception as err:
                    self.storage_error = f'unavailable: {type(err).__name__}'


async def async_weather_inputs(coordinator, now):
    """Optional weather measurements and a read-only HA hourly forecast query."""
    hass = coordinator.hass
    weather = coordinator._config_entity_id(CONF_WEATHER_ENTITY)
    sources = {'weather_entity': weather, 'forecast': 'not_configured', 'history': 'not_configured'}
    observed, predicted, live = {}, {}, {}
    now_utc = now.astimezone(timezone.utc)
    current_hour = now_utc.replace(minute=0, second=0, microsecond=0)
    if weather:
        entry_id = getattr(coordinator.config_entry, 'entry_id', None)
        cache = getattr(coordinator, '_demand_temperature_cache', None)
        if cache is None or cache.source != (entry_id, weather):
            coordinator._demand_temperature_cache = cache = _WeatherHistory(entry_id, weather)
        state = hass.states.get(weather)
        live = {t: v for t, v in temperature_points([state], now=now).items()
                if now_utc - t <= MAX_OBSERVATION_GAP}
        await cache.async_update(hass, now_utc, current_hour, live)
        observed = cache.observed
        sources['history'] = cache.recorder_error or ('ok' if observed else 'insufficient_coverage')
        # One missed hour would discard a whole day of learning. Own readings
        # win; the solar weather source only completes them, never the store.
        solar = getattr(getattr(coordinator, 'shared_sources', None), 'solar', None)
        if solar:
            past = await solar.past_temperatures(now)
            sources['temperature_hours_completed'] = len(past.keys() - observed.keys())
            observed = {**past, **observed}
        if cache.storage_error:
            sources['history_storage'] = cache.storage_error
        if state is None or state.state in ('unknown', 'unavailable') or not state.attributes:
            sources['forecast'] = 'unavailable'
        elif not (isinstance(state.attributes.get('supported_features'), int)
                  and state.attributes['supported_features'] & 2):
            sources['forecast'] = 'hourly_not_supported'
        else:
            cache = getattr(coordinator, '_demand_weather_cache', None)
            if cache and cache[:2] == (weather, current_hour):
                predicted = cache[2]
            else:
                try:
                    response = await asyncio.wait_for(hass.services.async_call('weather', 'get_forecasts',
                        {'entity_id': weather, 'type': 'hourly'}, blocking=True, return_response=True), timeout=30)
                    predicted = forecast_temperatures(response.get(weather, {}).get('forecast', []),
                                                      state.attributes.get('temperature_unit'))
                    coordinator._demand_weather_cache = (weather, current_hour, predicted)
                except Exception as err:  # HA/provider errors degrade to the base model.
                    sources['forecast'] = f'unavailable: {type(err).__name__}'
            if sources['forecast'] == 'not_configured':
                sources['forecast'] = 'ok' if predicted else 'invalid_or_empty'
    # Only forecasts for the current/future hour are eligible. Completed hours
    # require measurements: neither stale forecasts nor current values fill gaps.
    sources['temperature_history_hours'] = len(observed)
    combined = {t:v for t,v in predicted.items() if t >= current_hour}
    combined.update({t:v for t,v in observed.items()
                     if t.astimezone(now.tzinfo).date() == now.date()
                     and t+timedelta(hours=1) <= now})
    sources['current_hour'] = 'forecast' if current_hour in combined else 'unavailable'
    # A single fresh observation can stand in for the current hour, never past hours.
    value = next(iter(live.values()), None)
    if value is not None:
        combined[current_hour] = value
        sources['current_hour'] = 'weather_entity'
    return observed, combined, sources


def load_hourly_statistics(hass, entities, now):
    from homeassistant.components.recorder.statistics import statistics_during_period
    return statistics_during_period(hass, now-timedelta(days=28, hours=1), now,
                                    set(entities), 'hour', {'energy': 'kWh'}, {'sum'})


# Home use = bought - returned + solar - charged + discharged.
_HOME_BALANCE = {'import': 1, 'export': -1, 'solar': 1, 'charge': -1, 'discharge': 1}


async def async_home_meters(hass):
    """The separate meters behind home use, or nothing without a grid meter."""
    try:
        from .savings import async_energy_meters
        meters = await async_energy_meters(hass)
    except Exception as err:  # Optional: the configured home meter still works.
        _LOGGER.warning('Energy dashboard meters unavailable (%s)', type(err).__name__)
        return {}
    if not meters['import']:
        return {}
    return {meter: sign for flow, sign in _HOME_BALANCE.items() for meter in meters[flow]}


def home_use_rows(statistics, balance):
    """Hourly sums of home use, only for hours that every meter has.

    A combined template meter can have counted grid charging as home use before
    it was corrected; the separate meters never did.
    """
    sums = {meter: {row['start']: row['sum'] for row in statistics.get(meter, ()) if row.get('sum') is not None}
            for meter in balance}
    hours = set.intersection(*(set(rows) for rows in sums.values())) if sums else set()
    return [{'start': at, 'sum': sum(sign * sums[meter][at] for meter, sign in balance.items())}
            for at in sorted(hours)]


async def async_price_signals(coordinator, now):
    """Use only unambiguous price windows in this household; never require them."""
    parent = getattr(getattr(coordinator, 'planner_entry', None), 'parent', None)
    if parent is None:
        return {}
    from homeassistant.helpers import entity_registry as er
    from .demand_response import past_days, planned_days, select_sensors

    hass = coordinator.hass
    entries = er.async_entries_for_config_entry(er.async_get(hass), parent.entry_id)
    sensors = select_sensors(hass.states.get(entry.entity_id) for entry in entries
                             if entry.platform == DOMAIN and entry.entity_id.startswith('binary_sensor.'))
    if not sensors:
        return {}
    ids = {kind: sensor.entity_id for kind, sensor in sensors.items()}
    cache = getattr(coordinator, '_price_signal_days', None)
    if not cache or cache[:2] != (ids, now.date()):
        def load():
            rows = history.get_significant_states(hass, now-timedelta(days=28), now,
                list(ids.values()), include_start_time_state=True,
                significant_changes_only=False, no_attributes=True)
            return {k: past_days(rows.get(entity, []), now) for k, entity in ids.items()}

        masks = await get_instance(hass).async_add_executor_job(load)
        # The Recorder keeps about ten days: retain completed days ourselves.
        store = Store(hass, 1, f'{DOMAIN}.price_signals.{parent.entry_id}')
        try:
            saved = await store.async_load() or {}
            for k, entity in ids.items():
                previous = {date.fromisoformat(d): [int(v) for v in row]
                            for d, row in saved.get(entity, {}).items() if len(row) == 96 and not row.strip('01')}
                masks[k] = {**{d: v for d, v in previous.items() if 0 < (now.date()-d).days <= 28}, **masks[k]}
            # A sensor that is briefly unavailable keeps its stored days.
            data = {**saved, **{ids[k]: {d.isoformat(): ''.join(map(str, v)) for d, v in days.items()}
                                for k, days in masks.items()}}
            if data != saved:
                await store.async_save(data)
        except Exception as err:  # Optional history: the Recorder days still work.
            _LOGGER.warning('Price window history unavailable (%s)', type(err).__name__)
        cache = coordinator._price_signal_days = (ids, now.date(), masks)
    return {k: {**cache[2][k], **planned_days(k, sensor.attributes, now)}
            for k, sensor in sensors.items()}


async def async_demand_result(coordinator, now):
    config, hass = coordinator._config, coordinator.hass
    devices = config.get(CONF_DEMAND_DEVICES, [])
    total = coordinator._config_entity_id(CONF_TOTAL_ENERGY_SENSOR)
    entities = list(dict.fromkeys([r['entity_id'] for r in devices]+([total] if total else [])))
    status = {}
    for entity in entities:
        state = hass.states.get(entity)
        status[entity] = coordinator._state_status(entity, state)
        if state and status[entity] == 'ok' and (
                state.attributes.get('unit_of_measurement') not in ('Wh', 'kWh')
                or state.attributes.get('state_class') not in ('total', 'total_increasing')):
            status[entity] = 'cumulative_energy_sensor_required'
    errors = coordinator._collect_source_errors(status)
    result = coordinator._build_pending_result('waiting_for_demand_sources', PLANNER_KIND_DEMAND, status, errors)
    if not entities:
        result.status = 'waiting_for_demand_configuration'
        return result
    if errors:
        return result
    cache = getattr(coordinator, '_demand_history_cache', None)
    signature = (tuple(entities), int(now.timestamp() // 3600))
    if not cache or cache[0] != signature or (now-cache[1]).total_seconds() >= 3600:
        balance = await async_home_meters(hass) if total else {}

        def load():
            states = history.get_significant_states(hass, now-timedelta(days=28), now,
                entities, include_start_time_state=True, significant_changes_only=False,
                no_attributes=False)
            hourly = load_hourly_statistics(hass, [*entities, *balance], now)
            if total and (rows := home_use_rows(hourly, balance)):
                hourly = {**hourly, total: rows}
            return states, {entity: rows for entity, rows in hourly.items() if entity in entities}
        async def async_load():
            return await get_instance(hass).async_add_executor_job(load)
        shared = getattr(coordinator, 'shared_sources', None)
        histories, hourly_statistics = (await shared.async_cached(
            ('demand_history', tuple(sorted(entities)), int(now.timestamp() // 3600)), async_load, ttl=3600)
            if shared else await async_load())
        coordinator._demand_history_cache = (signature, now, histories, hourly_statistics)
    else:
        histories = cache[2]
        hourly_statistics = cache[3]
    observed, predicted, sources = await async_weather_inputs(coordinator, now)
    result.demand_weather_sources = sources
    # Optional-source degradation warns without invalidating energy history.
    if sources[CONF_WEATHER_ENTITY]:
        result.source_status[CONF_WEATHER_ENTITY] = sources['forecast']
        result.source_status['weather_temperature_history'] = sources['history']
        if 'history_storage' in sources:
            result.source_status['weather_history_storage'] = sources['history_storage']
    result.demand_accuracy = {}
    signals = {}
    try:
        signals = await async_price_signals(coordinator, now)
    except Exception as err:  # Isolate optional switch history from the meter forecast.
        result.demand_accuracy['price_signal_error'] = type(err).__name__
    try:
        calculate = partial(build_demand_forecast,
            {e: histories.get(e, []) for e in entities}, devices, total_entity=total,
            now=now, prices=[],
            hourly_statistics=hourly_statistics, temperature_history=observed,
            temperature_forecast=predicted, diagnostics=result.demand_accuracy, switches=signals)
        # Per-meter chronological replays must not block Home Assistant's event loop.
        forecast, components, warnings = (await hass.async_add_executor_job(calculate)
                                          if signals else calculate())
    except ValueError as err:
        result.source_status['demand_history'] = str(err)
        result.source_errors = coordinator._collect_source_errors(result.source_status)
        return result
    result.status = 'ready'
    result.recommendation = 'demand_forecast'
    result.estimated_hourly_home_demand = forecast
    result.demand_components = components
    result.forecast_generated_at = now.isoformat()
    result.estimated_total_home_demand_kwh = round(sum(
        w['estimated_kwh'] for w in forecast if w['start'][:10] == now.date().isoformat()), 3)
    for entity, notes in warnings.items():
        if notes:
            result.source_status[f'{entity}:schedule'] = '; '.join(notes)
    result.source_errors = coordinator._collect_source_errors(result.source_status)
    if result.source_errors:
        result.status = 'ready_with_warnings'
    result.rationale = 'Independent consumption forecast; no battery margin applied'
    return result
