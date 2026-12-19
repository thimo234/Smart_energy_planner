"""Coordinator for Smart Energy Planner."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from copy import copy
from dataclasses import replace
from itertools import islice, zip_longest
from math import isfinite
import asyncio
import logging
import statistics
from threading import Event
from time import perf_counter
from typing import Any, cast

from homeassistant.components.recorder import get_instance as get_recorder_instance, history
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.storage import Store
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from homeassistant.util import dt as dt_util

from .battery_dispatch import dispatch, OFF, SUN, GRID, HOME, ETA, STOP_GUARD
from .battery_forecast import (
    align_price_responsive_demand_to_cheap_hours,
    build_energy_balance_slots,
    chargeable_solar_kwh,
    build_expected_hourly_demand_table,
    build_fallback_solar_windows,
    build_fallback_solar_windows_for_day,
    build_hourly_home_demand_forecast,
    DEMAND_ADJUSTMENT_MAX_FACTOR,
    DEMAND_ADJUSTMENT_MIN_FACTOR,
    extract_solar_windows,
    get_solar_day_end,
    merge_solar_windows,
    observed_hourly_demand_table,
    sum_remaining_home_demand_until,
    sum_remaining_solar_until,
    select_best_solar_window,
    update_expected_hourly_demand_stats,
)
from .const import PLANNER_KIND_DEMAND, CONF_DEMAND_FORECAST_SENSOR
from .demand_forecast import read_forecast
from .battery_models import SolarWindow
from . import battery_window_receipts as window_receipts
from .battery_profit import grid_supplement_profit
from .battery_margin import observed_stock, execution_actions, charge_stock, observed_partial_pv, home_remainder
from .battery_planner import (
    bundle_slot_allocations,
    build_battery_mode_schedule,
    build_charge_window_lookup,
    merge_planned_windows,
    merge_windows,
    normalize_full_battery_charge_mode,
    continuous_home_draw,
    plan_segment_discharge_kwh,
    reserve_without_charge_opportunity,
    summarize_battery_cycles,
)
from .const import (
    CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT,
    CONF_BATTERY_CAPACITY_KWH,
    CONF_BATTERY_MAX_CHARGE_KW,
    CONF_BATTERY_MAX_DISCHARGE_KW,
    battery_control_limits,
    CONF_BATTERY_MIN_SOC_PERCENT,
    CONF_BATTERY_MIN_PROFIT_PER_KWH,
    CONF_BATTERY_SOC_SENSOR,
    CONF_BATTERY_DISCHARGE_POWER_SENSOR,
    CONF_BATTERY_DISCHARGED_ENERGY_SENSOR,
    CONF_EXPORT_PRICE_SENSOR,
    CONF_PLANNER_KIND,
    CONF_PRICE_SENSOR,
    CONF_PRICE_RESOLUTION,
    CONF_PRICE_WINDOW_TYPE,
    CONF_PRICE_WINDOW_DURATION_HOURS,
    CONF_PRICE_WINDOW_WHOLE_HOUR_START,
    CONF_SOLCAST_TODAY_SENSOR,
    CONF_SOLCAST_TOMORROW_SENSOR,
    CONF_TOTAL_ENERGY_SENSOR,
    COORDINATOR_UPDATE_INTERVAL,
    DEFAULT_BATTERY_CAPACITY_KWH,
    DEFAULT_BATTERY_MAX_CHARGE_KW,
    DEFAULT_BATTERY_MAX_DISCHARGE_KW,
    DEFAULT_BATTERY_MIN_SOC_PERCENT,
    DEFAULT_BATTERY_MIN_PROFIT_PER_KWH,
    DEFAULT_PRICE_WINDOW_DURATION_HOURS,
    DEFAULT_PRICE_WINDOW_TYPE,
    DEFAULT_PRICE_WINDOW_WHOLE_HOUR_START,
    DOMAIN,
    PLANNER_KIND_BATTERY,
    PLANNER_KIND_PRICE_WINDOW,
    PRICE_RESOLUTION_HOURLY,
    PRICE_WINDOW_TYPE_MOST_EXPENSIVE,
    RUNTIME_STATE,
    STORAGE_KEY,
    STORAGE_VERSION,
)
from .price_helpers import (
    complete_daily_import_price, historical_import_price, quarter_hour_state_matches_tariff,
    reserve_price_gate,
    deduct_export_prices,
    export_price_deduction,
    aggregate_price_windows_to_hourly,
    build_neutral_price_windows,
    extend_price_window_tail,
    extract_price_average,
    extract_price_windows,
    select_contiguous_price_window,
)
from .price_peaks import STATE_KEY as PRICE_PEAK_STATE_KEY, plan_price_peaks
from .const import (
    CONF_BATTERY_RESERVE_DAY_PREMIUM_PERCENT, DEFAULT_BATTERY_RESERVE_DAY_PREMIUM_PERCENT,
    CONF_PRICE_PEAK_MIN_DURATION_MINUTES, DEFAULT_PRICE_PEAK_MIN_DURATION_MINUTES,
    CONF_PRICE_PEAK_MIN_GAP_HOURS, DEFAULT_PRICE_PEAK_MIN_GAP_HOURS,
    CONF_PRICE_PEAK_MIN_PROMINENCE_PERCENT, DEFAULT_PRICE_PEAK_MIN_PROMINENCE_PERCENT,
)
from .price_models import PlannerWindow
from .planner_result import PlannerResult
from .battery_horizon import optimize_refills
from .battery_optimizer import (
    MIN_BATTERY_PAUSE,
    battery_direction, battery_timing_context, command_key, enforce_battery_block_timing,
    evaluate_battery_plan, executable_windows, instant, next_battery_timing_state, night_topup_target,
    dynamic_reserve_windows, home_discharge_commitment, optimize_battery_plan,
    reserve_followup_in_cycle, reserve_followup_windows, reserve_night_start,
)

_LOGGER = logging.getLogger(__name__)
_HISTORY_LOOKBACK_DAYS = 7
# Minimum absolute change (kWh) in the tracked battery energy before the profit
# tracker updates the cost basis. Changes below this are treated as sensor
# noise, but the baseline is still persisted so we don't lose precision across
# Home Assistant restarts.
_BATTERY_PROFIT_NOISE_FLOOR_KWH = 0.01
_DEMAND_PROFILE_ALPHA = 0.35
_DEMAND_PROFILE_MAX_KWH_PER_HOUR = 10.0
_DEMAND_TODAY_ADJUSTMENT_UP_WEIGHT = 0.35
_DEMAND_TODAY_ADJUSTMENT_DOWN_WEIGHT = 0.70
_DEMAND_TODAY_ADJUSTMENT_MIN_COMPLETED_HOURS = 3
_DEMAND_TODAY_ADJUSTMENT_MIN_EXPECTED_KWH = 0.5
_DEMAND_TODAY_PARTIAL_MIN_HOURS = 0.25
_EXPECTED_DEMAND_STATS_KEY = "expected_hourly_demand_stats"
_EXPECTED_DEMAND_TABLE_KEY = "expected_hourly_demand_table"
_EXPECTED_DEMAND_ADJUSTMENT_KEY = "expected_hourly_demand_adjustment_factor"
_EXPECTED_DEMAND_LAST_VALUE_KEY = "expected_hourly_demand_last_value"
_EXPECTED_DEMAND_LAST_HOUR_KEY = "expected_hourly_demand_last_hour_key"
_EXPECTED_DEMAND_LAST_TS_KEY = "expected_hourly_demand_last_ts"
_EXPECTED_DEMAND_TODAY_KEY = "expected_hourly_demand_today"
_BATTERY_CYCLE_STATE_KEY = "battery_cycle_state"
_SPENT_UNKNOWN = 'spent_unknown'
_BATTERY_CYCLE_STATE_MAX_RESTORE_AGE = timedelta(minutes=30)
_LEGACY_DEMAND_KEYS = (
    "hourly_demand_table",
    "hourly_demand_observed_slots",
    "hourly_demand_adjustment_factor",
    "hourly_demand_last_value",
    "hourly_demand_last_hour_key",
    "hourly_demand_last_ts",
)
_BATTERY_DEPLETION_EPSILON_KWH = 0.05
_BATTERY_NEAR_FULL_GRID_TOPUP_BLOCK_PERCENT = 5.0
_MIN_CHARGE_WINDOW_GAP = timedelta(hours=3)


def _measured_refill(recipe):
    # Terminal and prefill floors coincide; the trailing lot is only
    # excluded from the opening draw, never from the new charge.
    return bool(recipe and len(recipe) == 6 and recipe[0] == 'partial_overnight_refill'
                and recipe[3] == recipe[4] and type(recipe[5]) in (int, float)
                and isfinite(recipe[5]) and recipe[5] >= 0.)


def _continuous_home(recipe):
    return bool(recipe and recipe[0] == 'measured_home' and len(recipe) in (3, 4) and recipe[-1] == 'continuous')


def _closing_kwh(recipe):
    if _continuous_home(recipe):
        recipe = recipe[:-1]
    if _measured_refill(recipe):
        return recipe[5]
    if (recipe and recipe[0] == 'measured_home' and len(recipe) == 3
            and type(recipe[2]) in (int, float) and isfinite(recipe[2]) and recipe[2] > 0.):
        return recipe[2]
    return 0.


def _refill_floor(recipe):
    if recipe and recipe[0] == 'measured_home':
        if _continuous_home(recipe):
            recipe = recipe[:-1]
        if (len(recipe) == 2 or _closing_kwh(recipe)) and type(recipe[1]) in (int, float) and isfinite(recipe[1]):
            return recipe[1]
        return None
    if recipe and len(recipe) >= 4 and recipe[0] in ('partial_overnight_refill', 'bounded_grid_continuation'):
        return recipe[3]
    return None


class SmartEnergyPlannerCoordinator(DataUpdateCoordinator[PlannerResult]):
    """Coordinate planner calculations."""

    config_entry: ConfigEntry

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self._planner_entry = entry
        self.config_entry = getattr(entry, 'parent', entry)
        super().__init__(
            hass,
            logger=_LOGGER,
            name=DOMAIN,
            update_interval=COORDINATOR_UPDATE_INTERVAL,
        )
        self._active_charge_phase_end: datetime | None = None
        self._active_charge_phase_mode = "accu_uit"
        self._source_error_retry_unsub: object | None = None
        self._charge_session_started: bool = False
        self._discharge_session_started: bool = False
        self._battery_cycle_discharge_floor_kwh: float | None = None
        self._battery_cycle_state_initialized: bool = False
        self._battery_cycle_state_restored_recent: bool = False
        self._restore_recent_battery_cycle_state()

    @property
    def planner_entry(self):
        """Stable planner identity, separate from the owning HA config entry."""
        return getattr(self, '_planner_entry', self.config_entry)

    def _restore_dispatch_guard(self, state):
        """Restore only stop constraints. Never replay a command or a wake permit."""
        def timestamp(value):
            return type(value) in (float, int) and 0 <= value < 253402300800

        # Restore age and ordering constraints, never a live SOC or sample.
        baseline = state.get('soc_baseline')
        if baseline is not None:
            if (isinstance(baseline, (tuple, list)) and len(baseline) == 4
                    and isinstance(baseline[0], str) and baseline[0]
                    and type(baseline[1]) in (int, float) and 0 <= baseline[1] <= 100
                    and timestamp(baseline[2]) and timestamp(baseline[3])
                    and baseline[2] <= baseline[3] <= dt_util.now().timestamp()):
                self._soc_baseline = tuple(baseline)
            else:
                self._grid_wake_used = _SPENT_UNKNOWN

        modes = (HOME, GRID, SUN)
        last = state.get('last_direction')
        if (isinstance(last, (tuple, list)) and len(last) == 2
                and last[0] in modes and timestamp(last[1])):
            self._last_direction = tuple(last)
        intervals = state.get('released_intervals')
        if isinstance(intervals, (tuple, list)):
            self._released_intervals = [
                tuple(row) for row in intervals
                if isinstance(row, (tuple, list)) and len(row) == 3 and row[2] in modes
                and timestamp(row[0]) and timestamp(row[1]) and row[0] < row[1]
            ]
        # Old snapshots cannot distinguish a measured discharge from an
        # interrupted wake. Never infer eligibility from the direction alone.
        measured = state.get('measured_home')
        if measured is not None:
            if (isinstance(measured, (list, tuple)) and getattr(self, '_soc_baseline', None)
                    and tuple(measured) == self._soc_baseline[:3]
                    and self._grid_wake_used == list(measured[:2])):
                if state.get('released_intervals') in ([], ()) and not state.get('wake_stopping'):
                    self._measured_home = tuple(measured)
            else:
                self._grid_wake_used = _SPENT_UNKNOWN
        stop = state.get('wake_stopping')
        if (isinstance(stop, (tuple, list)) and len(stop) == 2 and timestamp(stop[0])
                and isinstance(stop[1], str) and stop[1]):
            self._wake_stopping = tuple(stop)

        if ('dispatch_guard_version' not in state and measured is None
                and intervals in ([], ()) and stop is None
                and getattr(self, '_soc_baseline', None)
                and self._grid_wake_used == list(self._soc_baseline[:2])
                and getattr(self, '_last_direction', (OFF,))[0] == HOME):
            self._legacy_home = self._soc_baseline[:3]

    async def _async_legacy_history(self, entity, observed, now):
        """Use the registered strategy sensor, including renamed entities."""
        from homeassistant.helpers import entity_registry as er

        strategy = er.async_get(self.hass).async_get_entity_id(
            'sensor', DOMAIN, f'{self.planner_entry.entry_id}_battery_strategy')
        if not strategy or strategy == entity:
            return (), ()
        start = datetime.fromtimestamp(observed - 120, now.tzinfo)

        def load():
            rows = history.get_significant_states(
                self.hass, start, now, [entity, strategy], include_start_time_state=True,
                significant_changes_only=False, no_attributes=False)
            return rows.get(entity, ()), rows.get(strategy, ())

        return await get_recorder_instance(self.hass).async_add_executor_job(load)

    @staticmethod
    def _legacy_home_stop(soc_rows, commands, entity, observed, soc, now, deferred=None):
        """Require a real fall under normal HOME, followed only by standby."""
        before = None
        matched = False
        previous = None
        for row in soc_rows:
            at = row.last_updated.timestamp()
            if (previous is not None and at <= previous) or at > now or row.attributes.get('restored'):
                return None
            previous = at
            if row.state == 'unavailable' and matched:
                continue
            value = float(row.state)
            if at < observed - .001:
                before = value
            elif value != soc or (not matched and abs(at - observed) > .001):
                return None
            else:
                matched = True
        if not matched or before is None or not soc < before <= 100 or soc_rows[-1].state == 'unavailable':
            return None

        active = False
        stopped = gap = previous = None
        for row in commands:
            at = row.last_updated.timestamp()
            if (previous is not None and at <= previous) or at > now or row.attributes.get('restored'):
                return None
            previous = at
            sources = row.attributes.get('source_entities')
            same_source = isinstance(sources, Mapping) and sources.get('battery_soc_sensor') == entity
            reason = row.attributes.get('battery_planner_engine_reason')
            reported = row.attributes.get('battery_soc_percent')
            if at < observed:
                active = row.state == HOME and same_source and reason == 'forecast_cost' and reported == before
            elif not active:
                return None
            elif row.state == 'unavailable' and gap is None:
                gap = at
            elif not same_source:
                return None
            elif row.state == OFF:
                # Execution expiry can publish OFF with the preceding probe's attributes.
                # Our first refresh kept the veto while Recorder was catching up.
                own_off = (deferred is not None and stopped is not None and gap == deferred[1]
                           and 0 <= at - deferred[0] <= 5 and reason == 'battery_start_budget_spent')
                if ((not own_off and reason not in ('missing_data', 'forecast_cost', 'scheduled_standby'))
                        or 'battery_soc_percent' not in row.attributes or (gap is not None and at - gap > 30)):
                    return None
                if reported is None and stopped is not None and reason == 'missing_data':
                    index = bisect_right(soc_rows, at, key=lambda source: source.last_updated.timestamp())
                    # Recorder may publish standby just before the SOC outage.
                    outage = index and soc_rows[index - 1].state == 'unavailable'
                    if not outage and not (index < len(soc_rows) and soc_rows[index].state == 'unavailable'
                                           and soc_rows[index].last_updated.timestamp() - at <= 1):
                        return None
                elif reported != soc:
                    return None
                gap = None
                if stopped is None:
                    stopped = at
            elif (stopped is not None or gap is not None or row.state != HOME
                  or reason != 'forecast_cost' or reported != soc):
                return None
        return stopped if gap is None else None

    async def _async_recover_legacy_home(self, now):
        """Recover provenance once, never a new sample or a second probe."""
        key = getattr(self, '_legacy_home', None)
        seen = getattr(self, '_soc_seen', None)
        if not key or not seen:
            return
        self._legacy_home = None
        entity, soc, observed = key
        last, stopped = self._last_direction
        t = now.timestamp()
        if (key != self._soc_baseline[:3] or seen[3] is not None
                or not self._config.get('battery_apx_control') or self._config.get('battery_isolated_sensor')
                or last != HOME or not observed < stopped <= t or t - observed > 86400):
            return
        try:
            rows = await self._async_legacy_history(entity, observed, now)
            # Recorder may still end at the temporary unload of our own sensor.
            # Retry only the read on the next refresh; keep the veto meanwhile.
            if (rows[1] and rows[1][-1].state == 'unavailable'
                    and 0 <= t - rows[1][-1].last_updated.timestamp() <= 30
                    and not getattr(self, '_legacy_deferred', False)
                    and self._soc_seen == seen and self._last_direction == (last, stopped)
                    and not self._released_intervals):
                self._legacy_deferred = (t, rows[1][-1].last_updated.timestamp())
                self._legacy_home = key
                return
            off = self._legacy_home_stop(*rows, entity, observed, soc, t, getattr(self, '_legacy_deferred', None))
        except Exception:
            _LOGGER.debug('Legacy HOME history unavailable; keeping start veto', exc_info=True)
            return
        # A later stored stop may belong to a different attempt. Allow only
        # publication skew and never shorten the exposure for the budget.
        if (off is not None and off > observed and stopped <= off + 5
                and self._soc_seen == seen and self._last_direction == (last, stopped)
                and self._grid_wake_used == [entity, soc] and not self._released_intervals):
            self._last_direction = HOME, max(stopped, off)
            self._measured_home = key

    def _restore_recent_battery_cycle_state(self) -> None:
        runtime_state = self.hass.data.get(RUNTIME_STATE, {}).get(self.planner_entry.entry_id, {})
        self._battery_grid_charge_price = _coerce_float(runtime_state.get("battery_grid_charge_price"))
        self._battery_margin_state = runtime_state.get("battery_margin_state")
        cycle_state = runtime_state.get(_BATTERY_CYCLE_STATE_KEY)
        if not isinstance(cycle_state, dict):
            return

        self._grid_wake_used = cycle_state.get('grid_wake_used')
        self._restore_dispatch_guard(cycle_state)
        # Older snapshots recorded HOME releases without the SOC they spent.
        # Keep the veto across reloads until we observe a numeric transition.
        if self._grid_wake_used is None and (
                getattr(self, '_last_direction', (OFF,))[0] == HOME
                or any(mode == HOME for _, _, mode in getattr(self, '_released_intervals', ()))
                or getattr(self, '_wake_stopping', None)):
            self._grid_wake_used = _SPENT_UNKNOWN
        self._window_receipts = window_receipts.restore(
            cycle_state.get('window_receipts'), dt_util.now(), _BATTERY_CYCLE_STATE_MAX_RESTORE_AGE)
        self._partial_pv_stock = cycle_state.get('partial_pv_stock')
        updated_at_raw = cycle_state.get("updated_at")
        updated_at = dt_util.parse_datetime(updated_at_raw) if isinstance(updated_at_raw, str) else None
        if updated_at is None:
            return
        boundary = _coerce_float(cycle_state.get("discharge_floor_kwh"))
        committed_boundary = boundary is not None and 0.0 <= boundary < float("inf")
        # A committed boundary and its observed phase are one durable decision.
        # Downtime cannot finish a cycle; the next measured SOC reconciles it
        # against the selected floor / configured maximum in normal planning.
        # Legacy snapshots without that decision retain their old freshness rule.
        if (not committed_boundary
                and dt_util.as_local(dt_util.now()) - dt_util.as_local(updated_at)
                    > _BATTERY_CYCLE_STATE_MAX_RESTORE_AGE):
            return

        self._charge_session_started = bool(cycle_state.get("charge_session_started", False))
        self._battery_charge_source = cycle_state.get("charge_source")
        grid_fill_end = cycle_state.get("grid_fill_end")
        self._grid_fill_end = dt_util.parse_datetime(grid_fill_end) if isinstance(grid_fill_end, str) else None
        bounded = cycle_state.get('bounded_grid_window')
        self._bounded_grid_window = (tuple(instant(value) for value in bounded)
            if isinstance(bounded, list) and len(bounded) == 2
            and all(isinstance(value, str) and dt_util.parse_datetime(value) is not None for value in bounded)
            else None)
        prefill = _coerce_float(cycle_state.get('bounded_grid_prefill_floor_kwh'))
        self._bounded_grid_prefill_floor_kwh = (prefill if self._bounded_grid_window
            and prefill is not None and 0. <= prefill < float('inf') else None)
        self._discharge_session_started = bool(cycle_state.get("discharge_session_started", False))
        if self._charge_session_started and self._discharge_session_started:
            self._discharge_session_started = False
        self._battery_cycle_state_initialized = bool(
            cycle_state.get("initialized", True)
            or self._charge_session_started
            or self._discharge_session_started
        )
        self._battery_cycle_state_restored_recent = True
        self._battery_block_timing = cycle_state.get("block_timing") or {}
        self._battery_cycle_discharge_floor_kwh = _coerce_float(cycle_state.get("discharge_floor_kwh"))
        self._battery_solar_reserve_relaxation = bool(cycle_state.get("solar_reserve_relaxation", False))
        published = cycle_state.get('published_plan')
        if isinstance(published, dict) and isinstance(published.get('windows'), list):
            try:
                now = instant(dt_util.now())
                windows = []
                for window in published['windows']:
                    start, end = instant(window['start']), instant(window['end'])
                    if start < end and end > now and isinstance(window['mode'], str):
                        windows.append(window)
                recipe = published.get('recipe')
                if windows and isinstance(recipe, list):
                    self._battery_plan_for_revalidation = (windows, tuple(
                        instant(part['at']) if isinstance(part, dict) else part for part in recipe
                    ) or None)
            except (KeyError, TypeError, ValueError, AttributeError):
                # Legacy or unreadable cache: compute a fresh plan.
                pass

    @callback
    def _schedule_source_error_retry(self) -> None:
        if self._source_error_retry_unsub is not None:
            return
        # Self-repeating interval â€” fires every 30s while there are source
        # errors and stops only when _cancel_source_error_retry runs.  This
        # is robust against any code path failing to reschedule a one-shot
        # timer (e.g. an unexpected exception inside _async_update_data).
        _LOGGER.info("Smart Energy Planner: scheduling source error retry (every 30s)")
        self._source_error_retry_unsub = async_track_time_interval(
            self.hass,
            self._handle_source_error_retry,
            timedelta(seconds=30),
        )

    @callback
    def _handle_source_error_retry(self, _now) -> None:
        _LOGGER.info("Smart Energy Planner: source error retry firing")
        self.hass.async_create_task(self.async_refresh())

    def _cancel_source_error_retry(self) -> None:
        if self._source_error_retry_unsub is not None:
            _LOGGER.info("Smart Energy Planner: cancelling source error retry")
            self._source_error_retry_unsub()
            self._source_error_retry_unsub = None

    def confirm_home_remainder(self, now=None) -> bool:
        """Authorize one idle, unlinked lot; never change a price or a command."""
        now = now or dt_util.now()
        state = getattr(self, '_battery_margin_state', None)
        floor = getattr(self, '_battery_cycle_discharge_floor_kwh', None)
        receipts = getattr(self, '_window_receipts', None) or {}
        if (not state or not state.get('lots') or state.get('home_remainder')
                or state.get('unattributed_tail') or state.get('pending_actions') or not floor or floor <= 0.
                or not getattr(self, '_discharge_session_started', False)
                or getattr(self, '_charge_session_started', False)
                or any(receipts.get(key) for key in ('lots', 'charges', 'redemptions'))
                or getattr(self, '_partial_pv_stock', None)
                or any(a['mode'] != 'accu_uit' for a in state['actions'])
                or not timedelta(0) <= now - datetime.fromisoformat(state['at']) <= timedelta(minutes=15)):
            return False
        quantity, cost = state['lots'][-1]
        grant = dict(reserve=floor, quantity=quantity, cost=cost)
        candidate = {**state, 'home_remainder': grant}
        if (abs(state['energy'] - floor - quantity) > 1e-9
                or not home_remainder(candidate, now, state['energy'], floor)):
            return False
        self._battery_margin_state = candidate
        self._store_battery_cycle_state_snapshot(now)
        return True

    def _store_battery_cycle_state_snapshot(self, now: datetime) -> None:
        if not hasattr(self, "hass"):
            return
        runtime_state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(
            self.planner_entry.entry_id,
            {},
        )
        grid_fill_end = getattr(self, "_grid_fill_end", None)
        bounded = getattr(self, '_bounded_grid_window', None)
        published, recipe = getattr(self, '_battery_plan_for_revalidation', ((), None))
        # An interrupted HOME probe may have continued until its deadline.
        permit = getattr(self, '_wake_permit', None)
        stop = (permit[2], permit[0][1]) if permit else getattr(self, '_wake_stopping', None)
        runtime_state[_BATTERY_CYCLE_STATE_KEY] = {
            'last_direction': getattr(self, '_last_direction', None),
            'released_intervals': getattr(self, '_released_intervals', ()),
            'wake_stopping': stop,
            'dispatch_guard_version': 2,
            'grid_wake_used': getattr(self, '_grid_wake_used', None),
            'measured_home': getattr(self, '_measured_home', None),
            'soc_baseline': getattr(self, '_soc_baseline', None),
            "charge_session_started": bool(getattr(self, "_charge_session_started", False)),
            "charge_source": getattr(self, "_battery_charge_source", None),
            "grid_fill_end": grid_fill_end.isoformat() if grid_fill_end is not None else None,
            'bounded_grid_window': [value.isoformat() for value in bounded] if bounded else None,
            'bounded_grid_prefill_floor_kwh': (getattr(self, '_bounded_grid_prefill_floor_kwh', None)
                                               if bounded else None),
            "discharge_session_started": bool(getattr(self, "_discharge_session_started", False)),
            "initialized": bool(getattr(self, "_battery_cycle_state_initialized", False)),
            "discharge_floor_kwh": getattr(self, "_battery_cycle_discharge_floor_kwh", None),
            "solar_reserve_relaxation": bool(getattr(self, "_battery_solar_reserve_relaxation", False)),
            "block_timing": getattr(self, "_battery_block_timing", {}),
            'partial_pv_stock': getattr(self, '_partial_pv_stock', None),
            'window_receipts': getattr(self, '_window_receipts', None),
            'published_plan': {'windows': published, 'recipe': [
                {'at': part.isoformat()} if isinstance(part, datetime) else part
                for part in recipe or ()
            ]} if published else None,
            "updated_at": dt_util.as_local(now).isoformat(),
        }
        runtime_state["battery_grid_charge_price"] = getattr(self, "_battery_grid_charge_price", None)
        runtime_state["battery_margin_state"] = getattr(self, "_battery_margin_state", None)

    @property
    def _config(self) -> dict[str, Any]:
        return {**self.planner_entry.data, **self.planner_entry.options}

    def _config_entity_id(self, key: str) -> str | None:
        value = self._config.get(key)
        if isinstance(value, dict):
            value = value.get("entity_id")
        return str(value) if value else None

    def _record_probe_stop(self, t):
        stopping = getattr(self, '_wake_stopping', None)
        if stopping and t < stopping[0]:
            # An interrupted probe is stopped by this OFF publication, not
            # its original deadline. Only subsequent isolation counts.
            self._wake_stopping = stopping = (t, stopping[1])
        return stopping

    async def _async_update_data(self) -> PlannerResult:
        previous = getattr(self, '_partial_pv_stock', None)
        previous_receipts = getattr(self, '_window_receipts', None)
        result = await self._async_refresh_plan()
        if result.status in ('waiting_for_battery_soc', 'waiting_for_demand_forecast', 'waiting_for_solar_forecast',
                             'planner_runtime_error'):
            # Early idle publications bypass the normal measured-SOC save.
            # Withdraw future commands, retaining elapsed debits and proven lots.
            updates = {}
            if getattr(result, 'planner_kind', None) == PLANNER_KIND_BATTERY:
                permit = getattr(self, '_wake_permit', None)
                self._wake_permit = self._protected_permit = None
                if permit or getattr(self, '_wake_stopping', None):
                    t = dt_util.now().timestamp()
                    if permit:
                        self._wake_stopping = (min(t, permit[2]), permit[0][1])
                    updates['wake_stopping'] = self._record_probe_stop(t)
            if previous_receipts or getattr(self, '_window_receipts', None):
                self._hold_window_commands(previous_receipts, dt_util.now())
                updates['window_receipts'] = self._window_receipts
            if previous:
                receipt = observed_partial_pv(previous, dt_util.now(), None)
                if receipt != previous:
                    updates['partial_pv_stock'] = receipt
                self._partial_pv_stock = receipt
            if updates:
                state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(self.planner_entry.entry_id, {})
                state.setdefault(_BATTERY_CYCLE_STATE_KEY, {}).update(updates)
                await self._async_persist_runtime_state(state)
        return result

    def _extend_discharge(self, windows, reason, now, sample, soc, step, capacity,
                          floor, limits, discharge, continuing):
        """Bridge a coarse SOC step, never a start, reversal or a lost session.

        The meter must count gross battery discharge in increments <= 0.1 kWh
        with <= 60 s lag. Instantaneous W readings alone cannot bound spikes.
        Default to full-power stop margins. Only the opted-in, observed HOME
        profile may rely on independent hardware cutoff. Never retime SOC.
        """
        prior = getattr(self, '_discharge_trace', None)
        self._discharge_trace = None
        seen = getattr(self, '_soc_seen', None)
        if (not windows or windows[0]['mode'] != HOME or not limits or not sample
                or not seen or seen[3] != sample or seen[1] != soc
                or getattr(self, '_wake_permit', None) or getattr(self, '_wake_stopping', None)
                or reason not in ('forecast_cost', 'waiting_for_battery_soc')):
            return reason
        ids = tuple(self._config_entity_id(k) for k in (
            CONF_BATTERY_DISCHARGE_POWER_SENSOR, CONF_BATTERY_DISCHARGED_ENERGY_SENSOR))
        if not all(ids) or len(set(ids)) != len(ids):
            return reason
        t = now.timestamp()
        age = t - sample.timestamp()
        if not 0 <= age < 3600:
            return reason
        power, meter = (self.hass.states.get(entity) for entity in ids)
        for state in (power, meter):
            changed = getattr(state, 'last_changed', None)
            if (not isinstance(changed, datetime) or not changed.tzinfo
                    or changed.timestamp() > t or state.attributes.get('restored')):
                return reason
        if (power.attributes.get('unit_of_measurement') != 'W'
                or meter.attributes.get('unit_of_measurement') != 'kWh'):
            return reason
        for state, max_age in ((power, 25), (meter, 3600)):
            reported = getattr(state, 'last_reported', None)
            if (not isinstance(reported, datetime) or not reported.tzinfo
                    or not state.last_changed.timestamp() <= reported.timestamp() <= t
                    or t - reported.timestamp() > max_age):
                return reason
        draw = max(limits[1], discharge / ETA)
        watts = _coerce_float(power.state)
        kwh = _coerce_float(meter.state)
        if (watts is None or not 0 < watts <= draw * 1000 or kwh is None
                or not isfinite(kwh) or kwh < 0):
            return reason
        # A requested mode is not evidence of discharge. Require both real
        # power and a consistent gross energy meter for a rolling extension.
        protected = (capacity == 10. and floor == 2. and limits[1] == 6. and soc > 20
                     and self._config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT) == 20)
        key = (ids, seen[0], sample.timestamp(), capacity, floor, draw, step, protected)
        report = power.last_reported.timestamp()
        meter_report = meter.last_reported.timestamp()
        # A new SOC step may have zero software budget near the floor. Keep
        # only a still-live, independently protected session across that step.
        rollover = (protected and continuing == HOME and prior and prior[0][:2] == key[:2]
                    and prior[0][3:] == key[3:] and prior[0][2] < key[2] and age <= 60)
        if not rollover and (not prior or prior[0] != key or continuing != HOME):
            if age <= 60 and windows[0]['execute_until'] != windows[0]['start']:
                self._discharge_trace = (key, age, kwh, t, report, watts, kwh, 0., meter_report, meter_report)
            return reason
        (_, delay, base, last, prev_report, prev_w, prev_kwh, integral, prev_meter, confirmed) = prior
        if (not 0 <= t-last <= 55 or report < prev_report or kwh < prev_kwh
                or meter_report < prev_meter or (kwh > prev_kwh and (
                    meter_report <= prev_meter or meter.last_changed.timestamp() <= prev_meter))):
            return reason
        if rollover:
            delay, base, integral = age, kwh, 0.
        else:
            integral += max(prev_w, watts) * (t-last) / 3600000
        delta = kwh - base
        # A stuck counter or SOC must not extend operation indefinitely.
        resolution = capacity * max(1., abs(step or 1.)) / 100
        if abs(integral - delta) > .12 or max(integral, delta) > 2 * resolution + .001:
            return reason
        # After a reporting gap, identical replays cannot confirm the gap.
        # Only a genuine increment can re-establish continuous reporting.
        if kwh > prev_kwh:
            confirmed = meter.last_changed.timestamp()
        elif meter_report - confirmed <= 60:
            confirmed = meter_report
        self._discharge_trace = (key, delay, base, t, report, watts, kwh, integral,
                                 meter_report, confirmed)
        meter_age = t - confirmed
        if protected:
            # The independent inverter cutoff, not the coarse counter, guards
            # the last SOC step. Neither stale source gets a fresh deadline.
            until = t + min(90, 3600 - age, 3600 - meter_age)
        else:
            # Debit the entire unconfirmed interval at maximum draw, plus lag.
            if meter_age > 60 and (delta <= 0 or meter.last_changed.timestamp() <= sample.timestamp() + delay):
                return reason
            spent = max(integral, delta + .11) / ETA + draw * (delay + 60 + meter_age) / 3600
            left = capacity * soc / 100 - floor - resolution - spent
            until = t + min(90, 3600 - age, left * 3600 / draw - STOP_GUARD)
        if until <= t:
            return reason
        # Only lengthen the uninterrupted HOME prefix, not any later start.
        extended = False
        for window in windows:
            start = datetime.fromisoformat(window['start']).timestamp()
            if window['mode'] != HOME or start >= until:
                break
            end = min(until, datetime.fromisoformat(window['end']).timestamp())
            if end > datetime.fromisoformat(window['execute_until']).timestamp():
                window['execute_until'] = datetime.fromtimestamp(end, now.tzinfo).isoformat()
                extended = True
        return 'forecast_cost' if extended else reason

    @staticmethod
    def _home_wake_budget(t, observed, soc, step, floor, draw, duration):
        """Estimate from standby SOC, never re-date it or infer a physical stop."""
        if not 0 <= t - observed <= 86400:
            return False
        # Reserve one sensor step, one point for idle losses and full-power
        # run-on on both sides of this single attempt. Not proof of isolation.
        energy = 10 * (soc - max(1., abs(step or 0.)) - 1.) / 100
        return energy - draw * (duration + 2 * STOP_GUARD) / 3600 > floor

    def _isolation_config(self) -> tuple[str, float] | None:
        entity = self._config.get('battery_isolated_sensor')
        loss = self._config.get('battery_standby_loss_w')
        if (not isinstance(entity, str) or not entity.startswith('binary_sensor.')
                or isinstance(loss, bool) or not isinstance(loss, (int, float))
                or not isfinite(loss) or loss <= 0):
            return None
        return entity, loss

    def _protected_wake(self, windows, reason, now, sample, soc, capacity, floor, limits,
                        continuing, permit, step, discharge):
        """Use the displayed SOC once while a protected APX wakes up.

        Never date the reading forward or issue a second start after reload.
        """
        seen = getattr(self, '_soc_seen', None)
        mode = windows[0]['mode'] if windows else OFF
        if mode not in (HOME, GRID) or reason != 'waiting_for_battery_soc':
            return reason
        home = mode == HOME
        t = now.timestamp()
        if (not limits or (home and self._config.get('battery_isolated_sensor'))
                or capacity != 10 or floor not in (2, 6) or not seen or seen[1] != soc
                or self._config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT) != 20
                or not 20 <= soc <= 100 or (not home and soc == 100)
                or (sample and t - sample.timestamp() < 1800)):
            return reason
        if home and limits[1] != 6:
            return reason
        duration = 900 if home else 600
        # The optimizer splits even a single uninterrupted action at price
        # boundaries. Count only the contiguous part it actually selected.
        prefix = []
        end = t
        for window in windows:
            if window['mode'] != mode or datetime.fromisoformat(window['start']).timestamp() != end:
                break
            end = datetime.fromisoformat(window['end']).timestamp()
            prefix.append((window, end))
            if end >= t + duration:
                break
        if end <= t:
            return reason
        profile = (mode, seen[0], soc, limits, floor, step, discharge)
        if permit:
            prior, deadline = permit
            if prior != profile or continuing != mode or t >= deadline:
                return reason
            deadline = min(deadline, end)
        else:
            used = getattr(self, '_grid_wake_used', None)
            if continuing != OFF or used == _SPENT_UNKNOWN or end - t < 360:
                return reason
            observed = seen[2].timestamp()
            prior_seconds = 0.
            if used == [seen[0], soc]:
                last, stopped = self._last_direction
                if (not home or last != HOME or stopped <= observed
                        or getattr(self, '_measured_home', None) != (seen[0], soc, observed)):
                    return reason
                if t < stopped + STOP_GUARD:
                    return self._hold_for_stop(windows)
                # Count even gaps before the last OFF at maximum draw. The
                # budget includes both that stop's run-on and the new one.
                prior_seconds = stopped - observed
            if home and not self._home_wake_budget(t, observed, soc, step, floor,
                                                   max(limits[1], discharge / ETA), duration + prior_seconds):
                return 'battery_home_energy_uncertain'
            deadline = min(end, t + duration)
        self._protected_permit = (profile, deadline)
        for window, stop in prefix:
            window['execute_until'] = datetime.fromtimestamp(min(stop, deadline), now.tzinfo).isoformat()
            if stop >= deadline:
                break
        return 'awaiting_start_feedback'

    def _standby_reasons(self, windows, soc, limits, now):
        """Explain a withheld preview, without modifying its execution deadlines."""
        seen = getattr(self, '_soc_seen', None)
        if not windows or not seen or seen[1] != soc:
            return ['waiting_for_battery_soc']
        upcoming = next((w['mode'] for w in windows if w['mode'] != OFF), None)
        if upcoming is None:
            return ['forecast_cost']
        if not limits:
            return ['battery_preview_only']
        if windows[0]['mode'] == OFF:
            return ['scheduled_standby']
        if upcoming in (HOME, GRID) and getattr(self, '_grid_wake_used', None) in (_SPENT_UNKNOWN, [seen[0], soc]):
            return ['battery_start_budget_spent']
        return ['waiting_for_battery_soc']

    def _standby_start(self, windows, reason, now, sample, soc, step, capacity, floor,
                       limits, discharge, continuing):
        """Keep the physical stop guard even after an OFF replan or expiry."""
        t = now.timestamp()
        last, stopped = getattr(self, '_last_direction', (OFF, 0.))
        for begin, end, mode in getattr(self, '_released_intervals', ()):
            if begin <= t and min(t, end) > stopped:
                last, stopped = mode, min(t, end)
        if continuing != OFF:
            last, stopped = continuing, t
        self._last_direction = last, stopped
        self._released_intervals = ()
        result = self._authorize_start(windows, reason, now, sample, soc, step, capacity,
                                       floor, limits, discharge, continuing)
        intervals = []
        for w in windows:
            if w['execute_until'] == w['start'] or w['mode'] == OFF:
                continue
            begin = datetime.fromisoformat(w['start']).timestamp()
            end = datetime.fromisoformat(w['execute_until']).timestamp()
            if last != OFF and (last == HOME) != (w['mode'] == HOME) and begin < stopped + STOP_GUARD:
                self._protected_permit = self._wake_permit = None
                return self._hold_for_stop(windows)
            intervals.append((begin, end, w['mode']))
        # Spend a one-shot observation only after the direction guard accepts
        # the release. A veto above publishes OFF, not a physical attempt.
        seen = getattr(self, '_soc_seen', None)
        if intervals and seen and seen[1] == soc:
            # A measured HOME release spends energy, not the protected wake.
            # A wake (even one interrupted immediately) or any other release
            # consumes that distinction until a genuine numeric transition.
            key = (seen[0], soc, seen[2].timestamp())
            measured = (sample and sample == seen[3] == seen[2] and result == 'forecast_cost'
                        and capacity == 10 and limits and max(limits[1], discharge / ETA) == 6
                        and not self._config.get('battery_isolated_sensor')
                        and all(mode == HOME for _, _, mode in intervals)
                        and (getattr(self, '_grid_wake_used', None) is None
                             or getattr(self, '_measured_home', None) == key))
            self._measured_home = key if measured else None
            self._grid_wake_used = [seen[0], soc]
        if intervals and sample and seen and seen[3] == sample and seen[1] == soc:
            self._used_wake_sample = (seen[0], sample.timestamp())
        self._released_intervals = intervals
        return result

    def _authorize_start(self, windows, reason, now, sample, soc, step, capacity, floor,
                       limits, discharge, continuing):
        """Apply stop guards before any one-shot standby release."""
        protected = getattr(self, '_protected_permit', None)
        self._protected_permit = None
        permit = getattr(self, '_wake_permit', None)
        self._wake_permit = None  # interrupted attempts cannot resume
        t = now.timestamp()
        stopping = self._record_probe_stop(t)
        if stopping:
            stopped_at, entity = stopping
            if t < stopped_at + STOP_GUARD or not self._isolation_times(entity, stopped_at, t):
                return self._hold_for_stop(windows)
            self._wake_stopping = None
        result = self._evaluate_start(windows, reason, now, sample, soc, step, capacity,
                                      floor, limits, discharge, continuing, permit)
        if not permit:
            return self._protected_wake(windows, result, now, sample, soc, capacity, floor,
                                        limits, continuing, protected, step, discharge)
        if permit:
            profile, _, deadline = permit
            # The sensor independently publishes OFF at expiry, even without
            # a coordinator refresh. A late SOC can otherwise reverse that OFF.
            if (t >= deadline or continuing != HOME or not windows or windows[0]['mode'] != HOME
                    or windows[0]['execute_until'] == windows[0]['start']):
                self._wake_permit = None
                self._wake_stopping = (min(t, deadline), profile[1])
                return self._hold_for_stop(windows)
        return result

    @staticmethod
    def _hold_for_stop(windows, reason='waiting_for_battery_stop'):
        for window in windows:
            window['execute_until'] = window['start']
        return reason

    def _isolation_times(self, entity, earliest, t):
        proof = self.hass.states.get(entity)
        if not proof or proof.state != 'on' or proof.attributes.get('restored'):
            return None
        since = getattr(proof, 'last_changed', None)
        reported = getattr(proof, 'last_reported', None)
        if (not isinstance(since, datetime) or not since.tzinfo
                or not isinstance(reported, datetime) or not reported.tzinfo
                or not earliest <= since.timestamp() <= reported.timestamp() <= t
                or t - reported.timestamp() > 60):
            return None
        return since, reported

    def _evaluate_start(self, windows, reason, now, sample, soc, step, capacity, floor,
                        limits, discharge, continuing, permit):
        if continuing == HOME and soc is not None and soc * capacity <= floor * 100:
            return self._hold_for_stop(windows)
        seen = getattr(self, '_soc_seen', None)
        if not (sample and seen and seen[3] == sample and seen[1] == soc):
            return reason
        key = (seen[0], sample.timestamp())
        if any(w['execute_until'] != w['start'] for w in windows):
            return reason
        if (reason != 'waiting_for_battery_soc' or not limits or not windows
                or windows[0]['mode'] != HOME or not 1800 <= now.timestamp()-key[1] <= 86400):
            return reason
        isolation = self._isolation_config()
        if isolation is None:
            return reason
        entity, loss = isolation
        profile = (key, entity, loss, limits, capacity, floor, discharge, step)
        t = now.timestamp()
        first = windows[0]
        end = datetime.fromisoformat(first['end']).timestamp()
        if getattr(self, '_used_wake_sample', None) == key:
            if not permit or permit[0] != profile or continuing != HOME:
                return reason
            start, deadline = permit[1:]
            if not start <= t < deadline:
                return reason
            deadline = min(deadline, end)
        else:
            if (continuing != OFF or end - t < 360
                    or getattr(self, '_grid_wake_used', None) == [seen[0], soc]):
                return reason
            times = self._isolation_times(entity, key[1], t)
            if not times:
                return reason
            since, reported = times
            # Bound all time before isolation at full power, then idle loss,
            # then a six-minute discharge and delayed stop at full power.
            draw = max(limits[1], discharge / ETA)
            uncertainty = capacity * max(1., abs(step or 0.)) / 100
            unobserved = since.timestamp() - key[1] + (t - reported.timestamp())
            drain = draw * (unobserved + 360 + STOP_GUARD) / 3600
            drain += loss * (t-since.timestamp()) / 3600000
            if capacity * soc / 100 - uncertainty - drain <= floor:
                return reason
            start, deadline = t, t + 360
        self._wake_permit = (profile, start, deadline)
        first['execute_until'] = datetime.fromtimestamp(deadline, now.tzinfo).isoformat()
        return 'awaiting_start_feedback'

    def _soc_observation(self, entity, percent, changed, restored, now):
        """Only a numeric transition observed in this session grants a new budget."""
        prior = getattr(self, '_soc_seen', None)
        if (percent is None or restored or changed is None or changed.tzinfo is None
                or changed.timestamp() > now.timestamp()):
            self._soc_seen = None
            return None
        # Do not let a delayed packet reset the baseline, even across a gap.
        if not hasattr(self, '_soc_high_water'):
            self._soc_high_water = {}
        stamp = changed.timestamp()
        high = self._soc_high_water.get(entity)
        baseline = getattr(self, '_soc_baseline', None)
        if high is None and baseline and baseline[0] == entity:
            # After reload the exact live report may still be eligible, but
            # an older or contradictory report cannot seed a transition.
            if stamp < baseline[3] or (stamp == baseline[3] and percent != baseline[1]):
                return None
        if high is not None and stamp <= high:
            if stamp == high and prior and prior[0] == entity and prior[1] == percent:
                return prior[3]
            self._soc_seen = None
            return None
        self._soc_high_water[entity] = stamp
        sample = None
        if prior and prior[0] == entity:
            if percent == prior[1]:
                # Repeated values are not new observations.
                changed, sample = prior[2:]
            elif changed.timestamp() > prior[2].timestamp():
                sample = changed
                self._grid_wake_used = None
        elif not prior:
            # A gap invalidates the sample, not the age of an unchanged SOC.
            if baseline and baseline[:2] == (entity, percent):
                changed = datetime.fromtimestamp(baseline[2], changed.tzinfo)
        self._soc_baseline = (entity, percent, changed.timestamp(), stamp)
        if getattr(self, '_measured_home', None) != self._soc_baseline[:3]:
            self._measured_home = None
        self._soc_seen = (entity, percent, changed, sample)
        return sample

    async def _async_refresh_plan(self) -> PlannerResult:
        """Fetch data and calculate planner output."""
        update_start = perf_counter()
        planner_kind = None
        try:
            now = dt_util.now()
            planner_kind = str(self._config.get(CONF_PLANNER_KIND, PLANNER_KIND_BATTERY))
            if planner_kind == PLANNER_KIND_DEMAND:
                from .demand_coordinator import async_demand_result
                result = await async_demand_result(self, now)
                from .household import HouseholdOverview
                if isinstance(self.planner_entry, HouseholdOverview):
                    from .smart_overview import async_overview_metrics
                    result.overview_metrics = await async_overview_metrics(self, now, result)
                errors = tuple(result.source_errors)
                if errors != getattr(self, '_last_demand_source_errors', ()):
                    if errors:
                        _LOGGER.warning("Consumption forecast %s: %s", self.planner_entry.entry_id, errors)
                    self._last_demand_source_errors = errors
                if result.status in ('ready', 'ready_with_warnings', 'waiting_for_demand_configuration'):
                    self._cancel_source_error_retry()
                else:
                    self._schedule_source_error_retry()
                return result
            external_demand = None
            demand_error = None
            forecast_sensor = self._config_entity_id(CONF_DEMAND_FORECAST_SENSOR)
            if planner_kind == PLANNER_KIND_BATTERY and forecast_sensor:
                try:
                    from .household import is_self_forecast
                    if is_self_forecast(self.hass, self.planner_entry.entry_id, forecast_sensor):
                        raise ValueError('self_forecast')
                    external_demand = read_forecast(self.hass.states.get(forecast_sensor), now=now,
                        horizon_end=now.replace(hour=0, minute=0, second=0, microsecond=0)+timedelta(days=2))
                except ValueError as err:
                    demand_error = str(err)
            price_sensor = self._config_entity_id(CONF_PRICE_SENSOR) or str(self._config.get(CONF_PRICE_SENSOR, ''))
            export_price_sensor = self._config_entity_id(CONF_EXPORT_PRICE_SENSOR)
            solar_sensor = self._config_entity_id(CONF_SOLCAST_TODAY_SENSOR)
            solar_tomorrow_sensor = self._config_entity_id(CONF_SOLCAST_TOMORROW_SENSOR)
            local = getattr(getattr(self, 'shared_sources', None), 'solar', None)
            use_local = planner_kind == PLANNER_KIND_BATTERY and bool(self._config.get('solar_subentry_id'))
            if use_local:
                solar_sensor = solar_tomorrow_sensor = None
            total_energy_sensor = self._config_entity_id(CONF_TOTAL_ENERGY_SENSOR)
            if forecast_sensor:
                total_energy_sensor = None
            battery_soc_sensor = self._config_entity_id(CONF_BATTERY_SOC_SENSOR)

            price_state = self.hass.states.get(price_sensor)
            export_price_state = self.hass.states.get(export_price_sensor) if export_price_sensor else None
            solar_state = self.hass.states.get(solar_sensor) if solar_sensor else None
            solar_tomorrow_state = self.hass.states.get(solar_tomorrow_sensor) if solar_tomorrow_sensor else None
            total_energy_state = self.hass.states.get(total_energy_sensor) if total_energy_sensor else None
            battery_soc_state = self.hass.states.get(battery_soc_sensor) if battery_soc_sensor else None

            if battery_soc_sensor and battery_soc_state is None:
                similar = sorted(
                    s.entity_id
                    for s in self.hass.states.async_all()
                    if any(kw in s.entity_id.lower() for kw in ("zonnepanelen", "battery", "soc"))
                )
                _LOGGER.warning(
                    "Battery SOC entity '%s' not found in state machine. Available similar entities: %s",
                    battery_soc_sensor,
                    similar or "none",
                )

            source_status = self._build_source_status(
                price_sensor=price_sensor,
                price_state=price_state,
                export_price_sensor=export_price_sensor,
                export_price_state=export_price_state,
                solar_sensor=solar_sensor,
                solar_state=solar_state,
                solar_tomorrow_sensor=solar_tomorrow_sensor,
                solar_tomorrow_state=solar_tomorrow_state,
                total_energy_sensor=total_energy_sensor,
                total_energy_state=total_energy_state,
                battery_soc_sensor=battery_soc_sensor,
                battery_soc_state=battery_soc_state,
                planner_kind=planner_kind,
            )
            if use_local:
                source_status.pop('solcast_today_sensor', None)
                source_status.pop('solcast_tomorrow_sensor', None)
                local_result = (local.current(now) if local and local.subentry_id == self._config['solar_subentry_id'] else None)
                source_status['local_solar'] = 'ok' if local_result else 'forecast_unavailable'
                if not local_result:
                    self._invalidate_battery_replan()
                    self._schedule_source_error_retry()
                    previous = getattr(getattr(self, 'data', None), 'planned_battery_mode_windows', ())
                    self._log_changed_battery_commands(previous, (), now, 'waiting_for_solar_forecast')
                    return self._build_pending_result('waiting_for_solar_forecast', planner_kind,
                                                      source_status, self._collect_source_errors(source_status))
            source_errors = self._collect_source_errors(source_status)
            if demand_error:
                source_status['demand_forecast_sensor'] = demand_error
                source_errors = self._collect_source_errors(source_status)
            if source_errors:
                _LOGGER.warning("Smart Energy Planner source errors: %s", source_errors)
                self._schedule_source_error_retry()
            else:
                self._cancel_source_error_retry()

            if planner_kind == PLANNER_KIND_BATTERY:
                # HA may leave yesterday's tariff attributes on unavailable states.
                if price_state and price_state.state in (STATE_UNKNOWN, STATE_UNAVAILABLE, ""):
                    price_state = None
                if export_price_state and export_price_state.state in (STATE_UNKNOWN, STATE_UNAVAILABLE, ""):
                    export_price_state = None
            separate_export = planner_kind == PLANNER_KIND_BATTERY and self._has_separate_export_tariff()
            export_source = export_price_state or (None if separate_export else price_state)
            export_attributes = export_source.attributes if export_source else {}
            current_price = _coerce_float(price_state.state) if price_state else None
            export_current_price = (
                _coerce_float(export_source.state) if export_source else None
            )
            price_resolution = str(self._config.get(CONF_PRICE_RESOLUTION, PRICE_RESOLUTION_HOURLY))
            windows = extract_price_windows(
                price_state.attributes if price_state else {},
                current_price,
                price_resolution,
            )
            all_windows = extract_price_windows(
                price_state.attributes if price_state else {},
                current_price,
                price_resolution,
                include_past=True,
            )
            if planner_kind == PLANNER_KIND_BATTERY:
                # Hourly prices must not turn a missing quarter into verified export coverage.
                all_export_windows = self._build_battery_switch_windows(
                    attributes=export_attributes, current_price=export_current_price,
                    price_resolution=price_resolution, include_past=True,
                )
                export_windows = [window for window in all_export_windows if window.end > dt_util.now()]
            else:
                export_windows = extract_price_windows(export_attributes, export_current_price, price_resolution)
                all_export_windows = extract_price_windows(
                    export_attributes, export_current_price, price_resolution, include_past=True,
                )
            battery_switch_windows = self._build_battery_switch_windows(
                attributes=price_state.attributes if price_state else {},
                current_price=current_price,
                price_resolution=price_resolution,
                include_past=True,
            )
            price_average = extract_price_average(
                price_state.attributes if price_state else {},
                windows,
            )
            export_price_average = extract_price_average(
                export_attributes,
                export_windows,
            )
            if planner_kind == PLANNER_KIND_BATTERY:
                export_current_price, export_price_average, export_windows, all_export_windows = deduct_export_prices(
                    export_current_price, export_price_average, export_windows, all_export_windows,
                    export_price_deduction(self._config),
                )

            if not price_state or not windows:
                source_status["price_sensor"] = "waiting_for_price_sensor" if not price_state else "no_price_windows"
                neutral_windows = build_neutral_price_windows(current_price, hours=48)
                if planner_kind == PLANNER_KIND_BATTERY:
                    # A dashboard fallback is not a verified tariff for a command.
                    neutral_windows = [replace(window, price_known=False) for window in neutral_windows]
                windows = list(neutral_windows)
                all_windows = list(neutral_windows)
                if not separate_export:
                    export_windows = list(neutral_windows)
                    all_export_windows = list(neutral_windows)
                battery_switch_windows = list(neutral_windows)

            solar_forecast = _coerce_float(
                solar_state.attributes.get("estimate") if solar_state else None,
                default=_coerce_float(solar_state.state, default=0.0) if solar_state else 0.0,
            )
            solar_tomorrow_forecast = _coerce_float(
                solar_tomorrow_state.attributes.get("estimate") if solar_tomorrow_state else None,
                default=_coerce_float(solar_tomorrow_state.state, default=0.0) if solar_tomorrow_state else 0.0,
            )
            battery_soc_percent = _coerce_float(battery_soc_state.state if battery_soc_state else None)
            # Standby may leave SOC unchanged overnight. Keep the forecast,
            # but a repeated HA report alone must not extend an instruction.
            if battery_soc_percent is None or not 0 <= battery_soc_percent <= 100:
                battery_soc_percent = None
            window_sample = self._soc_observation(
                battery_soc_sensor, battery_soc_percent,
                getattr(battery_soc_state, 'last_changed', None),
                bool(battery_soc_state and battery_soc_state.attributes.get('restored')), now,
            )
            if planner_kind == PLANNER_KIND_BATTERY:
                await self._async_recover_legacy_home(now)
            solar_windows = extract_solar_windows(solar_state.attributes if solar_state else {})
            solar_windows.extend(
                extract_solar_windows(solar_tomorrow_state.attributes if solar_tomorrow_state else {})
            )
            all_solar_windows = extract_solar_windows(
                solar_state.attributes if solar_state else {},
                include_past=True,
            )
            all_solar_windows.extend(
                extract_solar_windows(
                    solar_tomorrow_state.attributes if solar_tomorrow_state else {},
                    include_past=True,
                )
            )
            solcast_confidence = _coerce_float(
                solar_state.attributes.get("analysis", {}).get("confidence") if solar_state else None
            )
            if planner_kind == PLANNER_KIND_BATTERY and not solar_windows and solar_forecast and solar_forecast > 0:
                fallback_today_windows = build_fallback_solar_windows(solar_forecast)
                solar_windows = [*solar_windows, *fallback_today_windows]
                all_solar_windows = [*all_solar_windows, *fallback_today_windows]
            if (
                planner_kind == PLANNER_KIND_BATTERY
                and solar_tomorrow_state
                and not any(window.start.date() > dt_util.now().date() for window in solar_windows)
                and solar_tomorrow_forecast
                and solar_tomorrow_forecast > 0
            ):
                fallback_tomorrow_windows = build_fallback_solar_windows_for_day(
                    solar_tomorrow_forecast,
                    day_offset=1,
                )
                solar_windows.extend(fallback_tomorrow_windows)
                all_solar_windows.extend(fallback_tomorrow_windows)
            solar_windows = merge_solar_windows(solar_windows)
            all_solar_windows = merge_solar_windows(all_solar_windows)
            if use_local and local:
                solar_forecast = local_result['today']
                solar_tomorrow_forecast = local_result['tomorrow']
                all_solar_windows = local.windows(now)
                solar_windows = [w for w in all_solar_windows if w.end.timestamp() > now.timestamp()]
            if planner_kind == PLANNER_KIND_BATTERY:
                battery_price_horizon_end = (now + timedelta(days=2)).replace(
                    hour=0,
                    minute=0,
                    second=0,
                    microsecond=0,
                )
                if battery_price_horizon_end <= now:
                    battery_price_horizon_end += timedelta(days=1)
                battery_price_horizon_end = max(
                    [window.end for window in [*all_windows, *all_solar_windows]] + [battery_price_horizon_end],
                    default=now + timedelta(days=1),
                )
                all_windows = extend_price_window_tail(
                    windows=all_windows,
                    horizon_end=battery_price_horizon_end,
                    fallback_price=current_price,
                )
                all_export_windows = extend_price_window_tail(
                    windows=all_export_windows,
                    horizon_end=battery_price_horizon_end,
                    fallback_price=export_current_price,
                )
                battery_switch_windows = extend_price_window_tail(
                    windows=battery_switch_windows,
                    horizon_end=battery_price_horizon_end,
                    fallback_price=current_price,
                )
            if solar_state and solar_forecast <= 0 and not solar_windows:
                source_status["solcast_today_sensor"] = "no_solcast_forecast_data"
            elif solar_state and solar_forecast is None:
                source_status["solcast_today_sensor"] = "invalid_solcast_value"
            if solar_tomorrow_state and solar_tomorrow_forecast <= 0 and not any(
                window.start.date() > dt_util.now().date() for window in all_solar_windows
            ):
                source_status["solcast_tomorrow_sensor"] = "no_solcast_forecast_data"
            elif solar_tomorrow_state and solar_tomorrow_forecast is None:
                source_status["solcast_tomorrow_sensor"] = "invalid_solcast_value"

            if demand_error:
                # Keep source diagnostics visible while withholding battery commands.
                self._invalidate_battery_replan()
                previous = getattr(getattr(self, 'data', None), 'planned_battery_mode_windows', ())
                self._log_changed_battery_commands(previous, (), now, 'waiting_for_demand_forecast')
                result = self._build_pending_result('waiting_for_demand_forecast', planner_kind,
                    source_status, self._collect_source_errors(source_status))
                result.current_price = current_price
                result.current_export_price = export_current_price
                result.battery_soc_percent = battery_soc_percent
                start = now.replace(hour=0, minute=0, second=0, microsecond=0)
                end = battery_price_horizon_end
                result.upcoming_energy_price_windows = self._serialize_card_prices(
                    all_windows, now=now, horizon_end=end)
                result.upcoming_export_price_windows = self._serialize_price_windows(
                    all_export_windows, horizon_start=start, horizon_end=end)
                result.estimated_hourly_solar_forecast = self._serialize_solar_windows(
                    all_solar_windows, horizon_start=start, horizon_end=end)
                capacity = float(self._config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH))
                if battery_soc_percent is not None:
                    result.battery_total_energy_kwh = round(capacity*battery_soc_percent/100, 3)
                    result.battery_remaining_capacity_kwh = max(0, round(capacity-result.battery_total_energy_kwh, 3))
                    result.battery_energy_available_kwh = max(0, round(result.battery_total_energy_kwh
                        - capacity*result.battery_min_soc_percent/100, 3))
                self._schedule_source_error_retry()
                return result

            total_energy_daily_average = (
                await self._async_get_average_daily_usage(total_energy_sensor)
                if total_energy_state and total_energy_sensor
                else 0.0
            )

            if total_energy_state and total_energy_daily_average <= 0:
                source_status["total_energy_sensor"] = "no_total_energy_history_yet"
            if (
                planner_kind == PLANNER_KIND_BATTERY
                and battery_soc_state is not None
                and battery_soc_state.state not in (STATE_UNAVAILABLE, STATE_UNKNOWN, "")
                and battery_soc_percent is None
            ):
                source_status["battery_soc_sensor"] = (
                    f"invalid_battery_soc_value ({battery_soc_sensor}: state={battery_soc_state.state!r})"
                )

            # Re-check after late-discovered overrides (e.g. no_total_energy_history_yet
            # is set above, after the initial retry decision at the top of this method).
            late_source_errors = self._collect_source_errors(source_status)
            if late_source_errors:
                if late_source_errors != source_errors:
                    _LOGGER.warning("Smart Energy Planner late source errors: %s", late_source_errors)
                self._schedule_source_error_retry()
            elif not source_errors:
                self._cancel_source_error_retry()

            if planner_kind != PLANNER_KIND_BATTERY:
                total_energy_daily_average = 0.0
                non_heating_daily_average = 0.0
                hourly_demand_table: dict[str, float] = {}
                demand_adjustment_factor = 1.0
            else:
                non_heating_daily_average = total_energy_daily_average
                hourly_demand_table = {}
                demand_adjustment_factor = 1.0
                if total_energy_sensor and total_energy_state:
                    runtime_state = (
                        self.hass.data.get(RUNTIME_STATE, {})
                        .get(self.planner_entry.entry_id, {})
                    )
                    current_energy = _coerce_float(total_energy_state.state)
                    if current_energy is not None:
                        hourly_demand_table = await self._async_update_expected_hourly_demand_table(
                            current_value=current_energy,
                            now=now,
                            daily_average_kwh=non_heating_daily_average,
                        )
                    else:
                        hourly_demand_table = observed_hourly_demand_table(
                            runtime_state.get(_EXPECTED_DEMAND_TABLE_KEY),
                            None,
                        )
                    demand_adjustment_factor = (
                        _coerce_float(
                            self.hass.data.get(RUNTIME_STATE, {})
                            .get(self.planner_entry.entry_id, {})
                            .get(_EXPECTED_DEMAND_ADJUSTMENT_KEY)
                        )
                        or 1.0
                    )

            result = self._build_plan(
                external_hourly_demand=external_demand,
                planner_kind=planner_kind,
                windows=windows,
                all_windows=all_windows,
                export_windows=export_windows,
                all_export_windows=all_export_windows,
                battery_switch_windows=battery_switch_windows,
                price_average=price_average,
                export_price_average=export_price_average,
                current_price=current_price,
                solar_forecast_kwh=solar_forecast,
                solar_windows=solar_windows,
                all_solar_windows=all_solar_windows,
                solcast_confidence=solcast_confidence,
                lookback_average_kwh=total_energy_daily_average if planner_kind == PLANNER_KIND_BATTERY else 0.0,
                total_energy_daily_average_kwh=total_energy_daily_average,
                non_heating_daily_average_kwh=non_heating_daily_average,
                hourly_demand_table=hourly_demand_table,
                demand_adjustment_factor=demand_adjustment_factor,
                battery_soc_percent=battery_soc_percent,
                price_resolution=price_resolution,
                source_status=source_status,
                source_errors=self._collect_source_errors(source_status),
                live_battery_replan=planner_kind == PLANNER_KIND_BATTERY,
                **({'window_sample_at': window_sample, 'window_soc_step': window_receipts.soc_step_percent(
                    battery_soc_state.state, battery_soc_state.attributes) if battery_soc_state else None}
                   if planner_kind == PLANNER_KIND_BATTERY else {}),
            )
            if planner_kind == PLANNER_KIND_BATTERY and battery_soc_percent is not None:
                configured_battery_capacity = float(
                    self._config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH)
                )
                battery_total_energy_kwh = round(configured_battery_capacity * (battery_soc_percent / 100), 3)
                await self._async_update_battery_profit_tracking(
                    current_battery_energy_kwh=battery_total_energy_kwh,
                    current_mode=result.battery_strategy,
                    import_price=current_price,
                    export_price=export_current_price,
                )
                runtime_state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(
                    self.planner_entry.entry_id,
                    {},
                )
                self._store_battery_cycle_state_snapshot(now)
                await self._async_persist_runtime_state(runtime_state)
            if planner_kind == PLANNER_KIND_PRICE_WINDOW:
                runtime_state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(
                    self.planner_entry.entry_id, {},
                )
                if PRICE_PEAK_STATE_KEY in runtime_state:
                    await self._async_persist_runtime_state(runtime_state)
            return result
        except Exception as err:
            _LOGGER.exception("Planner update failed")
            # Always schedule a retry when an unexpected exception occurs so the
            # integration can recover without a manual reload.
            self._schedule_source_error_retry()
            planner_kind = str(self._config.get(CONF_PLANNER_KIND, PLANNER_KIND_BATTERY))
            if planner_kind == PLANNER_KIND_BATTERY:
                previous = getattr(getattr(self, 'data', None), 'planned_battery_mode_windows', ())
                self._log_changed_battery_commands(previous, (), dt_util.now(), 'planner_runtime_error')
            return self._build_pending_result(
                "planner_runtime_error",
                planner_kind,
                self._unknown_source_status(planner_kind),
                [f"planner_runtime_error: {err!s}"],
            )
        finally:
            if planner_kind == PLANNER_KIND_BATTERY:
                _LOGGER.debug("Battery planner %s update took %.1f ms",
                              self.planner_entry.entry_id, (perf_counter() - update_start) * 1000)

    def _build_pending_result(
        self, status: str, planner_kind: str, source_status: dict[str, str], source_errors: list[str]
    ) -> PlannerResult:
        battery_strategy = "accu_uit"

        return PlannerResult(
            planner_kind=planner_kind,
            status=status,
            score=0,
            recommendation="waiting_for_data",
            battery_strategy=battery_strategy,
            solar_forecast_kwh=0.0,
            current_price=None,
            price_spread=0.0,
            next_window_start=None,
            next_window_end=None,
            next_window_price=None,
            best_solar_window_start=None,
            best_solar_window_end=None,
            best_solar_window_kwh=None,
            solcast_confidence=None,
            lookback_daily_average_kwh=0.0,
            total_energy_daily_average_kwh=0.0,
            non_heating_daily_average_kwh=0.0,
            upcoming_energy_price_windows=[],
            estimated_total_home_demand_kwh=0.0,
            estimated_hourly_home_demand=[],
            estimated_hourly_solar_forecast=[],
            projected_remaining_solar_until_sunset_kwh=0.0,
            projected_remaining_home_demand_until_sunset_kwh=0.0,
            projected_solar_surplus_until_sunset_kwh=0.0,
            grid_charge_needed_until_sunset_kwh=0.0,
            battery_charge_hours_needed_until_sunset=0.0,
            target_battery_full_by_sunset=False,
            planned_grid_charge_windows=[],
            planned_solar_charge_windows=[],
            planned_battery_mode_schedule=[],
            planned_battery_mode_windows=[],
            battery_soc_percent=None,
            battery_min_soc_percent=float(
                self._config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT)
            ),
            battery_no_charge_min_soc_percent=float(self._config.get(
                CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT,
                self._config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT),
            )),
            battery_total_energy_kwh=0.0,
            battery_energy_available_kwh=0.0,
            battery_remaining_capacity_kwh=0.0,
            next_charge_opportunity_start=None,
            next_charge_window_start=None,
            next_charge_window_end=None,
            next_charge_window_hours=0.0,
            following_charge_window_start=None,
            following_charge_window_end=None,
            following_charge_window_hours=0.0,
            next_discharge_window_start=None,
            next_discharge_window_end=None,
            next_discharge_window_hours=0.0,
            next_idle_window_start=None,
            current_relevant_battery_window_start=None,
            current_relevant_battery_window_end=None,
            current_relevant_battery_window_mode=None,
            current_relevant_battery_window_expected_demand_kwh=0.0,
            current_relevant_battery_window_expected_solar_kwh=0.0,
            battery_charge_cycle_active=False,
            battery_discharge_cycle_active=False,
            home_demand_until_next_charge_kwh=0.0,
            battery_reserved_energy_kwh=0.0,
            battery_energy_available_for_discharge_kwh=0.0,
            battery_exportable_energy_kwh=0.0,
            battery_room_needed_for_solar_kwh=0.0,
            battery_charge_hours_needed_total=0.0,
            battery_full_discharge_hours=0.0,
            battery_simulated_remaining_kwh_after_discharge=0.0,
            next_high_price_window_start=None,
            next_high_price_window_price=None,
            selected_price_window=None,
            price_window_type=None,
            cheapest_price_window=None,
            tomorrow_cheapest_price_window=None,
            most_expensive_price_window=None,
            battery_min_profit_per_kwh=float(
                self._config.get(CONF_BATTERY_MIN_PROFIT_PER_KWH, DEFAULT_BATTERY_MIN_PROFIT_PER_KWH)
            ),
            price_resolution=str(self._config.get(CONF_PRICE_RESOLUTION, PRICE_RESOLUTION_HOURLY)),
            source_status=source_status,
            source_errors=source_errors,
            battery_planner_engine="dispatch_v3" if planner_kind == PLANNER_KIND_BATTERY else None,
            battery_planner_engine_reason="missing_data" if planner_kind == PLANNER_KIND_BATTERY else "disabled",
            rationale=status.replace("_", " "),
        )

    def _build_source_status(
        self,
        *,
        price_sensor: str,
        price_state,
        export_price_sensor: str | None,
        export_price_state,
        solar_sensor: str,
        solar_state,
        solar_tomorrow_sensor: str | None,
        solar_tomorrow_state,
        total_energy_sensor: str | None,
        total_energy_state,
        battery_soc_sensor: str | None,
        battery_soc_state,
        planner_kind: str,
    ) -> dict[str, str]:
        if planner_kind == PLANNER_KIND_BATTERY:
            return {
                "price_sensor": self._state_status(price_sensor, price_state),
                "export_price_sensor": self._state_status(export_price_sensor, export_price_state),
                "solcast_today_sensor": self._state_status(solar_sensor, solar_state),
                "solcast_tomorrow_sensor": self._state_status(solar_tomorrow_sensor, solar_tomorrow_state),
                "total_energy_sensor": self._state_status(total_energy_sensor, total_energy_state),
                "battery_soc_sensor": self._state_status(battery_soc_sensor, battery_soc_state),
            }

        if planner_kind == PLANNER_KIND_PRICE_WINDOW:
            return {
                "price_sensor": self._state_status(price_sensor, price_state),
            }

        return {"price_sensor": self._state_status(price_sensor, price_state)}

    def _collect_source_errors(self, source_status: dict[str, str]) -> list[str]:
        return [
            f"{name}: {status}"
            for name, status in source_status.items()
            if status not in ("ok", "not_configured")
        ]

    def _state_status(self, entity_id: str, state) -> str:
        if not entity_id:
            return "not_configured"
        if state is None:
            parts = [p.lower() for p in entity_id.replace(".", "_").split("_") if len(p) > 2]
            # Use first two significant parts + last part for broadest matching
            keywords = list({*parts[1:3], parts[-1]} if parts else set())
            similar = sorted(
                s.entity_id
                for s in self.hass.states.async_all()
                if any(kw in s.entity_id.lower() for kw in keywords)
            )[:10]
            hint = f" | similar: {similar}" if similar else " | no similar entities in state machine"
            return f"entity_not_found ({entity_id}){hint}"
        if state.state in (STATE_UNKNOWN, STATE_UNAVAILABLE, ""):
            return f"entity_unavailable ({entity_id})"
        return "ok"

    def _unknown_source_status(self, planner_kind: str) -> dict[str, str]:
        if planner_kind == PLANNER_KIND_BATTERY:
            return {
                "price_sensor": "unknown",
                "export_price_sensor": "unknown",
                "solcast_today_sensor": "unknown",
                "solcast_tomorrow_sensor": "unknown",
                "total_energy_sensor": "unknown",
                "battery_soc_sensor": "unknown",
            }

        return {
            "price_sensor": "unknown",
        }

    async def _async_update_battery_profit_tracking(
        self,
        *,
        current_battery_energy_kwh: float,
        current_mode: str,
        import_price: float | None,
        export_price: float | None,
    ) -> None:
        runtime_state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(self.planner_entry.entry_id, {})
        last_energy = _coerce_float(runtime_state.get("battery_profit_last_energy_kwh"))
        total_profit = _coerce_float(runtime_state.get("battery_profit_total_eur"), default=0.0) or 0.0
        tracked_energy = _coerce_float(runtime_state.get("battery_profit_tracked_energy_kwh"), default=0.0) or 0.0
        cost_basis = _coerce_float(runtime_state.get("battery_profit_cost_basis_eur"), default=0.0) or 0.0
        now = dt_util.now().isoformat()

        if last_energy is None:
            runtime_state["battery_profit_last_energy_kwh"] = round(current_battery_energy_kwh, 3)
            runtime_state["battery_profit_last_updated"] = now
            await self._async_persist_runtime_state(runtime_state)
            return

        delta_kwh = round(current_battery_energy_kwh - last_energy, 3)
        if abs(delta_kwh) < _BATTERY_PROFIT_NOISE_FLOOR_KWH:
            runtime_state["battery_profit_last_energy_kwh"] = round(current_battery_energy_kwh, 3)
            runtime_state["battery_profit_last_updated"] = now
            # Persist the updated baseline so a restart cannot lose precision
            # by comparing a fresh SoC reading against a stale disk baseline.
            await self._async_persist_runtime_state(runtime_state)
            return

        if delta_kwh > 0 and current_mode == "laden_van_net" and import_price is not None:
            tracked_energy += delta_kwh
            cost_basis += delta_kwh * import_price
        elif delta_kwh > 0 and current_mode == "laden_met_zonne_energie" and export_price is not None:
            tracked_energy += delta_kwh
            cost_basis += delta_kwh * export_price
        elif delta_kwh < 0 and current_mode in ("ontladen", "ontladen_naar_net"):
            discharged_kwh = min(-delta_kwh, tracked_energy)
            if discharged_kwh > 0:
                average_cost = cost_basis / tracked_energy if tracked_energy > 0 else 0.0
                realized_price = (
                    import_price if current_mode == "ontladen" else export_price
                )
                if realized_price is not None:
                    total_profit += discharged_kwh * (realized_price - average_cost)
                tracked_energy = max(0.0, tracked_energy - discharged_kwh)
                cost_basis = max(0.0, cost_basis - (average_cost * discharged_kwh))

        runtime_state["battery_profit_total_eur"] = round(total_profit, 4)
        runtime_state["battery_profit_tracked_energy_kwh"] = round(max(0.0, tracked_energy), 4)
        runtime_state["battery_profit_cost_basis_eur"] = round(max(0.0, cost_basis), 4)
        runtime_state["battery_profit_last_energy_kwh"] = round(current_battery_energy_kwh, 3)
        runtime_state["battery_profit_last_updated"] = now
        await self._async_persist_runtime_state(runtime_state)

    async def _async_update_expected_hourly_demand_table(
        self,
        *,
        current_value: float,
        now: datetime,
        daily_average_kwh: float,
    ) -> dict[str, float]:
        """Maintain compact learned hourly demand stats and an expected table."""
        runtime_state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(
            self.planner_entry.entry_id, {}
        )
        stats: dict[str, dict[str, Any]] = dict(runtime_state.get(_EXPECTED_DEMAND_STATS_KEY) or {})
        table: dict[str, float] = dict(runtime_state.get(_EXPECTED_DEMAND_TABLE_KEY) or {})
        last_value = _coerce_float(runtime_state.get(_EXPECTED_DEMAND_LAST_VALUE_KEY))
        last_hour_key = runtime_state.get(_EXPECTED_DEMAND_LAST_HOUR_KEY)
        last_ts_raw = runtime_state.get(_EXPECTED_DEMAND_LAST_TS_KEY)
        current_hour_key = now.weekday() * 24 + now.hour
        changed = False

        if last_value is None or last_hour_key is None:
            # First call: store the baseline without updating any slot.
            runtime_state[_EXPECTED_DEMAND_LAST_VALUE_KEY] = round(current_value, 3)
            runtime_state[_EXPECTED_DEMAND_LAST_HOUR_KEY] = current_hour_key
            runtime_state[_EXPECTED_DEMAND_LAST_TS_KEY] = now.isoformat()
            changed = True
        elif last_hour_key != current_hour_key:
            # The hour has turned: compute consumption of the completed hour.
            last_ts = dt_util.parse_datetime(last_ts_raw) if last_ts_raw else None
            elapsed_hours = (
                max(0.1, (now - last_ts).total_seconds() / 3600) if last_ts else 1.0
            )
            delta = current_value - last_value
            # If HA was down for more than one hour normalise to per-hour.
            hourly_delta = delta / elapsed_hours if elapsed_hours > 1.5 else delta
            # Cap and reject negatives (meter reset / rollover).
            if 0.0 <= hourly_delta <= _DEMAND_PROFILE_MAX_KWH_PER_HOUR:
                slot = str(last_hour_key)
                completed_hour_start = (last_ts or now).replace(minute=0, second=0, microsecond=0)
                self._update_today_demand_adjustment(
                    runtime_state,
                    hour_start=completed_hour_start,
                    actual_kwh=hourly_delta,
                    expected_kwh=_demand_profile_value_for_time(table, completed_hour_start),
                    now=now,
                )
                stats = update_expected_hourly_demand_stats(
                    stats,
                    slot_key=slot,
                    measured_kwh=hourly_delta,
                )
            runtime_state[_EXPECTED_DEMAND_LAST_VALUE_KEY] = round(current_value, 3)
            runtime_state[_EXPECTED_DEMAND_LAST_HOUR_KEY] = current_hour_key
            runtime_state[_EXPECTED_DEMAND_LAST_TS_KEY] = now.isoformat()
            runtime_state[_EXPECTED_DEMAND_STATS_KEY] = stats
            changed = True
        else:
            last_ts = dt_util.parse_datetime(last_ts_raw) if last_ts_raw else None
            elapsed_hours = (
                max(0.0, (now - last_ts).total_seconds() / 3600) if last_ts else 0.0
            )
            partial_delta = current_value - last_value
            if (
                elapsed_hours >= _DEMAND_TODAY_PARTIAL_MIN_HOURS
                and 0.0 <= partial_delta <= _DEMAND_PROFILE_MAX_KWH_PER_HOUR
            ):
                current_hour_start = now.replace(minute=0, second=0, microsecond=0)
                expected_kwh = _demand_profile_value_for_time(table, current_hour_start)
                if expected_kwh is not None and expected_kwh > 0:
                    partial_expected_kwh = expected_kwh * min(1.0, elapsed_hours)
                    changed = self._refresh_today_demand_adjustment(
                        runtime_state,
                        now=now,
                        partial_actual_kwh=partial_delta,
                        partial_expected_kwh=partial_expected_kwh,
                    ) or changed

        if changed or not table:
            table = build_expected_hourly_demand_table(
                stats,
                daily_average_kwh=daily_average_kwh,
            )
            runtime_state[_EXPECTED_DEMAND_TABLE_KEY] = table
            runtime_state[_EXPECTED_DEMAND_STATS_KEY] = stats
            await self._async_persist_runtime_state(runtime_state)

        return observed_hourly_demand_table(table, None)

    def _update_today_demand_adjustment(
        self,
        runtime_state: dict[str, Any],
        *,
        hour_start: datetime,
        actual_kwh: float,
        expected_kwh: float | None,
        now: datetime,
    ) -> None:
        today_key = dt_util.as_local(now).date().isoformat()
        today_state = runtime_state.get(_EXPECTED_DEMAND_TODAY_KEY)
        if not isinstance(today_state, dict) or today_state.get("date") != today_key:
            today_state = {
                "date": today_key,
                "actual_kwh": 0.0,
                "expected_kwh": 0.0,
                "completed_hours": 0,
                "seen_slots": [],
            }

        slot_key = str(dt_util.as_local(hour_start).weekday() * 24 + dt_util.as_local(hour_start).hour)
        seen_slots = {str(slot) for slot in today_state.get("seen_slots", [])}
        if slot_key in seen_slots:
            runtime_state[_EXPECTED_DEMAND_TODAY_KEY] = today_state
            return
        seen_slots.add(slot_key)

        today_state["actual_kwh"] = round(
            _coerce_float(today_state.get("actual_kwh"), default=0.0) + actual_kwh,
            4,
        )
        if expected_kwh is not None and expected_kwh > 0:
            today_state["expected_kwh"] = round(
                _coerce_float(today_state.get("expected_kwh"), default=0.0) + expected_kwh,
                4,
            )
        today_state["completed_hours"] = int(today_state.get("completed_hours", 0)) + 1
        today_state["seen_slots"] = sorted(seen_slots)
        runtime_state[_EXPECTED_DEMAND_TODAY_KEY] = today_state

        if (
            today_state["completed_hours"] >= _DEMAND_TODAY_ADJUSTMENT_MIN_COMPLETED_HOURS
            and _coerce_float(today_state.get("expected_kwh"), default=0.0) >= _DEMAND_TODAY_ADJUSTMENT_MIN_EXPECTED_KWH
        ):
            self._refresh_today_demand_adjustment(runtime_state, now=now)

    def _refresh_today_demand_adjustment(
        self,
        runtime_state: dict[str, Any],
        *,
        now: datetime,
        partial_actual_kwh: float = 0.0,
        partial_expected_kwh: float = 0.0,
    ) -> bool:
        today_key = dt_util.as_local(now).date().isoformat()
        today_state = runtime_state.get(_EXPECTED_DEMAND_TODAY_KEY)
        if not isinstance(today_state, dict) or today_state.get("date") != today_key:
            return False

        completed_hours = int(today_state.get("completed_hours", 0))
        expected_total = (
            (_coerce_float(today_state.get("expected_kwh"), default=0.0) or 0.0)
            + max(0.0, partial_expected_kwh)
        )
        if expected_total < _DEMAND_TODAY_ADJUSTMENT_MIN_EXPECTED_KWH:
            return False
        if completed_hours < _DEMAND_TODAY_ADJUSTMENT_MIN_COMPLETED_HOURS and partial_expected_kwh <= 0:
            return False

        actual_total = (
            (_coerce_float(today_state.get("actual_kwh"), default=0.0) or 0.0)
            + max(0.0, partial_actual_kwh)
        )
        raw_factor = actual_total / expected_total
        weight = (
            _DEMAND_TODAY_ADJUSTMENT_DOWN_WEIGHT
            if raw_factor < 1.0
            else _DEMAND_TODAY_ADJUSTMENT_UP_WEIGHT
        )
        damped_factor = 1.0 + ((raw_factor - 1.0) * weight)
        new_factor = round(
            min(DEMAND_ADJUSTMENT_MAX_FACTOR, max(DEMAND_ADJUSTMENT_MIN_FACTOR, damped_factor)),
            3,
        )
        previous_factor = _coerce_float(runtime_state.get(_EXPECTED_DEMAND_ADJUSTMENT_KEY), default=1.0)
        if previous_factor == new_factor:
            return False

        runtime_state[_EXPECTED_DEMAND_ADJUSTMENT_KEY] = new_factor
        today_state["last_adjustment_factor"] = new_factor
        if partial_expected_kwh > 0:
            today_state["partial_actual_kwh"] = round(max(0.0, partial_actual_kwh), 4)
            today_state["partial_expected_kwh"] = round(max(0.0, partial_expected_kwh), 4)
        runtime_state[_EXPECTED_DEMAND_TODAY_KEY] = today_state
        return True

    async def _async_persist_runtime_state(self, runtime_state: dict[str, Any]) -> None:
        # Battery and peak planners share the same store; serialize each read-modify-write.
        lock = self.hass.data.setdefault(f"{DOMAIN}_runtime_store_lock", asyncio.Lock())
        async with lock:
            store = Store[dict[str, Any]](self.hass, STORAGE_VERSION, STORAGE_KEY)
            data = await store.async_load() or {}
            entry_state = {
                **(data.get(self.planner_entry.entry_id, {}) or {}),
                **{key: runtime_state[key] for key in ('overview_daily_prices',) if key in runtime_state},
                PRICE_PEAK_STATE_KEY: runtime_state.get(PRICE_PEAK_STATE_KEY, {}),
                "battery_profit_total_eur": runtime_state.get("battery_profit_total_eur", 0.0),
                "battery_profit_cost_basis_eur": runtime_state.get("battery_profit_cost_basis_eur", 0.0),
                "battery_profit_tracked_energy_kwh": runtime_state.get("battery_profit_tracked_energy_kwh", 0.0),
                "battery_profit_last_energy_kwh": runtime_state.get("battery_profit_last_energy_kwh"),
                "battery_profit_last_updated": runtime_state.get("battery_profit_last_updated"),
                "battery_grid_charge_price": runtime_state.get("battery_grid_charge_price"),
                "battery_margin_state": runtime_state.get("battery_margin_state"),
                _BATTERY_CYCLE_STATE_KEY: runtime_state.get(_BATTERY_CYCLE_STATE_KEY, {}),
                _EXPECTED_DEMAND_STATS_KEY: runtime_state.get(_EXPECTED_DEMAND_STATS_KEY, {}),
                _EXPECTED_DEMAND_TABLE_KEY: runtime_state.get(_EXPECTED_DEMAND_TABLE_KEY, {}),
                _EXPECTED_DEMAND_ADJUSTMENT_KEY: runtime_state.get(_EXPECTED_DEMAND_ADJUSTMENT_KEY, 1.0),
                _EXPECTED_DEMAND_LAST_VALUE_KEY: runtime_state.get(_EXPECTED_DEMAND_LAST_VALUE_KEY),
                _EXPECTED_DEMAND_LAST_HOUR_KEY: runtime_state.get(_EXPECTED_DEMAND_LAST_HOUR_KEY),
                _EXPECTED_DEMAND_LAST_TS_KEY: runtime_state.get(_EXPECTED_DEMAND_LAST_TS_KEY),
                _EXPECTED_DEMAND_TODAY_KEY: runtime_state.get(_EXPECTED_DEMAND_TODAY_KEY, {}),
            }
            for legacy_key in _LEGACY_DEMAND_KEYS:
                entry_state.pop(legacy_key, None)
            data[self.planner_entry.entry_id] = entry_state
            await store.async_save(data)


    async def _async_reserve_week_price(self, entity_id, now, *, from_quarter_states):
        end = now.replace(hour=0, minute=0, second=0, microsecond=0, fold=0)
        start = end - timedelta(days=7)

        def load_price():
            # Recorder's lower bound is exclusive; samples at midnight belong to the week.
            recorded = history.get_significant_states(
                self.hass, start - timedelta(seconds=1), end, [entity_id],
                include_start_time_state=False,
                significant_changes_only=False, no_attributes=False,
            )
            return historical_import_price(
                recorded.get(entity_id, ()), now, from_quarter_states=from_quarter_states,
            )

        async def load():
            return await get_recorder_instance(self.hass).async_add_executor_job(load_price)

        try:
            shared = getattr(self, 'shared_sources', None)
            key = ('reserve_import_price', entity_id, end.date(), from_quarter_states)
            return (await shared.async_cached(key, load, ttl=900)
                    if shared else await load())
        except Exception:
            _LOGGER.debug('Reserve price history unavailable for %s', entity_id, exc_info=True)
            return None

    async def _async_get_average_daily_usage(self, entity_id: str) -> float:
        """Estimate average daily usage from recorder history of a cumulative kWh sensor."""
        lookback_days = _HISTORY_LOOKBACK_DAYS
        end = dt_util.now()
        start = end - timedelta(days=lookback_days)

        try:
            def _load_history():
                return history.get_significant_states(
                    self.hass,
                    start,
                    end,
                    [entity_id],
                    include_start_time_state=True,
                    significant_changes_only=False,
                    no_attributes=True,
                )

            async def load():
                return await get_recorder_instance(self.hass).async_add_executor_job(_load_history)
            shared = getattr(self, 'shared_sources', None)
            history_result = (await shared.async_cached(('battery_history', entity_id), load)
                              if shared else await load())
        except Exception:
            return 0.0

        states = history_result.get(entity_id, [])
        if len(states) < 2:
            return 0.0

        grouped: dict[date, list[float]] = {}
        for state in states:
            value = _coerce_float(state.state)
            if value is None:
                continue
            grouped.setdefault(state.last_updated.date(), []).append(value)

        deltas: list[float] = []
        for values in grouped.values():
            if len(values) < 2:
                continue
            delta = values[-1] - values[0]
            if delta >= 0:
                deltas.append(delta)

        if not deltas:
            return 0.0
        return round(statistics.fmean(deltas), 2)


    @staticmethod
    def _two_cycle_end(windows):
        """End of two mode families; pauses and source changes are not cycles."""
        family = None
        cycles = 0
        end = None
        for window in windows:
            mode = window["mode"]
            next_family = battery_direction(mode)
            if next_family is None:
                continue
            if window.get("standby"):
                if family == next_family and end is not None and instant(end) == instant(window["start"]):
                    end = datetime.fromisoformat(window["end"])
                continue
            if next_family != family:
                cycles += 1
                if cycles > 2:
                    break
                family = next_family
            end = datetime.fromisoformat(window["end"])
        return end

    @property
    def _cycle_export_enabled(self) -> bool:
        """Evaluate recharge after feasible surplus export, still energy-gated."""
        return bool(getattr(self, "_isolated_cycle_preview", False)
                    or getattr(self, "_cycle_export_planning", False))

    def _reconcile_elapsed_battery_phase(self, previous, now, soc):
        """Reconcile an accepted fill/discharge transition between SOC samples.

        Only the published execution prefix is evidence, never the outlook.
        A fill finishing between samples may already be discharging at the next
        sample. Require both its full endpoint and the measured endpoint to
        agree before releasing the latch. Only direction and the cycle boundary
        change: measured stock, acquisition lots and realized margin remain
        observed_stock's job.
        """
        at = datetime.fromisoformat(previous["at"])
        if at >= now:
            return
        capacity = float(self._config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH))
        minimum = capacity * float(self._config.get(
            CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT)) / 100.0
        full = capacity - minimum
        measured = capacity * soc / 100.0 - minimum
        projected = previous["energy"]
        completed_fill = False
        last_direction = None
        for action in sorted(previous.get("actions", []), key=lambda a: a["start"]):
            start = max(at, datetime.fromisoformat(action["start"]))
            end = min(now, datetime.fromisoformat(action["end"]))
            if end <= start:
                continue
            hours = (end-start).total_seconds() / 3600.0
            if action["mode"].startswith("laden_"):
                last_direction = "charge"
                self._note_battery_charge_source(action["mode"])
                self._charge_session_started = True
                projected += (action["solar_kw"] + action["grid_kw"]) * hours
                completed_fill = abs(projected - full) <= 0.005
            elif action["mode"].startswith("ontladen"):
                last_direction = "discharge"
                projected -= action["power"] * hours
        if last_direction == "charge":
            self._charge_session_started = True
            self._discharge_session_started = False
        elif (last_direction == "discharge" and completed_fill
                and abs(projected - measured) <= 0.005
                and abs(measured - previous["energy"]) > 1e-9):
            # The elapsed full endpoint ends the old cycle's permission just
            # like a measured-full sample. Reset before releasing its latch;
            # normal admission may then authorize a genuine next full refill.
            minimum_soc = float(self._config.get(
                CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT))
            reserve = max(minimum_soc, min(100.0, float(self._config.get(
                CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT, minimum_soc))))
            self._battery_cycle_discharge_floor_kwh = max(0.0, capacity * (reserve - minimum_soc) / 100)
            self._battery_charge_source = None
            self._charge_session_started = False
            self._discharge_session_started = True

    @callback
    def _cancel_background_battery_search(self) -> None:
        job = getattr(self, '_background_battery_job', None)
        if job is not None:
            job.set()
        self._background_battery_proposal = None
        self._background_battery_replacement = None

    def _invalidate_battery_replan(self) -> None:
        self._cancel_background_battery_search()
        self._published_battery_recipe = None

    def _log_changed_battery_commands(self, previous, current, now, reason):
        """Record shortened or replaced future commands, not elapsed time."""
        if not previous or not _LOGGER.isEnabledFor(logging.INFO):
            return
        cutoff = instant(now)
        replacements = sorted((instant(w['start']), instant(w['end']), w['mode']) for w in current)
        for command in previous:
            mode = command['mode']
            if not battery_direction(mode):
                continue
            cursor = max(cutoff, instant(command['start']))
            end = instant(command['end'])
            for start, finish, replacement_mode in replacements:
                if start > cursor or cursor >= end:
                    break
                if mode == replacement_mode and finish > cursor:
                    cursor = finish
            if cursor < end:
                _LOGGER.info("Battery planner %s changed command %s (%s – %s): %s",
                             self.config_entry.entry_id, mode, command['start'], command['end'], reason)

    def _has_separate_export_tariff(self):
        source = self._config_entity_id(CONF_EXPORT_PRICE_SENSOR)
        return bool(source and source != self._config_entity_id(CONF_PRICE_SENSOR))

    @staticmethod
    def _has_command_tariff_gap(commands, prices, exports, now):
        """Check every remaining command for continuous, known tariff coverage."""
        tick = instant(now)
        def covers(windows, start, end):
            cursor = start
            for left, right in windows:
                if left > cursor:
                    break
                cursor = max(cursor, right)
                if cursor >= end:
                    return True
            return False

        def known(windows):
            return sorted((instant(w.start), instant(w.end)) for w in windows if w.price_known)

        prices, exports = known(prices), known(exports)
        for command in commands:
            if not battery_direction(command['mode']) or command.get('dynamic_reserve'):
                continue
            start, end = max(tick, instant(command['start'])), instant(command['end'])
            if start < end and (not covers(prices, start, end) or
                    (command['mode'] == 'ontladen_naar_net' and not covers(exports, start, end))):
                return True
        return False

    def _build_plan(self, **inputs) -> PlannerResult:
        """Publish exactly one dispatch from the current input snapshot."""
        live = inputs.pop('live_battery_replan', False)
        if inputs["planner_kind"] != PLANNER_KIND_BATTERY:
            return self._build_plan_for_horizon(**inputs)

        current = getattr(getattr(self, 'data', None), 'planned_battery_mode_windows', ())
        soc = inputs['battery_soc_percent']
        if soc is None or not 0 <= soc <= 100:
            self._hold_window_commands(getattr(self, '_window_receipts', None), dt_util.now())
            self._invalidate_battery_replan()
            if live and current:
                self._log_changed_battery_commands(current, (), dt_util.now(), 'waiting_for_battery_soc')
            # Startup sensors may remain unavailable over several refreshes.
            # Unknown SOC is not an empty battery: do not initialize, reverse
            # or persist a new cycle until a measured SOC is available.
            result = self._build_pending_result(
                "waiting_for_battery_soc", PLANNER_KIND_BATTERY,
                {**inputs["source_status"], "battery_soc_sensor": "waiting_for_battery_soc"},
                list(inputs["source_errors"]),
            )
            return result

        self._invalidate_battery_replan()
        self._manual_battery_refresh_pending = False
        self._battery_plan_for_revalidation = ((), None)
        result = self._build_plan_for_horizon(**inputs)
        if live:
            self._log_changed_battery_commands(current, result.planned_battery_mode_windows,
                                               dt_util.now(), result.battery_planner_engine_reason)
            if getattr(getattr(self, 'data', None), 'battery_strategy', None) != result.battery_strategy:
                _LOGGER.info('Battery dispatch %s: SOC %.2f%%, mode %s, reason %s',
                             self.config_entry.entry_id, inputs['battery_soc_percent'],
                             result.battery_strategy, result.battery_planner_engine_reason)
        return result

    def _build_plan_for_horizon(
        self,
        *,
        planner_kind: str,
        windows: list[PlannerWindow],
        all_windows: list[PlannerWindow],
        export_windows: list[PlannerWindow],
        all_export_windows: list[PlannerWindow],
        battery_switch_windows: list[PlannerWindow],
        price_average: float | None,
        export_price_average: float | None,
        current_price: float | None,
        solar_forecast_kwh: float,
        solar_windows: list[SolarWindow],
        all_solar_windows: list[SolarWindow],
        solcast_confidence: float | None,
        lookback_average_kwh: float,
        total_energy_daily_average_kwh: float,
        non_heating_daily_average_kwh: float,
        hourly_demand_table: dict[str, float],
        demand_adjustment_factor: float,
        battery_soc_percent: float | None,
        price_resolution: str,
        source_status: dict[str, str],
        source_errors: list[str],
        external_hourly_demand: list[dict] | None = None,
        manual_battery_refresh: bool = False,
        cycle_from=None,
        incumbent_recipe=None,
        published_plan=(),
        background_proposal=None,
        start_background_search=None,
        retained_replay=None,
        window_sample_at=None,
        window_soc_step=None,
    ) -> PlannerResult:
        now = dt_util.now()
        if not windows:
            fallback_price = current_price if current_price is not None else 0.0
            fallback_window = PlannerWindow(
                start=now,
                end=now + timedelta(hours=1),
                price=fallback_price,
                price_known=planner_kind != PLANNER_KIND_BATTERY,
            )
            windows = [fallback_window]
        if not all_windows:
            all_windows = list(windows)
        separate_export = planner_kind == PLANNER_KIND_BATTERY and self._has_separate_export_tariff()
        if not export_windows:
            export_windows = [] if separate_export else list(windows)
        if not all_export_windows:
            all_export_windows = list(export_windows)
        if not battery_switch_windows:
            battery_switch_windows = list(all_windows)
        battery_min_horizon_end: datetime | None = None
        if planner_kind == PLANNER_KIND_BATTERY:
            battery_min_horizon_end = (now + timedelta(days=1)).replace(
                hour=18,
                minute=0,
                second=0,
                microsecond=0,
            )
            if battery_min_horizon_end <= now:
                battery_min_horizon_end += timedelta(days=1)

        sorted_by_price = sorted(windows, key=lambda item: item.price)
        cheapest = sorted_by_price[0]
        most_expensive = sorted_by_price[-1]
        average_price = (
            price_average
            if price_average is not None
            else sum(window.price for window in windows) / len(windows)
        )
        price_spread = round(most_expensive.price - cheapest.price, 4)
        price_signal_available = (
            source_status.get("price_sensor") == "ok"
            and len(windows) > 1
            and price_spread > 0
        )
        if planner_kind == PLANNER_KIND_PRICE_WINDOW:
            duration_hours = _coerce_float(
                self._config.get(CONF_PRICE_WINDOW_DURATION_HOURS),
                float(DEFAULT_PRICE_WINDOW_DURATION_HOURS),
            ) or float(DEFAULT_PRICE_WINDOW_DURATION_HOURS)
            price_window_type = str(self._config.get(CONF_PRICE_WINDOW_TYPE, DEFAULT_PRICE_WINDOW_TYPE))
            wants_most_expensive = price_window_type == PRICE_WINDOW_TYPE_MOST_EXPENSIVE
            whole_hour_start = bool(
                self._config.get(
                    CONF_PRICE_WINDOW_WHOLE_HOUR_START,
                    DEFAULT_PRICE_WINDOW_WHOLE_HOUR_START,
                )
            )
            cheapest_price_window = select_contiguous_price_window(
                all_windows,
                now=now,
                duration_hours=duration_hours,
                cheapest=True,
                whole_hour_start=whole_hour_start,
            )
            tomorrow_cheapest_price_window = select_contiguous_price_window(
                all_windows,
                now=now,
                duration_hours=duration_hours,
                cheapest=True,
                whole_hour_start=whole_hour_start,
                day_offset=1,
            )
            peak_windows = []
            most_expensive_price_window = select_contiguous_price_window(
                all_windows, now=now, duration_hours=duration_hours,
                cheapest=False, whole_hour_start=whole_hour_start,
            ) if not wants_most_expensive else None
            if wants_most_expensive:
                runtime_state = self.hass.data.setdefault(RUNTIME_STATE, {}).setdefault(
                    self.planner_entry.entry_id, {},
                )
                peak_state = plan_price_peaks(
                    all_windows if source_status.get("price_sensor") == "ok" else [],
                    now=now, duration_hours=duration_hours, whole_hour_start=whole_hour_start,
                    minimum_duration_minutes=float(self._config.get(
                        CONF_PRICE_PEAK_MIN_DURATION_MINUTES, DEFAULT_PRICE_PEAK_MIN_DURATION_MINUTES,
                    )),
                    minimum_gap_hours=float(self._config.get(
                        CONF_PRICE_PEAK_MIN_GAP_HOURS, DEFAULT_PRICE_PEAK_MIN_GAP_HOURS,
                    )),
                    minimum_prominence_percent=float(self._config.get(
                        CONF_PRICE_PEAK_MIN_PROMINENCE_PERCENT, DEFAULT_PRICE_PEAK_MIN_PROMINENCE_PERCENT,
                    )),
                    saved=runtime_state.get(PRICE_PEAK_STATE_KEY),
                    reselect_pending=not getattr(self, "_price_peaks_initialized", False),
                )
                if peak_state.get("startup_reselected"):
                    self._price_peaks_initialized = True
                runtime_state[PRICE_PEAK_STATE_KEY] = peak_state
                peak_windows = peak_state["windows"]
                most_expensive_price_window = next(
                    (w for w in peak_windows if datetime.fromisoformat(w["end"]) > now), None,
                )
            selected_price_window = (
                most_expensive_price_window
                if wants_most_expensive
                else cheapest_price_window
            )
            day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            day_end = day_start + timedelta(days=1)
            price_horizon_end = max((w.end for w in all_windows), default=day_end) if wants_most_expensive else day_end
            result = self._build_pending_result(
                "ready_with_warnings" if source_errors else "ready",
                planner_kind,
                source_status,
                source_errors,
            )
            result.recommendation = "price_window"
            result.current_price = current_price
            result.price_spread = price_spread
            result.next_window_start = selected_price_window.get("start") if selected_price_window else None
            result.next_window_end = selected_price_window.get("end") if selected_price_window else None
            result.next_window_price = (
                float(selected_price_window["average_price"]) if selected_price_window else None
            )
            result.next_high_price_window_start = (
                str(most_expensive_price_window["start"]) if most_expensive_price_window else None
            )
            result.next_high_price_window_price = (
                float(most_expensive_price_window["average_price"]) if most_expensive_price_window else None
            )
            result.upcoming_energy_price_windows = self._serialize_price_windows(
                all_windows,
                horizon_start=day_start,
                horizon_end=price_horizon_end,
            )
            result.selected_price_window = selected_price_window
            result.price_window_type = price_window_type
            result.cheapest_price_window = cheapest_price_window
            result.tomorrow_cheapest_price_window = tomorrow_cheapest_price_window
            result.most_expensive_price_window = most_expensive_price_window
            result.planned_price_peak_windows = peak_windows
            result.rationale = (
                "local price peaks locked in sequence; on duration and minimum off time are enforced"
                if wants_most_expensive else
                f"selected {duration_hours:g} contiguous hour price windows between "
                f"{day_start.isoformat()} and {day_end.isoformat()}"
            )
            return result

        today_solar_windows = [window for window in solar_windows if window.start.date() == now.date()]
        future_solar_windows = [window for window in solar_windows if window.start.date() > now.date()]
        best_solar_window = select_best_solar_window(today_solar_windows or solar_windows)
        planning_horizon_end = max(
            [window.end for window in [*all_windows, *all_solar_windows]]
            + ([battery_min_horizon_end] if planner_kind == PLANNER_KIND_BATTERY and battery_min_horizon_end else []),
            default=now + timedelta(days=1),
        )
        planning_start = min(
            (window.start for window in all_windows),
            default=now.replace(hour=0, minute=0, second=0, microsecond=0),
        )
        if external_hourly_demand is not None:
            estimated_hourly_home_demand = [dict(w) for w in external_hourly_demand]
            source_status = {**source_status, 'demand_forecast_sensor': 'ok'}
        else:
            estimated_hourly_home_demand = build_hourly_home_demand_forecast(
                heating_estimate_kwh=0.0,
                non_heating_daily_average_kwh=non_heating_daily_average_kwh,
                hourly_demand_table=hourly_demand_table,
                demand_adjustment_factor=demand_adjustment_factor,
                horizon_end=planning_horizon_end,
            )
            estimated_hourly_home_demand = align_price_responsive_demand_to_cheap_hours(
                estimated_hourly_home_demand, all_windows, now=now,
            )
        planning_solar_windows = all_solar_windows
        estimated_hourly_solar_forecast = self._serialize_solar_windows(
            planning_solar_windows,
            horizon_start=planning_start,
            horizon_end=planning_horizon_end,
        )
        estimated_total_home_demand_kwh = round(
            sum(
                float(slot["estimated_kwh"])
                for slot in estimated_hourly_home_demand
                if dt_util.parse_datetime(str(slot["start"])) is not None
                and dt_util.parse_datetime(str(slot["start"])).date() == now.date()
            ),
            2,
        )
        sunset_time = get_solar_day_end(today_solar_windows)
        planning_horizon_solar_end = get_solar_day_end(solar_windows)
        remaining_solar_until_sunset = sum_remaining_solar_until(today_solar_windows, now, sunset_time)
        remaining_home_demand_until_sunset = sum_remaining_home_demand_until(
            estimated_hourly_home_demand, now, sunset_time
        )
        projected_solar_surplus_until_sunset = max(
            0.0, round(remaining_solar_until_sunset - remaining_home_demand_until_sunset, 3)
        )
        net_solar_balance_until_sunset = round(
            remaining_solar_until_sunset - remaining_home_demand_until_sunset,
            3,
        )

        cheap_threshold = cheapest.price + (price_spread * 0.25 if price_signal_available else 0)
        mid_price_threshold = cheapest.price + (price_spread * 0.5 if price_signal_available else 0)
        expensive_threshold = most_expensive.price - (price_spread * 0.25 if price_signal_available else 0)
        next_cheap = next(
            (window for window in windows if window.start > now and window.price <= cheap_threshold),
            next((window for window in windows if window.price <= cheap_threshold), cheapest),
        )
        solar_covers_today = (
            sum_remaining_solar_until(today_solar_windows, now, sunset_time) >= remaining_home_demand_until_sunset
            and estimated_total_home_demand_kwh > 0
        )
        cheap_now = current_price is not None and current_price <= cheap_threshold
        best_solar_is_now = (
            best_solar_window is not None
            and best_solar_window.start <= now < best_solar_window.end
        )
        future_windows = [window for window in windows if window.start > now]
        future_min_price = min((window.price for window in future_windows), default=None)
        future_max_price = max((window.price for window in future_windows), default=None)
        battery_min_profit = float(
            self._config.get(CONF_BATTERY_MIN_PROFIT_PER_KWH, DEFAULT_BATTERY_MIN_PROFIT_PER_KWH)
        )
        future_cheaper_by = (
            round(current_price - future_min_price, 4)
            if current_price is not None and future_min_price is not None
            else None
        )
        future_more_expensive_by = (
            round(future_max_price - current_price, 4)
            if current_price is not None and future_max_price is not None
            else None
        )
        battery_enabled = planner_kind == PLANNER_KIND_BATTERY
        battery_capacity = float(
            self._config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH)
        )
        battery_min_soc_percent = float(
            self._config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT)
        )
        battery_no_charge_min_soc_percent = max(battery_min_soc_percent, min(100.0, float(
            self._config.get(CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT, battery_min_soc_percent)
        )))
        no_charge_reserve_kwh = max(
            0.0, battery_capacity * (battery_no_charge_min_soc_percent - battery_min_soc_percent) / 100,
        )
        max_charge = float(self._config.get(CONF_BATTERY_MAX_CHARGE_KW, DEFAULT_BATTERY_MAX_CHARGE_KW))
        max_discharge = float(
            self._config.get(CONF_BATTERY_MAX_DISCHARGE_KW, DEFAULT_BATTERY_MAX_DISCHARGE_KW)
        )
        minimum_battery_reserve_kwh = round(battery_capacity * max(0.0, min(100.0, battery_min_soc_percent)) / 100, 3)
        # Keep measured precision for command budgets. Rounding up at every
        # feedback update invents stock and can discharge below the reserve.
        battery_total_energy_kwh = (
            battery_capacity * (battery_soc_percent / 100)
            if battery_soc_percent is not None
            else 0.0
        )
        battery_energy_available_kwh = max(0.0, battery_total_energy_kwh - minimum_battery_reserve_kwh)
        battery_remaining_capacity_kwh = max(0.0, battery_capacity - battery_total_energy_kwh)
        target_battery_full_by_sunset = False
        energy_balance_slots = build_energy_balance_slots(
            price_windows=battery_switch_windows or all_windows,
            export_price_windows=all_export_windows or export_windows,
            require_export_tariff=separate_export,
            solar_windows=planning_solar_windows,
            hourly_demand=estimated_hourly_home_demand,
            horizon_start=now,
            demand_safety_margin=0.0,
        )
        engine = 'dispatch_v3'
        # Do not reprice closing inventory as cheap intervals elapse. A new
        # published horizon resets the reference; a lower tariff always wins.
        published = [w for w in all_windows if w.price_known and w.price is not None and isfinite(w.price)]
        horizon = max((w.end.timestamp() for w in published), default=None)
        reference = min((w.price for w in published), default=None)
        old_end, old_price = getattr(self, '_dispatch_reference', (None, None))
        if reference is not None and horizon == old_end and old_price is not None:
            reference = min(reference, old_price)
        self._dispatch_reference = horizon, reference
        previous = getattr(self, 'data', None)
        continuing = OFF
        if previous is not None and getattr(previous, 'battery_planner_engine', None) == engine:
            for w in previous.planned_battery_mode_windows:
                if (datetime.fromisoformat(w['start']).timestamp() <= now.timestamp()
                        < datetime.fromisoformat(w.get('execute_until', w['start'])).timestamp()):
                    continuing = w['mode']
                    break
        dc_limits = battery_control_limits(self._config)
        full_planned_mode_windows, engine_reason = dispatch(
            energy_balance_slots, now, battery_total_energy_kwh if battery_soc_percent is not None else None,
            battery_capacity, battery_capacity * battery_no_charge_min_soc_percent / 100,
            max_charge, max_discharge, battery_min_profit, continuing=continuing, reference=reference,
            sample_at=window_sample_at, soc_step=window_soc_step, dc_limits=dc_limits,
        ) if battery_enabled else ([], 'not_applicable')
        engine_reason = self._extend_discharge(
            full_planned_mode_windows, engine_reason, now, window_sample_at, battery_soc_percent,
            window_soc_step, battery_capacity, battery_capacity * battery_no_charge_min_soc_percent / 100,
            dc_limits, max_discharge, continuing,
        )
        engine_reason = self._standby_start(
            full_planned_mode_windows, engine_reason, now, window_sample_at, battery_soc_percent,
            window_soc_step, battery_capacity, battery_capacity * battery_no_charge_min_soc_percent / 100,
            dc_limits, max_discharge, continuing,
        )
        # Classify only after dispatch and all hardware guards have finished.
        # A standby notice must neither grant permission nor cause a retry loop.
        waiting = engine_reason in ('waiting_for_battery_soc', 'battery_home_energy_uncertain')
        reasons = [engine_reason]
        if engine_reason == 'waiting_for_battery_soc':
            reasons = self._standby_reasons(full_planned_mode_windows, battery_soc_percent, dc_limits, now)
            engine_reason = reasons[0]
        normal = engine_reason in ('forecast_cost', 'scheduled_standby')
        diagnostics = [] if not battery_enabled or normal else reasons
        if diagnostics and not waiting and engine_reason not in ('awaiting_start_feedback', 'waiting_for_battery_stop'):
            source_errors = [*source_errors, engine_reason]
        planned_current_mode = OFF
        if full_planned_mode_windows:
            first = full_planned_mode_windows[0]
            if first['execute_until'] != first['start']:
                planned_current_mode = first['mode']
        self._charge_session_started = planned_current_mode in (SUN, GRID)
        self._discharge_session_started = planned_current_mode == HOME
        planned_solar_charge_windows = [w for w in full_planned_mode_windows if w['mode'] == SUN]
        planned_grid_charge_windows = [w for w in full_planned_mode_windows if w['mode'] == GRID]
        next_planned_solar_charge_start = min(
            (
                window_start
                for window in planned_solar_charge_windows
                if (window_start := dt_util.parse_datetime(str(window["start"]))) is not None and window_start > now
            ),
            default=None,
        )
        next_planned_grid_charge_start = min(
            (
                window_start
                for window in planned_grid_charge_windows
                if (window_start := dt_util.parse_datetime(str(window["start"]))) is not None and window_start > now
            ),
            default=None,
        )
        next_charge_opportunity = min(
            (
                moment
                for moment in (next_planned_solar_charge_start, next_planned_grid_charge_start)
                if moment is not None
            ),
            default=None,
        )
        home_demand_until_next_charge_kwh = round(
            sum_remaining_home_demand_until(estimated_hourly_home_demand, now, next_charge_opportunity),
            3,
        )
        active_no_charge_reserve_kwh = no_charge_reserve_kwh
        battery_reserved_energy_kwh = min(battery_energy_available_kwh, active_no_charge_reserve_kwh)
        battery_energy_available_for_discharge_kwh = max(0.0, battery_energy_available_kwh - battery_reserved_energy_kwh)
        battery_exportable_energy_kwh = 0.
        battery_room_needed_for_solar_kwh = 0.0
        next_high_price_window = (
            self._find_next_high_price_window(
                future_windows=future_windows,
                average_price=average_price,
            )
            if price_signal_available
            else None
        )
        estimated_mode_windows = []
        grid_charge_needed_until_sunset = round(
            sum(float(window.get("usable_hours", 0.0)) * max_charge for window in planned_grid_charge_windows),
            3,
        )
        battery_charge_hours_needed_until_sunset = round(
            sum(float(window.get("usable_hours", 0.0)) for window in planned_grid_charge_windows),
            3,
        )
        battery_charge_hours_needed_total = round(
            sum(float(window.get("usable_hours", 0.0)) for window in [*planned_solar_charge_windows, *planned_grid_charge_windows]),
            3,
        )
        battery_full_discharge_hours = round(
            battery_energy_available_for_discharge_kwh / max_discharge,
            3,
        ) if max_discharge > 0 else 0.0
        battery_cycle_summary = summarize_battery_cycles(
            full_planned_mode_windows=full_planned_mode_windows,
            energy_balance_slots=energy_balance_slots,
            now=now,
        )
        battery_simulated_remaining_kwh_after_discharge = round(
            max(
                0.0,
                battery_energy_available_kwh
                - float(battery_cycle_summary.get("current_relevant_battery_window_expected_demand_kwh", 0.0)),
            ),
            3,
        )
        _LOGGER.debug(
            "Battery summary: relevant=%s %s->%s charge=%s->%s discharge=%s->%s exportable=%.3f usable=%.3f",
            battery_cycle_summary["current_relevant_battery_window_mode"],
            battery_cycle_summary["current_relevant_battery_window_start"],
            battery_cycle_summary["current_relevant_battery_window_end"],
            battery_cycle_summary["next_charge_window_start"],
            battery_cycle_summary["next_charge_window_end"],
            battery_cycle_summary["next_discharge_window_start"],
            battery_cycle_summary["next_discharge_window_end"],
            battery_exportable_energy_kwh,
            battery_energy_available_kwh,
        )

        score = 50
        rationale_parts: list[str] = []
        recommendation = "wait"

        if cheap_now:
            recommendation = "run_flexible_loads_now"
            score += 25
            rationale_parts.append("current price is in the cheap band")
        else:
            rationale_parts.append("current price is above the preferred cheap band")

        if (
            best_solar_window is not None
            and best_solar_window.forecast_kwh >= 1.0
            and solar_forecast_kwh >= max(2.0, estimated_total_home_demand_kwh * 0.25)
        ):
            recommendation = "shift_loads_to_solar_window"
            score += 15
            rationale_parts.append("Solcast shows a useful daytime solar production window")

        if planner_kind == PLANNER_KIND_BATTERY and non_heating_daily_average_kwh > 0:
            rationale_parts.append("estimated home demand is derived from total self-used energy history")

        battery_strategy = planned_current_mode
        rationale_parts.append(f"Battery dispatch: {battery_strategy} ({engine_reason}); "
                               f"90% round trip, {battery_no_charge_min_soc_percent:g}% protected reserve")
        # Only publish authorized commands as transitions. The separate
        # forecast windows retain the full horizon for the dashboard.
        planned_battery_mode_schedule = [dict(at=now.isoformat(), mode=OFF)]
        for command in full_planned_mode_windows:
            if command['mode'] == OFF or command['execute_until'] == command['start']:
                continue
            if planned_battery_mode_schedule[-1]['at'] == command['start']:
                planned_battery_mode_schedule.pop()
            if not planned_battery_mode_schedule or planned_battery_mode_schedule[-1]['mode'] != command['mode']:
                planned_battery_mode_schedule.append(dict(at=command['start'], mode=command['mode']))
            planned_battery_mode_schedule.append(dict(at=command['execute_until'], mode=OFF))
        planned_battery_mode_windows = _serialize_mode_windows(full_planned_mode_windows)

        rationale = ". ".join(rationale_parts) if rationale_parts else "planner inputs are balanced"
        planner_status = "ready_with_warnings" if source_errors else "ready"

        return PlannerResult(
            planner_kind=planner_kind,
            status=planner_status,
            score=max(0, min(100, score)),
            recommendation=recommendation,
            battery_strategy=battery_strategy,
            solar_forecast_kwh=solar_forecast_kwh,
            current_price=current_price,
            price_spread=price_spread,
            next_window_start=next_cheap.start.isoformat(),
            next_window_end=next_cheap.end.isoformat(),
            next_window_price=next_cheap.price,
            best_solar_window_start=best_solar_window.start.isoformat() if best_solar_window else None,
            best_solar_window_end=best_solar_window.end.isoformat() if best_solar_window else None,
            best_solar_window_kwh=best_solar_window.forecast_kwh if best_solar_window else None,
            solcast_confidence=solcast_confidence,
            lookback_daily_average_kwh=lookback_average_kwh,
            total_energy_daily_average_kwh=round(total_energy_daily_average_kwh, 2),
            non_heating_daily_average_kwh=round(non_heating_daily_average_kwh, 2),
            upcoming_energy_price_windows=self._serialize_card_prices(
                all_windows,
                now=now,
                horizon_end=planning_horizon_end,
            ),
            current_export_price=next((w.price for w in all_export_windows if w.start <= now < w.end), None),
            upcoming_export_price_windows=self._serialize_price_windows(
                all_export_windows,
                horizon_start=now - timedelta(hours=1),
                horizon_end=planning_horizon_end,
            ),
            estimated_total_home_demand_kwh=estimated_total_home_demand_kwh,
            estimated_hourly_home_demand=estimated_hourly_home_demand,
            estimated_hourly_solar_forecast=estimated_hourly_solar_forecast,
            projected_remaining_solar_until_sunset_kwh=round(remaining_solar_until_sunset, 3),
            projected_remaining_home_demand_until_sunset_kwh=round(remaining_home_demand_until_sunset, 3),
            projected_solar_surplus_until_sunset_kwh=projected_solar_surplus_until_sunset,
            grid_charge_needed_until_sunset_kwh=grid_charge_needed_until_sunset,
            battery_charge_hours_needed_until_sunset=battery_charge_hours_needed_until_sunset,
            target_battery_full_by_sunset=target_battery_full_by_sunset,
            planned_grid_charge_windows=planned_grid_charge_windows,
            planned_solar_charge_windows=planned_solar_charge_windows,
            planned_battery_mode_schedule=planned_battery_mode_schedule,
            estimated_battery_mode_windows=estimated_mode_windows,
            planned_battery_mode_windows=planned_battery_mode_windows,
            battery_soc_percent=battery_soc_percent,
            battery_min_soc_percent=battery_min_soc_percent,
            battery_no_charge_min_soc_percent=battery_no_charge_min_soc_percent,
            battery_no_charge_reserve_active=active_no_charge_reserve_kwh > 0,
            battery_total_energy_kwh=battery_total_energy_kwh,
            battery_energy_available_kwh=battery_energy_available_kwh,
            battery_remaining_capacity_kwh=battery_remaining_capacity_kwh,
            next_charge_opportunity_start=next_charge_opportunity.isoformat() if next_charge_opportunity else None,
            next_charge_window_start=cast(str | None, battery_cycle_summary["next_charge_window_start"]),
            next_charge_window_end=cast(str | None, battery_cycle_summary["next_charge_window_end"]),
            next_charge_window_hours=float(battery_cycle_summary["next_charge_window_hours"]),
            following_charge_window_start=cast(str | None, battery_cycle_summary["following_charge_window_start"]),
            following_charge_window_end=cast(str | None, battery_cycle_summary["following_charge_window_end"]),
            following_charge_window_hours=float(battery_cycle_summary["following_charge_window_hours"]),
            next_discharge_window_start=cast(str | None, battery_cycle_summary["next_discharge_window_start"]),
            next_discharge_window_end=cast(str | None, battery_cycle_summary["next_discharge_window_end"]),
            next_discharge_window_hours=float(battery_cycle_summary["next_discharge_window_hours"]),
            next_idle_window_start=cast(str | None, battery_cycle_summary["next_idle_window_start"]),
            current_relevant_battery_window_start=cast(
                str | None, battery_cycle_summary["current_relevant_battery_window_start"]
            ),
            current_relevant_battery_window_end=cast(
                str | None, battery_cycle_summary["current_relevant_battery_window_end"]
            ),
            current_relevant_battery_window_mode=cast(
                str | None, battery_cycle_summary["current_relevant_battery_window_mode"]
            ),
            current_relevant_battery_window_expected_demand_kwh=float(
                battery_cycle_summary["current_relevant_battery_window_expected_demand_kwh"]
            ),
            current_relevant_battery_window_expected_solar_kwh=float(
                battery_cycle_summary["current_relevant_battery_window_expected_solar_kwh"]
            ),
            battery_charge_cycle_active=getattr(self, "_charge_session_started", False),
            battery_discharge_cycle_active=self._discharge_session_started,
            home_demand_until_next_charge_kwh=home_demand_until_next_charge_kwh,
            battery_reserved_energy_kwh=battery_reserved_energy_kwh,
            battery_energy_available_for_discharge_kwh=battery_energy_available_for_discharge_kwh,
            battery_exportable_energy_kwh=battery_exportable_energy_kwh,
            battery_room_needed_for_solar_kwh=battery_room_needed_for_solar_kwh,
            battery_charge_hours_needed_total=battery_charge_hours_needed_total,
            battery_full_discharge_hours=battery_full_discharge_hours,
            battery_simulated_remaining_kwh_after_discharge=battery_simulated_remaining_kwh_after_discharge,
            next_high_price_window_start=next_high_price_window.start.isoformat() if next_high_price_window else None,
            next_high_price_window_price=next_high_price_window.price if next_high_price_window else None,
            selected_price_window=None,
            price_window_type=None,
            cheapest_price_window=None,
            tomorrow_cheapest_price_window=None,
            most_expensive_price_window=None,
            battery_min_profit_per_kwh=battery_min_profit,
            price_resolution=price_resolution,
            source_status=source_status,
            source_errors=source_errors,
            rationale=rationale,
            battery_planner_engine=engine,
            battery_planner_engine_reason=engine_reason,
            battery_plan_rejection_reasons=tuple(sorted(diagnostics)),
        )

    def _serialize_planned_price_windows(
        self,
        windows: list[dict[str, datetime | float]],
    ) -> list[dict[str, str | float]]:
        return [
            {
                "start": cast(datetime, window["start"]).isoformat(),
                "end": cast(datetime, window["end"]).isoformat(),
                "average_price": round(float(window["average_price"]), 6),
            }
            for window in windows
        ]

    def _serialize_card_prices(
        self, windows: list[PlannerWindow], *, now: datetime, horizon_end: datetime,
    ) -> list[dict[str, str | float | bool]]:
        """Keep the local day and the rolling mini card's history out of dispatch inputs."""
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        cutoff = min(midnight.timestamp(), now.timestamp() - 24 * 3600)
        rows = self._serialize_price_windows(
            windows, horizon_start=datetime.fromtimestamp(cutoff, tz=now.tzinfo), horizon_end=horizon_end,
        )
        # raw_today rolls over at midnight. Retain only confirmed, elapsed
        # intervals before the fresh feed, never yesterday's forecast tail.
        if not rows:
            return rows
        before = min(now.timestamp(), datetime.fromisoformat(str(rows[0]["start"])).timestamp())
        history = [
            row for row in getattr(self, "_card_price_history", ())
            if cutoff < datetime.fromisoformat(str(row["end"])).timestamp() <= before
        ]
        # A missing SOC replaces self.data. Keep only confirmed card prices
        # through today, including the last interval before it expires.
        tomorrow = (midnight + timedelta(days=1)).timestamp()
        self._card_price_history = history + [
            row for row in rows
            if row["price_known"] and datetime.fromisoformat(str(row["start"])).timestamp() < tomorrow
        ]
        return history + rows

    def _serialize_price_windows(
        self,
        windows: list[PlannerWindow],
        *,
        horizon_start: datetime,
        horizon_end: datetime,
    ) -> list[dict[str, str | float | bool]]:
        return [
            {
                "start": window.start.isoformat(),
                "end": min(window.end, horizon_end).isoformat(),
                "price": round(float(window.price), 6),
                "price_known": window.price_known,
            }
            for window in windows
            if window.end > horizon_start and window.start < horizon_end
        ]

    def _serialize_solar_windows(
        self,
        windows: list[SolarWindow],
        *,
        horizon_start: datetime,
        horizon_end: datetime,
    ) -> list[dict[str, str | float]]:
        serialized: list[dict[str, str | float]] = []
        for window in windows:
            if window.end <= horizon_start or window.start >= horizon_end:
                continue
            duration_hours = max((window.end - window.start).total_seconds() / 3600.0, 0.0001)
            serialized.append({
                "start": window.start.isoformat(),
                "end": min(window.end, horizon_end).isoformat(),
                "estimated_kwh": round(float(window.forecast_kwh), 6),
                "estimated_kw": round(float(window.forecast_kwh) / duration_hours, 6),
            })
        return serialized

    def _build_battery_switch_windows(
        self,
        *,
        attributes: dict[str, Any],
        current_price: float | None,
        price_resolution: str,
        include_past: bool = False,
    ) -> list[PlannerWindow]:
        raw_windows = extract_price_windows(
            attributes,
            current_price,
            "__battery_switch__",
            include_past=include_past,
        )
        if not raw_windows:
            return []
        if price_resolution != PRICE_RESOLUTION_HOURLY:
            return raw_windows

        hourly_windows = aggregate_price_windows_to_hourly(raw_windows)
        hourly_price_by_start = {
            window.start: window.price
            for window in hourly_windows
        }
        switch_windows: list[PlannerWindow] = []
        for window in raw_windows:
            hour_start = window.start.replace(minute=0, second=0, microsecond=0)
            switch_windows.append(
                PlannerWindow(
                    start=window.start,
                    end=window.end,
                    price=hourly_price_by_start.get(hour_start, window.price),
                )
            )
        return switch_windows

    def _select_contiguous_charge_block(
        self,
        *,
        slots: list[dict[str, Any]],
        target_kwh: float,
        max_charge_kw: float,
    ) -> list[dict[str, Any]]:
        if target_kwh <= 0 or max_charge_kw <= 0:
            return []

        candidates = []
        for slot in slots:
            charge_potential_kwh = min(max_charge_kw * float(slot["hours"]), chargeable_solar_kwh(slot))
            if charge_potential_kwh <= 0:
                continue
            candidates.append({**slot, "charge_potential_kwh": round(charge_potential_kwh, 3)})

        if not candidates:
            return []

        best_block: list[dict[str, Any]] = []
        best_meets_target = False
        best_average_price = float("inf")
        best_charge_kwh = 0.0

        for start_index in range(len(candidates)):
            block: list[dict[str, Any]] = []
            total_charge_kwh = 0.0
            weighted_price = 0.0
            previous_end = None

            for slot in candidates[start_index:]:
                if previous_end is not None and slot["start"] != previous_end:
                    break
                block.append(slot)
                total_charge_kwh += float(slot["charge_potential_kwh"])
                weighted_price += float(slot["export_price"]) * float(slot["charge_potential_kwh"])
                previous_end = slot["end"]
                if total_charge_kwh >= target_kwh:
                    break

            if not block or total_charge_kwh <= 0:
                continue

            meets_target = total_charge_kwh >= target_kwh
            average_price = weighted_price / total_charge_kwh
            if (
                not best_block
                or (meets_target and not best_meets_target)
                or (
                    meets_target == best_meets_target
                    and (
                        average_price < best_average_price
                        or (
                            abs(average_price - best_average_price) < 1e-9
                            and total_charge_kwh > best_charge_kwh
                        )
                    )
                )
            ):
                best_block = block
                best_meets_target = meets_target
                best_average_price = average_price
                best_charge_kwh = total_charge_kwh

        return best_block

    def _hold_window_commands(self, previous, now):
        self._window_receipts = window_receipts.hold(previous, now, self._window_reserve_kwh())
        self._publish_window_commands(now, [])

    def _window_reserve_kwh(self):
        config = self._config if hasattr(getattr(self, 'config_entry', None), 'data') else {}
        capacity = float(config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH))
        minimum = float(config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT))
        reserve = float(config.get(CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT, minimum))
        return capacity * max(minimum, min(100., reserve)) / 100.

    def _observe_window_energy(self, now, energy, kw, meter, *, step_kwh=None, published_at=None):
        self._window_receipts = window_receipts.observe(
            getattr(self, '_window_receipts', None), now, energy, kw, meter, step_kwh, self._window_reserve_kwh(),
            published_at=published_at)

    def _publish_window_commands(self, now, windows, actions=(), max_draw=DEFAULT_BATTERY_MAX_DISCHARGE_KW):
        self._window_receipts = window_receipts.publish(
            getattr(self, '_window_receipts', None), now, windows, actions, max_draw)

    def _released_window_kwh(self, now):
        return window_receipts.released(getattr(self, '_window_receipts', None), now)

    def _note_battery_charge_source(self, mode):
        self._grid_fill_end = None
        # A solar tail cannot complete an unfinished mixed/grid charge phase.
        if (mode == "laden_van_net" or not (
            self._charge_session_started
            and getattr(self, "_battery_charge_source", None) == "laden_van_net"
        )):
            self._battery_charge_source = mode

    def _release_solar_charge_hold(self, reserve=None):
        """PV may end below full; keep its floor and measured accounting intact.

        This releases direction only, never a completed-full boundary. A new
        selected PV command must independently pass admission on every refresh.
        Missing/legacy source evidence retains the strict grid hold.
        """
        source = getattr(self, "_battery_charge_source", None)
        if source is None:
            source = getattr(self, "_active_charge_phase_mode", None)
        if (getattr(self, "_charge_session_started", False)
                and source == "laden_met_zonne_energie"):
            self._battery_charge_source = source
            self._charge_session_started = False
            self._discharge_session_started = True
            # A legacy solar plateau may lack a persisted boundary. Releasing
            # its direction cannot borrow a zero floor from a future refill.
            if (reserve is not None
                    and getattr(self, '_battery_cycle_discharge_floor_kwh', None) is None):
                self._battery_cycle_discharge_floor_kwh = reserve

    def _plan_bound_charge_windows(self, *, slots, now, usable_capacity_kwh,
                                   current_remaining_capacity_kwh, max_charge_kw,
                                   max_discharge_kw, battery_min_profit,
                                   no_charge_reserve_kwh, charge_safety_margin=0.0):
        """Select the boundary before sizing purchases against actual stock.

        A zero-floor trial must generate its own sources: reusing a reserve-
        sized refill after selecting a full discharge underfills by the reserve.
        Only its boundary decision is copied back, never its future phase.
        """
        self._release_solar_charge_hold(no_charge_reserve_kwh)
        if getattr(self, '_battery_solar_reserve_relaxation', False):
            # This permission is forecast-bound, unlike a committed normal cycle.
            self._battery_cycle_discharge_floor_kwh = no_charge_reserve_kwh
        self._battery_solar_reserve_relaxation = False
        initial = max(0.0, usable_capacity_kwh - current_remaining_capacity_kwh)
        boundary = getattr(self, "_battery_cycle_discharge_floor_kwh", None)
        if (getattr(self, "_charge_session_started", False)
                and initial >= usable_capacity_kwh - 0.005):
            # Source selection must see the newly completed cycle too. Waiting
            # for mode construction leaves its old fill latch blocking the
            # NEXT profitable refill, especially across the preview boundary.
            self._charge_session_started = False
            self._discharge_session_started = False
            boundary = no_charge_reserve_kwh
        if boundary is not None and boundary > 0.005:
            # A saved reserve decision follows the configured reserve; it is
            # not permission to drain to yesterday's lower setting.
            boundary = no_charge_reserve_kwh
        if (boundary is not None and getattr(self, "_discharge_session_started", False)
                and initial <= boundary + 0.005):
            self._discharge_session_started = False
            # Reaching the floor permits a new admission; it is not evidence
            # of a fill already executing, whose profitability may be waived.
            self._charge_session_started = False
            boundary = None
        source_args = dict(slots=slots, now=now, usable_capacity_kwh=usable_capacity_kwh,
                           current_remaining_capacity_kwh=current_remaining_capacity_kwh,
                           max_charge_kw=max_charge_kw, max_discharge_kw=max_discharge_kw,
                           battery_min_profit=battery_min_profit,
                           charge_safety_margin=charge_safety_margin,
                           loss_completion_reserve_kwh=no_charge_reserve_kwh)
        if boundary is None or boundary > 0.005:
            trial = copy(self)
            trial._store_battery_cycle_state_snapshot = lambda timestamp: None
            trial._battery_cycle_discharge_floor_kwh = 0.0
            solar, grid = trial._plan_charge_windows_for_horizon(
                **source_args, no_charge_reserve_kwh=0.0)
            trial._battery_cycle_discharge_floor_kwh = boundary
            trial._build_mode_windows_from_hourly_plan(
                slots=slots, now=now, planned_solar_charge_windows=solar,
                planned_grid_charge_windows=grid, initial_usable_energy_kwh=initial,
                usable_capacity_kwh=usable_capacity_kwh, max_charge_kw=max_charge_kw,
                max_discharge_kw=max_discharge_kw, battery_min_profit=battery_min_profit,
                no_charge_reserve_kwh=no_charge_reserve_kwh,
                average_price=sum(float(s['import_price']) for s in slots) / max(1, len(slots)),
                average_export_price=sum(float(s['export_price']) for s in slots) / max(1, len(slots)))
            boundary = trial._battery_cycle_discharge_floor_kwh
        if (no_charge_reserve_kwh > 0.005 and 0.005 < initial
                and boundary != 0.0
                and not getattr(self, '_charge_session_started', False)
                and sum(min(chargeable_solar_kwh(slot), max_charge_kw * float(slot['hours']))
                        for slot in slots if slot['end'] > now) >= usable_capacity_kwh - 0.005):
            trial = copy(self)
            trial._battery_solar_reserve_relaxation = True
            trial._battery_cycle_discharge_floor_kwh = None
            solar, grid = trial._plan_charge_windows_for_horizon(
                **source_args, no_charge_reserve_kwh=0.0)
            trial._battery_cycle_discharge_floor_kwh = no_charge_reserve_kwh
            plan = dict(slots=slots, now=now, initial_usable_energy_kwh=initial,
                        usable_capacity_kwh=usable_capacity_kwh, max_charge_kw=max_charge_kw,
                        max_discharge_kw=max_discharge_kw, battery_min_profit=battery_min_profit,
                        no_charge_reserve_kwh=no_charge_reserve_kwh,
                        average_price=sum(float(s['import_price']) for s in slots) / len(slots),
                        average_export_price=sum(float(s['export_price']) for s in slots) / len(slots))

            def completes_solar_cycle(solar, grid):
                return bool(solar) and trial._select_cycle_discharge_floor(
                    **plan, planned_solar_charge_windows=solar,
                    planned_grid_charge_windows=grid) == 0.0

            accepted = completes_solar_cycle(solar, grid)
            if not accepted and solar and not grid:
                # Only repair incomplete PV selection; leave grid admission alone.
                trial._full_arbitrage_intervals = []
                solar = next((block for block in self._full_solar_refill_blocks(
                    slots, now, usable_capacity_kwh, max_charge_kw, battery_min_profit)
                    if completes_solar_cycle(block, grid)), [])
                accepted = bool(solar)
            if accepted:
                self._battery_solar_reserve_relaxation = True
                self._battery_cycle_discharge_floor_kwh = 0.0
                self._full_arbitrage_intervals = trial._full_arbitrage_intervals
                return solar, grid
        self._battery_cycle_discharge_floor_kwh = boundary
        # A real unfinished fill is not an outlet for newly bought energy.
        # Keep its admission reserve without changing the execution boundary.
        source_floor = (no_charge_reserve_kwh if getattr(self, "_charge_session_started", False)
                        and initial < usable_capacity_kwh - 0.005 else boundary)
        return self._plan_charge_windows_for_horizon(
            **source_args, no_charge_reserve_kwh=source_floor)

    def _executable_battery_windows(self, windows, now):
        if not getattr(self, '_cycle_export_planning', False):
            return windows
        tomorrow = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        return executable_windows(windows, self._two_cycle_end(windows) or tomorrow)

    def _reconcile_home_proof(self, recipe, now, energy, reserve, minimum):
        """Settle a lost purchase even if no trial is published on this refresh."""
        previous = getattr(self, '_battery_margin_state', None) or {}
        guarded = previous.get('unproven_home', False)
        if not guarded and not (recipe and recipe[0] == 'measured_home'):
            return
        stock = observed_stock(previous, now, energy, reserve, minimum)
        floor = _refill_floor(recipe)
        if recipe and recipe[0] == 'measured_home' and floor is not None and reserve < floor:
            # Reaching the saved floor proves no purchase. A lost ledger
            # creates a single unpriced lot ending exactly at today's SOC.
            closing = _closing_kwh(recipe)
            costs = stock.refill_costs(floor, closing)
            if not guarded and (costs or (costs == [] and all(cost is not None for _, cost in stock.lots))):
                return
            lost_proof = costs is None
        else:
            # An idle replan can replace measured_home and lose its boundaries.
            # The guard still applies to stock held before the new observation.
            floor, closing = reserve, 0.
            lost_proof = guarded
        if (lost_proof and previous and energy > previous['energy'] + 1e-6
                and stock.unattributed and stock.unattributed[-1]):
            # Do not recreate the purchase by treating a new unexplained gain
            # as a protected tail. Leave later metered purchases intact.
            offset = stock.reserve
            for i, (quantity, _) in enumerate(stock.lots):
                if floor - closing - 1e-9 <= offset < previous['energy'] - closing - 1e-9:
                    stock.unattributed[i] = True
                offset += quantity
        # No plan, recipe or retained grid price may turn a missing purchase
        # into free opening stock. Save the observation, not a rejected trial.
        self._battery_margin_state = dict(at=now.isoformat(), energy=energy, reserve=reserve,
            **stock.provenance(), held_cost=stock.held_cost, lots=stock.lots, credit=stock.credit,
            pending_actions=stock.pending_actions, actions=[])
        if energy > reserve + 1e-9:
            self._battery_margin_state['unproven_home'] = True

    def _apply_retained_battery_plan(self, windows, plan, *, bounded_grid_fill=False,
                                     refill_floor=None, closing_kwh=0.):
        """Record observed state and exactly the commands just admitted, not a resimulation."""
        now, slots = plan['now'], plan['slots']
        energy, minimum = plan['initial_usable_energy_kwh'], plan['battery_min_profit']
        reserve = plan['no_charge_reserve_kwh'] if bounded_grid_fill else 0.
        stock = observed_stock(getattr(self, '_battery_margin_state', None), now, energy, reserve, minimum)
        cost = getattr(self, '_battery_grid_charge_price', None) if energy > .01 else None
        if cost is not None and not getattr(self, '_battery_margin_state', None):
            stock.lots = [[quantity, cost if basis is None else basis] for quantity, basis in stock.lots]
        grant = home_remainder(getattr(self, '_battery_margin_state', None), now, energy,
                               plan['no_charge_reserve_kwh'])
        self._battery_margin_state = dict(at=now.isoformat(), energy=energy, reserve=reserve,
            **({'home_remainder': grant} if grant else {}),
            **stock.provenance(),
            held_cost=stock.held_cost,
            lots=stock.lots, credit=stock.credit, pending_actions=stock.pending_actions,
            actions=execution_actions(windows, slots, plan['max_charge_kw'], plan['max_discharge_kw'],
                                      refill_floor=refill_floor, closing_kwh=closing_kwh))
        command = next((w for w in windows if instant(w['start']) <= instant(now) < instant(w['end'])), {})
        mode = command.get('mode', 'accu_uit')
        self._battery_grid_charge_price = cost
        if mode == 'laden_van_net' and not bounded_grid_fill:
            price = next(float(s['import_price']) for s in slots if s['start'] <= now < s['end'])
            self._battery_grid_charge_price = price if cost is None else max(price, cost)
        if battery_direction(mode) == 'charge':
            self._charge_session_started = plan['battery_soc_percent'] < 100.
            self._discharge_session_started = False
            self._note_battery_charge_source(mode)
            if self._battery_charge_source == 'laden_met_zonne_energie':
                self._battery_cycle_discharge_floor_kwh = plan['no_charge_reserve_kwh']
        elif battery_direction(mode) == 'discharge' and not command.get('standby'):
            self._discharge_session_started = True
            self._charge_session_started = False
            self._active_charge_phase_end = None
            self._active_charge_phase_mode = 'accu_uit'
        clusters, phase_mode = self._resolve_charge_phase_bounds(charge_windows=[
            {key: datetime.fromisoformat(w[key]) for key in ('start', 'end')}
            for w in windows if battery_direction(w['mode']) == 'charge'], now=now)
        phase = next((p for p in clusters if p['start'] <= now < p['end']), None)
        self._update_active_charge_phase_state(now=now, active_charge_phase=phase,
            current_mode=mode, last_charge_mode=mode, active_charge_phase_mode=phase_mode)
        self._battery_cycle_state_initialized = True
        return mode

    def _has_grid_fill_latch(self):
        return (getattr(self, '_charge_session_started', False)
                and getattr(self, '_battery_charge_source', None) == 'laden_van_net')

    def _grid_fill_tail_rate(self, now, soc, energy, configured_kw):
        """Estimate the taper from two SOC readings during uninterrupted net charging."""
        recent = getattr(self, '_grid_fill_rate_sample', None)
        self._grid_fill_rate_sample = None
        if not (80. <= soc < 100. and self._has_grid_fill_latch()):
            return configured_kw
        if getattr(self, '_bounded_grid_window', None) is not None:
            return configured_kw
        running, _ = self._battery_block_context(now)
        sample = getattr(self, '_battery_margin_state', None)
        tick = instant(now)
        if not (sample and running and running[0] == 'charge'
                and running[1] < tick <= running[2]):
            return configured_kw
        cursor = instant(sample['at'])
        elapsed = tick - cursor
        if not (running[1] <= cursor <= tick and elapsed <= timedelta(minutes=30)):
            return configured_kw
        previous_energy = float(sample['energy'])
        if energy < previous_energy:
            return configured_kw
        start = cursor
        for action in sample.get('actions', ()):
            end = instant(action['end'])
            if end <= cursor:
                continue
            if (instant(action['start']) > cursor or action['mode'] != 'laden_van_net'
                    or not action.get('grid_kw', 0.) > 0.):
                break
            cursor = end
            if cursor >= tick:
                break
        if cursor < tick:
            return configured_kw
        # Frequent refreshes replace the margin snapshot before it spans five
        # minutes. Accumulate only contiguous, verified grid intervals instead.
        rate = configured_kw
        if (recent and running[1] <= recent[0] <= start and recent[3] == start
                and recent[1] <= previous_energy and elapsed < timedelta(minutes=5)):
            start, previous_energy, rate, _ = recent
            elapsed = tick - start
        if elapsed < timedelta(minutes=5):
            self._grid_fill_rate_sample = (start, previous_energy, rate, tick)
            return min(rate, configured_kw)
        measured_kw = (energy - previous_energy) * 3600 / elapsed.total_seconds()
        rate = measured_kw if 0. < measured_kw < configured_kw else configured_kw
        self._grid_fill_rate_sample = (tick, energy, rate, tick)
        return rate

    def _hold_battery_idle_until(self, until):
        timing = getattr(self, '_battery_block_timing', {})
        previous = timing.get('wait_until')
        self._battery_block_timing = {**timing, 'wait_until': (
            max(instant(previous), until) if previous else until).isoformat()}

    def _recover_grid_fill_timing(self, now, previous):
        state = getattr(self, '_battery_block_timing', {})
        tick = instant(now)
        if state.get('windows') or not previous or instant(previous['at']) >= tick:
            return False
        # Only the executable prefix, never pending actions or the outlook.
        # Adjacent tariffs can split a single command exactly at this tick.
        charging = [a for a in previous.get('actions', ()) if a['mode'] == 'laden_van_net'
                    and a.get('grid_kw', 0.) > 0 and instant(a['start']) <= tick]
        running, _ = battery_timing_context(charging, now)
        if running is None or running[2] <= tick:
            return False
        self._battery_block_timing = {**state, 'windows': [dict(
            start=running[1].isoformat(), end=running[2].isoformat(), mode='laden_van_net')]}
        return True

    def _published_grid_fill_end(self, now):
        previous = getattr(self, '_battery_margin_state', None)
        saved_end = getattr(self, '_grid_fill_end', None)
        now = instant(now)
        if saved_end is not None and instant(saved_end) > now:
            saved_end = None
        # An explicit cooldown takes precedence over stale charging actions.
        # Do not restart the idle clock on each refresh of a restored latch.
        wait_until = getattr(self, '_battery_block_timing', {}).get('wait_until')
        # A full pause can be the provisional guard set on this very tick,
        # not evidence that a restored grid charge has actually stopped.
        if wait_until and now < instant(wait_until) < now + MIN_BATTERY_PAUSE:
            return instant(wait_until) - MIN_BATTERY_PAUSE
        if not previous:
            return saved_end
        at = instant(previous['at'])
        actions = previous.get('actions', ())
        if any(a['mode'].startswith('laden_') and instant(a['start']) <= now < instant(a['end'])
               for a in actions):
            return None
        elapsed = (a for a in actions if a['mode'].startswith(('laden_', 'ontladen'))
                   and max(at, instant(a['start'])) < min(now, instant(a['end'])))
        last = max(elapsed, key=lambda a: instant(a['start']), default=None)
        if last is None:
            return saved_end
        return instant(last['end']) if last['mode'] == 'laden_van_net' else None

    @staticmethod
    def _contiguous_grid_extension(slots, now, remaining, max_charge):
        """Only the uninterrupted, known-price fill from now is an extension."""
        if remaining <= 0 or max_charge <= 0:
            return []
        cursor = instant(now)
        end = cursor + timedelta(hours=remaining / max_charge)
        cost = 0.
        for slot in slots:
            slot_end = instant(slot['end'])
            if slot_end <= cursor:
                continue
            if instant(slot['start']) > cursor or not slot.get('price_known', True):
                break
            until = min(end, slot_end)
            hours = (until - cursor).total_seconds() / 3600.
            solar = min(max_charge, chargeable_solar_kwh(slot) / float(slot['hours']))
            cost += hours * (solar * slot['export_price'] + (max_charge - solar) * slot['import_price'])
            cursor = until
            if cursor == end:
                if now.tzinfo is not None:
                    end = end.astimezone(now.tzinfo)
                return [dict(start=now.isoformat(), end=end.isoformat(), charge_kwh=remaining,
                             usable_hours=remaining / max_charge, price=cost / remaining)]
        return []

    def _overnight_grid_refills(self, slots, now, amount, max_charge, *, margin=0.):
        """Offer a few uninterrupted refills when cheap fragments cannot fill."""
        if max_charge <= 0 or amount <= 0:
            return []
        future = [s for s in slots if instant(s['end']) > instant(now)]

        outlets = [(instant(s['end']), float(s['import_price'])) for s in future
                   if s.get('price_known', True) and float(s['net_solar_kwh']) < 0.]
        if self._cycle_export_enabled:
            outlets.extend((instant(s['end']), float(s['export_price'])) for s in future
                           if s.get('price_known', True) and float(s['export_price']) > 0.)
        options = []
        for i, slot in enumerate(future):
            start = max(now, slot['start'], key=instant)
            block = self._contiguous_grid_extension(future[i:], start, amount, max_charge)
            if block and any(end > instant(block[0]['end']) and price + 1e-9 >= block[0]['price'] + margin
                             for end, price in outlets):
                options.append(block[0])
        return sorted(options, key=lambda w: (w['price'], instant(w['start'])))[:2]

    def _shortfall_grid_blocks(self, night, now, amount, max_charge):
        """Rank a bounded set of contiguous purchases for the forecast PV shortfall."""
        if max_charge <= 0 or amount <= 0:
            return []
        options = []
        for slot in night:
            block = self._contiguous_grid_extension(night, max(now, slot['start']), amount, max_charge)
            if block:
                options.append(block[0])
        return sorted(options, key=lambda w: (w['price'], instant(w['start'])))[:2]

    def _joint_overnight_grid_refills(self, plan, terminal_floor, *, measured_basis=None):
        """Materialize economic stock decisions using the real PV/grid mix."""
        result = []
        for start, amount, remaining in optimize_refills(plan, terminal_floor, measured_basis):
            block = self._contiguous_grid_extension(plan['slots'], start, amount, plan['max_charge_kw'])
            if block:
                result.append((block[0], remaining))
        return result

    def _partial_overnight_grid_refills(self, plan, headroom, stock_above_reserve, *, projected_stock=None):
        """Size contiguous blocks against profitable demand across the known horizon."""
        now, slots = plan['now'], plan['slots']
        power = plan['max_charge_kw']
        if power <= 0:
            return []
        slots = [s for s in slots if instant(s['end']) > instant(now)]
        after_discharge, standalone, projected = {}, {}, {}
        stock = max(0., stock_above_reserve)
        reserve_deficit = max(0., -stock_above_reserve)
        outlets = [(instant(s['start']), s['import_price'] + 1e-9,
                    min(plan['max_discharge_kw'] * float(s['hours']), -float(s['net_solar_kwh'])))
                   for s in slots if s.get('price_known', True) and float(s['net_solar_kwh']) < 0.]
        if not outlets:
            return []
        last_outlet = max(when for when, _, _ in outlets)
        demand_cache, extensions = {}, {}
        for index, slot in enumerate(slots):
            if not slot.get('price_known', True):
                continue
            start = max(now, slot['start'], key=instant)
            if instant(start) >= last_outlet:
                break
            expected = projected_stock(start) if projected_stock and stock else None
            sizes = [(standalone, stock), (after_discharge, 0.)]
            if expected is not None and .005 < expected < stock - .005:
                sizes.append((projected, expected))
            ceiling, cursor = -float('inf'), instant(start)
            blocks = {}
            for later in slots[index:]:
                if instant(later['start']) > cursor or not later.get('price_known', True):
                    break
                end = min(last_outlet, instant(later['end']))
                cursor = end
                deliverable = (end - instant(start)).total_seconds() / 3600 * power
                if deliverable <= reserve_deficit + 1e-9:
                    continue  # This interval can only replenish reserve.
                ceiling = max(ceiling, float(later['import_price']))
                key = end, ceiling
                if key not in demand_cache:
                    threshold = ceiling + plan['battery_min_profit']
                    demand_cache[key] = sum(kwh for when, price, kwh in outlets
                                            if when >= end and price >= threshold)
                demand = demand_cache[key]
                for options, remaining in sizes:
                    room = headroom + reserve_deficit - remaining
                    amount = min(deliverable, reserve_deficit + demand - remaining)
                    if reserve_deficit + .005 <= amount < room - .005:
                        if amount not in blocks:
                            blocks[amount] = self._contiguous_grid_extension(slots[index:], start, amount, power)
                        block = blocks[amount]
                        if block:
                            options[(block[0]['start'], block[0]['end'])] = block[0]
                    if not stock:
                        break  # Both sizes are identical at reserve.
                if (reserve_deficit and reserve_deficit + .005 <= deliverable
                        < headroom + reserve_deficit - .005
                        and 0. < deliverable - reserve_deficit - demand <= .5 + 1e-9):
                    # Try the contiguous tail when unused energy fits the
                    # tolerance. The executable replay still charges its full cost.
                    extension = self._contiguous_grid_extension(slots[index:], start, deliverable, power)
                    if extension:
                        extensions[start.isoformat()] = extension[0]
                if end >= last_outlet or deliverable >= headroom + reserve_deficit:
                    break
        def rank(w):
            return (round(w['price'], 3), -w['charge_kwh'], instant(w['start']))

        # Reserve a place for a net-demand size without dropping the existing
        # post-discharge sizes. Simulation still checks actual energy allocation.
        gross = sorted(after_discharge.values(), key=rank)[:3]
        net = sorted(standalone.values(), key=rank)[:1 if stock else 3]
        projected_best = sorted(projected.values(), key=rank)[:1]
        ranked = projected_best + [w for w in net if w not in projected_best] + [
            w for w in gross if w not in projected_best and w not in net]
        if reserve_deficit and ranked:
            longer = extensions.get(ranked[0]['start'])
            if longer and longer['charge_kwh'] > ranked[0]['charge_kwh'] + .005 and longer not in ranked:
                ranked.insert(1, longer)
        return ranked

    @staticmethod
    def _partial_solar_block(slots, now, headroom, max_charge_kw):
        """First contiguous forecast surplus; leave complete refills to their own trials."""
        block = []
        remaining = headroom
        previous = None
        for slot in slots:
            if slot['end'] <= now:
                continue
            begin = max(now, slot['start'])
            hours = (instant(slot['end']) - instant(begin)).total_seconds() / 3600
            rate = min(max_charge_kw, chargeable_solar_kwh(slot) / float(slot['hours']))
            amount = rate * hours
            if (amount <= .000001 or not slot.get('price_known', True)
                    or slot.get('export_price_floor', slot['export_price']) is None
                    or slot['import_price'] < 0 or (block and previous != begin)):
                if block:
                    break
                continue
            remaining -= amount
            if remaining <= .005:
                return []
            block.append(dict(start=begin.isoformat(), end=slot['end'].isoformat(),
                              price=slot['export_price'], usable_hours=hours, charge_kwh=amount))
            previous = slot['end']
        return block

    def _full_solar_refill_blocks(self, slots, now, capacity_kwh, max_charge_kw, min_profit):
        """Yield full, contiguous PV refills in chronological start order."""
        if max_charge_kw <= 0 or capacity_kwh <= 0:
            return
        future = sorted((slot for slot in slots if slot['end'] > now),
                        key=lambda slot: slot['start'])
        if not future:
            return
        run = []
        for slot in future:
            start = max(now, slot['start'])
            hours = (slot['end'] - start).total_seconds() / 3600
            rate = min(max_charge_kw, chargeable_solar_kwh(slot) / max(float(slot['hours']), 1e-9))
            price = float(slot['export_price'])
            if not (slot.get('price_known', True) and float(slot['import_price']) >= 0
                    and rate * hours > 1e-6 and self._has_profitable_discharge(
                        slots=future, start=slot['end'], end=future[-1]['end'],
                        cost=price, minimum_profit=min_profit)):
                run = []
                continue
            if run and run[-1][1] != start:
                run = []
            run.append((start, slot['end'], rate, price))
            # Each suffix only becomes a candidate once it can fill the battery.
            # Later starts also leave more time to discharge before sunrise.
            while run and sum((end - begin).total_seconds() / 3600 * kw
                              for begin, end, kw, _ in run) >= capacity_kwh - 1e-9:
                remaining = capacity_kwh
                block = []
                for begin, end, kw, tariff in run:
                    hours = min((end - begin).total_seconds() / 3600, remaining / kw)
                    amount = hours * kw
                    block.append(dict(start=begin.isoformat(),
                                      end=(begin + timedelta(hours=hours)).isoformat(),
                                      price=tariff, usable_hours=hours, charge_kwh=amount))
                    remaining -= amount
                    if remaining <= 1e-9:
                        break
                yield block
                run.pop(0)

    def _plan_charge_windows_for_horizon(
        self,
        *,
        slots: list[dict[str, Any]],
        now: datetime,
        usable_capacity_kwh: float,
        current_remaining_capacity_kwh: float,
        max_charge_kw: float,
        max_discharge_kw: float,
        battery_min_profit: float,
        charge_safety_margin: float = 0.0,
        no_charge_reserve_kwh: float = 0.0,
        loss_completion_reserve_kwh: float = 0.0,
    ) -> tuple[list[dict[str, str | float]], list[dict[str, str | float]]]:
        planned_solar_charge_windows: list[dict[str, str | float]] = []
        planned_grid_charge_windows: list[dict[str, str | float]] = []
        self._full_arbitrage_intervals = []
        future_slots = sorted((slot for slot in slots if slot["end"] > now), key=lambda item: item["start"])
        if not future_slots or usable_capacity_kwh <= 0 or max_charge_kw <= 0:
            return planned_solar_charge_windows, planned_grid_charge_windows

        current_usable_kwh = max(0.0, usable_capacity_kwh - current_remaining_capacity_kwh)
        # Reconcile elapsed execution and measured SOC just as mode construction
        # does. Raw persisted lots can already have been consumed since storage.
        admission_stock = observed_stock(getattr(self, "_battery_margin_state", None),
            now, current_usable_kwh, 0.0, battery_min_profit)
        admission_costs = [float(cost) for quantity, cost in admission_stock.lots
                           if quantity > 1e-9 and cost is not None]
        historical_price = getattr(self, "_battery_grid_charge_price", None)
        if current_usable_kwh > .01 and historical_price is not None:
            admission_costs.append(float(historical_price))
        admission_acquisition_cost = max(admission_costs, default=None)
        # The live discharge latch protects the current cycle, not the entire
        # forecast horizon. A later grid cycle can start after its depletion.
        first_grid_charge_start = now
        active_grid_cycle = (
            getattr(self, "_active_charge_phase_mode", "accu_uit") == "laden_van_net"
            and self._active_charge_phase_end is not None
            and now < self._active_charge_phase_end
        )
        # Partial cycles may reverse before empty; source eligibility is economic,
        # not derived from a historical charge/discharge latch.
        first_charge_not_before = now


        min_discharge_gap = (
            timedelta(hours=usable_capacity_kwh / max_discharge_kw)
            if max_discharge_kw > 0
            else timedelta.max
        )
        horizon_end = max(cast(datetime, slot["end"]) for slot in future_slots)
        selected_solar_charge_by_start: dict[datetime, float] = {}
        selected_grid_charge_by_start: dict[datetime, float] = {}
        eligible_grid_starts = getattr(self, '_optimizer_grid_starts', None)

        def _solar_cost(slot: dict[str, Any]) -> float:
            # Storing solar forgoes the configured export revenue. That tariff
            # already includes any deduction; never subtract tax a second time.
            return float(slot["export_price"])

        def _slot_candidates(after: datetime) -> list[dict[str, Any]]:
            candidates: list[dict[str, Any]] = []
            for slot in future_slots:
                if not slot.get("price_known", True):
                    # Estimated tariffs are evaluated only by the isolated
                    # preview, including negative estimated solar prices.
                    continue
                slot_start = cast(datetime, slot["start"])
                slot_end = cast(datetime, slot["end"])
                if slot_end <= after:
                    continue
                # A future depletion boundary must not charge before discharge
                # finishes. The current quarter, however, remains available:
                # excluding it at every refresh postpones charging indefinitely.
                if self._cycle_export_enabled and after > now and slot_start < after:
                    continue
                active_start = max(slot_start, after)
                active_hours = max((slot_end - active_start).total_seconds() / 3600, 0.0)
                if active_hours <= 0:
                    continue
                slot_hours = max(float(slot["hours"]), 1e-9)
                active_fraction = min(1.0, active_hours / slot_hours)
                slot_capacity_kwh = max_charge_kw * active_hours
                transition = slot.get("solar_transition")
                solar_kwh = min(slot_capacity_kwh, max(0.0, float(slot["net_solar_kwh"])) * active_fraction)
                negative_grid_price = slot.get("price_known", True) and float(slot["import_price"]) < 0
                if solar_kwh > 0 and not negative_grid_price and not transition:
                    candidates.append(
                        {
                            "kind": "solar",
                            "start": slot_start,
                            "end": slot_end,
                            "charge_kwh": round(solar_kwh, 6),
                            "cost": round(_solar_cost(slot), 6),
                        }
                    )
                # Grid charging means solar plus a grid top-up, sharing the
                # inverter limit. Price the solar portion at its export value;
                # only the remaining capacity is bought from the grid.
                grid_kwh = slot_capacity_kwh
                import_price = float(slot["import_price"])
                # Genuine imports remain subject to normal fill/margin checks;
                # a PV-only grid command cannot sidestep a buffered solar slot.
                if (grid_kwh > 0 and (eligible_grid_starts is None or slot_start in eligible_grid_starts)
                        and (not transition or grid_kwh - solar_kwh > 1e-6)):
                    mixed_cost = (
                        (solar_kwh * _solar_cost(slot) if solar_kwh > 0 else 0.0)
                        + max(0.0, grid_kwh - solar_kwh) * import_price
                    ) / grid_kwh
                    candidates.append(
                        {
                            "kind": "grid",
                            "start": slot_start,
                            "end": slot_end,
                            "charge_kwh": round(grid_kwh, 6),
                            "cost": mixed_cost,
                            # Cheap solar must not hide an unprofitable import.
                            "profit_cost": import_price,
                        }
                    )
            return candidates

        def _future_peak_price(after: datetime, *, known_only: bool = False) -> float | None:
            prices = [
                float(slot["import_price"])
                for slot in future_slots
                if cast(datetime, slot["start"]) >= after
                and (not known_only or slot.get("price_known", True))
            ]
            return max(prices, default=None)

        def _is_profitable_charge(candidate: dict[str, Any]) -> bool:
            if getattr(self, "_charge_session_started", False) and cycle_index == 0:
                # Admission happened before this observed partial fill. Finish
                # safely; a refreshed price must not reverse it before full.
                return True
            profit_cost = float(candidate.get("profit_cost", candidate["cost"]))
            if candidate["kind"] == "solar":
                # Surplus slots are valued at foregone export, not at an
                # import tariff the household cannot actually avoid there.
                return self._has_profitable_discharge(
                    slots=future_slots, start=candidate["end"], end=horizon_end,
                    cost=profit_cost, minimum_profit=battery_min_profit,
                )
            if profit_cost < 0:
                return True
            peak_price = _future_peak_price(
                cast(datetime, candidate["end"]), known_only=False,
            )
            return (
                peak_price is not None
                # Imports earn the configured margin as a complete weighted
                # supplement, not separately in every purchase quarter.
                and (candidate["kind"] == "grid" or peak_price - profit_cost >= battery_min_profit)
            )

        def _profitable_discharge_capacity(after: datetime, before: datetime, cost: float,
                                           *, include_estimated: bool = False) -> float:
            """Count each kWh once: house at import value, surplus at export value."""
            capacity = 0.0
            for slot in future_slots:
                if not include_estimated and not slot.get("price_known", True):
                    continue
                hours = max(0.0, (min(before, slot["end"]) - max(after, now, slot["start"])).total_seconds() / 3600)
                power_energy = max_discharge_kw * hours
                home = min(power_energy, max(0.0, -float(slot["net_solar_kwh"]))
                           * hours / max(float(slot["hours"]), 1e-9))
                home_profitable = float(slot["import_price"]) + 1e-9 >= cost + battery_min_profit
                if home_profitable:
                    capacity += home
                if (self._cycle_export_enabled and slot["start"] >= before - timedelta(hours=8)
                        and slot.get("price_known", True) and (home <= 1e-9 or home_profitable)
                        and float(slot["export_price"]) > 0
                        and float(slot["export_price"]) + 1e-9 >= cost + battery_min_profit):
                    capacity += max(0.0, power_energy - home)
            return capacity

        def _primary_charge_cost(candidates: list[dict[str, Any]]) -> float | None:
            primary_costs = [
                float(candidate["cost"])
                for candidate in candidates
                if _is_profitable_charge(candidate)
            ]
            return min(primary_costs, default=None)

        def _project_usable_energy_until(until: datetime, *, include_export: bool = False) -> float:
            projected_usable_kwh = current_usable_kwh
            selected_acquisition_cost = admission_acquisition_cost
            has_selected_charge = False
            projected_charging = bool(getattr(self, "_charge_session_started", False))
            projected_discharging = bool(getattr(self, "_discharge_session_started", False))
            for slot in future_slots:
                slot_start = cast(datetime, slot["start"])
                slot_end = cast(datetime, slot["end"])
                if slot_start >= until:
                    break
                if slot_end <= now:
                    continue
                active_start = max(slot_start, now)
                active_end = min(slot_end, until)
                active_hours = max((active_end - active_start).total_seconds() / 3600, 0.0)
                if active_hours <= 0:
                    continue
                slot_hours = max(float(slot.get("hours", active_hours)), 1e-9)
                active_fraction = min(1.0, active_hours / slot_hours)
                net_battery_demand_kwh = max(0.0, -float(slot.get("net_solar_kwh", 0.0))) * active_fraction
                discharge_kwh = min(max_discharge_kw * active_hours, net_battery_demand_kwh)

                # Admission uses the selected execution floor, but committed
                # loss completion is limited by the original higher reserve.
                # Retaining stock that execution will export undersizes the
                # refill. The household acquisition-price guard below remains
                # strict even for this explicitly committed completion.
                committed_loss_export = (
                    not has_selected_charge and not projected_charging
                    and getattr(self, "_battery_cycle_discharge_floor_kwh", None) == 0.0
                    and not getattr(self, "_battery_require_profitable_cycle", False)
                    and 0.0 < projected_usable_kwh <= loss_completion_reserve_kwh
                )
                if ((include_export or committed_loss_export or (not has_selected_charge
                        and not getattr(self, "_charge_session_started", False)
                        and getattr(self, "_battery_cycle_discharge_floor_kwh", None) == 0.0))
                        and self._cycle_export_enabled and slot.get("price_known", True)
                        and float(slot["export_price"]) > 0
                        and (committed_loss_export or selected_acquisition_cost is None
                             or float(slot["export_price"]) + 1e-9 >= selected_acquisition_cost + battery_min_profit)):
                    discharge_kwh = max_discharge_kw * active_hours
                grid_charge = selected_grid_charge_by_start.get(slot_start, 0.0)
                solar_charge = selected_solar_charge_by_start.get(slot_start, 0.0)
                selected_charge = grid_charge + solar_charge
                if (selected_charge > 0 and projected_discharging
                        and projected_usable_kwh > no_charge_reserve_kwh + 0.005):
                    selected_charge = 0.0
                if selected_charge > 0:
                    has_selected_charge = True
                    # Selected commands occupy their actual powered duration;
                    # never subtract household discharge during that command.
                    rate = max_charge_kw if grid_charge > 0 else min(
                        max_charge_kw, chargeable_solar_kwh(slot) / slot_hours)
                    charged = min(selected_charge, rate * active_hours)
                    projected_usable_kwh = min(usable_capacity_kwh, projected_usable_kwh + charged)
                    projected_charging = projected_usable_kwh < usable_capacity_kwh - 0.005
                    projected_discharging = not projected_charging
                    acquisition_cost = float(slot['import_price'] if grid_charge > 0
                                             else slot['export_price'])
                    selected_acquisition_cost = max(acquisition_cost,
                        selected_acquisition_cost if selected_acquisition_cost is not None else acquisition_cost)
                else:
                    # Do not consume a just-selected cheap fill at its purchase
                    # price in this projection, then buy dearer solar to replace
                    # it. Execution allocates stock to the higher-value demand.
                    if (net_battery_demand_kwh > 1e-9 and selected_acquisition_cost is not None
                            and float(slot['import_price']) + 1e-9
                            < selected_acquisition_cost + battery_min_profit):
                        discharge_kwh = (min(max_discharge_kw * active_hours, net_battery_demand_kwh)
                            if (getattr(self, '_battery_solar_reserve_relaxation', False)
                                and not has_selected_charge and slot.get('price_known', True)
                                and projected_usable_kwh <= loss_completion_reserve_kwh + 1e-9
                                and float(slot['import_price']) + 1e-9 >= selected_acquisition_cost)
                            else 0.0)
                    if projected_charging:
                        discharge_kwh = 0.0
                    projected_usable_kwh -= min(discharge_kwh, max(
                        0.0, projected_usable_kwh - no_charge_reserve_kwh))
                    if projected_usable_kwh <= no_charge_reserve_kwh + 0.005:
                        projected_discharging = False
            return projected_usable_kwh

        def _append_charge_candidates(
            selected_for_cycle: list[dict[str, Any]],
            candidates: list[dict[str, Any]],
            *,
            target_kwh: float,
            charged_kwh: float,
            used_starts: set[datetime] | None = None,
        ) -> float:
            remaining = list(candidates)
            while remaining and charged_kwh < target_kwh:
                choices = []
                for index, candidate in enumerate(remaining):
                    start = candidate["start"]
                    if used_starts is not None and start in used_starts:
                        continue
                    previous = next((item for item in selected_for_cycle if item["start"] == start), None)
                    old_kwh = float(previous["charge_kwh"]) if previous else 0.0
                    extra_kwh = float(candidate["charge_kwh"]) - old_kwh
                    if extra_kwh <= 1e-9:
                        continue
                    if previous and not (previous["kind"] == "solar" and candidate["kind"] == "grid"):
                        continue
                    # Replacing solar-only with mixed charging uses this slot
                    # once. Compare the extra energy and cost, retaining the
                    # solar contribution within the shared charging power.
                    cost = float(candidate["cost"])
                    if previous:
                        added_kwh = min(extra_kwh, target_kwh - charged_kwh)
                        cost = (cost * (old_kwh + added_kwh)
                                - float(previous["cost"]) * old_kwh) / added_kwh
                    choices.append((cost, index, previous, old_kwh, extra_kwh))
                if not choices:
                    break
                _, index, previous, old_kwh, extra_kwh = min(choices, key=lambda choice: (choice[0], choice[1]))
                candidate = remaining.pop(index)
                take_kwh = min(extra_kwh, target_kwh - charged_kwh)
                selected = {**candidate, "charge_kwh": round(old_kwh + take_kwh, 6)}
                if previous:
                    selected_for_cycle.remove(previous)
                selected_for_cycle.append(selected)
                charged_kwh += take_kwh
                if used_starts is not None:
                    used_starts.add(candidate["start"])
            return charged_kwh

        def _selected_solar_energy(selected):
            by_start = {slot["start"]: slot for slot in future_slots}
            return sum(float(item["charge_kwh"]) * (
                1.0 if item["kind"] == "solar" else min(1.0,
                    max(0.0, float(by_start[item["start"]]["net_solar_kwh"])) / max(
                        max_charge_kw * float(by_start[item["start"]]["hours"]), 1e-9)))
                for item in selected)

        retry_charge_deadlines: dict[datetime, datetime] = {}
        cursor = first_charge_not_before
        cycle_index = 0
        previous_charge_end: datetime | None = None
        previous_charge_shortfall_kwh = 0.0
        previous_charge_cost: float | None = None
        while cursor < horizon_end:
            selected_for_cycle: list[dict[str, Any]] = []
            charged_kwh = 0.0
            cycle_candidates = _slot_candidates(cursor)
            # Compare every eligible source by effective price. Solar availability
            # does not make a more expensive solar slot preferable to cheap grid.
            profitable_primary_candidates = [
                candidate for candidate in cycle_candidates
                if _is_profitable_charge(candidate)
                and (self._cycle_export_enabled
                     or (candidate["kind"] == "solar" and not self._discharge_session_started) or (
                    first_grid_charge_start is not None
                    and max(now, candidate["start"]) >= first_grid_charge_start
                ))
            ]
            if not profitable_primary_candidates:
                break

            best_candidate = min(
                profitable_primary_candidates,
                key=lambda item: (
                    item["start"].date(),
                    float(item["cost"]), 0 if item["kind"] == "solar" else 1, item["start"],
                ),
            )

            # Insert an earlier complete cycle only when all usable capacity
            # can earn the margin before the cheaper refill. A single peak
            # quarter cannot justify filling an entire battery.
            bridge = None
            refill_start = cast(datetime, best_candidate["start"])
            earlier_grid = [item for item in profitable_primary_candidates
                            if item["kind"] == "grid" and item["end"] < refill_start]
            for finish in sorted({item["end"] for item in earlier_grid}):
                choices = sorted((item for item in earlier_grid if item["end"] <= finish),
                                 key=lambda item: (item["cost"], item["start"]))
                needed = (current_remaining_capacity_kwh if cycle_index == 0
                          and getattr(self, "_charge_session_started", False) else usable_capacity_kwh)
                chosen = []
                for item in choices:
                    if needed <= 1e-6:
                        break
                    chosen.append(item)
                    needed -= float(item["charge_kwh"])
                if needed > 1e-6 or not chosen:
                    continue
                cost = max(float(item["profit_cost"]) for item in chosen)
                if _profitable_discharge_capacity(finish, refill_start, cost) + 1e-6 < usable_capacity_kwh:
                    continue
                score = sum(float(item["cost"]) * float(item["charge_kwh"]) for item in chosen)
                if bridge is None or score < bridge[0]:
                    bridge = (score, finish, chosen)
            if bridge is not None:
                cycle_candidates = [item for item in cycle_candidates if item["end"] <= bridge[1]]
                profitable_primary_candidates = [item for item in profitable_primary_candidates if item["end"] <= bridge[1]]
                best_candidate = min(bridge[2], key=lambda item: (item["cost"], item["start"]))

            # A daytime solar fill must finish within that day's charging
            # opportunity. Tomorrow's sunshine belongs to a later cycle:
            # otherwise it displaces today's grid supplement, then disappears
            # when the mode simulation starts the intervening discharge.
            # Grid-led overnight cycles may still cross midnight, and the
            # full horizon remains available for their economic justification.
            charge_deadline = horizon_end
            if best_candidate["kind"] == "solar":
                charge_deadline = min(horizon_end, best_candidate["start"].replace(
                    hour=0, minute=0, second=0, microsecond=0,
                ) + timedelta(days=1))
            else:
                # Overnight grid charging may cross midnight, but the next
                # solar day is a separate opportunity. Limit both solar-only
                # and mixed grid/solar candidates: their cheap solar share
                # otherwise displaces today's unfinished grid fill as well.
                charge_deadline = min((slot["start"] for slot in future_slots
                    if slot["start"].date() > best_candidate["start"].date()
                    and float(slot.get("solar_kwh", 0.0)) > 1e-9), default=horizon_end)
            selection_deadline = min(charge_deadline, retry_charge_deadlines.get(cursor, charge_deadline))
            cycle_candidates = [item for item in cycle_candidates if item["end"] <= selection_deadline]
            profitable_primary_candidates = [item for item in profitable_primary_candidates
                                             if item["end"] <= selection_deadline]

            # Do not begin a partial refill before an intervening valuable
            # discharge period. That would force existing stock out early and
            # lock charging through the peak. A full earlier cycle remains
            # eligible; this applies equally to grid-only and mixed refills.
            if (bridge is None and self._discharge_session_started
                    and current_usable_kwh > _BATTERY_DEPLETION_EPSILON_KWH
                    and previous_charge_end is None):
                anchor_import = next((float(item["profit_cost"]) for item in cycle_candidates
                    if item["kind"] == "grid" and item["start"] == best_candidate["start"]), None)
                peaks = [slot for slot in future_slots
                    if anchor_import is not None and cursor <= slot["start"] < best_candidate["start"]
                    and float(slot["net_solar_kwh"]) < -1e-9
                    and float(slot["import_price"]) >= anchor_import + battery_min_profit]
                if peaks:
                    peak_start, peak_end = peaks[0]["start"], peaks[-1]["end"]
                    def capacity_between(start, end):
                        capacity = {}
                        for item in profitable_primary_candidates:
                            if start <= item["start"] and item["end"] <= end:
                                capacity[item["start"]] = max(capacity.get(item["start"], 0.),
                                                             float(item["charge_kwh"]))
                        return sum(capacity.values())
                    if (capacity_between(cursor, peak_start) + 1e-6 < usable_capacity_kwh
                            and capacity_between(peak_end, selection_deadline) + 1e-6 >= usable_capacity_kwh):
                        cycle_candidates = [item for item in cycle_candidates if item["start"] >= peak_end]
                        profitable_primary_candidates = [item for item in profitable_primary_candidates
                                                         if item["start"] >= peak_end]

            candidates_by_start: dict[datetime, list[dict[str, Any]]] = {}
            for candidate in cycle_candidates:
                candidates_by_start.setdefault(cast(datetime, candidate["start"]), []).append(candidate)

            valley_slots = [
                slot for slot in future_slots
                if cast(datetime, slot["end"]) > cursor
                and cast(datetime, slot["end"]) <= charge_deadline
            ]
            best_index = next(
                (
                    index
                    for index, slot in enumerate(valley_slots)
                    if cast(datetime, slot["start"]) == cast(datetime, best_candidate["start"])
                ),
                None,
            )
            if best_index is None:
                break

            projected_usable_at_charge_kwh = _project_usable_energy_until(cast(datetime, best_candidate["start"]))
            # Partial cycles carry actual stock forward. An earlier partial
            # fill is not an empty battery, and a future refill never releases
            # the configured discharge reserve.
            target_kwh = max(0.0, usable_capacity_kwh - projected_usable_at_charge_kwh)
            if target_kwh <= 0.005:
                next_cursor = cast(datetime, best_candidate["end"])
                if next_cursor <= cursor:
                    next_cursor = cursor + timedelta(minutes=1)
                cursor = next_cursor
                cycle_index += 1
                continue

            valley_indexes = {best_index}
            left_index = best_index - 1
            right_index = best_index + 1
            while True:
                options: list[tuple[float, int]] = []
                if left_index >= 0:
                    left_slot = valley_slots[left_index]
                    left_next = valley_slots[left_index + 1]
                    left_start = cast(datetime, left_slot["start"])
                    if cast(datetime, left_slot["end"]) == cast(datetime, left_next["start"]):
                        left_cost = _primary_charge_cost(candidates_by_start.get(left_start, []))
                        if left_cost is not None:
                            options.append((left_cost, left_index))
                if right_index < len(valley_slots):
                    right_slot = valley_slots[right_index]
                    right_prev = valley_slots[right_index - 1]
                    right_start = cast(datetime, right_slot["start"])
                    if cast(datetime, right_prev["end"]) == cast(datetime, right_slot["start"]):
                        right_cost = _primary_charge_cost(candidates_by_start.get(right_start, []))
                        if right_cost is not None:
                            options.append((right_cost, right_index))
                if not options:
                    break
                _, selected_index = min(options, key=lambda item: (item[0], valley_slots[item[1]]["start"]))
                valley_indexes.add(selected_index)
                if selected_index == left_index:
                    left_index -= 1
                else:
                    right_index += 1

            valley_starts = {
                cast(datetime, valley_slots[index]["start"])
                for index in valley_indexes
            }
            primary_candidates = [
                candidate for candidate in profitable_primary_candidates
                if cast(datetime, candidate["start"]) in valley_starts
            ]
            charged_kwh = _append_charge_candidates(
                selected_for_cycle,
                sorted(
                    primary_candidates,
                    key=lambda item: (float(item["cost"]), 0 if item["kind"] == "solar" else 1,
                                      abs((item["start"] - best_candidate["start"]).total_seconds()),
                                      item["start"]),
                ),
                target_kwh=target_kwh,
                charged_kwh=charged_kwh,
            )

            active_charge_cycle_needs_topup = (
                getattr(self, "_charge_session_started", False)
                and self._active_charge_phase_end is not None
                and self._active_charge_phase_end > now
                and cursor <= now
            )
            projected_usable_soc_percent = (
                (projected_usable_at_charge_kwh / usable_capacity_kwh) * 100.0
                if usable_capacity_kwh > 0
                else 0.0
            )
            regular_grid_topup_allowed = (
                # Match primary eligibility: the physical simulation also
                # considers export before a refill, not just home depletion.
                (self._cycle_export_enabled or first_grid_charge_start is not None)
                and projected_usable_soc_percent < 95.0
            )
            if charged_kwh < target_kwh and (regular_grid_topup_allowed or active_charge_cycle_needs_topup):
                valley_block_slots = [
                    slot for slot in valley_slots
                    if cast(datetime, slot["start"]) in valley_starts
                ]
                valley_block_start = min(cast(datetime, slot["start"]) for slot in valley_block_slots)
                valley_block_end = max(cast(datetime, slot["end"]) for slot in valley_block_slots)
                grid_candidates = [
                    candidate for candidate in cycle_candidates
                    if candidate["kind"] == "grid" and float(candidate["cost"]) >= 0
                    and _is_profitable_charge(candidate)
                    and (self._cycle_export_enabled or (
                        first_grid_charge_start is not None
                        and max(now, cast(datetime, candidate["start"])) >= first_grid_charge_start
                    ))
                    and cast(datetime, candidate["start"]) < valley_block_end
                ]
                used_grid_starts = {
                    cast(datetime, selected["start"])
                    for selected in selected_for_cycle if selected["kind"] == "grid"
                }
                grid_anchor = min(grid_candidates, key=lambda item: (item["cost"], item["start"]))["start"] if grid_candidates else now
                charged_kwh = _append_charge_candidates(
                    selected_for_cycle,
                    sorted(grid_candidates, key=lambda item: (
                        float(item["cost"]),
                        abs((item["start"] - grid_anchor).total_seconds()),
                        item["start"],
                    )),
                    target_kwh=target_kwh,
                    charged_kwh=charged_kwh,
                    used_starts=used_grid_starts,
                )

            if charged_kwh < target_kwh and active_charge_cycle_needs_topup:
                grid_candidates = [
                    candidate for candidate in cycle_candidates
                    if candidate["kind"] == "grid"
                    and float(candidate["cost"]) >= 0
                    and _is_profitable_charge(candidate)
                    and cast(datetime, candidate["start"]) >= cursor
                ]
                used_grid_starts = {
                    cast(datetime, selected["start"])
                    for selected in selected_for_cycle
                    if selected["kind"] == "grid"
                }
                charged_kwh = _append_charge_candidates(
                    selected_for_cycle,
                    sorted(grid_candidates, key=lambda item: (float(item["cost"]), item["start"])),
                    target_kwh=target_kwh,
                    charged_kwh=charged_kwh,
                    used_starts=used_grid_starts,
                )

            if charged_kwh < target_kwh:
                # A costly gap can split a price valley without invalidating
                # cheaper, profitable slots later in the same opportunity.
                charged_kwh = _append_charge_candidates(
                    selected_for_cycle, profitable_primary_candidates,
                    target_kwh=target_kwh, charged_kwh=charged_kwh,
                )

            if not selected_for_cycle:
                break

            # Price-ranked selection can move the actual refill beyond the
            # anchor (including tomorrow). Re-size at that physical start,
            # rather than carrying today's partial-SOC top-up into a full refill.
            selected_start = min(item["start"] for item in selected_for_cycle)
            if (getattr(self, "_battery_cycle_discharge_floor_kwh", None) == 0.0
                    and selected_start > best_candidate["start"]
                    and not getattr(self, "_charge_session_started", False)
                    and _project_usable_energy_until(selected_start) < projected_usable_at_charge_kwh - 0.005):
                cursor = selected_start
                continue

            # Require enough profitable later demand for the full new import
            # supplement, after accounting for the already stored energy.
            grid_selected = [item for item in selected_for_cycle if item["kind"] == "grid"]
            if grid_selected:
                charge_end = max(cast(datetime, item["end"]) for item in selected_for_cycle)
                minimum_sale_price = max(float(item["profit_cost"]) for item in grid_selected) + battery_min_profit
                # The price anchor may be on an earlier day than the slots
                # actually selected. Assess existing supply at the selected
                # refill, after the intervening household consumption.
                selected_charge_start = min(cast(datetime, item["start"]) for item in selected_for_cycle)
                existing_energy = _project_usable_energy_until(selected_charge_start, include_export=True)
                historical_cost = admission_acquisition_cost
                if existing_energy > 0.01 and historical_cost is not None:
                    minimum_sale_price = max(minimum_sale_price, historical_cost + battery_min_profit)
                cheaper_refill = min((cast(datetime, item["start"])
                    for item in _slot_candidates(charge_end)
                    if item["start"] >= charge_end + min_discharge_gap
                    and float(item["cost"]) < min(float(g["cost"]) for g in grid_selected) - .005
                    and float(item["charge_kwh"]) > .05 and _is_profitable_charge(item)), default=None)
                if bridge is not None:
                    cheaper_refill = refill_start
                mixed_fill = any(item["kind"] == "solar" for item in selected_for_cycle) or any(
                    float(slot.get("solar_kwh", 0.0)) > .01 for slot in future_slots
                    if any(item["start"] == slot["start"] for item in grid_selected))
                if cheaper_refill is not None and not mixed_fill:
                    capacity = _profitable_discharge_capacity(charge_end, cheaper_refill,
                                                             minimum_sale_price - battery_min_profit)
                    if capacity + 1e-6 < usable_capacity_kwh and not (active_grid_cycle and cursor <= now):
                        cursor = cheaper_refill
                        continue
                    self._full_arbitrage_intervals.append((charge_end, cheaper_refill,
                                                           minimum_sale_price - battery_min_profit))
                solar_selected = [item for item in selected_for_cycle if item["kind"] == "solar"]
                # A running charge latch is not economic admission. Already
                # stored energy still consumes the same future outlets as new
                # imports; only an executable remaining supplement may continue.
                required_grid_kwh = max(0.0, target_kwh - sum(
                    float(item["charge_kwh"]) for item in solar_selected
                ))
                # A grid command includes simultaneous PV. Only its import
                # supplement has to earn the import-price margin.
                # Reserve stock and selected PV are not profit on new imports.
                # They compete for the same physical future demand.
                selected_solar_kwh = _selected_solar_energy(selected_for_cycle)
                profit = grid_supplement_profit(
                    selected=selected_for_cycle, slots=future_slots, after=charge_end,
                    before=cheaper_refill or horizon_end, max_charge_kw=max_charge_kw,
                    max_discharge_kw=max_discharge_kw, minimum_profit=battery_min_profit,
                    existing_energy=existing_energy + selected_solar_kwh, allow_export=self._cycle_export_enabled,
                    historical_cost=historical_cost,
                    discharge_budget_kwh=max(0.0, usable_capacity_kwh - no_charge_reserve_kwh),
                    retained_reserve_kwh=no_charge_reserve_kwh,
                )
                # A cheap late top-up can move completion past the valuable
                # discharge hours. Retry the same charging opportunity without
                # its last slot before rejecting the whole fill. Each retry
                # strictly shortens the selection; all profit, full-capacity and
                # physical checks below still apply to the rebuilt cycle.
                cheapest_import = min(float(item["profit_cost"]) for item in cycle_candidates
                                      if item["kind"] == "grid")
                retry_has_margin = any(
                    slot["end"] > best_candidate["end"]
                    and max(float(slot["import_price"]),
                            float(slot["export_price"]) if self._cycle_export_enabled else float("-inf"))
                        + 1e-9 >= cheapest_import + battery_min_profit
                    for slot in future_slots)
                # An expired solar phase (or restored latch without a live
                # phase) must not veto an earlier economic completion when the
                # cheapest import falls after useful demand. Keep the running
                # solar phase's existing selection while its window is live;
                # retries there can truncate its remaining committed PV fill.
                if (not profit["profitable"] and retry_has_margin
                        and not (cursor <= now and getattr(self, "_charge_session_started", False)
                                 and current_usable_kwh > _BATTERY_DEPLETION_EPSILON_KWH
                                 and self._active_charge_phase_mode != "laden_van_net"
                                 and self._active_charge_phase_end is not None
                                 and self._active_charge_phase_end > now)
                        and not all(float(item["profit_cost"]) < 0 for item in grid_selected)
                        and bridge is None):
                    earlier_end = max(item["start"] for item in selected_for_cycle)
                    if best_candidate["end"] <= earlier_end < selection_deadline:
                        retry_charge_deadlines[cursor] = earlier_end
                        continue
                # A small profitable peak cannot justify buying a full cycle.
                # The daily-mean forecast may support the economic estimate;
                # starting a new charge still requires known purchase prices.
                # A grid-mode command can be entirely supplied by PV. There
                # is then no import margin to prove; actual imports, including
                # negative-price purchases, still require executable profit.
                if (profit["net_kwh"] <= 1e-9
                        and all(float(item["profit_cost"]) < 0 for item in grid_selected)):
                    grid_budget = required_grid_kwh
                elif profit["average_profit"] + 1e-9 >= battery_min_profit:
                    # Retained reserve is stock at acquisition cost, not a sale
                    # or invented energy. Its actual purchase may accompany a
                    # useful profitable partial discharge. Do not trim it away
                    # and then replace cheap imports with dearer solar.
                    reserve_deficit = max(0.0, no_charge_reserve_kwh
                                          - existing_energy - selected_solar_kwh)
                    net_fraction = profit["net_kwh"] / max(sum(
                        float(item["charge_kwh"]) for item in grid_selected), 1e-9)
                    grid_budget = min(required_grid_kwh,
                        (profit["covered_kwh"] + reserve_deficit) / max(net_fraction, 1e-9))
                else:
                    grid_budget = 0.0
                # No discharge is executable until full charge. Reject new
                # partial grid fills, preserving any usable solar alternative.
                if (sum(float(item["charge_kwh"])
                        for item in solar_selected) + min(grid_budget, sum(
                            float(item["charge_kwh"]) for item in grid_selected))
                        + 0.005 < target_kwh):
                    grid_budget = 0.0
                if grid_budget <= 1e-9:
                    # Rejecting the import supplement must not discard its
                    # profitable solar contribution as well. Restore the
                    # solar-only command for those mixed slots.
                    for item in grid_selected:
                        solar_alternative = next((candidate for candidate in primary_candidates
                            if candidate["kind"] == "solar"
                            and candidate["start"] == item["start"]), None)
                        if solar_alternative is not None:
                            solar_selected.append({**solar_alternative, "charge_kwh": min(
                                float(solar_alternative["charge_kwh"]), float(item["charge_kwh"]),
                            )})
                # Equal-price slots nearest the cheapest slot avoid unnecessary
                # gaps without buying more energy or accepting a higher price.
                anchor = min(grid_selected, key=lambda item: (float(item["cost"]), item["start"]))["start"]
                trimmed_grid = []
                for item in sorted(grid_selected, key=lambda item: (
                    float(item["cost"]), abs((item["start"] - anchor).total_seconds()), item["start"],
                )):
                    take = min(float(item["charge_kwh"]), grid_budget)
                    if take > 1e-9:
                        trimmed_grid.append({**item, "charge_kwh": round(take, 6)})
                        grid_budget -= take
                selected_for_cycle = solar_selected + trimmed_grid
                if not selected_for_cycle:
                    cursor = charge_end
                    cycle_index += 1
                    continue


            # Consolidate energy within chronological, profitable same-source
            # runs whose TOTAL price spread is at most 2 cents. Do not bridge
            # unavailable slots, a source change, or a larger price excursion.
            selection_before_bundling = list(selected_for_cycle)
            for kind in ("solar", "grid"):
                same_source = [item for item in selected_for_cycle if item["kind"] == kind]
                if not same_source:
                    continue
                first_start = min(item["start"] for item in same_source)
                if (cursor <= now and getattr(self, "_charge_session_started", False)
                        and self._active_charge_phase_end is not None
                        and self._active_charge_phase_end > now
                        and self._active_charge_phase_mode == (
                            "laden_van_net" if kind == "grid" else "laden_met_zonne_energie")):
                    first_start = now
                last_end = max(item["end"] for item in same_source)
                candidates = sorted((item for item in primary_candidates
                    if item["kind"] == kind and item["end"] > first_start
                    and item["start"] < last_end
                    and not any(other["start"] == item["start"] and other["kind"] != kind
                                for other in selected_for_cycle)), key=lambda item: item["start"])
                amounts = bundle_slot_allocations(
                    [{**item, "price": item["cost"],
                      "capacity_kwh": item["charge_kwh"]} for item in candidates],
                    {item["start"]: float(item["charge_kwh"]) for item in same_source},
                )
                candidate_starts = {item["start"] for item in candidates}
                selected_for_cycle = [item for item in selected_for_cycle
                    if item["kind"] != kind or item["start"] not in candidate_starts]
                selected_for_cycle.extend({**item, "charge_kwh": round(amounts[item["start"]], 6)}
                    for item in candidates if amounts.get(item["start"], 0.) > 1e-9)

            # A complete extra arbitrage cycle has a stronger requirement than
            # an individually profitable slot: all usable energy must still be
            # sellable at its new maximum import cost before the next refill.
            bundled_grid = [item for item in selected_for_cycle if item["kind"] == "grid"]
            if bundled_grid:
                def _grid_selection_is_admissible(selection):
                    """Validate the complete candidate, including any fallback."""
                    candidate_profit = grid_supplement_profit(
                        selected=selection, slots=future_slots,
                        after=max(item["end"] for item in selection),
                        before=cheaper_refill or horizon_end, max_charge_kw=max_charge_kw,
                        max_discharge_kw=max_discharge_kw, minimum_profit=battery_min_profit,
                        existing_energy=_project_usable_energy_until(
                            min(item["start"] for item in selection), include_export=True
                        ) + _selected_solar_energy(selection),
                        allow_export=self._cycle_export_enabled,
                        historical_cost=historical_cost,
                        discharge_budget_kwh=max(0.0, usable_capacity_kwh - (
                            no_charge_reserve_kwh if cheaper_refill is None else 0.0)),
                        retained_reserve_kwh=no_charge_reserve_kwh if cheaper_refill is None else 0.0,
                    )
                    # A PV-only grid command makes no purchase. Real imports
                    # require both a complete fill and executable outlets,
                    # regardless of a persisted/observed running-charge latch.
                    return candidate_profit["net_kwh"] <= 1e-9 or (
                        candidate_profit["profitable"]
                        and sum(float(item["charge_kwh"]) for item in selection) + .005 >= target_kwh
                    )

                if not _grid_selection_is_admissible(selected_for_cycle):
                    if _grid_selection_is_admissible(selection_before_bundling):
                        selected_for_cycle = selection_before_bundling
                    else:
                        selected_for_cycle = [item for item in selection_before_bundling
                                              if item["kind"] == "solar"]
                        for item in selection_before_bundling:
                            if item["kind"] != "grid":
                                continue
                            alternative = next((candidate for candidate in primary_candidates
                                if candidate["kind"] == "solar"
                                and candidate["start"] == item["start"]), None)
                            if alternative is not None:
                                selected_for_cycle.append({**alternative, "charge_kwh": min(
                                    float(alternative["charge_kwh"]), float(item["charge_kwh"]))})
                    bundled_grid = [item for item in selected_for_cycle if item["kind"] == "grid"]
            if grid_selected and bundled_grid and cheaper_refill is not None and not mixed_fill:
                bundled_cost = max(float(item["profit_cost"]) for item in selected_for_cycle
                                   if item["kind"] == "grid")
                bundled_end = max(item["end"] for item in selected_for_cycle)
                if _profitable_discharge_capacity(bundled_end, cheaper_refill,
                                                  bundled_cost) + 1e-6 < usable_capacity_kwh:
                    selected_for_cycle = (selection_before_bundling
                        if _grid_selection_is_admissible(selection_before_bundling)
                        else [item for item in selection_before_bundling if item["kind"] == "solar"])
                else:
                    self._full_arbitrage_intervals = [
                        (period[0], period[1], max(period[2], bundled_cost))
                        if period[0] == charge_end and period[1] == cheaper_refill else period
                        for period in self._full_arbitrage_intervals]

            if not selected_for_cycle:
                # Sub-millisecond clipped remainders may round to zero kWh.
                cursor = charge_end
                cycle_index += 1
                continue
            selected_start = min(item["start"] for item in selected_for_cycle)
            if (previous_charge_end is not None and previous_charge_cost is not None
                    and previous_charge_shortfall_kwh <= .05
                    and _profitable_discharge_capacity(previous_charge_end, selected_start,
                                                       previous_charge_cost) + 1e-6 >= usable_capacity_kwh):
                self._full_arbitrage_intervals.append((previous_charge_end, selected_start, previous_charge_cost))
            previous_charge_cost = max(float(item.get("profit_cost", item["cost"]))
                                       for item in selected_for_cycle)
            for selected in selected_for_cycle:
                selected_start = cast(datetime, selected["start"])
                selected_kwh = float(selected["charge_kwh"])
                if selected["kind"] == "solar":
                    selected_solar_charge_by_start[selected_start] = round(
                        selected_solar_charge_by_start.get(selected_start, 0.0) + selected_kwh,
                        6,
                    )
                else:
                    selected_grid_charge_by_start[selected_start] = round(
                        selected_grid_charge_by_start.get(selected_start, 0.0) + selected_kwh,
                        6,
                    )

            cycle_end = max(cast(datetime, selected["end"]) for selected in selected_for_cycle)
            previous_charge_shortfall_kwh = max(0.0, target_kwh - sum(
                float(selected["charge_kwh"]) for selected in selected_for_cycle
            ))
            previous_charge_end = cycle_end
            cursor = cycle_end + min_discharge_gap
            cycle_index += 1

        selected_solar_starts = {
            start
            for start, charge_kwh in selected_solar_charge_by_start.items()
            if charge_kwh > 0
        }
        for slot in future_slots:
            slot_start = cast(datetime, slot["start"])
            slot_end = cast(datetime, slot["end"])
            charge_kwh = float(selected_solar_charge_by_start.get(slot_start, 0.0))
            if charge_kwh > 0:
                active_start = max(slot_start, now) if slot_start <= now < slot_end else slot_start
                slot_hours = max((slot_end - active_start).total_seconds() / 3600, 0.0)
                full_slot_hours = max(float(slot["hours"]), 1e-9)
                active_fraction = min(1.0, slot_hours / full_slot_hours)
                slot_solar_charge_kwh = min(
                    max_charge_kw * slot_hours,
                    chargeable_solar_kwh(slot) * active_fraction,
                )
                usable_hours = slot_hours
                charge_start = active_start
                charge_end = slot_end
                if 0 < charge_kwh < slot_solar_charge_kwh - 1e-6:
                    usable_hours = slot_hours * (charge_kwh / slot_solar_charge_kwh)
                    if slot_end in selected_solar_starts:
                        charge_start = slot_end - timedelta(hours=usable_hours)
                    charge_end = charge_start + timedelta(hours=usable_hours)
                if charge_safety_margin > 0 and usable_hours > 0:
                    buffered_hours = min(slot_hours, usable_hours * (1.0 + charge_safety_margin))
                    charge_start = max(active_start, charge_end - timedelta(hours=buffered_hours))
                    usable_hours = max((charge_end - charge_start).total_seconds() / 3600, 0.0)
                planned_solar_charge_windows.append(
                    {
                        "start": charge_start.isoformat(),
                        "end": charge_end.isoformat(),
                        "price": round(_solar_cost(slot), 6),
                        "usable_hours": round(usable_hours, 3),
                        "charge_kwh": round(charge_kwh, 6),
                    }
                )
            slot_charge_kwh = float(selected_grid_charge_by_start.get(slot_start, 0.0))
            if slot_charge_kwh > 0:
                active_start = max(slot_start, now)
                slot_hours = (slot_end - active_start).total_seconds() / 3600
                # Compare at the selector's kWh precision. Converting a rounded
                # full slice back to time can leave a gap at the tariff edge.
                full_slice = slot_charge_kwh >= round(max_charge_kw * slot_hours, 6)
                usable_hours = slot_hours if full_slice else slot_charge_kwh / max_charge_kw
                if not full_slice and slot_start > now and slot_end in selected_grid_charge_by_start:
                    # Align future fragments with the next slot. In the live
                    # slot execute immediately; rounded SOC must not shift a
                    # running charge a fraction of a second into the future.
                    active_start = max(active_start, slot_end - timedelta(hours=usable_hours))
                    if abs((active_start - now).total_seconds()) < 0.001:
                        active_start = now
                planned_grid_charge_windows.append(
                    {
                        "start": active_start.isoformat(),
                        "end": (slot_end if full_slice else active_start + timedelta(hours=usable_hours)).isoformat(),
                        "price": round(float(slot["import_price"]), 6),
                        "usable_hours": round(usable_hours, 3),
                        "charge_kwh": round(slot_charge_kwh, 6),
                    }
                )

        return (
            merge_planned_windows(planned_solar_charge_windows),
            merge_planned_windows(planned_grid_charge_windows),
        )

    def _find_next_high_price_window(
        self,
        *,
        future_windows: list[PlannerWindow],
        average_price: float,
    ) -> PlannerWindow | None:
        if not future_windows:
            return None

        highest_future_price = max((window.price for window in future_windows), default=None)
        if highest_future_price is None or highest_future_price <= average_price:
            return None

        return min(
            (window for window in future_windows if window.price >= highest_future_price - 1e-9),
            key=lambda window: window.start,
            default=None,
        )

    def _resolve_charge_phase_bounds(
        self,
        *,
        charge_windows: list[dict[str, float | datetime]],
        now: datetime,
    ) -> tuple[list[dict[str, datetime]], str]:
        cluster_gap = _MIN_CHARGE_WINDOW_GAP
        normalized_windows = sorted(
            [
                {
                    "start": cast(datetime, window["start"]),
                    "end": cast(datetime, window["end"]),
                }
                for window in charge_windows
                if isinstance(window.get("start"), datetime) and isinstance(window.get("end"), datetime)
            ],
            key=lambda window: window["start"],
        )
        active_charge_phase_end = self._active_charge_phase_end
        active_charge_phase_mode = self._active_charge_phase_mode
        if active_charge_phase_end is not None and active_charge_phase_end <= now:
            active_charge_phase_end = None
            active_charge_phase_mode = "accu_uit"
            self._active_charge_phase_end = None
            self._active_charge_phase_mode = "accu_uit"
        clusters: list[dict[str, datetime]] = []
        for window in normalized_windows:
            if not clusters or window["start"] >= clusters[-1]["end"] + cluster_gap:
                clusters.append(dict(window))
                continue
            clusters[-1]["end"] = max(clusters[-1]["end"], window["end"])

        # Recomputed commands determine the phase bounds. Re-injecting the old
        # end as a fictitious charge window perpetuates it on every update, even
        # after a shorter fill has reached full. The separate cycle latch still
        # protects real pauses between the selected charging commands.
        active_cluster = next((cluster for cluster in clusters
                               if cluster["start"] <= now < cluster["end"]), None)
        if active_charge_phase_end is not None:
            self._active_charge_phase_end = active_cluster["end"] if active_cluster else None
            if active_cluster is None:
                self._active_charge_phase_mode = "accu_uit"
                active_charge_phase_mode = "accu_uit"

        return clusters, active_charge_phase_mode

    def _append_charge_window_mode(
        self,
        *,
        hourly_modes: list[dict[str, str | float]],
        slot: dict[str, Any],
        charge_window: dict[str, float | datetime],
        mode: str,
        price_key: str,
        now: datetime,
        current_mode: str,
        sim_usable_energy_kwh: float,
        usable_capacity_kwh: float,
        max_charge_kw: float,
        mode_start: datetime | None = None,
        slots: list[dict[str, Any]] | None = None,
        solar_lots=None,
    ) -> tuple[str, float, datetime]:
        charge_start = cast(datetime, charge_window.get("start", slot["start"]))
        charge_end = cast(datetime, charge_window["end"])
        mode_start = mode_start or charge_start
        usable_hours = max((charge_end - mode_start).total_seconds() / 3600, 0.0)
        charge_kwh = min(
            float(charge_window.get("charge_kwh", 0.0)),
            max(0.0, usable_hours * max_charge_kw),
            max(0.0, usable_capacity_kwh - sim_usable_energy_kwh),
        )
        if slots is not None and charge_kwh > 0:
            # A later cycle may start with energy left over. Integrate actual
            # PV surplus so it stops at capacity rather than assuming depletion.
            stored = 0.0
            for forecast in slots:
                start = max(mode_start, forecast["start"])
                end = min(charge_end, forecast["end"])
                if end <= start:
                    continue
                rate = max_charge_kw if mode == "laden_van_net" else min(
                    max_charge_kw, chargeable_solar_kwh(forecast) / max(float(forecast["hours"]), 1e-9),
                )
                amount = rate * (end - start).total_seconds() / 3600
                # Source windows serialize energy to six decimals. Preserve a
                # physically full interval at its actual end; a sub-mWh
                # rounding gap would otherwise trigger the minimum idle pause.
                if (end == charge_end
                        and abs(stored + amount - charge_kwh) <= .0000005
                        and stored + amount <= usable_capacity_kwh - sim_usable_energy_kwh):
                    charge_kwh = stored + amount
                if solar_lots is not None and amount > 0:
                    solar_lots.append((min(amount, charge_kwh - stored), forecast))
                if rate > 0 and stored + amount >= charge_kwh - 1e-9:
                    charge_end = start + timedelta(hours=max(0.0, charge_kwh - stored) / rate)
                    stored = charge_kwh
                    break
                stored += amount
            charge_kwh = min(charge_kwh, stored)
            usable_hours = max(0.0, (charge_end - mode_start).total_seconds() / 3600)
        if charge_kwh <= 1e-9:
            mode = "accu_uit"
        if mode == "laden_van_net" and max_charge_kw > 0 and 0 < charge_kwh < usable_hours * max_charge_kw:
            charge_end = min(charge_end, mode_start + timedelta(hours=charge_kwh / max_charge_kw))
            usable_hours = (charge_end - mode_start).total_seconds() / 3600
        sim_usable_energy_kwh = min(usable_capacity_kwh, sim_usable_energy_kwh + charge_kwh)
        if mode_start <= now < charge_end:
            current_mode = mode
        hourly_modes.append(
            {
                "start": mode_start.isoformat(),
                "end": charge_end.isoformat(),
                "price": round(float(slot[price_key]), 6),
                "usable_hours": round(usable_hours, 3),
                "mode": mode,
            }
        )
        return current_mode, sim_usable_energy_kwh, charge_end

    def _update_active_charge_phase_state(
        self,
        *,
        now: datetime,
        active_charge_phase: dict[str, datetime] | None,
        current_mode: str,
        last_charge_mode: str,
        active_charge_phase_mode: str,
    ) -> None:
        if active_charge_phase is not None and active_charge_phase["start"] <= now < active_charge_phase["end"]:
            self._active_charge_phase_end = active_charge_phase["end"]
            self._active_charge_phase_mode = (
                current_mode
                if current_mode in ("laden_met_zonne_energie", "laden_van_net")
                else (
                    last_charge_mode
                    if last_charge_mode in ("laden_met_zonne_energie", "laden_van_net")
                    else active_charge_phase_mode
                )
            )
            return

        self._active_charge_phase_end = None
        self._active_charge_phase_mode = "accu_uit"

    def _estimate_forced_battery_depletion_time(
        self,
        *,
        now: datetime,
        initial_usable_energy_kwh: float,
        max_discharge_kw: float,
    ) -> datetime | None:
        if initial_usable_energy_kwh <= 0:
            return now
        if max_discharge_kw <= 0:
            return None
        return now + timedelta(hours=initial_usable_energy_kwh / max_discharge_kw)

    def _can_discharge_in_interval(self, *, slots, start, end, cost, minimum_profit):
        """Whether forecast demand or profitable export can use stored energy."""
        return any(
            slot["end"] > start and slot["start"] < end and (
                float(slot["net_solar_kwh"]) < -1e-9
                or (self._cycle_export_enabled and slot.get("price_known", True)
                    and float(slot["export_price"]) > 0
                    and (cost is None or float(slot["export_price"]) + 1e-9 >= cost + minimum_profit))
            ) for slot in slots
        )

    def _has_profitable_discharge(self, *, slots, start, end, cost, minimum_profit):
        """Distinguish a tariff margin from home-only use above the reserve."""
        return any(
            slot["end"] > start and slot["start"] < end
            and slot.get("price_known", True) and (
                (float(slot.get("net_solar_kwh", 0.0)) < -1e-9
                 and float(slot["import_price"]) + 1e-9 >= (cost or 0.0) + minimum_profit)
                or (self._cycle_export_enabled and float(slot["export_price"]) > 0
                    and float(slot["export_price"]) + 1e-9 >= (cost or 0.0) + minimum_profit)
            ) for slot in slots
        )

    def _estimate_battery_depletion_time(
        self,
        *,
        slots: list[dict[str, Any]],
        now: datetime,
        initial_usable_energy_kwh: float,
        max_discharge_kw: float,
        floor_kwh: float = _BATTERY_DEPLETION_EPSILON_KWH,
    ) -> datetime | None:
        floor_kwh = max(0.0, floor_kwh)
        if initial_usable_energy_kwh <= floor_kwh:
            return now
        if max_discharge_kw <= 0:
            return None

        usable_energy_kwh = initial_usable_energy_kwh
        for slot in sorted(slots, key=lambda item: item["start"]):
            slot_start = cast(datetime, slot["start"])
            slot_end = cast(datetime, slot["end"])
            if slot_end <= now:
                continue
            active_start = max(slot_start, now)
            active_hours = max((slot_end - active_start).total_seconds() / 3600, 0.0)
            if active_hours <= 0:
                continue
            slot_hours = max(float(slot.get("hours", active_hours)), 1e-9)
            net_battery_demand_kwh = max(0.0, -float(slot.get("net_solar_kwh", 0.0)))
            active_demand_kwh = net_battery_demand_kwh * min(1.0, active_hours / slot_hours)
            discharge_kwh = min(max_discharge_kw * active_hours, active_demand_kwh)
            if discharge_kwh <= 0:
                continue
            if usable_energy_kwh - discharge_kwh <= floor_kwh:
                needed_kwh = usable_energy_kwh - floor_kwh
                discharge_rate_kw = discharge_kwh / active_hours
                if discharge_rate_kw <= 0:
                    return active_start
                return active_start + timedelta(hours=needed_kwh / discharge_rate_kw)
            usable_energy_kwh -= discharge_kwh

        return None

    def _select_cycle_discharge_floor(self, **plan):
        """Commit one discharge boundary, preferring a feasible full cycle.

        Candidate simulations are isolated. A live boundary is retained across
        pauses, changing forecasts and restarts, until the measured SoC reaches
        it. Forecasted completion never advances the live phase.
        """
        initial = max(0.0, plan["initial_usable_energy_kwh"])
        capacity = plan["usable_capacity_kwh"]
        reserve = max(0.0, min(capacity, plan.get("no_charge_reserve_kwh", 0.0)))
        boundary = getattr(self, "_battery_cycle_discharge_floor_kwh", None)
        if getattr(self, "_charge_session_started", False):
            # This fill starts new stock; the old discharge permission ended.
            boundary = reserve
        if boundary is not None:
            boundary = reserve if boundary > 0.005 else 0.0
            if (getattr(self, "_discharge_session_started", False)
                    and initial <= boundary + 0.005):
                # The measured discharge is finished, not a new fill started.
                # Keep new purchases subject to normal economic admission.
                self._discharge_session_started = False
                self._charge_session_started = False
                boundary = None

        if (boundary != 0.0 and 0.005 < initial < reserve - 0.005
                and getattr(self, '_battery_grid_charge_price', None) is None):
            # Starting below reserve is not a committed full cycle. A later
            # refill cannot prove the margin on unpriced opening energy.
            opening = observed_stock(getattr(self, '_battery_margin_state', None),
                                     plan['now'], initial, 0., plan.get('battery_min_profit', 0.08))
            if any(opening.unattributed) or any(cost is None for _, cost in opening.lots):
                return reserve

        if (boundary is not None and boundary > 0.005
                and initial < capacity - 0.005
                and getattr(self, '_battery_charge_source', None) == 'laden_met_zonne_energie'
                and not getattr(self, '_charge_session_started', False)):
            # A committed reserve survives forecast refreshes. Only measured
            # full (or full integrated execution in an isolated successor) may
            # authorize the lower full-cycle boundary.
            return reserve
        if boundary is None or boundary > 0.005:
            trial = copy(self)
            trial._store_battery_cycle_state_snapshot = lambda timestamp: None
            trial._battery_cycle_discharge_floor_kwh = 0.0
            # Admission must prove a profitable complete cycle. The loss waiver
            # belongs only to completion of an already committed full cycle.
            solar_relaxation = getattr(self, '_battery_solar_reserve_relaxation', False)
            # The solar exception already disables loss completion. Use live
            # execution rules here so export cannot interrupt a proven refill.
            trial._battery_require_profitable_cycle = not solar_relaxation
            full_windows, _ = trial._simulate_bound_mode_windows(**plan)
            energy = initial
            emptied_before_refill = initial <= 0.005
            completes_new_refill = False
            cutoff = self._two_cycle_end(full_windows) if solar_relaxation else None
            refill_until = None
            for action in execution_actions(
                    full_windows, plan["slots"], plan["max_charge_kw"], plan["max_discharge_kw"]):
                action_start = datetime.fromisoformat(action["start"])
                action_end = datetime.fromisoformat(action["end"])
                hours = (action_end - action_start).total_seconds() / 3600
                rate = (action["solar_kw"] + action["grid_kw"] if action["mode"].startswith("laden")
                        else -action["power"] if action["mode"].startswith("ontladen") else 0.0)
                # The reserve waiver needs a single executable PV refill, not
                # pieces that happen to add up across an idle or discharge gap.
                if solar_relaxation:
                    if (cutoff is None or action_end > cutoff or action['grid_kw'] > 0
                            or (rate > 0 and (not emptied_before_refill or
                                (refill_until is not None and action_start > refill_until)))):
                        break
                    if rate > 0:
                        refill_until = action_end
                energy = min(capacity, max(0.0, energy + rate * hours))
                emptied_before_refill = emptied_before_refill or energy <= 0.005
                if rate > 0 and emptied_before_refill and energy >= capacity - 0.005:
                    completes_new_refill = True
                    break
            # Preserve existing admission for an unbound, demonstrably
            # profitable full cycle. Do not use the sunk-stock waiver to prove
            # that legacy permission, and never migrate a partial discharge.
            completes_legacy_cycle = False
            if (not solar_relaxation and not completes_new_refill and boundary is None
                    and not (getattr(self, "_discharge_session_started", False)
                             and initial < capacity - 0.005)):
                trial._battery_rank_sunk_stock = False
                legacy_windows, _ = trial._simulate_bound_mode_windows(**plan)
                energy = initial
                reached_full = initial >= capacity - 0.005
                for action in execution_actions(
                        legacy_windows, plan["slots"], plan["max_charge_kw"], plan["max_discharge_kw"]):
                    hours = (datetime.fromisoformat(action["end"]) - datetime.fromisoformat(action["start"])).total_seconds() / 3600
                    rate = (action["solar_kw"] + action["grid_kw"] if action["mode"].startswith("laden")
                            else -action["power"] if action["mode"].startswith("ontladen") else 0.0)
                    energy = min(capacity, max(0.0, energy + rate * hours))
                    reached_full = reached_full or energy >= capacity - 0.005
                    if rate < 0 and energy <= 0.005 and reached_full:
                        completes_legacy_cycle = True
                        break
            # A saved fallback is released only by a physically complete refill.
            boundary = 0.0 if completes_new_refill or completes_legacy_cycle else reserve
        return boundary

    def _build_mode_windows_from_hourly_plan(self, *, grid_prefill=None, bounded_grid_fill=False,
                                            bounded_discharge_floor=None, prefill_discharge_floor=None, **plan):
        self._release_solar_charge_hold(plan.get('no_charge_reserve_kwh', 0.0))
        self._battery_cycle_discharge_floor_kwh = (plan['no_charge_reserve_kwh'] if bounded_grid_fill
                                                   else self._select_cycle_discharge_floor(**plan))
        return self._simulate_bound_mode_windows(grid_prefill=grid_prefill, bounded_grid_fill=bounded_grid_fill,
                                                bounded_discharge_floor=bounded_discharge_floor,
                                                prefill_discharge_floor=prefill_discharge_floor, **plan)

    def _battery_block_context(self, now):
        state = getattr(self, '_battery_block_timing', {})
        return battery_timing_context(state.get('windows', ()), now, state.get('wait_until'))

    def _simulate_bound_mode_windows(
        self,
        *,
        slots: list[dict[str, Any]],
        now: datetime,
        planned_solar_charge_windows: list[dict[str, str | float]],
        planned_grid_charge_windows: list[dict[str, str | float]],
        initial_usable_energy_kwh: float,
        usable_capacity_kwh: float,
        average_price: float,
        average_export_price: float,
        max_charge_kw: float,
        max_discharge_kw: float,
        battery_soc_percent: float | None = None,
        no_charge_reserve_kwh: float = 0.0,
        battery_min_profit: float = 0.08,
        grid_prefill: tuple[datetime, float] | None = None,
        bounded_grid_fill: bool = False,
        bounded_discharge_floor: float | None = None,
        prefill_discharge_floor: float | None = None,
        closing_kwh: float = 0.,
        continuous_home: bool = False,
        measured_start: bool = True,
    ) -> tuple[list[dict[str, str | float]], str]:
        # Only remaining demand belongs to the current decision. Allocating a
        # whole quarter at 21:58 would spend energy for minutes already passed
        # and leave unexpected energy in the battery before the next recharge.
        remaining_slots = []
        for slot in slots:
            if slot["end"] <= now:
                continue
            active_start = max(now, slot["start"])
            active_hours = (slot["end"] - active_start).total_seconds() / 3600
            fraction = active_hours / max(float(slot["hours"]), 1e-9)
            remaining_slots.append({
                **slot, "start": active_start, "hours": active_hours,
                **{key: float(slot[key]) * fraction for key in ("net_solar_kwh", "solar_kwh", "demand_kwh")
                   if key in slot},
            })
        slots = remaining_slots
        solar_charge_starts = build_charge_window_lookup(
            planned_solar_charge_windows,
            max_charge_kw=max_charge_kw,
        )
        grid_charge_starts = build_charge_window_lookup(
            planned_grid_charge_windows,
            max_charge_kw=max_charge_kw,
            trim_to_charge_amount=True,
        )

        charge_starts = {
            **solar_charge_starts,
            **grid_charge_starts,
        }
        charge_windows = [
            {"start": start, "mode": "laden_van_net", "price_key": "import_price", **window}
            for start, window in grid_charge_starts.items()
        ] + [
            {"start": start, "mode": "laden_met_zonne_energie", "price_key": "export_price", **window}
            for start, window in solar_charge_starts.items()
        ]
        cycle_end = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        battery_is_full = (
            usable_capacity_kwh > 0
            and initial_usable_energy_kwh >= usable_capacity_kwh - 0.005
        )
        if battery_is_full:
            self._charge_session_started = False
            self._discharge_session_started = True
            solar_charge_starts = {
                start: window
                for start, window in solar_charge_starts.items()
                if not (start <= now < cast(datetime, window["end"]))
            }
            grid_charge_starts = {
                start: window
                for start, window in grid_charge_starts.items()
                if not (start <= now < cast(datetime, window["end"]))
            }
            charge_starts = {
                **solar_charge_starts,
                **grid_charge_starts,
            }
            charge_windows = [
                window
                for window in charge_windows
                if not (cast(datetime, window["start"]) <= now < cast(datetime, window["end"]))
            ]
            self._active_charge_phase_end = None
            self._active_charge_phase_mode = "accu_uit"

        charge_session_started = getattr(self, "_charge_session_started", False)
        discharge_session_started = self._discharge_session_started
        cycle_floor = max(0.0, min(usable_capacity_kwh,
            float(getattr(self, "_battery_cycle_discharge_floor_kwh", no_charge_reserve_kwh) or 0.0)))
        if bounded_grid_fill and bounded_discharge_floor is not None:
            cycle_floor = max(cycle_floor, bounded_discharge_floor)
        cycle_state_initialized = getattr(self, "_battery_cycle_state_initialized", False)
        # Only the portion below the configured higher reserve may complete
        # at a loss. A reserve cycle itself retains normal profit protection.
        loss_completion_enabled = (cycle_floor < no_charge_reserve_kwh
            and not getattr(self, "_battery_solar_reserve_relaxation", False)
            and not getattr(self, "_battery_require_profitable_cycle", False))
        usable_energy_depleted = initial_usable_energy_kwh <= 0.005
        restored_discharge_latch = (
            getattr(self, "_battery_cycle_state_restored_recent", False)
            and discharge_session_started
        )
        if cycle_state_initialized and not battery_is_full and usable_energy_depleted and not restored_discharge_latch:
            # Empty stock releases discharge, but does not start a fill.
            # Preserve a genuine accepted fill even if SOC has not risen yet;
            # otherwise only an admitted active window may set its latch.
            discharge_session_started = False
            self._discharge_session_started = False

        if charge_session_started:
            discharge_session_started = False
            self._discharge_session_started = False
        initial_phase = charge_session_started, discharge_session_started

        charge_phase_clusters, active_charge_phase_mode = self._resolve_charge_phase_bounds(
            charge_windows=charge_windows,
            now=now,
        )
        first_charge_phase_start = charge_phase_clusters[0]["start"] if charge_phase_clusters else None
        active_charge_phase = next(
            (
                cluster
                for cluster in charge_phase_clusters
                if cluster["start"] <= now < cluster["end"]
            ),
            None,
        )
        active_charge_phase_end = active_charge_phase["end"] if active_charge_phase is not None else None
        sim_usable_energy_kwh = max(0.0, initial_usable_energy_kwh)
        standby_authorized_kwh = 0.0
        cloud_extra_kwh = 0.0
        accounted_standby_tails: set[datetime] = set()
        grid_cost_floor = getattr(self, "_battery_grid_charge_price", None)
        if initial_usable_energy_kwh <= 0.01:
            grid_cost_floor = None
            self._battery_grid_charge_price = None
        grant = home_remainder(getattr(self, '_battery_margin_state', None), now,
                               initial_usable_energy_kwh, no_charge_reserve_kwh) if measured_start else None
        split_home = (grant and cycle_floor >= no_charge_reserve_kwh - 1e-9
                      and not getattr(self, '_battery_require_profitable_cycle', False))
        opening_closing_kwh = closing_kwh
        matched_refill = (bounded_grid_fill and bounded_discharge_floor is not None
                          and bounded_discharge_floor > no_charge_reserve_kwh + 1e-9
                          and bounded_discharge_floor <= initial_usable_energy_kwh + 1e-9
                          and not getattr(self, '_battery_require_profitable_cycle', False))
        margin_reserve = no_charge_reserve_kwh if bounded_grid_fill else 0.
        if not charge_windows and cycle_floor >= no_charge_reserve_kwh - 1e-9:
            # Ending a bounded refill does not make its expensive held reserve
            # tradable. Price only stock above the still-binding reserve.
            measured_margin = getattr(self, '_battery_margin_state', None) or {}
            margin_reserve = min(no_charge_reserve_kwh, measured_margin.get('reserve', 0.))
        if split_home:
            margin_reserve = no_charge_reserve_kwh
        margin_stock = observed_stock(getattr(self, "_battery_margin_state", None),
            now, initial_usable_energy_kwh, margin_reserve, battery_min_profit)
        if grid_cost_floor is not None and not getattr(self, "_battery_margin_state", None):
            # A known historical import price must not become free stock when
            # upgrading from a version without persisted margin lots.
            margin_stock.lots = [[quantity, grid_cost_floor if cost is None else cost]
                                 for quantity, cost in margin_stock.lots]
        # Only a single identified opening lot may be excluded. Object identity
        # survives partial FIFO draws but cannot match a later equal-priced lot.
        separate_lot = None
        if margin_stock.lots:
            opening = margin_stock.lots[0]
            if (split_home and grant is not None and opening[1] == grant['cost']
                    and abs(opening[0] - grant['quantity']) < 1e-9):
                separate_lot = opening

        def discharge_profitable(slot, price_key, minimum_profit=battery_min_profit):
            # Protect every remaining acquisition lot, also for avoided imports.
            # Future revenue cannot waive this per-slot floor; tariffs are net.
            costs = [float(cost) for quantity, cost in margin_stock.lots
                     if quantity > 1e-9 and cost is not None]
            if grid_cost_floor is not None:
                costs.append(grid_cost_floor)
            if price_key == 'export_price' and not costs:
                costs.append(0.)
            return ((price_key == "import_price" or slot.get("price_known", True))
                    and (price_key != "export_price" or float(slot[price_key]) > 0)
                    and (not costs or float(slot[price_key]) + 1e-9
                         >= max(costs) + minimum_profit))

        def export_profitable(slot):
            # Export necessarily supplies any simultaneous household deficit.
            return (discharge_profitable(slot, "export_price")
                    and (float(slot["net_solar_kwh"]) >= -1e-9
                         or discharge_profitable(slot, "import_price")))

        def relaxed_solar_home(slot):
            return (getattr(self, '_battery_solar_reserve_relaxation', False)
                    and first_charge_phase_start is not None
                    and slot.get('start', first_charge_phase_start) < first_charge_phase_start
                    and slot.get('price_known', True)
                    and not discharge_profitable(slot, 'import_price')
                    and discharge_profitable(slot, 'import_price', 0.0))

        # No relaxed home outlet in a new source's admission or margin proof.
        free_to_replan = not charge_session_started and not getattr(self, '_battery_require_profitable_cycle', False)
        discharge_only = free_to_replan and not charge_windows
        home_only_replan = discharge_only and cycle_floor >= no_charge_reserve_kwh - 1e-9
        old_window_kwh = min(self._released_window_kwh(now) if measured_start else 0.,
                             max(0., initial_usable_energy_kwh - no_charge_reserve_kwh))
        # A future purchase does not invalidate a measured, expired window.
        # Keep manual grants discharge-only and source admission strict.
        released_kwh = old_window_kwh if free_to_replan else 0.
        if split_home and grant is not None:
            old_window_kwh = max(old_window_kwh, grant['quantity'])
            if discharge_only:
                released_kwh = old_window_kwh
        unmeasured_draw_kwh = (getattr(self, '_window_receipts', None) or {}).get('half_step', 0.)
        pv_receipt = getattr(self, '_partial_pv_stock', None) or {}

        # A remembered price for the previous session is not an extra lot.
        # Only the fully reconciled opening can replace it for household use;
        # never grant this to exports, unidentified stock or future purchases.
        proven_opening = (bounded_grid_fill and bounded_discharge_floor is not None
            and abs(bounded_discharge_floor - no_charge_reserve_kwh) < 1e-9
            and not getattr(self, '_battery_require_profitable_cycle', False)
            and not (getattr(self, '_battery_margin_state', None) or {}).get('unproven_home')
            and bool(margin_stock.lots) and not any(margin_stock.unattributed)
            and all(price is not None for _, price in margin_stock.lots)
            and abs(sum(q for q, _ in margin_stock.lots)
                    - (initial_usable_energy_kwh - no_charge_reserve_kwh)) < 1e-6)

        def home_profitable(slot):
            if (proven_opening and first_charge_phase_start is not None
                    and instant(slot['end']) <= instant(first_charge_phase_start) and margin_stock.lots):
                return (slot.get('price_known', True) and float(slot['import_price']) > 0
                        and float(slot['import_price']) + 1e-9 >=
                        max(price for _, price in margin_stock.lots) + battery_min_profit)
            # Value only the separately metered purchase. Keep all FIFO lots
            # intact for realized profit, export and full-cycle accounting.
            costs = margin_stock.refill_costs(cycle_floor, opening_closing_kwh) if matched_refill else None
            if costs is None and separate_lot is not None and cycle_floor >= no_charge_reserve_kwh - 1e-9:
                lots = margin_stock.lots
                if lots and lots[0] is separate_lot:
                    lots = lots[1:]
                costs = [cost for _, cost in lots]
            if costs and None not in costs:
                return (slot.get('price_known', True) and float(slot['import_price']) > 0
                        and float(slot['import_price']) + 1e-9 >= max(costs) + battery_min_profit)
            if (old_window_kwh > 0. and discharge_only and pv_receipt.get('quantity', 0.) > 0.
                    and sim_usable_energy_kwh > pv_receipt['reserve'] + 1e-9
                    and float(slot['import_price']) + 1e-9 < pv_receipt['basis'] + battery_min_profit):
                return False
            return discharge_profitable(slot, 'import_price') or relaxed_solar_home(slot)

        # Only the direction lock expires: grid source selection and executable
        # margin checks still run with strict prices and the configured reserve.
        timing = getattr(self, '_battery_block_timing', {})
        original = timing.get('home_discharge_commitment')
        outlet_ended = original and instant(original[1]) <= instant(now)
        expired_refill_start = (first_charge_phase_start if free_to_replan
                                and (old_window_kwh > 1e-9 or outlet_ended) else None)
        commitment = None
        if home_only_replan and initial_usable_energy_kwh > no_charge_reserve_kwh + 1e-9:
            published = home_discharge_commitment(timing, timing.get('windows', ()), now)
            if published and instant(published[2]) <= instant(now):
                def local_boundary(value):
                    edge = datetime.fromisoformat(value)
                    return edge.astimezone(now.tzinfo) if now.tzinfo else edge
                commitment = (local_boundary(published[0]), local_boundary(published[1]))
                # Preserve the physical power/demand density at a partial slot.
                split_slots = []
                for slot in slots:
                    begin, end = slot['start'], slot['end']
                    cuts = [begin, *(edge for edge in commitment if instant(begin) < instant(edge) < instant(end)), end]
                    for left, right in zip(cuts, cuts[1:]):
                        hours = (instant(right) - instant(left)).total_seconds() / 3600
                        fraction = hours / float(slot['hours'])
                        split_slots.append({**slot, 'start': left, 'end': right, 'hours': hours,
                            **{key: float(slot[key]) * fraction
                               for key in ('net_solar_kwh', 'solar_kwh', 'demand_kwh') if key in slot}})
                slots = split_slots

        # A later peak cannot justify drawing only to buy back dearer energy.
        # Compare with the time-weighted price of the first grid phase. Keep
        # the overnight preview's full-fill permission separate from this test.
        replacement_price = None
        overnight_grid_start = None
        if first_charge_phase_start is not None:
            first_grid = grid_charge_starts.get(first_charge_phase_start)
            if first_grid is not None and getattr(self, '_isolated_cycle_preview', False):
                local_start = first_charge_phase_start.astimezone(now.tzinfo) if now.tzinfo else first_charge_phase_start
                if local_start.hour < 6:
                    overnight_grid_start = first_charge_phase_start
            if first_grid is not None and (released_kwh > 1e-9 or overnight_grid_start is not None):
                grid_end = cast(datetime, first_grid['end'])
                purchases = [(float(s['import_price']), (
                    min(s['end'], grid_end) - max(s['start'], first_charge_phase_start)
                ).total_seconds()) for s in slots
                    if s['end'] > first_charge_phase_start and s['start'] < grid_end]
                duration = sum(seconds for _, seconds in purchases)
                if duration > 0:
                    replacement_price = sum(price * seconds for price, seconds in purchases) / duration

        def home_eligible(slot):
            if replacement_price is not None and slot['end'] <= first_charge_phase_start:
                spread = float(slot['import_price']) - replacement_price
                if spread <= 1e-9 or (overnight_grid_start is not None and spread + 1e-9 < battery_min_profit):
                    return False
            if home_only_replan and slot.get('price_known', True) and float(slot['import_price']) <= 0:
                return False
            return home_profitable(slot) or (released_kwh > 1e-9
                    and slot.get('price_known', True) and float(slot['import_price']) > 0)

        observed_margin_state = dict(at=now.isoformat(), energy=initial_usable_energy_kwh,
            reserve=margin_reserve, held_cost=margin_stock.held_cost,
            **margin_stock.provenance(),
            **({'home_remainder': grant} if grant else {}),
            lots=[lot[:] for lot in margin_stock.lots],
            credit=margin_stock.credit,
            pending_actions=[action.copy() for action in margin_stock.pending_actions])
        hourly_modes: list[dict[str, str | float]] = []
        current_mode = "accu_uit"
        last_charge_mode = "accu_uit"
        simulated_discharge_session_started = discharge_session_started
        simulated_charge_incomplete = charge_session_started and not battery_is_full
        simulated_fill_seen = False

        # Opportunistic solar may start at the selected floor; unlike grid,
        # independently profitable PV need not reach full before discharge.
        solar_topups = {}
        # A reserve-only trial with a waived outlet is not a purchase trial.
        # Explicit PV candidates still run their own strict admission/replay.
        if (released_kwh <= 1e-9 and discharge_session_started and not planned_solar_charge_windows
                and not planned_grid_charge_windows):
            for forecast in slots:
                if not forecast.get("price_known", True) or chargeable_solar_kwh(forecast) <= 0:
                    continue
                useful_demand = sum(
                    min(max_discharge_kw * float(later["hours"]),
                        max(0.0, -float(later["net_solar_kwh"])))
                    for later in slots
                    if later["start"] >= forecast["end"] and later.get("price_known", True)
                    and float(later["import_price"]) - float(forecast["export_price"])
                        >= battery_min_profit - 1e-9
                )
                amount = min(chargeable_solar_kwh(forecast),
                             max_charge_kw * float(forecast["hours"]), useful_demand)
                if amount > 1e-6:
                    solar_topups[forecast["start"]] = (amount, useful_demand)

        timing_context = self._battery_block_context(now)
        running, available_at = timing_context
        last_active_end = instant(now) if running else None

        def executable_start(start, previous_end):
            # Apply the same OFF guard as the final command pass *before*
            # integrating stock. Direct source/direction switches stay adjacent.
            begin = instant(start)
            if previous_end is not None and begin > previous_end:
                begin = max(begin, previous_end + MIN_BATTERY_PAUSE)
            begin = max(begin, available_at)
            return begin.astimezone(start.tzinfo) if start.tzinfo else begin

        def profitable_solar_refill(start, energy):
            """Early reversal needs executable NEW PV and unshared outlets.

            Reuse the execution integrator: displayed window kWh alone do not
            prove a full fill. Existing stock competes for later household
            demand; neither that stock nor historical credit funds new PV.
            This grants no grid permission and changes no committed floor.
            """
            if energy >= usable_capacity_kwh - 0.005:
                return False
            first = next((w for w in charge_windows
                if w["start"] <= start < w["end"]), None)
            if first is None or first["mode"] != "laden_met_zonne_energie":
                return False
            projected = energy
            solar_lots = []
            refill_end = None
            for window in sorted(charge_windows, key=lambda w: w["start"]):
                if window["end"] <= start:
                    continue
                if window["mode"] != "laden_met_zonne_energie":
                    break
                begin = executable_start(max(start, window["start"]),
                                         instant(refill_end) if refill_end else last_active_end)
                if begin >= window["end"]:
                    continue
                forecast = next((s for s in slots if s["start"] <= begin < s["end"]), None)
                if forecast is None:
                    return False
                before = projected
                _, projected, end = self._append_charge_window_mode(
                    hourly_modes=[], slot=forecast, charge_window=window,
                    mode="laden_met_zonne_energie", price_key="export_price",
                    now=now, current_mode="accu_uit", mode_start=begin,
                    sim_usable_energy_kwh=projected,
                    usable_capacity_kwh=usable_capacity_kwh,
                    max_charge_kw=max_charge_kw, slots=slots, solar_lots=solar_lots)
                if projected <= before + 1e-9:
                    continue
                refill_end = end
                if projected >= usable_capacity_kwh - 0.005:
                    break
            if (refill_end is None or not solar_lots or projected <= energy + 1e-6
                    or any(not s.get('price_known', True) or s.get('export_price_floor', s['export_price']) is None
                           for _, s in solar_lots)):
                return False
            known_costs = [float(cost) for quantity, cost in margin_stock.lots
                           if quantity > 1e-9 and cost is not None]
            if grid_cost_floor is not None:
                known_costs.append(grid_cost_floor)
            if projected >= usable_capacity_kwh - .005:
                # This exception is for partial fills; keep full-cycle admission unchanged.
                pv_basis = max(s['export_price'] for _, s in solar_lots)
            else:
                pv_basis = sum(q * s['export_price'] for q, s in solar_lots) / sum(q for q, _ in solar_lots)
            floor = max([pv_basis, *known_costs]) + battery_min_profit
            next_fill_start = min((w["start"] for w in charge_windows
                if w["start"] >= refill_end and any(
                    s["net_solar_kwh"] < 0 and s["end"] > refill_end
                    and s["start"] < w["start"] for s in slots)), default=None)
            next_fill = next_fill_start or slots[-1]["end"]
            outlets = 0.0
            for outlet in slots:
                if not outlet.get("price_known", True):
                    continue
                hours = max(0., (min(next_fill, outlet["end"])
                                - max(refill_end, outlet["start"])).total_seconds() / 3600)
                power_kwh = max_discharge_kw * hours
                home_kwh = min(power_kwh,
                    max(0., -float(outlet["net_solar_kwh"]))
                    * hours / max(float(outlet["hours"]), 1e-9))
                if float(outlet["import_price"]) + 1e-9 >= floor:
                    outlets += home_kwh
                # Reserve-mode execution can sell surplus at known export
                # tariffs. Share inverter power with home use; a direct change
                # to charging is allowed. Check actual pauses on final commands.
                export_end = (min(outlet['end'], next_fill_start)
                              if next_fill_start is not None else outlet['end'])
                export_hours = max(0., (export_end
                    - max(refill_end, outlet['start'])).total_seconds() / 3600)
                if (self._cycle_export_enabled
                        and cycle_floor >= no_charge_reserve_kwh - 0.005
                        and not getattr(self, '_battery_require_profitable_cycle', False)
                        and isinstance(sale := outlet.get('export_price_floor', outlet['export_price']), (float, int))
                        and sale > 0. and sale + 1e-9 >= floor
                        # A mixed export command supplies the home leg too;
                        # admission must not count power execution will reject.
                        and (float(outlet['net_solar_kwh']) >= -1e-9
                             or float(outlet['import_price']) + 1e-9 >= floor)):
                    outlets += max(0., power_kwh-home_kwh) * min(
                        1., export_hours/max(hours, 1e-9))
            return outlets + 1e-6 >= (projected - energy
                + max(0., energy - cycle_floor))

        slot_index = 0
        while slot_index < len(slots):
            slot = slots[slot_index]
            slot_start = slot["start"]
            slot_end = slot["end"]
            # Reaching 100% in a reserve-bound purchase does not turn the
            # protected opening balance into part of the new trading cycle.
            if (simulated_fill_seen and not bounded_grid_fill and not simulated_charge_incomplete
                    and not getattr(self, "_battery_require_profitable_cycle", False)):
                # Rebind only simulated new stock; never advance the live cycle.
                successor = copy(self)
                successor._store_battery_cycle_state_snapshot = lambda timestamp: None
                successor._battery_cycle_discharge_floor_kwh = no_charge_reserve_kwh
                successor._battery_solar_reserve_relaxation = False
                successor._charge_session_started = False
                successor._discharge_session_started = True
                successor._battery_grid_charge_price = grid_cost_floor
                cycle_floor = successor._select_cycle_discharge_floor(
                    slots=slots[slot_index:], now=slot_start,
                    planned_solar_charge_windows=[w for w in planned_solar_charge_windows
                        if datetime.fromisoformat(str(w["end"])) > slot_start],
                    planned_grid_charge_windows=[w for w in planned_grid_charge_windows
                        if datetime.fromisoformat(str(w["end"])) > slot_start],
                    initial_usable_energy_kwh=sim_usable_energy_kwh,
                    usable_capacity_kwh=usable_capacity_kwh,
                    average_price=average_price, average_export_price=average_export_price,
                    max_charge_kw=max_charge_kw, max_discharge_kw=max_discharge_kw,
                    no_charge_reserve_kwh=no_charge_reserve_kwh,
                    battery_min_profit=battery_min_profit)
                loss_completion_enabled = cycle_floor < no_charge_reserve_kwh
                simulated_fill_seen = False
            overlapping_charge_window = next(
                (
                    window
                    for window in charge_windows
                    if (slot_start not in charge_starts or window["start"] == slot_start)
                    and slot_end > cast(datetime, window["start"])
                    and slot_start < cast(datetime, window["end"])
                ),
                None,
            )
            early_solar_refill = (simulated_discharge_session_started
                and not simulated_charge_incomplete
                and sim_usable_energy_kwh > cycle_floor + 0.005
                and profitable_solar_refill(slot_start, sim_usable_energy_kwh))
            # A bounded grid block can start above reserve. V2 validates its
            # executable bounds, remaining capacity and downstream profit.
            bounded_grid_start = bounded_grid_fill and slot_start in grid_charge_starts
            # The preview can start the same full refill from higher SOC and
            # buy less, without relaxing the executable cycle's admission rules.
            overnight_full_start = (slot_start == overnight_grid_start
                and float(grid_charge_starts[slot_start]['charge_kwh']) + sim_usable_energy_kwh
                    >= usable_capacity_kwh - .005)
            charge_blocked = (simulated_discharge_session_started
                              and sim_usable_energy_kwh > cycle_floor + 0.005
                              and not early_solar_refill and not bounded_grid_start and not overnight_full_start
                              and slot_start != expired_refill_start)
            if (grid_prefill is not None and instant(slot_start) == grid_prefill[0]
                    and slot_start in grid_charge_starts):
                # Only v2 supplies replayed stock for a future, fully vetted
                # refill. Never change the measured live SOC or charge latch.
                sim_usable_energy_kwh = grid_prefill[1]
            if charge_blocked:
                overlapping_charge_window = None
            if overlapping_charge_window is not None:
                charge_start = executable_start(
                    max(slot_start, cast(datetime, overlapping_charge_window["start"])), last_active_end)
                window_end = cast(datetime, overlapping_charge_window["end"])
                while slot_index < len(slots) and slots[slot_index]["start"] < window_end:
                    slot_index += 1
                if charge_start >= window_end:
                    continue
                charge_mode = str(overlapping_charge_window["mode"])
                current_mode, sim_usable_energy_kwh, charge_end = self._append_charge_window_mode(
                    hourly_modes=hourly_modes,
                    slot=slot,
                    charge_window=overlapping_charge_window,
                    mode=charge_mode,
                    price_key=str(overlapping_charge_window["price_key"]),
                    now=now,
                    current_mode=current_mode,
                    sim_usable_energy_kwh=sim_usable_energy_kwh,
                    usable_capacity_kwh=usable_capacity_kwh,
                    max_charge_kw=max_charge_kw,
                    mode_start=charge_start,
                    slots=slots,
                )
                if hourly_modes[-1]["mode"] == "accu_uit":
                    continue
                last_active_end = instant(charge_end)
                # A rejected or delayed fill must not set the live latch.
                if (not battery_is_full and charge_start <= now < charge_end
                        and (not discharge_session_started or early_solar_refill or bounded_grid_start
                             or slot_start == expired_refill_start
                             or initial_usable_energy_kwh <= no_charge_reserve_kwh + 0.005)):
                    charge_session_started = True
                    discharge_session_started = False
                    self._charge_session_started = True
                    self._discharge_session_started = False
                    self._battery_cycle_state_restored_recent = False
                opening_closing_kwh = 0.
                released_kwh = 0.
                last_charge_mode = charge_mode
                dispatch_basis = charge_stock(
                    margin_stock, slots, charge_start, charge_end, charge_mode, max_charge_kw)
                simulated_discharge_session_started = False
                # Only an integrated full fill may release the original reserve.
                cycle_floor = max(no_charge_reserve_kwh, bounded_discharge_floor or 0.)
                simulated_charge_incomplete = (not bounded_grid_fill and (simulated_charge_incomplete
                    or charge_mode == "laden_van_net")
                    and sim_usable_energy_kwh < usable_capacity_kwh - 0.005)
                simulated_fill_seen = sim_usable_energy_kwh >= usable_capacity_kwh - 0.005
                if not bounded_grid_fill and charge_mode == "laden_van_net":
                    dispatch_basis = max((float(s["import_price"]) for s in slots
                        if s["end"] > charge_start and s["start"] < charge_end), default=None)
                if dispatch_basis is not None:
                    grid_cost_floor = dispatch_basis if grid_cost_floor is None else max(grid_cost_floor, dispatch_basis)
                continue

            topup_amount, useful_demand = solar_topups.get(slot_start, (0.0, 0.0))
            topup_amount = min(topup_amount, max(0.0, useful_demand - max(
                0.0, sim_usable_energy_kwh - no_charge_reserve_kwh)))
            if (topup_amount > 1e-6 and sim_usable_energy_kwh <= cycle_floor + 0.005
                    and simulated_discharge_session_started
                    and not simulated_charge_incomplete
                    and sim_usable_energy_kwh < usable_capacity_kwh - 1e-6):
                topup_start = executable_start(slot_start, last_active_end)
                if topup_start >= slot_end:
                    slot_index += 1
                    continue
                current_mode, sim_usable_energy_kwh, topup_end = self._append_charge_window_mode(
                    hourly_modes=hourly_modes, slot=slot, mode_start=topup_start,
                    charge_window={"start": slot_start, "end": slot_end,
                                   "charge_kwh": topup_amount},
                    mode="laden_met_zonne_energie", price_key="export_price",
                    now=now, current_mode=current_mode,
                    sim_usable_energy_kwh=sim_usable_energy_kwh,
                    usable_capacity_kwh=usable_capacity_kwh,
                    max_charge_kw=max_charge_kw, slots=slots,
                )
                # An executed opportunistic fill owns the same live direction
                # latch as a selected fill. A forecast-only top-up must not.
                if hourly_modes[-1]["mode"] == "accu_uit":
                    slot_index += 1
                    continue
                last_active_end = instant(topup_end)
                if topup_start <= now < topup_end:
                    self._charge_session_started = True
                    self._discharge_session_started = False
                    charge_session_started = True
                    discharge_session_started = False
                charge_stock(margin_stock, slots, topup_start, topup_end,
                             "laden_met_zonne_energie", max_charge_kw)
                released_kwh = 0.
                commitment = None
                simulated_discharge_session_started = False
                cycle_floor = no_charge_reserve_kwh
                simulated_charge_incomplete = False
                simulated_fill_seen = sim_usable_energy_kwh >= usable_capacity_kwh - 0.005
                if topup_end < slot_end:
                    hourly_modes.append({"start": topup_end.isoformat(), "end": slot_end.isoformat(),
                        "mode": "accu_uit", "price": float(slot["import_price"]),
                        "usable_hours": (slot_end - topup_end).total_seconds() / 3600})
                slot_index += 1
                continue

            segment_end_index = slot_index
            reachable_discharge_kwh = 0.0
            while segment_end_index < len(slots):
                segment_slot_start = slots[segment_end_index]["start"]
                segment_slot_end = slots[segment_end_index]["end"]
                if (
                    segment_end_index > slot_index
                    and (not simulated_discharge_session_started
                         or segment_slot_start == expired_refill_start
                         or (bounded_grid_fill and segment_slot_start in grid_charge_starts)
                         or sim_usable_energy_kwh - reachable_discharge_kwh <= cycle_floor + 0.005)
                    and (
                        segment_slot_start in solar_charge_starts
                        or segment_slot_start in grid_charge_starts
                        or (segment_slot_start in solar_topups
                            and simulated_discharge_session_started
                            and not simulated_charge_incomplete)
                        or any(
                            segment_slot_end > cast(datetime, window["start"])
                            and segment_slot_start < cast(datetime, window["end"])
                            for window in charge_windows
                        )
                    )
                ):
                    break
                candidate_slot = slots[segment_end_index]
                power_kwh = max_discharge_kw * float(candidate_slot["hours"])
                home_kwh = min(power_kwh, max(0.0, -float(candidate_slot["net_solar_kwh"])))
                before_fill = (first_charge_phase_start is not None
                               and candidate_slot["start"] < first_charge_phase_start)

                loss_export = (self._cycle_export_enabled and loss_completion_enabled
                               and (not before_fill or
                                    getattr(self, '_battery_cycle_discharge_floor_kwh', None) == 0.)
                               and sim_usable_energy_kwh - reachable_discharge_kwh <= no_charge_reserve_kwh)
                export_reachable = (candidate_slot.get("price_known", True)
                                    and (export_profitable(candidate_slot) or loss_export))
                if not simulated_charge_incomplete:
                    reachable_discharge_kwh += (power_kwh if export_reachable else
                        home_kwh if home_eligible(candidate_slot) else 0.0)
                segment_end_index += 1

            segment_slots = slots[slot_index:segment_end_index]
            before_first_charge_phase = (
                first_charge_phase_start is None  # no charge windows â†’ drain freely, no price gating
                or (
                    bool(segment_slots)
                    and segment_slots[0]["start"] < first_charge_phase_start
                )
            )
            # Distribute battery capacity across the most expensive deficit hours
            # first (highest price â†’ next highest â†’ ... until battery empty).
            sunk_stock_before_refill = (getattr(self, "_battery_rank_sunk_stock", True)
                and before_first_charge_phase
                and first_charge_phase_start is not None and cycle_floor <= 0.005
                and not simulated_charge_incomplete)
            segment_reserve_kwh = cycle_floor
            if before_first_charge_phase and first_charge_phase_start is not None:
                segment_reserve_kwh = max(segment_reserve_kwh, prefill_discharge_floor or 0.)
            if not sunk_stock_before_refill and not loss_completion_enabled and not self._has_profitable_discharge(
                slots=segment_slots, start=max(now, segment_slots[0]["start"]),
                end=segment_slots[-1]["end"], cost=grid_cost_floor,
                minimum_profit=battery_min_profit,
            ):
                # Without a profitable outlet, only home use above reserve is allowed.
                segment_reserve_kwh = max(segment_reserve_kwh, no_charge_reserve_kwh)
            discharge_budget_kwh = max(0.0, sim_usable_energy_kwh - segment_reserve_kwh)
            arbitrage = next((period for period in getattr(self, "_full_arbitrage_intervals", [])
                              if period[0] <= segment_slots[0]["start"] < period[1]), None)
            # A partial solar top-up is not a new discharge-price horizon.
            # Keep later expensive demand in the allocation on both sides of it.
            planning_slots = slots[slot_index:] if solar_topups else segment_slots
            discharge_slots = planning_slots if arbitrage is None or loss_completion_enabled else [slot for slot in planning_slots
                if slot.get("price_known", True) and float(slot["import_price"]) + 1e-9 >= arbitrage[2] + battery_min_profit]
            eligible: list[dict[str, Any]] = [s for s in discharge_slots if home_eligible(s)
                        and (commitment is None or s.get('price_known', True))]
            released_plan = {}
            if released_kwh > 1e-9:
                # Prefer continuing a real household command, but only with the
                # released quantity. A gap or a nonpositive tariff ends the run.
                cursor = now
                if any(w['mode'] == 'ontladen' and not w.get('standby')
                       and instant(w['start']) < instant(now) <= instant(w['end'])
                       for w in timing.get('windows', ())):
                    for s in eligible:
                        if (instant(s['start']) > instant(cursor) or instant(s['end']) <= instant(cursor)
                                or s['net_solar_kwh'] >= 0
                                or not s.get('price_known', True) or s['import_price'] <= 0):
                            break
                        cursor = s['end']
                # Budget only the executable part of a tariff slot. Keep its
                # original key for the command pass and carry unspent stock on.
                released_slots = []
                pause_from = last_active_end
                if pause_from is not None and pause_from == instant(segment_slots[0]['start']):
                    pause_from = None  # continuous action, no intervening OFF
                for s in eligible:
                    if not s.get('price_known', True) or s['import_price'] <= 0 or s['hours'] <= 0:
                        continue
                    begin = executable_start(s['start'], pause_from)
                    hours = (instant(s['end']) - instant(begin)).total_seconds() / 3600.
                    if hours > 0:
                        released_slots.append({**s, 'hours': hours,
                            'net_solar_kwh': s['net_solar_kwh'] * hours / s['hours']})
                released_plan = plan_segment_discharge_kwh(
                    slots=released_slots,
                    available_energy_kwh=min(released_kwh, discharge_budget_kwh),
                    max_discharge_kw=max_discharge_kw,
                    # A released HOME command authorizes full inverter power,
                    # even when the expected household demand is much lower.
                    limit_command_duration=True,
                    commitment=(eligible[0]['start'], cursor) if cursor > now else commitment)
                # The ordinary stock can use only the remaining, profitable
                # household demand and inverter capacity in each slot.
                eligible = [{**s, 'net_solar_kwh': -max(0., min(-s['net_solar_kwh'],
                             max_discharge_kw * s['hours']) - released_plan.get(s['start'], 0.))}
                            for s in eligible if home_profitable(s)]
            uninterrupted = continuous_home and commitment is None and released_kwh <= 1e-9
            if uninterrupted:
                planned_discharge_kwh = continuous_home_draw(eligible, discharge_budget_kwh, max_discharge_kw)
            else:
                planned_discharge_kwh = plan_segment_discharge_kwh(
                    slots=eligible, available_energy_kwh=discharge_budget_kwh - sum(released_plan.values()),
                    max_discharge_kw=max_discharge_kw, commitment=commitment)
            for start, amount in released_plan.items():
                planned_discharge_kwh[start] = planned_discharge_kwh.get(start, 0.) + amount
            total_segment_battery_demand_kwh = sum(
                max(0.0, -float(slot.get("net_solar_kwh", 0.0))) for slot in segment_slots
            )
            # Export is only true surplus when the battery holds more energy
            # than all remaining own demand in the segment.  Prefer covering
            # cheaper home-demand hours over exporting just because the price
            # optimized discharge plan picked only the most expensive hours.
            total_planned_discharge_kwh = sum(planned_discharge_kwh.values())
            # Plan export for any genuine surplus: battery energy above what the
            # discharge plan needs.  The within_export_window gate (8 h before
            # the next charge) prevents depleting the battery too early.
            forced_export_kwh = self._plan_segment_export_kwh(
                slots=segment_slots,
                available_energy_kwh=discharge_budget_kwh,
                total_segment_demand_kwh=total_segment_battery_demand_kwh,
                max_discharge_kw=max_discharge_kw,
            )
            if arbitrage is not None:
                total_segment_battery_demand_kwh = sum(planned_discharge_kwh.values())
            has_export_surplus = discharge_budget_kwh > total_segment_battery_demand_kwh

            # Export to grid is only allowed within 8 hours before the next
            # planned charge phase.  Exporting earlier risks draining the
            # battery so much that home demand can't be covered until the
            # next charge window.  When no charge is scheduled the battery
            # won't be refilled, so export proceeds freely.
            _next_charge_after_segment = min(
                (c["start"] for c in charge_phase_clusters if segment_slots and c["start"] >= segment_slots[-1]["end"]),
                default=None,
            )
            _export_allowed_from = (
                _next_charge_after_segment - timedelta(hours=8)
                if _next_charge_after_segment is not None
                else None
            )
            if self._cycle_export_enabled:
                forced_export_kwh = self._plan_segment_export_kwh(
                    slots=[s for s in segment_slots if (
                        _export_allowed_from is not None
                        and s["start"] >= _export_allowed_from

                        and s.get("price_known", True)
                        and export_profitable(s)
                    )],
                    available_energy_kwh=discharge_budget_kwh,
                    total_segment_demand_kwh=total_segment_battery_demand_kwh,
                    max_discharge_kw=max_discharge_kw,
                )

            reserve_fallback = (cycle_floor >= no_charge_reserve_kwh - 0.005
                                and not getattr(self, "_battery_require_profitable_cycle", False))
            if commitment is not None:
                # Only true surplus after all household allocations can be
                # exported. Keep the original household block itself intact.
                forced_export_kwh = self._plan_segment_export_kwh(
                    slots=[s for s in segment_slots if instant(s['start']) >= instant(commitment[1])
                           and export_profitable(s)
                           and (reserve_fallback or sunk_stock_before_refill or (
                               _export_allowed_from is not None and s['start'] >= _export_allowed_from))
                           ],
                    available_energy_kwh=discharge_budget_kwh if self._cycle_export_enabled else 0.,
                    total_segment_demand_kwh=sum(planned_discharge_kwh.values()),
                    max_discharge_kw=max_discharge_kw,
                )
                has_export_surplus = False
            elif uninterrupted:
                # This candidate competes with the normal export/price allocation.
                forced_export_kwh = {}
                has_export_surplus = False
            elif (reserve_fallback or sunk_stock_before_refill) and self._cycle_export_enabled and not released_plan:
                # A released remainder already has a separate home allocation;
                # re-ranking it here would discard its earlier-price rule.
                # One shared budget ranks avoidable imports and actual export
                # revenue together. Cheaper early home demand must not consume
                # stock that can earn more in a later export slot.
                offers = []
                for s in segment_slots:
                    if not s.get("price_known", True):
                        continue
                    power_kwh = max_discharge_kw * float(s["hours"])
                    home_kwh = min(power_kwh, max(0.0, -float(s["net_solar_kwh"])))
                    if home_eligible(s):
                        offers.append((float(s["import_price"]), s["start"], "home", home_kwh))
                    if self._cycle_export_enabled and export_profitable(s):
                        offers.append((float(s["export_price"]), s["start"], "export",
                                       max(0.0, power_kwh - home_kwh)))
                planned_discharge_kwh = {}
                forced_export_kwh = {}
                remaining = discharge_budget_kwh
                if (bounded_grid_fill and prefill_discharge_floor is not None
                        and bounded_discharge_floor is not None and not before_first_charge_phase):
                    # The cloudy forecast may need this opening stock for the
                    # house. Do not spend the unused buffer on optional export.
                    home = sum(amt for _, _, kind, amt in offers if kind == "home")
                    buffer = prefill_discharge_floor - bounded_discharge_floor
                    remaining -= max(0., min(remaining - home, buffer))
                for _, start, kind, amount in sorted(offers, key=lambda o: (-o[0], o[1], o[2] != "home")):
                    allocated = min(remaining, amount)
                    target = planned_discharge_kwh if kind == "home" else forced_export_kwh
                    target[start] = target.get(start, 0.0) + allocated
                    remaining -= allocated

            # Compact the actual budgets, before suffix reservations and command
            # durations are computed. No chart-only filling of idle windows.
            home_bundle_candidates = [
                {**s, "price": s["import_price"], "capacity_kwh": min(
                    max_discharge_kw * float(s["hours"]),
                    max(0., -float(s["net_solar_kwh"])))}
                for s in segment_slots if home_eligible(s)
                and not any(s['end'] > w['start'] and s['start'] < w['end']
                            for w in charge_windows)]
            # A waived slot may not absorb the strict allocation next to it.
            if not uninterrupted and commitment is None and not (released_plan and split_home):
                # Close internal gaps without overriding the stricter earlier-home preference.
                first_home = min((at for at, amount in planned_discharge_kwh.items()
                                  if amount > 1e-9), default=None)
                if first_home is not None:
                    home_bundle_candidates = [s for s in home_bundle_candidates if s['start'] >= first_home]
                planned_discharge_kwh = bundle_slot_allocations(
                    home_bundle_candidates, planned_discharge_kwh,
                )
            forced_export_kwh = bundle_slot_allocations(
                [{**s, "price": s["export_price"], "capacity_kwh": max(0.,
                    max_discharge_kw * float(s["hours"])
                    - min(max_discharge_kw * float(s["hours"]),
                          max(0., -float(s["net_solar_kwh"]))))}
                 for s in segment_slots if export_profitable(s)
                 and (commitment is None or instant(s['start']) >= instant(commitment[1]))
                 and not any(s['end'] > w['start'] and s['start'] < w['end']
                             for w in charge_windows)
                 and (_export_allowed_from is None or s['start'] >= _export_allowed_from)
                 ],
                forced_export_kwh,
            )

            # Precompute suffix discharge sums: remaining_planned_discharge[s] =
            # total planned discharge for all segment slots that start AFTER s.
            suffix_discharge_kwh: dict[datetime, float] = {}
            suffix_demand_kwh: dict[datetime, float] = {}
            running_suffix = 0.0
            running_demand_suffix = 0.0
            for _slot in reversed(segment_slots):
                suffix_discharge_kwh[_slot["start"]] = running_suffix
                suffix_demand_kwh[_slot["start"]] = running_demand_suffix
                running_suffix += float(planned_discharge_kwh.get(_slot["start"], 0.0))
                running_demand_suffix += max(0.0, -float(_slot.get("net_solar_kwh", 0.0)))

            # Ranking may look through a rejected proposal, but execution must
            # revisit its boundary on fresh simulated stock. Otherwise an
            # ignored proposal suppresses exports for the entire longer segment
            # and hides later legitimate charging opportunities.
            execution_end_index = next((i for i in range(slot_index + 1, segment_end_index)
                if slots[i]["start"] in solar_charge_starts
                or slots[i]["start"] in grid_charge_starts
                or slots[i]["start"] in solar_topups
                or any(slots[i]["end"] > cast(datetime, w["start"])
                       and slots[i]["start"] < cast(datetime, w["end"])
                       for w in charge_windows)),
                segment_end_index)
            for segment_slot in slots[slot_index:execution_end_index]:
                energy_before_slot = sim_usable_energy_kwh
                reserve_loss_allowed = (loss_completion_enabled
                                        and (not sunk_stock_before_refill or
                                             getattr(self, '_battery_cycle_discharge_floor_kwh', None) == 0.)
                                        and energy_before_slot <= no_charge_reserve_kwh + 1e-9)
                segment_slot_start = segment_slot["start"]
                segment_slot_end = segment_slot["end"]
                command_start = executable_start(segment_slot_start, last_active_end)
                if command_start >= segment_slot_end:
                    continue
                segment_discharge_kwh = float(planned_discharge_kwh.get(segment_slot_start, 0.0))
                remaining_planned_discharge_kwh = suffix_discharge_kwh[segment_slot_start]
                if reserve_loss_allowed and commitment is None:
                    remaining_slots = [s for s in segment_slots if s['start'] >= segment_slot_start]
                    remaining_home = plan_segment_discharge_kwh(
                        slots=[s for s in remaining_slots if home_eligible(s)],
                        available_energy_kwh=max(0.0, energy_before_slot - cycle_floor),
                        max_discharge_kw=max_discharge_kw,
                    )
                    # Keep the executable bundled suffix when it still uses the
                    # fresh physical home budget. Re-ranking that same budget
                    # would undo a bridge after its first slot has executed.
                    bundled_remaining = {s['start']: planned_discharge_kwh.get(s['start'], 0.0)
                                         for s in remaining_slots}
                    if abs(sum(bundled_remaining.values()) - sum(remaining_home.values())) <= 1e-9:
                        remaining_home = bundled_remaining
                    else:
                        remaining_home = bundle_slot_allocations(
                            [s for s in home_bundle_candidates if s['start'] >= segment_slot_start],
                            remaining_home,
                        )
                    # Replace the entire suffix, including zeroed allocations;
                    # stale reservations must not consume later export headroom.
                    planned_discharge_kwh.update({s['start']: remaining_home.get(s['start'], 0.0)
                                                  for s in remaining_slots})
                    segment_discharge_kwh = float(remaining_home.get(segment_slot_start, 0.0))
                    remaining_planned_discharge_kwh = sum(
                        value for start, value in remaining_home.items() if start > segment_slot_start)

                within_export_window = (
                    _export_allowed_from is not None
                    and segment_slot_start >= _export_allowed_from
                    and (grid_cost_floor is None or (
                        segment_slot.get("price_known", True)
                        and float(segment_slot["export_price"]) + 1e-9 >= grid_cost_floor + battery_min_profit
                    ))
                )
                if (reserve_fallback or sunk_stock_before_refill) and self._cycle_export_enabled:
                    within_export_window = segment_slot.get("price_known", True)
                # Sunk-stock ranking cannot override the above-reserve guard.
                within_export_window = within_export_window and export_profitable(segment_slot)
                if reserve_loss_allowed and self._cycle_export_enabled and commitment is None:
                    # Reallocate from the actual remaining stock, not from an
                    # earlier above-reserve forecast that may have been capped.
                    remaining = max(0.0, energy_before_slot - cycle_floor
                                    - segment_discharge_kwh - remaining_planned_discharge_kwh)
                    # Loss completion has its own eligible candidates: the
                    # above-reserve profitability filter must not exclude them.
                    # Share physical power with the freshly planned household
                    # suffix, then preserve its already bundled export allocation
                    # whenever that allocation still fits the actual budget.
                    export_candidates = [
                        {**s, 'price': s['export_price'], 'capacity_kwh': max(
                            0.0, max_discharge_kw * float(s['hours'])
                            - planned_discharge_kwh.get(s['start'], 0.0))}
                        for s in remaining_slots if s.get('price_known', True)]
                    remaining_export = {}
                    for candidate in sorted(export_candidates,
                                            key=lambda s: (-float(s['export_price']), s['start'])):
                        amount = min(remaining, candidate['capacity_kwh'])
                        remaining_export[candidate['start']] = amount
                        remaining -= amount
                    bundled_export = {s['start']: forced_export_kwh.get(s['start'], 0.0)
                                      for s in remaining_slots}
                    capacities = {s['start']: s['capacity_kwh'] for s in export_candidates}
                    if (abs(sum(bundled_export.values()) - sum(remaining_export.values())) <= 1e-9
                            and all(0.0 <= amount <= capacities.get(start, 0.0) + 1e-9
                                    for start, amount in bundled_export.items())):
                        remaining_export = bundled_export
                    else:
                        remaining_export = bundle_slot_allocations(export_candidates, remaining_export)
                    # Clear ineligible/zeroed reservations as well as allocated
                    # ones, so no stale suffix can overdraw the physical stock.
                    forced_export_kwh.update({s['start']: remaining_export.get(s['start'], 0.0)
                                              for s in remaining_slots})
                    within_export_window = segment_slot.get('price_known', True)
                drain_before_charge_phase = (
                    before_first_charge_phase
                    and first_charge_phase_start is not None
                    and sim_usable_energy_kwh > 0
                )
                segment_export_kwh = (
                    float(forced_export_kwh.get(segment_slot_start, 0.0))
                    if (
                        (not charge_session_started
                         or (reserve_fallback and not simulated_charge_incomplete)
                         or (arbitrage is not None and
                         (sim_usable_energy_kwh >= usable_capacity_kwh - .05 or simulated_discharge_session_started)))
                        and (
                            not before_first_charge_phase
                            or drain_before_charge_phase
                            or reserve_loss_allowed
                            or reserve_fallback
                        )
                    )
                    else 0.0
                )
                within_charge_phase = (
                    any(
                        segment_slot_end > cluster["start"] and segment_slot_start < cluster["end"]
                        for cluster in charge_phase_clusters
                    )
                )
                charge_phase_mode = (
                    last_charge_mode if last_charge_mode != "accu_uit"
                    else active_charge_phase_mode
                )
                # Filling remains the chosen direction across idle price gaps.
                suppress_discharge = (simulated_charge_incomplete
                    and sim_usable_energy_kwh < usable_capacity_kwh - 0.005)
                within_charge_phase = suppress_discharge
                # Authorize against fresh lots, independently of reserve fallback,
                # bundling and credit from future sales. Export also feeds home.
                relaxed_home = relaxed_solar_home(segment_slot)
                if relaxed_home:
                    segment_export_kwh = 0.0
                    within_export_window = False
                    if commitment is None and energy_before_slot > no_charge_reserve_kwh + 1e-9:
                        segment_discharge_kwh = 0.0
                if not home_eligible(segment_slot):
                    segment_discharge_kwh = 0.0
                elif not home_profitable(segment_slot):
                    segment_discharge_kwh = min(segment_discharge_kwh, released_kwh,
                        max(0., energy_before_slot - no_charge_reserve_kwh))
                if (float(segment_slot["net_solar_kwh"]) < -1e-9
                        and not home_profitable(segment_slot)):
                    segment_export_kwh = 0.0
                    within_export_window = False
                discharge_allowed_by_soc = True

                # Discharge takes priority over charging, except between charge
                # windows within today's cycle (suppress_discharge).
                mode = "accu_uit"
                if (
                    segment_discharge_kwh > 0
                    and sim_usable_energy_kwh > 0
                    and discharge_allowed_by_soc
                    and not suppress_discharge
                    and not within_charge_phase
                ):
                    last_charge_mode = "accu_uit"
                    if segment_export_kwh > 0 and within_export_window:
                        # Export surplus on top of home-demand discharge: drain both
                        # at the most expensive slot inside the discharge window.
                        mode = "ontladen_naar_net"
                        sim_usable_energy_kwh = max(
                            0.0, sim_usable_energy_kwh - segment_discharge_kwh - segment_export_kwh
                        )
                    else:
                        mode = "ontladen"
                        sim_usable_energy_kwh = max(0.0, sim_usable_energy_kwh - segment_discharge_kwh)
                    simulated_discharge_session_started = True
                elif within_charge_phase:
                    # A charge window always beats a plain export slot.  Export
                    # that is a forced part of a segment is handled separately
                    # through segment_discharge_kwh; segment_export_kwh must
                    # never override a planned charge phase.
                    # A cycle may contain pauses between selected charge
                    # windows. Keep those pauses idle; commanding grid charge
                    # here adds unbudgeted energy without updating the simulation.
                    mode = "accu_uit"
                elif (not suppress_discharge and segment_export_kwh > 0
                      and sim_usable_energy_kwh > 0 and within_export_window):
                    mode = "ontladen_naar_net"
                    last_charge_mode = "accu_uit"
                    sim_usable_energy_kwh = max(0.0, sim_usable_energy_kwh - segment_export_kwh)
                else:
                    exportable_kwh = max(0.0, sim_usable_energy_kwh - suffix_demand_kwh[segment_slot_start])
                    slot_export_capacity_kwh = max_discharge_kw * float(segment_slot["hours"])
                    slot_solar_kwh = float(segment_slot.get("net_solar_kwh", 0))
                    if (
                        not before_first_charge_phase
                        and not charge_session_started
                        and has_export_surplus
                        and exportable_kwh > 0
                        and slot_solar_kwh >= 0
                        and segment_end_index < len(slots)
                        and float(segment_slot["export_price"]) >= average_export_price
                        and within_export_window
                    ):
                        mode = "ontladen_naar_net"
                        last_charge_mode = "accu_uit"
                        sim_usable_energy_kwh = max(0.0, sim_usable_energy_kwh - min(slot_export_capacity_kwh, exportable_kwh))

                mode_end = segment_slot_end
                remainder_mode = "accu_uit"
                reserve_kwh = cycle_floor
                if before_first_charge_phase and first_charge_phase_start is not None:
                    reserve_kwh = max(reserve_kwh, prefill_discharge_floor or 0.)
                if not sunk_stock_before_refill and not loss_completion_enabled and not self._has_profitable_discharge(
                    slots=(segment_slot,), start=command_start,
                    end=segment_slot_end, cost=grid_cost_floor,
                    minimum_profit=battery_min_profit,
                ):
                    # A margin in another slot cannot release this slot's reserve.
                    reserve_kwh = max(reserve_kwh, no_charge_reserve_kwh)
                if mode in ("ontladen", "ontladen_naar_net"):
                    available_kwh = max(0.0, energy_before_slot - reserve_kwh - cloud_extra_kwh)
                    allocated_kwh = min(available_kwh, max(0.0, energy_before_slot - sim_usable_energy_kwh))
                    # Retain a reachable weighted margin for purchased FIFO
                    # stock. Earlier household use carries a debt into every
                    # later replan; PV and old stock cannot subsidize that debt.
                    home_power = min(max_discharge_kw, max(0., -float(segment_slot["net_solar_kwh"]))
                                     / max(float(segment_slot["hours"]), 1e-9))
                    sale_price = float(segment_slot["import_price"])
                    if mode == "ontladen_naar_net":
                        sale_price = (home_power*sale_price + (max_discharge_kw-home_power)
                                      * float(segment_slot["export_price"])) / max_discharge_kw
                    # A full-cycle trial may release the higher reserve only
                    # after proving its economics. The reserve fallback itself
                    # never needs historical-profit permission.
                    if (getattr(self, "_battery_require_profitable_cycle", False)
                            and not sunk_stock_before_refill):
                        future_sales = [(float(future["import_price"]),
                            min(max_discharge_kw * float(future["hours"]),
                                max(0., -float(future["net_solar_kwh"]))))
                            for future in slots if future["start"] >= segment_slot_end
                            and future.get("price_known", True)
                            and not any(w["start"] <= future["start"] < w["end"]
                                        for w in charge_windows)]
                        allocated_kwh = min(allocated_kwh, margin_stock.available(
                            sale_price, battery_min_profit, future_sales, requested=allocated_kwh))
                    # Live and forecast accounting retain acquisition costs and
                    # realized debt even when sunk-stock discharge makes a loss.
                    active_hours = (segment_slot_end - command_start).total_seconds() / 3600
                    discharge_kw = max_discharge_kw if mode == "ontladen_naar_net" else min(
                        max_discharge_kw,
                        max(0.0, -float(segment_slot["net_solar_kwh"])) / max(float(segment_slot["hours"]), 1e-9),
                    )
                    if allocated_kwh <= 1e-6:
                        mode = "accu_uit"
                        sim_usable_energy_kwh = energy_before_slot
                    elif discharge_kw > 0:
                        discharge_hours = min(active_hours, allocated_kwh / discharge_kw)
                        home_kw = min(
                            max_discharge_kw,
                            max(0.0, -float(segment_slot["net_solar_kwh"])) / max(float(segment_slot["hours"]), 1e-9),
                        )
                        home_kwh = home_kw * active_hours
                        if (mode == "ontladen_naar_net" and home_kw > 0
                                and segment_discharge_kwh + 1e-9 >= home_kwh
                                and allocated_kwh + 1e-9 >= home_kwh):
                            # Export mode also supplies the house. Reserve its
                            # demand for the whole slot, then spend only the
                            # surplus at the additional export power. Otherwise
                            # compressing both budgets into export leaves a false
                            # idle gap and forces the house to buy grid energy.
                            export_kw = max_discharge_kw - home_kw
                            discharge_hours = min(active_hours, max(0.0,
                                (allocated_kwh - home_kwh) / export_kw,
                            )) if export_kw > 1e-9 else 0.0
                            if discharge_hours <= 1e-9:
                                mode = "ontladen"
                                discharge_kw = home_kw
                                discharge_hours = active_hours
                            else:
                                remainder_mode = "ontladen"
                        # HOME is not a forecast-power setpoint. A waived command
                        # must expire at the worst-case physical draw.
                        if mode == "ontladen" and not home_profitable(segment_slot):
                            discharge_hours = min(discharge_hours,
                                min(released_kwh, max(0., energy_before_slot - max(reserve_kwh, no_charge_reserve_kwh)
                                                      - unmeasured_draw_kwh - standby_authorized_kwh))
                                / max_discharge_kw)
                        if bounded_grid_fill and not before_first_charge_phase and mode == "ontladen":
                            # HOME follows actual demand. Budget the extra draw of
                            # the 75% PV replay in the command, not just its score.
                            cloudy_kw = min(max_discharge_kw, max(0.,
                                .25 * float(segment_slot.get("solar_kwh", 0.))
                                - float(segment_slot["net_solar_kwh"])) / max(float(segment_slot["hours"]), 1e-9))
                            discharge_hours = min(discharge_hours, available_kwh / max(cloudy_kw, 1e-9))
                            cloud_extra_kwh += max(0., cloudy_kw - home_kw) * discharge_hours
                        mode_end = command_start + timedelta(hours=discharge_hours)
                        used_kwh = discharge_hours * discharge_kw
                        if remainder_mode == "ontladen":
                            used_kwh += (active_hours - discharge_hours) * home_kw
                        authorized = max_discharge_kw * (active_hours if remainder_mode == "ontladen" else discharge_hours)
                        released_kwh = max(0., released_kwh - authorized)
                        unmeasured_draw_kwh += max(0., authorized - used_kwh)
                        margin_stock.discharge(used_kwh, sale_price, battery_min_profit,
                            cycle_floor if matched_refill and mode == 'ontladen' else None, opening_closing_kwh)
                        sim_usable_energy_kwh = max(reserve_kwh, energy_before_slot - used_kwh)

                # Standby is a household-only command, not a forecast sale.
                # Budget its worst-case use independently of the forecast and
                # of any unmeasured refill. A refresh starts at measured SOC.
                transition_discharge = False
                if (commitment is None and mode == "accu_uit" and segment_slot.get("solar_transition") == "tail"
                        and not suppress_discharge and segment_slot.get("price_known", True)
                        and discharge_profitable(segment_slot, "import_price")
                        and max_discharge_kw > 0):
                    headroom = max(0.0, min(initial_usable_energy_kwh, sim_usable_energy_kwh)
                                   - max(reserve_kwh, no_charge_reserve_kwh) - standby_authorized_kwh)
                    tail_start = segment_slot.get("solar_transition_start", segment_slot_start)
                    if tail_start not in accounted_standby_tails:
                        accounted_standby_tails.add(tail_start)
                        # Count elapsed eligible intervals once. A cheap or
                        # unknown tariff could not have spent standby budget.
                        tail_tariffs = segment_slot.get("solar_tail_tariffs", (
                            (tail_start, now, segment_slot["import_price"]),
                        ))
                        elapsed_hours = sum(
                            (min(end, now) - start).total_seconds() / 3600
                            for start, end, price in tail_tariffs
                            if start < now and home_profitable({"import_price": price, "end": min(end, now)})
                        )
                        elapsed_budget = min(headroom, elapsed_hours * max_discharge_kw)
                        standby_authorized_kwh += elapsed_budget
                        headroom -= elapsed_budget
                    hours = (segment_slot_end - command_start).total_seconds() / 3600
                    budget = min(max(0.0, hours) * max_discharge_kw, headroom)
                    if budget > 1e-6:
                        mode = "ontladen"
                        mode_end = command_start + timedelta(hours=budget / max_discharge_kw)
                        transition_discharge = True
                        standby_authorized_kwh += budget
                        released_kwh = max(0., released_kwh - budget)

                if mode != "accu_uit" and mode_end > command_start:
                    last_active_end = instant(segment_slot_end if remainder_mode != "accu_uit" else mode_end)
                if command_start <= now < segment_slot_end:
                    current_mode = mode
                    if not cycle_state_initialized and mode in ("laden_met_zonne_energie", "laden_van_net"):
                        charge_session_started = True
                        discharge_session_started = False
                    if mode in ("ontladen", "ontladen_naar_net") and not transition_discharge:
                        discharge_session_started = True
                        charge_session_started = False

                hourly_modes.append(
                    {
                        "start": command_start.isoformat(),
                        "end": mode_end.isoformat(),
                        "price": round(float(segment_slot["import_price"]), 6),
                        "usable_hours": round((mode_end - command_start).total_seconds() / 3600, 3),
                        "mode": mode,
                        **({"standby": True} if transition_discharge else {}),
                    }
                )
                if mode_end < segment_slot_end:
                    hourly_modes.append({
                        "start": mode_end.isoformat(), "end": segment_slot_end.isoformat(),
                        "price": round(float(segment_slot["import_price"]), 6),
                        "usable_hours": round((segment_slot_end - mode_end).total_seconds() / 3600, 3),
                        "mode": remainder_mode,
                    })
                if sim_usable_energy_kwh <= 0.01:
                    grid_cost_floor = None

            slot_index = execution_end_index

        complete_modes = enforce_battery_block_timing(
            self._complete_battery_mode_windows(hourly_modes, slots, now),
            now=now, context=timing_context,
        )
        executable_mode = _mode_at_time(complete_modes, now) or 'accu_uit'
        if executable_mode != current_mode or available_at > instant(now):
            # A simulated command rejected by timing never starts a live phase.
            charge_session_started, discharge_session_started = initial_phase
            current_mode = executable_mode
            if current_mode == 'accu_uit':
                active_charge_phase = None

        self._discharge_session_started = discharge_session_started
        if current_mode == "laden_van_net" and not bounded_grid_fill:
            current_price = next(float(slot["import_price"]) for slot in slots if slot["start"] <= now < slot["end"])
            previous_cost = getattr(self, "_battery_grid_charge_price", None)
            self._battery_grid_charge_price = max(current_price, previous_cost) if previous_cost is not None else current_price
        self._charge_session_started = charge_session_started and not battery_is_full
        if current_mode in ("laden_met_zonne_energie", "laden_van_net"):
            self._note_battery_charge_source(current_mode)
            if (not battery_is_full
                    and self._battery_charge_source == 'laden_met_zonne_energie'):
                self._battery_cycle_discharge_floor_kwh = no_charge_reserve_kwh
        self._battery_cycle_state_initialized = True
        self._battery_margin_state = {**observed_margin_state,
            "actions": execution_actions(complete_modes, slots, max_charge_kw, max_discharge_kw,
                                         refill_floor=cycle_floor if matched_refill else None,
                                         closing_kwh=closing_kwh)}
        self._store_battery_cycle_state_snapshot(now)

        self._update_active_charge_phase_state(
            now=now,
            active_charge_phase=active_charge_phase,
            current_mode=current_mode,
            last_charge_mode=last_charge_mode,
            active_charge_phase_mode=active_charge_phase_mode,
        )

        return self._merge_mode_windows(complete_modes), current_mode

    @staticmethod
    def _complete_battery_mode_windows(hourly_modes, slots, now):
        # Explicit idle remainders prevent the start-based mode schedule from
        # extending a partial charge until the next price-slot boundary.
        complete_modes: list[dict[str, str | float]] = []
        cursor = now
        for window in sorted(hourly_modes, key=lambda item: str(item["start"])):
            start = dt_util.parse_datetime(str(window["start"]))
            end = dt_util.parse_datetime(str(window["end"]))
            if start is None or end is None or end <= now:
                continue
            if start > cursor:
                if complete_modes and start - cursor <= timedelta(milliseconds=1):
                    complete_modes[-1]["end"] = start.isoformat()
                else:
                    complete_modes.append({
                        "start": cursor.isoformat(), "end": start.isoformat(),
                        "price": window["price"], "mode": "accu_uit",
                        "usable_hours": (start - cursor).total_seconds() / 3600,
                    })
            complete_modes.append({**window, "start": max(now, start).isoformat()})
            cursor = end
        if slots and cursor < slots[-1]["end"]:
            complete_modes.append({
                "start": cursor.isoformat(), "end": slots[-1]["end"].isoformat(),
                "price": float(slots[-1]["import_price"]), "mode": "accu_uit",
                "usable_hours": (slots[-1]["end"] - cursor).total_seconds() / 3600,
            })
        return complete_modes

    def _estimate_unknown_price_plan(
        self, *, slots, now, actual_windows, initial_energy, capacity,
        max_charge, max_discharge, reserve, min_profit, include_known_prices=False, preview_start=None,
        refill_recipe=None,
    ):
        """Preview a speculative tail without changing live commands or state."""
        tomorrow = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        start = preview_start or min((s["start"] for s in slots
                     if s["start"] >= tomorrow
                     and (include_known_prices or not s.get("price_known", True))), default=None)
        if start is None or not any(s["end"] > start for s in slots):
            return []
        # Continue from the energy and cycle produced by the real-price plan.
        energy = initial_energy
        preview = copy(self)
        preview._isolated_cycle_preview = include_known_prices
        preview._store_battery_cycle_state_snapshot = lambda timestamp: None
        preview._active_charge_phase_end = None
        preview._active_charge_phase_mode = "accu_uit"
        preview._battery_cycle_state_restored_recent = False
        last_energy_mode = None
        last_energy_window_end = None
        for window in actual_windows:
            begin, end = datetime.fromisoformat(window["start"]), datetime.fromisoformat(window["end"])
            if begin >= start:
                break
            if window.get("standby"):
                continue
            mode = window["mode"]
            for slot in slots:
                hours = max(0.0, (min(start, end, slot["end"]) - max(now, begin, slot["start"])).total_seconds()/3600)
                if not hours:
                    continue
                net_kw = float(slot["net_solar_kwh"])/max(float(slot["hours"]), 1e-9)
                rate = {"laden_van_net": max_charge,
                        "laden_met_zonne_energie": min(max_charge, max(0., net_kw)),
                        "ontladen": -min(max_discharge, max(0., -net_kw)),
                        "ontladen_naar_net": -max_discharge, "accu_uit": 0.}[mode]
                energy = max(0., min(capacity, energy + hours*rate))
                if rate != 0:
                    last_energy_mode = mode
                    last_energy_window_end = end
                if rate > 0:
                    preview._battery_cycle_discharge_floor_kwh = reserve
                    preview._charge_session_started = True
                    preview._discharge_session_started = False
                    # Solar-only charging does not authorize the running-grid
                    # exception when the preview starts halfway through a fill.
                    preview._active_charge_phase_mode = mode
                    if mode == "laden_van_net":
                        preview._battery_grid_charge_price = max(
                            float(slot["import_price"]),
                            getattr(preview, "_battery_grid_charge_price", None) or float(slot["import_price"]),
                        )
                elif rate < 0:
                    preview._charge_session_started = False
                    preview._discharge_session_started = True
                if energy <= _BATTERY_DEPLETION_EPSILON_KWH:
                    preview._battery_grid_charge_price = None
        # Only the exact, completed measured refill may end a partial charge
        # here. Keep the protected lots in the forecast on retained plans too.
        if (refill_recipe is not None and _measured_refill(refill_recipe)
                and last_energy_mode == "laden_van_net"
                and last_energy_window_end == refill_recipe[2] <= start):
            reserve = max(reserve, _refill_floor(refill_recipe))
            preview._battery_cycle_discharge_floor_kwh = reserve
            preview._charge_session_started = False
            preview._discharge_session_started = True
        # Treat estimates as inputs only within this isolated preview. The
        # published prices stay unknown and no live reserve is released by it.
        future = []
        for slot in slots:
            if slot["end"] <= start:
                continue
            clipped = {**slot, "price_known": True}
            if slot["start"] < start:
                fraction = (slot["end"] - start).total_seconds() / (slot["end"] - slot["start"]).total_seconds()
                clipped.update(start=start, hours=slot["hours"] * fraction)
                for key in ("solar_kwh", "demand_kwh", "net_solar_kwh"):
                    clipped[key] = slot[key] * fraction
            future.append(clipped)
        solar, grid = preview._plan_bound_charge_windows(
            slots=future, now=start, usable_capacity_kwh=capacity,
            current_remaining_capacity_kwh=max(0., capacity-energy),
            max_charge_kw=max_charge, max_discharge_kw=max_discharge, battery_min_profit=min_profit,
            no_charge_reserve_kwh=reserve,
        )
        modes, _ = preview._build_mode_windows_from_hourly_plan(
            slots=future, now=start, planned_solar_charge_windows=solar, planned_grid_charge_windows=grid,
            initial_usable_energy_kwh=energy, usable_capacity_kwh=capacity, measured_start=False,
            average_price=sum(s["import_price"] for s in future)/len(future),
            average_export_price=sum(s["export_price"] for s in future)/len(future),
            max_charge_kw=max_charge, max_discharge_kw=max_discharge,
            no_charge_reserve_kwh=reserve, battery_min_profit=min_profit,
        )
        return self._mark_preview(modes, slots)

    @staticmethod
    def _mark_preview(modes, slots):
        return [{**w, "planning_estimated": True,
                 "price_estimated": any(not s.get("price_known", True) for s in slots
                                        if s["start"] < datetime.fromisoformat(w["end"])
                                        and s["end"] > datetime.fromisoformat(w["start"]))}
                for w in modes]

    def _plan_segment_export_kwh(
        self,
        *,
        slots: list[dict[str, Any]],
        available_energy_kwh: float,
        total_segment_demand_kwh: float,
        max_discharge_kw: float,
    ) -> dict[datetime, float]:
        if available_energy_kwh <= 0 or max_discharge_kw <= 0 or not slots:
            return {}

        # Only export if the battery holds more energy than the total home demand
        # in this segment.  When demand â‰¥ battery, all energy goes to own use and
        # the solar merely displaces grid draw â€” no genuine surplus exists.
        required_export_kwh = max(0.0, available_energy_kwh - total_segment_demand_kwh)
        if required_export_kwh <= 0:
            return {}

        export_slots: list[dict[str, Any]] = []
        for slot in slots:
            export_capacity_kwh = min(
                max(0.0, max_discharge_kw * float(slot["hours"])
                    - max(0.0, -float(slot.get("net_solar_kwh", 0.0)))),
                max(0.0, available_energy_kwh),
            )
            if export_capacity_kwh <= 0:
                continue
            export_slots.append(
                {
                    "start": slot["start"],
                    "price": float(slot["export_price"]),
                    "capacity_kwh": export_capacity_kwh,
                }
            )

        if not export_slots:
            return {}

        remaining_export_kwh = required_export_kwh
        planned_export: dict[datetime, float] = {}
        for slot in sorted(export_slots, key=lambda item: (-float(item["price"]), item["start"])):
            if remaining_export_kwh <= 0:
                break
            assigned_kwh = min(float(slot["capacity_kwh"]), remaining_export_kwh)
            if assigned_kwh <= 0:
                continue
            planned_export[slot["start"]] = round(assigned_kwh, 6)
            remaining_export_kwh -= assigned_kwh

        return planned_export

    def _merge_mode_windows(
        self,
        windows: list[dict[str, str | float]],
    ) -> list[dict[str, str | float]]:
        return merge_windows(windows, same_mode_only=True, pick_max_price=True)

    def _select_cheapest_charge_windows(
        self,
        *,
        windows: list[PlannerWindow],
        now: datetime,
        until: datetime | None,
        needed_kwh: float,
        max_charge_kw: float,
    ) -> list[dict[str, str | float]]:
        if until is None or needed_kwh <= 0 or max_charge_kw <= 0:
            return []

        remaining_hours = needed_kwh / max_charge_kw
        eligible_windows = [
            window
            for window in windows
            if self._overlap_hours(window.start, window.end, now, until) > 0
        ]
        ordered_windows = sorted(eligible_windows, key=lambda item: (item.price, item.start))

        planned_windows: list[dict[str, str | float]] = []
        for window in ordered_windows:
            if remaining_hours <= 0:
                break
            usable_hours = self._overlap_hours(window.start, window.end, now, until)
            if usable_hours <= 0:
                continue
            planned_windows.append(
                {
                    "start": window.start.isoformat(),
                    "end": window.end.isoformat(),
                    "price": round(window.price, 6),
                    "usable_hours": round(min(usable_hours, remaining_hours), 3),
                }
            )
            remaining_hours -= usable_hours

        return sorted(planned_windows, key=lambda item: str(item["start"]))

    def _select_cheapest_solar_charge_windows(
        self,
        *,
        price_windows: list[PlannerWindow],
        solar_windows: list[SolarWindow],
        hourly_demand: list[dict[str, str | float]],
        now: datetime,
        until: datetime | None,
        needed_kwh: float,
        max_charge_kw: float,
    ) -> list[dict[str, str | float]]:
        if until is None or needed_kwh <= 0 or max_charge_kw <= 0:
            return []

        candidates: list[dict[str, str | float]] = []
        for solar_window in solar_windows:
            usable_hours = self._overlap_hours(solar_window.start, solar_window.end, now, until)
            if usable_hours <= 0 or solar_window.forecast_kwh <= 0:
                continue

            demand_kwh = sum_remaining_home_demand_until(
                hourly_demand,
                max(now, solar_window.start),
                min(solar_window.end, until),
            )
            net_solar_kwh = max(0.0, solar_window.forecast_kwh - demand_kwh)
            available_hours = min(usable_hours, net_solar_kwh / max_charge_kw if max_charge_kw > 0 else 0.0)
            if available_hours <= 0:
                continue

            matched_price = min(
                (
                    window.price
                    for window in price_windows
                    if self._overlap_hours(window.start, window.end, solar_window.start, solar_window.end) > 0
                ),
                default=0.0,
            )
            candidates.append(
                {
                    "start": solar_window.start.isoformat(),
                    "end": solar_window.end.isoformat(),
                    "price": round(matched_price, 6),
                    "usable_hours": round(available_hours, 3),
                }
            )

        if not candidates:
            return []

        remaining_hours = needed_kwh / max_charge_kw
        ordered = sorted(
            candidates,
            key=lambda item: dt_util.parse_datetime(str(item["start"])) or dt_util.now(),
        )

        best_block: list[dict[str, str | float]] = []
        best_block_meets_target = False
        best_block_avg_price = float("inf")
        best_block_hours = 0.0

        for start_index in range(len(ordered)):
            block: list[dict[str, str | float]] = []
            total_hours = 0.0
            weighted_price = 0.0
            previous_end = None

            for window in ordered[start_index:]:
                window_start = dt_util.parse_datetime(str(window["start"]))
                window_end = dt_util.parse_datetime(str(window["end"]))
                if window_start is None or window_end is None:
                    continue
                if previous_end is not None and window_start != previous_end:
                    break

                usable_hours = float(window["usable_hours"])
                if usable_hours <= 0:
                    continue

                take_hours = min(usable_hours, remaining_hours - total_hours) if remaining_hours > total_hours else 0.0
                if take_hours <= 0:
                    break

                block.append(
                    {
                        "start": str(window["start"]),
                        "end": str(window["end"]),
                        "price": float(window["price"]),
                        "usable_hours": round(take_hours, 3),
                    }
                )
                total_hours += take_hours
                weighted_price += float(window["price"]) * take_hours
                previous_end = window_end

                if total_hours >= remaining_hours:
                    break

            if not block or total_hours <= 0:
                continue

            meets_target = total_hours >= remaining_hours
            average_price = weighted_price / total_hours
            if (
                best_block == []
                or (meets_target and not best_block_meets_target)
                or (
                    meets_target == best_block_meets_target
                    and (
                        average_price < best_block_avg_price
                        or (
                            abs(average_price - best_block_avg_price) < 1e-9
                            and total_hours > best_block_hours
                        )
                    )
                )
            ):
                best_block = block
                best_block_meets_target = meets_target
                best_block_avg_price = average_price
                best_block_hours = total_hours

        return best_block

    def _overlap_hours(
        self,
        start_a: datetime,
        end_a: datetime,
        start_b: datetime,
        end_b: datetime | None,
    ) -> float:
        if end_b is None:
            return 0.0
        overlap_start = max(start_a, start_b)
        overlap_end = min(end_a, end_b)
        if overlap_end <= overlap_start:
            return 0.0
        return (overlap_end - overlap_start).total_seconds() / 3600


def _demand_profile_value_for_time(table: dict[str, float], hour_start: datetime) -> float | None:
    hour_start = dt_util.as_local(hour_start)
    weekday = hour_start.weekday()
    hour = hour_start.hour
    exact_value = _coerce_float(table.get(str(weekday * 24 + hour)))
    if exact_value is not None:
        return exact_value

    forecast_is_weekend = weekday >= 5
    similar_weekdays = [5, 6] if forecast_is_weekend else [0, 1, 2, 3, 4]
    similar_values = [
        value
        for similar_weekday in similar_weekdays
        if (value := _coerce_float(table.get(str(similar_weekday * 24 + hour)))) is not None
    ]
    if similar_values:
        return statistics.median(similar_values)

    same_hour_values = [
        value
        for any_weekday in range(7)
        if (value := _coerce_float(table.get(str(any_weekday * 24 + hour)))) is not None
    ]
    if same_hour_values:
        return statistics.median(same_hour_values)

    return None


def _serialize_mode_windows(windows: list[dict[str, str | datetime | float]]) -> list[dict[str, str | float]]:
    serialized: list[dict[str, str | float]] = []
    for window in windows:
        start = window.get("start")
        end = window.get("end")
        mode = window.get("mode")
        if start is None or end is None or mode is None:
            continue
        serialized_window: dict[str, str | float] = {
            "start": start.isoformat() if isinstance(start, datetime) else str(start),
            "end": end.isoformat() if isinstance(end, datetime) else str(end),
            "mode": str(mode),
        }
        if window.get("recheck_at") is not None:
            serialized_window["recheck_at"] = str(window["recheck_at"])
        if window.get("execute_until") is not None:
            serialized_window["execute_until"] = str(window["execute_until"])
        price = _coerce_float(window.get("price"))
        if price is not None:
            serialized_window["price"] = round(price, 6)
        if window.get("standby"):
            serialized_window["standby"] = True
        if window.get("reserve_followup"):
            serialized_window["reserve_followup"] = True
            if window.get("reserve_followup_date"):
                serialized_window["reserve_followup_date"] = window["reserve_followup_date"]
        if window.get("dynamic_reserve"):
            serialized_window["dynamic_reserve"] = True
            if "reserve_price_threshold" in window:
                serialized_window["reserve_price_threshold"] = window["reserve_price_threshold"]
        serialized.append(serialized_window)
    return serialized


def _mode_at_time(windows: list[dict[str, str | float]], at: datetime) -> str | None:
    for window in windows:
        start = _parse_datetime(window.get("start"))
        end = _parse_datetime(window.get("end"))
        if start is None or end is None:
            continue
        if start <= at < end:
            return str(window.get("mode", "accu_uit"))
    return None


def _parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _coerce_float(value: Any, default: float | None = None) -> float | None:
    if value in (None, STATE_UNKNOWN, STATE_UNAVAILABLE, ""):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default
