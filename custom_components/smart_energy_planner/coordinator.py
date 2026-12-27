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

from .battery_dispatch import dispatch, OFF, SUN, GRID, HOME, EXPORT, DRAW, ETA, STOP_GUARD
from .battery_forecast import (
    align_price_responsive_demand_to_cheap_hours,
    build_energy_balance_slots,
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
from .battery_margin import observed_partial_pv, home_remainder
from .battery_planner import normalize_full_battery_charge_mode, summarize_battery_cycles
from .const import (
    CONF_BATTERY_APX_CONTROL,
    CONF_BATTERY_SOLAR_EXPORT,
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
from .battery_optimizer import battery_direction, instant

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
_BATTERY_CYCLE_STATE_MAX_RESTORE_AGE = timedelta(minutes=30)
_LEGACY_DEMAND_KEYS = (
    "hourly_demand_table",
    "hourly_demand_observed_slots",
    "hourly_demand_adjustment_factor",
    "hourly_demand_last_value",
    "hourly_demand_last_hour_key",
    "hourly_demand_last_ts",
)
_BATTERY_NEAR_FULL_GRID_TOPUP_BLOCK_PERCENT = 5.0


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
        """Restore physical constraints, never replay a command."""
        def timestamp(value):
            return type(value) in (float, int) and 0 <= value < 253402300800

        self._reserve_refill = state.get('reserve_refill')
        # Restore age and ordering constraints, never a live SOC.
        baseline = state.get('soc_baseline')
        if baseline is not None:
            if (isinstance(baseline, (tuple, list)) and len(baseline) == 4
                    and isinstance(baseline[0], str) and baseline[0]
                    and type(baseline[1]) in (int, float) and 0 <= baseline[1] <= 100
                    and timestamp(baseline[2]) and timestamp(baseline[3])
                    and baseline[2] <= baseline[3] <= dt_util.now().timestamp()):
                self._soc_baseline = tuple(baseline)
                self._standby_revoked = state.get('standby_revoked', False) is not False
                step = state.get('soc_step')
                if type(step) in (float, int) and 0 < step <= 100:
                    self._soc_step = step
                elif step is not None:
                    self._standby_revoked = True
            else:
                self._invalid_energy = True

        modes = (HOME, EXPORT, GRID, SUN)
        last = state.get('last_direction')
        valid_stop = (isinstance(last, (tuple, list)) and len(last) == 2 and timestamp(last[1])
                      and (last[0] in modes or (last[0] == OFF and last[1] == 0)))
        if valid_stop:
            self._last_direction = tuple(last)
        elif last is not None:
            self._invalid_energy = True
        intervals = state.get('released_intervals')
        if isinstance(intervals, (tuple, list)):
            self._released_intervals = [
                tuple(row) for row in intervals
                if isinstance(row, (tuple, list)) and len(row) == 3 and row[2] in modes
                and timestamp(row[0]) and timestamp(row[1]) and row[0] < row[1]
            ]
            if len(intervals) != len(self._released_intervals):
                self._invalid_energy = True
        elif 'released_intervals' in state:
            self._invalid_energy = True
        # Older snapshots can contain obsolete start flags. Only actual
        # command intervals, energy exposure and direction affect dispatch.
        ledger = state.get('dispatch_energy')
        if ledger is not None:
            if (isinstance(ledger, (tuple, list)) and len(ledger) == 5
                    and timestamp(ledger[0]) and ledger[0] <= dt_util.now().timestamp()
                    and all(type(v) in (float, int) and isfinite(v) and v >= 0 for v in ledger[1:])
                    and min(ledger[3:]) > 0):
                self._dispatch_energy = tuple(ledger)
                if not valid_stop or last[1] > ledger[0] or intervals is None:
                    self._invalid_energy = True
            else:
                self._invalid_energy = True
        if state.get('invalid_energy'):
            self._invalid_energy = True
        self._legacy_stop = ledger is None and valid_stop and last[0] != OFF
        # Only a recorded numeric transition can qualify the exact live report
        # after reload. A baseline by itself establishes age, not a sample.
        sample = state.get('soc_sample_at')
        if (timestamp(sample) and not getattr(self, '_invalid_energy', False)
                and baseline and sample == baseline[2] and ledger and baseline[3] <= ledger[0]):
            self._pending_soc_sample = sample

    def _restore_recent_battery_cycle_state(self) -> None:
        runtime_state = self.hass.data.get(RUNTIME_STATE, {}).get(self.planner_entry.entry_id, {})
        self._battery_grid_charge_price = _coerce_float(runtime_state.get("battery_grid_charge_price"))
        self._battery_margin_state = runtime_state.get("battery_margin_state")
        cycle_state = runtime_state.get(_BATTERY_CYCLE_STATE_KEY)
        if not isinstance(cycle_state, dict):
            return

        self._restore_dispatch_guard(cycle_state)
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
        runtime_state[_BATTERY_CYCLE_STATE_KEY] = {
            **self._dispatch_snapshot(),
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

    def _dispatch_snapshot(self):
        seen = getattr(self, '_soc_seen', None)
        return {
            'reserve_refill': getattr(self, '_reserve_refill', None),
            'soc_sample_at': seen[3].timestamp() if seen and seen[3] else None,
            'last_direction': getattr(self, '_last_direction', None),
            'released_intervals': getattr(self, '_released_intervals', ()),
            'dispatch_energy': getattr(self, '_dispatch_energy', None),
            'invalid_energy': getattr(self, '_invalid_energy', False),
            'soc_baseline': getattr(self, '_soc_baseline', None),
            'standby_revoked': getattr(self, '_standby_revoked', False),
            'soc_step': getattr(self, '_soc_step', None),
        }

    async def _async_update_data(self) -> PlannerResult:
        previous = getattr(self, '_partial_pv_stock', None)
        previous_receipts = getattr(self, '_window_receipts', None)
        result = await self._async_refresh_plan()
        if result.status in ('waiting_for_battery_soc', 'waiting_for_demand_forecast', 'waiting_for_solar_forecast',
                             'planner_runtime_error'):
            # Early idle publications bypass the normal measured-SOC save.
            # Withdraw future commands, retaining elapsed debits and proven lots.
            updates = {}
            if (getattr(result, 'planner_kind', None) == PLANNER_KIND_BATTERY
                    and (getattr(self, '_released_intervals', ())
                         or getattr(self, '_last_direction', (OFF, 0.))[0] != OFF
                         or (result.status == 'waiting_for_battery_soc' and getattr(self, '_soc_baseline', None)))):
                self._settle_dispatch(dt_util.now().timestamp())
                updates.update(self._dispatch_snapshot())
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
                          floor, limits, discharge, continuing, *, retained_draw=0.):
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
        draw = max(limits[1], discharge / ETA, retained_draw)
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

    def _isolation_config(self) -> tuple[str, float] | None:
        entity = self._config.get('battery_isolated_sensor')
        loss = self._config.get('battery_standby_loss_w')
        if (not isinstance(entity, str) or not entity.startswith('binary_sensor.')
                or isinstance(loss, bool) or not isinstance(loss, (int, float))
                or not isfinite(loss) or loss <= 0):
            return None
        return entity, loss

    def _settle_dispatch(self, t, continuing=OFF):
        """Debit elapsed commands and their possible run-on once, even after reload.

        Use separate kWh bounds: an unconfirmed charge cannot fund discharge
        and an unconfirmed discharge cannot make room for a charge.
        """
        last, stopped = getattr(self, '_last_direction', (OFF, 0.))
        baseline = getattr(self, '_soc_baseline', None)
        observed = baseline[2] if baseline else 0.
        # Pre-ledger snapshots only give a stop time. Bound that exposure
        # from the observation, not from a guessed inverter start time.
        energy = getattr(self, '_dispatch_energy', None)
        if energy is None:
            # Legacy plans lack a saved power bound. Apply configured limits
            # before debiting their releases, including on a pending refresh.
            config = self._config
            dc = battery_control_limits(config) or (6., 6.)
            charge = float(config.get(CONF_BATTERY_MAX_CHARGE_KW, DEFAULT_BATTERY_MAX_CHARGE_KW))
            discharge = float(config.get(CONF_BATTERY_MAX_DISCHARGE_KW, DEFAULT_BATTERY_MAX_DISCHARGE_KW))
            energy = (observed, 0., 0., max(6., dc[0], charge), max(6., dc[1], discharge / ETA))
        cursor, filled, drawn, fill_kw, draw_kw = energy
        if cursor > t:
            self._invalid_energy = True
        cursor = max(cursor, observed)
        intervals: list[tuple[float, float, str]] = list(getattr(self, '_released_intervals', ()))
        if last != OFF:
            intervals.append((cursor, stopped, last))
            if getattr(self, '_legacy_stop', False):
                # The last stop hides any earlier opposite run. Its reversal
                # pause (including run-on) had to finish by this stop. Merge
                # this worst case with any known intervals, not on top of them.
                intervals.append((cursor, stopped - STOP_GUARD, GRID if last in DRAW else HOME))
                self._legacy_stop = False
        # Adjacent price windows and a replan during a stop tail overlap.
        # Merge independently by direction to avoid counting seconds twice.
        through = {True: cursor, False: cursor}
        for begin, end, mode in sorted(intervals):
            if begin > t:
                continue
            if min(t, end) > stopped:
                last, stopped = mode, min(t, end)
            home = mode in DRAW
            until = min(t, end + STOP_GUARD)
            seconds = max(0., until - max(begin, through[home]))
            through[home] = max(through[home], until)
            if home:
                drawn += seconds * draw_kw / 3600
            else:
                filled += seconds * fill_kw / 3600
        if continuing != OFF:
            last, stopped = continuing, t
        self._last_direction = last, stopped
        self._released_intervals = ()
        self._dispatch_energy = t, filled, drawn, fill_kw, draw_kw

    def _standby_dispatch(self, windows, reason, now, sample, soc, step, capacity, floor, limits):
        """Bound the selected plan by energy, never by a start or acknowledgement."""
        seen = getattr(self, '_soc_seen', None)
        mode = windows[0]['mode'] if windows else OFF
        if (mode not in (HOME, GRID, SUN) or reason not in ('waiting_for_battery_soc', 'forecast_cost')
                or not limits or not seen or seen[1] != soc or getattr(self, '_invalid_energy', False)):
            return reason
        t = now.timestamp()
        age = t - seen[2].timestamp()
        if age < 0:
            return reason
        # APX regulates power. A selected run ends at the planned boundary
        # or a reported SOC limit, not after an estimated time at full power.
        within_limit = soc * capacity > floor * 100 if mode == HOME else soc < 100
        if (within_limit and windows[0].get('end')
                and self._config.get(CONF_BATTERY_APX_CONTROL) is True):
            # Clear any later releases before authorizing only this run.
            self._hold_for_stop(windows)
            return self._release_run(windows, mode, now, 960., reason)
        if reason != 'waiting_for_battery_soc' or (sample and t - sample.timestamp() < 1800):
            return reason
        home = mode == HOME
        _, filled, drawn, fill_kw, draw_kw = self._dispatch_energy
        rate = draw_kw if home else fill_kw
        margin = capacity * max(1., abs(step or 0.)) / 100
        if home and self._config.get('battery_isolated_sensor'):
            isolation = self._isolation_config()
            if not isolation or not 1800 <= age <= 86400:
                return reason
            entity, loss = isolation
            times = self._isolation_times(entity, seen[2].timestamp(), t)
            if times:
                since, reported = times
                self._isolation_bound = (seen[:3], entity, since.timestamp(), reported.timestamp())
            proof = getattr(self, '_isolation_bound', None)
            if not proof or proof[:2] != (seen[:3], entity):
                return reason
            # Time outside the certified interval is uncertain at full draw.
            _, _, start, end = proof
            margin += loss * (end - start) / 3600000
            drawn = max(drawn, rate * (age - (end - start)) / 3600)
        else:
            if (capacity != 10 or floor not in (2, 6) or not 20 <= soc <= 100
                    or self._config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT) != 20
                    or (home and (limits[1] != 6 or age > 86400))):
                return reason
            # Standby loss and possible run-on before the first observation.
            margin += capacity / 100 + rate * STOP_GUARD / 3600
        energy = (capacity * soc / 100 - floor - drawn if home
                  else capacity * (100 - soc) / 100 - filled)
        seconds = (energy - margin) * 3600 / rate - STOP_GUARD
        if seconds < 1e-6:
            if home and not self._config.get('battery_isolated_sensor'):
                return 'battery_home_energy_uncertain'
            return reason
        return self._release_run(windows, mode, now, seconds, reason)

    @staticmethod
    def _release_run(windows, mode, now, seconds, reason):
        """Keep the rolling expiry even if no further plan arrives."""
        t = now.timestamp()
        deadline = t + min(960., seconds)
        end = t
        for window in windows:
            if window['mode'] != mode or datetime.fromisoformat(window['start']).timestamp() != end:
                break
            end = datetime.fromisoformat(window['end']).timestamp()
            window['execute_until'] = datetime.fromtimestamp(min(end, deadline), now.tzinfo).isoformat()
            if end >= deadline:
                break
        return 'forecast_cost' if end > t else reason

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
        return ['waiting_for_battery_soc']

    def _dispatch_limits(self, t, limits):
        """Keep the old power bound while the prior command can still run."""
        if not limits or t >= self._last_direction[1] + STOP_GUARD:
            return limits
        fill_kw, draw_kw = self._dispatch_energy[3:]
        return max(fill_kw, limits[0]), max(draw_kw, limits[1])

    def _standby_start(self, windows, reason, now, sample, soc, step, capacity, floor,
                       limits, discharge, continuing, charge=0., *, settled=False):
        """Account the old plan and prevent a reversal during physical run-on."""
        t = now.timestamp()
        if not settled:
            self._settle_dispatch(t, continuing)
        if not limits and getattr(self, '_soc_seen', None):
            # A control gap ends sample eligibility, not the age of the SOC.
            self._soc_seen = (*self._soc_seen[:3], None)
        last, stopped = self._last_direction
        if continuing in DRAW and soc is not None and soc * capacity <= floor * 100:
            return self._hold_for_stop(windows)
        if limits and reason in ('forecast_cost', 'waiting_for_battery_soc'):
            fill_kw, draw_kw = self._dispatch_limits(t, limits)
            self._dispatch_energy = (*self._dispatch_energy[:3], max(fill_kw, charge),
                                     max(draw_kw, discharge / ETA))
        result = self._standby_dispatch(windows, reason, now, sample, soc, step, capacity, floor, limits)
        intervals = []
        for w in windows:
            if w['execute_until'] == w['start'] or w['mode'] == OFF:
                continue
            begin = datetime.fromisoformat(w['start']).timestamp()
            end = datetime.fromisoformat(w['execute_until']).timestamp()
            if last != OFF and (last in DRAW) != (w['mode'] in DRAW) and begin < stopped + STOP_GUARD:
                return self._hold_for_stop(windows)
            intervals.append((begin, end, w['mode']))
        self._released_intervals = intervals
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

    def revoke_standby_soc(self, entity, state):
        """A changed reading can precede both the next replan and telemetry loss."""
        baseline = getattr(self, '_soc_baseline', None)
        if (not baseline or baseline[0] != entity or state is None
                or state.state in (STATE_UNKNOWN, STATE_UNAVAILABLE, '')
                or _coerce_float(state.state) == baseline[1]):
            return
        self._standby_revoked = True
        runtime = self.hass.data.get(RUNTIME_STATE, {}).get(self.planner_entry.entry_id, {})
        if _BATTERY_CYCLE_STATE_KEY in runtime:
            runtime[_BATTERY_CYCLE_STATE_KEY]['standby_revoked'] = True

    def standby_soc(self, entity, state, now):
        """Use a known APX level only for a missing reading, never a bad one."""
        if state is not None and (state.state not in (STATE_UNKNOWN, STATE_UNAVAILABLE, '')
                                  or state.attributes.get('restored')):
            return None
        baseline = getattr(self, '_soc_baseline', None)
        if (not entity or not baseline or baseline[0] != entity or baseline[3] > now.timestamp()
                or getattr(self, '_standby_revoked', False)
                or getattr(self, '_invalid_energy', False)):
            return None
        config = self._config
        if config.get(CONF_BATTERY_APX_CONTROL) is True and battery_control_limits(config):
            return baseline[1]
        return None

    def _planning_soc(self, entity, state, now):
        percent = self.standby_soc(entity, state, now)
        if percent is not None:
            # Preserve the observation time and ledger across gaps and reloads.
            # No permission to spend energy from an assumed charge.
            changed = datetime.fromtimestamp(self._soc_baseline[2], now.tzinfo)
            self._soc_seen = (entity, percent, changed, None)
            self._pending_soc_sample = None
            return percent, None
        percent = _coerce_float(state.state if state else None)
        if percent is None or not 0 <= percent <= 100:
            percent = None
        sample = self._soc_observation(entity, percent, getattr(state, 'last_changed', None),
                                       bool(state and state.attributes.get('restored')), now)
        if self._soc_seen is not None:
            self._soc_step = window_receipts.soc_step_percent(state.state, state.attributes)
        return percent, sample

    def _soc_observation(self, entity, percent, changed, restored, now):
        """Retain the age and cumulative exposure of an unchanged SOC."""
        prior = getattr(self, '_soc_seen', None)
        pending = getattr(self, '_pending_soc_sample', None)
        self._pending_soc_sample = None
        if (type(percent) not in (int, float) or not 0 <= percent <= 100 or restored
                or not isinstance(changed, datetime) or changed.tzinfo is None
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
                self._soc_seen = None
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
                self._invalid_energy = False
        elif not prior:
            # A gap invalidates the sample, not the age of an unchanged SOC.
            if baseline and baseline[:2] == (entity, percent):
                changed = datetime.fromtimestamp(baseline[2], changed.tzinfo)
                if pending == baseline[2] and stamp == baseline[3]:
                    sample = changed
        if baseline and baseline[:3] != (entity, percent, changed.timestamp()):
            if hasattr(self, '_dispatch_energy'):
                _, _, _, fill_kw, draw_kw = self._dispatch_energy
                self._dispatch_energy = changed.timestamp(), 0., 0., fill_kw, draw_kw
        if not baseline or baseline[0] != entity or stamp > baseline[3]:
            self._standby_revoked = False
        self._soc_baseline = (entity, percent, changed.timestamp(), stamp)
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
            battery_soc_percent, window_sample = self._planning_soc(
                battery_soc_sensor, battery_soc_state, now,
            )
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
                **({'window_sample_at': window_sample, 'window_soc_step': getattr(self, '_soc_step', None)}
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


    @property
    def _cycle_export_enabled(self) -> bool:
        """Evaluate recharge after feasible surplus export, still energy-gated."""
        return bool(getattr(self, "_isolated_cycle_preview", False)
                    or getattr(self, "_cycle_export_planning", False))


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
        elif window_sample_at is not None:
            # After reload, use only a still-active release as the continuity
            # hint. Dispatch must select and bound the new command itself.
            t = now.timestamp()
            continuing = next((mode for begin, end, mode in getattr(self, '_released_intervals', ())
                               if begin <= t < end), OFF)
        dc_limits = battery_control_limits(self._config)
        self._settle_dispatch(now.timestamp(), continuing)
        effective_limits = self._dispatch_limits(now.timestamp(), dc_limits)
        protected_percent = battery_no_charge_min_soc_percent
        reserve = {}
        full_planned_mode_windows, engine_reason = dispatch(
            energy_balance_slots, now, battery_total_energy_kwh if battery_soc_percent is not None else None,
            battery_capacity, battery_capacity * battery_no_charge_min_soc_percent / 100,
            max_charge, max_discharge, battery_min_profit, continuing=continuing, reference=reference,
            sample_at=window_sample_at, soc_step=window_soc_step, dc_limits=effective_limits,
            exposure=self._dispatch_energy[1:3], last_direction=self._last_direction,
            minimum=battery_capacity * battery_min_soc_percent / 100,
            receipt=getattr(self, '_reserve_refill', None), reserve=reserve,
            solar_export=(self._config.get(CONF_BATTERY_SOLAR_EXPORT) is True
                          and self._config.get(CONF_BATTERY_APX_CONTROL) is True
                          and bool(self._config_entity_id(CONF_EXPORT_PRICE_SENSOR))
                          and not getattr(self, '_invalid_energy', False)),
        ) if battery_enabled else ([], 'not_applicable')
        if reserve:
            battery_no_charge_min_soc_percent = max(
                battery_min_soc_percent, (reserve['floor'] - reserve['amount']) * 100 / battery_capacity)
        engine_reason = self._extend_discharge(
            full_planned_mode_windows, engine_reason, now, window_sample_at, battery_soc_percent,
            window_soc_step, battery_capacity, battery_capacity * battery_no_charge_min_soc_percent / 100,
            dc_limits, max_discharge, continuing, retained_draw=effective_limits[1] if effective_limits else 0.,
        )
        engine_reason = self._standby_start(
            full_planned_mode_windows, engine_reason, now, window_sample_at, battery_soc_percent,
            window_soc_step, battery_capacity, battery_capacity * battery_no_charge_min_soc_percent / 100,
            dc_limits, max_discharge, continuing, max_charge, settled=True,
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
        if diagnostics and not waiting and engine_reason != 'waiting_for_battery_stop':
            source_errors = [*source_errors, engine_reason]
        planned_current_mode = OFF
        if full_planned_mode_windows:
            first = full_planned_mode_windows[0]
            if first['execute_until'] != first['start']:
                planned_current_mode = first['mode']
        if reserve and planned_current_mode == HOME:
            self._reserve_refill = reserve
            no_charge_reserve_kwh = max(0., no_charge_reserve_kwh - reserve['amount'])
        else:
            battery_no_charge_min_soc_percent = protected_percent
            if battery_soc_percent is not None and battery_soc_percent >= protected_percent:
                self._reserve_refill = None
        self._charge_session_started = planned_current_mode in (SUN, GRID)
        self._discharge_session_started = planned_current_mode in DRAW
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


    def _hold_window_commands(self, previous, now):
        self._window_receipts = window_receipts.hold(previous, now, self._window_reserve_kwh())
        self._publish_window_commands(now, [])

    def _window_reserve_kwh(self):
        config = self._config if hasattr(getattr(self, 'config_entry', None), 'data') else {}
        capacity = float(config.get(CONF_BATTERY_CAPACITY_KWH, DEFAULT_BATTERY_CAPACITY_KWH))
        minimum = float(config.get(CONF_BATTERY_MIN_SOC_PERCENT, DEFAULT_BATTERY_MIN_SOC_PERCENT))
        reserve = float(config.get(CONF_BATTERY_NO_CHARGE_MIN_SOC_PERCENT, minimum))
        return capacity * max(minimum, min(100., reserve)) / 100.


    def _publish_window_commands(self, now, windows, actions=(), max_draw=DEFAULT_BATTERY_MAX_DISCHARGE_KW):
        self._window_receipts = window_receipts.publish(
            getattr(self, '_window_receipts', None), now, windows, actions, max_draw)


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
