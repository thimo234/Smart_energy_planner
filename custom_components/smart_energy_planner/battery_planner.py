"""Battery planning helpers for Smart Energy Planner.

This module is intentionally small and independent so future battery planning
changes can be made without rewriting the large coordinator.py file.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, cast


BATTERY_MODE_OFF = "accu_uit"
BATTERY_MODE_GRID_CHARGE = "laden_van_net"
BATTERY_MODE_SOLAR_CHARGE = "laden_met_zonne_energie"
BATTERY_MODE_DISCHARGE = "ontladen"
BATTERY_MODE_EXPORT = "ontladen_naar_net"

CHARGE_MODES = {BATTERY_MODE_GRID_CHARGE, BATTERY_MODE_SOLAR_CHARGE}
DISCHARGE_MODES = {BATTERY_MODE_DISCHARGE, BATTERY_MODE_EXPORT}


def battery_mode_family(mode: str) -> str:
    """Return the broad mode family used for battery cycle summaries."""

    if mode in CHARGE_MODES:
        return "laden"
    if mode in DISCHARGE_MODES:
        return "ontladen"
    return BATTERY_MODE_OFF


def should_hold_full_battery_on_solar(
    *,
    mode: str,
    usable_energy_kwh: float,
    usable_capacity_kwh: float,
    tolerance_kwh: float = 0.01,
) -> bool:
    """Return true when a full battery should not be commanded to grid-charge.

    A full battery can stay in solar-charge mode so the inverter remains ready
    to accept PV passively, but it should not stay in grid-charge mode until the
    next discharge phase starts.
    """

    return (
        mode == BATTERY_MODE_GRID_CHARGE
        and usable_capacity_kwh > 0
        and usable_energy_kwh >= usable_capacity_kwh - max(0.0, tolerance_kwh)
    )


def normalize_full_battery_charge_mode(
    *,
    mode: str,
    usable_energy_kwh: float,
    usable_capacity_kwh: float,
) -> str:
    """Convert full-battery grid charge to solar hold mode."""

    if should_hold_full_battery_on_solar(
        mode=mode,
        usable_energy_kwh=usable_energy_kwh,
        usable_capacity_kwh=usable_capacity_kwh,
    ):
        return BATTERY_MODE_SOLAR_CHARGE
    return mode


def build_battery_cycle_windows(
    windows: list[dict[str, str | float]],
) -> list[dict[str, str | datetime | float]]:
    """Collapse adjacent mode windows into broader charge/discharge/idle cycles."""

    cycles: list[dict[str, str | datetime | float]] = []
    for window in sorted(windows, key=lambda item: str(item["start"])):
        start = _parse_datetime(window.get("start"))
        end = _parse_datetime(window.get("end"))
        if start is None or end is None:
            continue

        # Published commands omit usable_hours; their exact timestamps still
        # carry the duration, including through a daylight-saving transition.
        usable_hours = float(window.get("usable_hours", (end.timestamp() - start.timestamp()) / 3600))
        family = (BATTERY_MODE_OFF if window.get("standby")
                  else battery_mode_family(str(window.get("mode", BATTERY_MODE_OFF))))
        if cycles and cast(datetime, cycles[-1]["end"]) == start and str(cycles[-1]["family"]) == family:
            cycles[-1]["end"] = end
            cycles[-1]["usable_hours"] = round(
                float(cycles[-1].get("usable_hours", 0.0)) + usable_hours,
                3,
            )
            continue

        cycles.append(
            {
                "start": start,
                "end": end,
                "family": family,
                "usable_hours": round(usable_hours, 3),
            }
        )

    return cycles


def select_relevant_battery_cycle(
    *,
    cycle_windows: list[dict[str, str | datetime | float]],
    now: datetime,
) -> dict[str, str | datetime | float] | None:
    """Return the active or next non-idle battery cycle."""

    current_cycle = next(
        (
            cycle
            for cycle in cycle_windows
            if cast(datetime, cycle["start"]) <= now < cast(datetime, cycle["end"])
        ),
        None,
    )
    if current_cycle is not None and str(current_cycle["family"]) != BATTERY_MODE_OFF:
        return current_cycle

    next_relevant_cycle = next(
        (
            cycle
            for cycle in cycle_windows
            if cast(datetime, cycle["start"]) > now and str(cycle["family"]) != BATTERY_MODE_OFF
        ),
        None,
    )
    return next_relevant_cycle or current_cycle


def find_battery_cycle(
    *,
    cycle_windows: list[dict[str, str | datetime | float]],
    now: datetime,
    family: str,
) -> dict[str, str | datetime | float] | None:
    """Find the next cycle for a family."""

    return next(
        (
            cycle
            for cycle in cycle_windows
            if str(cycle["family"]) == family and cast(datetime, cycle["end"]) > now
        ),
        None,
    )


def find_next_idle_start(
    *,
    cycle_windows: list[dict[str, str | datetime | float]],
    now: datetime,
) -> datetime | None:
    """Return the next idle cycle start."""

    next_idle_cycle = next(
        (
            cycle
            for cycle in cycle_windows
            if str(cycle["family"]) == BATTERY_MODE_OFF and cast(datetime, cycle["start"]) > now
        ),
        None,
    )
    if next_idle_cycle is None:
        return None
    return cast(datetime, next_idle_cycle["start"])


def summarize_battery_cycles(
    *,
    full_planned_mode_windows: list[dict[str, str | float]],
    energy_balance_slots: list[dict[str, Any]],
    now: datetime,
) -> dict[str, str | float | None]:
    """Build the battery cycle summary exposed by sensors."""

    cycle_windows = build_battery_cycle_windows(full_planned_mode_windows)
    relevant_cycle = select_relevant_battery_cycle(cycle_windows=cycle_windows, now=now)
    next_charge_cycle = find_battery_cycle(cycle_windows=cycle_windows, now=now, family="laden")
    following_charge_cycle = next(
        (
            cycle
            for cycle in cycle_windows
            if str(cycle["family"]) == "laden"
            and next_charge_cycle is not None
            and cast(datetime, cycle["start"]) >= cast(datetime, next_charge_cycle["end"])
        ),
        None,
    )
    next_discharge_cycle = find_battery_cycle(cycle_windows=cycle_windows, now=now, family="ontladen")
    next_idle_start = find_next_idle_start(cycle_windows=cycle_windows, now=now)

    relevant_start = cast(datetime, relevant_cycle["start"]) if relevant_cycle is not None else None
    relevant_end = cast(datetime, relevant_cycle["end"]) if relevant_cycle is not None else None

    return {
        "current_relevant_battery_window_start": relevant_start.isoformat() if relevant_start else None,
        "current_relevant_battery_window_end": relevant_end.isoformat() if relevant_end else None,
        "current_relevant_battery_window_mode": str(relevant_cycle["family"]) if relevant_cycle is not None else None,
        "current_relevant_battery_window_expected_demand_kwh": (
            sum_slot_metric_in_window(
                slots=energy_balance_slots,
                start=relevant_start,
                end=relevant_end,
                metric_key="demand_kwh",
            )
            if relevant_start is not None and relevant_end is not None
            else 0.0
        ),
        "current_relevant_battery_window_expected_solar_kwh": (
            sum_slot_metric_in_window(
                slots=energy_balance_slots,
                start=relevant_start,
                end=relevant_end,
                metric_key="solar_kwh",
            )
            if relevant_start is not None and relevant_end is not None
            else 0.0
        ),
        "next_charge_window_start": (
            cast(datetime, next_charge_cycle["start"]).isoformat() if next_charge_cycle is not None else None
        ),
        "next_charge_window_end": (
            cast(datetime, next_charge_cycle["end"]).isoformat() if next_charge_cycle is not None else None
        ),
        "next_charge_window_hours": (
            round(float(next_charge_cycle.get("usable_hours", 0.0)), 3) if next_charge_cycle is not None else 0.0
        ),
        "following_charge_window_start": (
            cast(datetime, following_charge_cycle["start"]).isoformat() if following_charge_cycle is not None else None
        ),
        "following_charge_window_end": (
            cast(datetime, following_charge_cycle["end"]).isoformat() if following_charge_cycle is not None else None
        ),
        "following_charge_window_hours": (
            round(float(following_charge_cycle.get("usable_hours", 0.0)), 3)
            if following_charge_cycle is not None
            else 0.0
        ),
        "next_discharge_window_start": (
            cast(datetime, next_discharge_cycle["start"]).isoformat() if next_discharge_cycle is not None else None
        ),
        "next_discharge_window_end": (
            cast(datetime, next_discharge_cycle["end"]).isoformat() if next_discharge_cycle is not None else None
        ),
        "next_discharge_window_hours": (
            round(float(next_discharge_cycle.get("usable_hours", 0.0)), 3)
            if next_discharge_cycle is not None
            else 0.0
        ),
        "next_idle_window_start": next_idle_start.isoformat() if next_idle_start is not None else None,
    }


def sum_slot_metric_in_window(
    *,
    slots: list[dict[str, Any]],
    start: datetime,
    end: datetime,
    metric_key: str,
) -> float:
    """Sum a slot metric across an arbitrary time window."""

    total = 0.0
    for slot in slots:
        slot_start = cast(datetime, slot["start"])
        slot_end = cast(datetime, slot["end"])
        overlap_hours = _overlap_hours(slot_start, slot_end, start, end)
        if overlap_hours <= 0:
            continue
        slot_hours = max((slot_end - slot_start).total_seconds() / 3600, 0.0001)
        total += float(slot.get(metric_key, 0.0)) * (overlap_hours / slot_hours)
    return round(total, 3)


def _parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _overlap_hours(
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
