"""Battery planning helpers for Smart Energy Planner.

This module is intentionally small and independent so future battery planning
changes can be made without rewriting the large coordinator.py file.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, cast

from .battery_optimizer import MIN_BATTERY_PAUSE


BATTERY_MODE_OFF = "accu_uit"
BATTERY_MODE_GRID_CHARGE = "laden_van_net"
BATTERY_MODE_SOLAR_CHARGE = "laden_met_zonne_energie"
BATTERY_MODE_DISCHARGE = "ontladen"
BATTERY_MODE_EXPORT = "ontladen_naar_net"

CHARGE_MODES = {BATTERY_MODE_GRID_CHARGE, BATTERY_MODE_SOLAR_CHARGE}
DISCHARGE_MODES = {BATTERY_MODE_DISCHARGE, BATTERY_MODE_EXPORT}


def reserve_without_charge_opportunity(
    *,
    slots: list[dict[str, Any]],
    charge_windows: list[dict[str, Any]],
    after: datetime,
    reserve_kwh: float,
) -> float:
    """Keep the configured reserve through partial cycles.

    A selected top-up is not a promise to replenish released reserve. Historical
    full-cycle rules released it on *any* charge window; partial cycles must not.
    """
    return max(0.0, reserve_kwh)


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


def normalize_full_battery_mode_windows(
    *,
    windows: list[dict[str, str | float]],
    usable_energy_kwh: float,
    usable_capacity_kwh: float,
) -> list[dict[str, str | float]]:
    """Convert grid-charge mode windows to solar hold mode when the battery is full."""

    normalized_windows: list[dict[str, str | float]] = []
    for window in windows:
        normalized = dict(window)
        normalized["mode"] = normalize_full_battery_charge_mode(
            mode=str(window.get("mode", BATTERY_MODE_OFF)),
            usable_energy_kwh=usable_energy_kwh,
            usable_capacity_kwh=usable_capacity_kwh,
        )
        normalized_windows.append(normalized)
    return normalized_windows


def collapse_short_off_mode_windows(
    windows: list[dict[str, str | float]],
    *,
    max_duration: timedelta = timedelta(minutes=30),
) -> list[dict[str, str | float]]:
    """Fold tiny off gaps into the adjacent active battery mode.

    Replanning often creates a short idle sliver just before an upcoming active
    window.  The next refresh usually removes it anyway, so prefer the adjacent
    active mode immediately when the off period is small enough.
    """

    if not windows:
        return []

    collapsed: list[dict[str, str | float]] = []
    ordered_windows = sorted(windows, key=lambda item: str(item.get("start", "")))
    for index, window in enumerate(ordered_windows):
        if collapsed:
            previous = collapsed[-1]
            previous_end = _parse_datetime(previous.get("end"))
            current_start = _parse_datetime(window.get("start"))
            if previous_end is not None and current_start is not None and previous_end < current_start:
                gap_duration = current_start - previous_end
                previous_mode = _neighbor_active_mode(collapsed, len(collapsed) - 1)
                next_mode = _neighbor_active_mode(ordered_windows, index)
                replacement_mode = next_mode or previous_mode
                if gap_duration <= max_duration and replacement_mode is not None:
                    collapsed.append(
                        {
                            "start": previous_end.isoformat(),
                            "end": current_start.isoformat(),
                            "mode": replacement_mode,
                            "price": window.get("price", previous.get("price", 0.0)),
                            "usable_hours": round(gap_duration.total_seconds() / 3600, 3),
                        }
                    )

        collapsed_window = dict(window)
        mode = str(collapsed_window.get("mode", BATTERY_MODE_OFF))
        start = _parse_datetime(collapsed_window.get("start"))
        end = _parse_datetime(collapsed_window.get("end"))

        if mode == BATTERY_MODE_OFF and start is not None and end is not None and end > start:
            duration = end - start
            if duration <= max_duration:
                previous_mode = _neighbor_active_mode(ordered_windows, index - 1)
                next_mode = _neighbor_active_mode(ordered_windows, index + 1)
                replacement_mode = next_mode or previous_mode
                if replacement_mode is not None:
                    collapsed_window["mode"] = replacement_mode

        collapsed.append(collapsed_window)

    return merge_windows(collapsed, same_mode_only=True, pick_max_price=True)


def clamp_charge_safety_margin(value: Any, *, default: float = 0.0) -> float:
    """Convert a percentage safety margin to a 0.0-0.5 multiplier."""

    try:
        margin_percent = float(value)
    except (TypeError, ValueError):
        margin_percent = default
    return max(0.0, min(0.5, margin_percent / 100.0))


def calculate_next_battery_peak_price(
    slots: list[dict[str, Any]],
    after: datetime,
    *,
    price_key: str = "price",
) -> float | None:
    """Return the next local peak price after a charge candidate."""

    trailing_slots = [slot for slot in slots if slot["start"] >= after]
    if len(trailing_slots) < 2:
        return None

    prices = [float(slot[price_key]) for slot in trailing_slots]
    index = 0
    while index + 1 < len(prices) and prices[index + 1] <= prices[index]:
        index += 1

    peak_max = prices[index]
    while index + 1 < len(prices) and prices[index + 1] >= prices[index]:
        index += 1
        peak_max = max(peak_max, prices[index])

    return peak_max


def build_charge_window_lookup(
    windows: list[dict[str, str | float]],
    *,
    max_charge_kw: float,
    trim_to_charge_amount: bool = False,
) -> dict[datetime, dict[str, float | datetime]]:
    """Index planned charge windows by parsed start time."""

    lookup: dict[datetime, dict[str, float | datetime]] = {}
    for window in windows:
        parsed_start = _parse_datetime(window.get("start"))
        parsed_end = _parse_datetime(window.get("end"))
        if parsed_start is None or parsed_end is None:
            continue
        usable_hours = float(window.get("usable_hours", 0.0))
        charge_kwh = float(window.get("charge_kwh", usable_hours * max_charge_kw))
        if trim_to_charge_amount and max_charge_kw > 0 and 0 < charge_kwh < usable_hours * max_charge_kw:
            usable_hours = charge_kwh / max_charge_kw
            parsed_end = parsed_start + timedelta(hours=usable_hours)
        # A near-full battery can round a tiny top-up to zero duration.
        # The simulator advances to the first slot at or beyond this end.
        if parsed_end <= parsed_start:
            continue
        lookup[parsed_start] = {
            "end": parsed_end,
            "usable_hours": round(usable_hours, 6),
            "charge_kwh": round(max(0.0, charge_kwh), 6),
        }
    return lookup


def select_contiguous_productive_solar_slot_starts(
    *,
    slots: list[dict[str, Any]],
    max_charge_kw: float,
    minimum_slots: int,
) -> set[datetime]:
    """Return solar slot starts that belong to productive contiguous runs."""

    if minimum_slots <= 1:
        return {
            cast(datetime, slot["start"])
            for slot in slots
            if min(max_charge_kw * float(slot["hours"]), max(0.0, float(slot["net_solar_kwh"]))) > 0
        }

    productive_starts: set[datetime] = set()
    current_run: list[dict[str, Any]] = []
    previous_end: datetime | None = None

    for slot in slots:
        charge_potential_kwh = min(
            max_charge_kw * float(slot["hours"]),
            max(0.0, float(slot["net_solar_kwh"])),
        )
        slot_start = cast(datetime, slot["start"])
        slot_end = cast(datetime, slot["end"])
        if charge_potential_kwh <= 0:
            if len(current_run) >= minimum_slots:
                productive_starts.update(cast(datetime, run_slot["start"]) for run_slot in current_run)
            current_run = []
            previous_end = None
            continue

        if previous_end is not None and slot_start != previous_end:
            if len(current_run) >= minimum_slots:
                productive_starts.update(cast(datetime, run_slot["start"]) for run_slot in current_run)
            current_run = []

        current_run.append(slot)
        previous_end = slot_end

    if len(current_run) >= minimum_slots:
        productive_starts.update(cast(datetime, run_slot["start"]) for run_slot in current_run)

    return productive_starts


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


def build_battery_mode_schedule(
    *,
    planning_start: datetime,
    full_planned_mode_windows: list[dict[str, str | float]],
) -> list[dict[str, str]]:
    """Build a de-duplicated battery mode transition schedule."""

    schedule = [{"at": planning_start.isoformat(), "mode": BATTERY_MODE_OFF}]
    schedule.extend(
        {"at": str(window["start"]), "mode": str(window.get("mode", BATTERY_MODE_OFF))}
        for window in full_planned_mode_windows
    )

    deduped_schedule: list[dict[str, str]] = []
    for item in sorted(schedule, key=lambda entry: entry["at"]):
        if deduped_schedule and deduped_schedule[-1]["at"] == item["at"]:
            deduped_schedule[-1] = item
            continue
        if deduped_schedule and deduped_schedule[-1]["mode"] == item["mode"]:
            continue
        deduped_schedule.append(item)
    return deduped_schedule


PRICE_CONTINUITY_BAND = 0.020  # EUR/kWh, inclusive across the entire eligible group.
EARLIER_HOME_PRICE_BAND = 0.015  # EUR/kWh, strict preference for earlier consumption.


def _short_restarts(run: list[dict[str, Any]], amounts: dict[datetime, float]) -> set[datetime]:
    """Starts which would be suppressed by the actual off-time guard."""
    previous_end = None
    invalid = set()
    for slot in run:
        start = slot['start']
        amount = amounts.get(start, 0.)
        if amount <= 1e-9:
            continue
        if previous_end is not None and timedelta(0) < start - previous_end < MIN_BATTERY_PAUSE:
            invalid.add(start)
        duration = slot['end'] - start
        previous_end = start + duration * min(1., amount / float(slot['capacity_kwh']))
    return invalid


def bundle_slot_allocations(
    candidates: list[dict[str, Any]], allocations: dict[datetime, float],
) -> dict[datetime, float]:
    """Redistribute an unchanged energy budget over eligible same-direction slots.

    Callers supply only executable, economically eligible candidates, with
    ``price`` and ``capacity_kwh`` at the command's actual power. Missing or
    zero-capacity slots are hard boundaries, never invented availability.
    First compact chronological runs with a TOTAL spread of at most 2 cents; then move
    later energy into strictly sub-15-minute internal idle gaps. A gap is only
    closed when the following block funds all of it. No leading/trailing idle
    time is activated and no energy is added. Callers must recheck cycle-level
    economics after charging changes (per-slot eligibility is not sufficient).
    """
    result = dict(allocations)
    runs: list[list[dict[str, Any]]] = []
    for candidate in sorted(candidates, key=lambda item: item['start']):
        if (float(candidate['capacity_kwh']) <= 1e-9
                or not candidate.get('price_known', True)):
            continue
        if not runs or runs[-1][-1]['end'] != candidate['start']:
            runs.append([])
        runs[-1].append(candidate)

    for run in runs:
        bands: list[list[dict[str, Any]]] = []
        for candidate in run:
            price = float(candidate['price'])
            if (not bands or max(price, *(float(s['price']) for s in bands[-1]))
                    - min(price, *(float(s['price']) for s in bands[-1]))
                    > PRICE_CONTINUITY_BAND + 1e-9):
                bands.append([])
            bands[-1].append(candidate)
        for band in bands:
            remaining = sum(result.get(s['start'], 0.) for s in band)
            for s in band:
                take = min(float(s['capacity_kwh']), remaining)
                result[s['start']] = take
                remaining -= take

        for i, left in enumerate(run[:-1]):
            amount = result.get(left['start'], 0.)
            capacity = float(left['capacity_kwh'])
            if amount <= 1e-9:
                continue
            # Find the next active slot after this block's idle tail.
            j = i + 1
            while j < len(run) and result.get(run[j]['start'], 0.) <= 1e-9:
                j += 1
            if j == len(run):
                continue
            active_end = left['start'] + (left['end'] - left['start']) * min(1., amount / capacity)
            gap = run[j]['start'] - active_end
            if not timedelta(0) < gap < timedelta(minutes=15):
                continue
            needed = capacity - amount + sum(float(s['capacity_kwh']) for s in run[i+1:j])
            # Only borrow from the adjoining right block, never across another
            # idle interval or opposite/ineligible direction.
            donors = []
            for s in run[j:]:
                available = result.get(s['start'], 0.)
                if available <= 1e-9:
                    break
                donors.append(s)
                if available < float(s['capacity_kwh']) - 1e-9:
                    break
            available = sum(result.get(s['start'], 0.) for s in donors)
            # Planner budgets are rounded to six decimal places. A one-micro-
            # kWh remainder belongs at the block's end, never as added energy.
            if available + 1e-6 < needed:
                continue
            transfer = min(needed, available)
            remaining = transfer
            for s in run[i:j]:
                take = min(float(s['capacity_kwh']) - result.get(s['start'], 0.), remaining)
                result[s['start']] = result.get(s['start'], 0.) + take
                remaining -= take
            for s in reversed(donors):
                take = min(transfer, result.get(s['start'], 0.))
                result[s['start']] -= take
                transfer -= take

        # Pulling one band forward can split a continuous command at the
        # next band. Never budget energy that the restart guard would drop.
        if len(bands) > 1 and _short_restarts(run, result) - _short_restarts(run, allocations):
            for slot in run:
                result[slot['start']] = allocations.get(slot['start'], 0.)
    return {start: amount for start, amount in result.items() if amount > 1e-9}


def order_discharge_price_bands(slots: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Prefer earlier consumption less than 1.5 cents below each remaining peak.

    Anchor each band to its highest price, not to its previous member: a
    sequence of small steps must not bridge a materially larger price gap.
    """
    remaining = sorted(slots, key=lambda item: -float(item["price"]))
    ordered = []
    while remaining:
        floor = float(remaining[0]["price"]) - EARLIER_HOME_PRICE_BAND
        boundary = next((i for i, item in enumerate(remaining[1:], start=1)
                         if float(item["price"]) <= floor + 1e-9), len(remaining))
        ordered.extend(sorted(remaining[:boundary], key=lambda item: item["start"]))
        remaining = remaining[boundary:]
    return ordered


def continuous_home_draw(slots, budget, max_discharge_kw):
    """Best uninterrupted use of a fixed metered purchase, before timing checks.

    Compare only runs spending the same stock, so gross avoided imports rank
    them equally to net savings. The optimizer still checks the full commands.
    """
    best, best_value = {}, 0.
    for first, slot in enumerate(slots):
        cursor = slot['start']
        remaining, value, draw = budget, 0., {}
        for i in range(first, len(slots)):
            row = slots[i]
            amount = min(remaining, max_discharge_kw * row['hours'], -row['net_solar_kwh'])
            if (row['start'] != cursor or amount <= 0. or not row.get('price_known', True)
                    or row['import_price'] <= 0.):
                break
            draw[cursor] = round(amount, 6)
            value += amount * row['import_price']
            cursor = row['end']
            remaining -= amount
            if remaining <= 1e-9:
                if value > best_value + 1e-9:
                    best, best_value = draw, value
                break
    return best


def plan_segment_discharge_kwh(
    *,
    slots: list[dict[str, Any]],
    available_energy_kwh: float,
    max_discharge_kw: float,
    commitment: tuple[datetime, datetime] | None = None,
    limit_command_duration: bool = False,
) -> dict[datetime, float]:
    """Allocate forecast demand in price order.

    For released stock, reserve the maximum possible draw for each command
    before considering cheaper slots. Return only the expected home use.
    """

    if available_energy_kwh <= 0 or max_discharge_kw <= 0 or not slots:
        return {}

    deficit_slots = []
    total_draw_kwh = 0.0
    for slot in slots:
        max_draw = max_discharge_kw * float(slot["hours"])
        demand = min(max_draw, -float(slot["net_solar_kwh"]))
        if demand <= 0:
            continue
        draw = max_draw if limit_command_duration else demand
        total_draw_kwh += draw
        deficit_slots.append({
            "start": slot["start"],
            "price": float(slot["import_price"]),
            "required_kwh": demand,
            "draw_kwh": draw,
        })

    # Keep the same precision as the joint home/export allocation. Rounding
    # individual slots changes the bundled energy and the final command end.
    if commitment is None and available_energy_kwh >= total_draw_kwh:
        return {cast(datetime, slot["start"]): float(slot["required_kwh"]) for slot in deficit_slots}

    remaining_energy_kwh = available_energy_kwh
    planned_discharge: dict[datetime, float] = {}
    priority = sorted((s for s in deficit_slots
                       if commitment and commitment[0] <= s['start'] < commitment[1]),
                      key=lambda s: s['start'])
    remaining = [s for s in deficit_slots if not commitment or s['start'] >= commitment[1]]
    for slot in priority + order_discharge_price_bands(remaining):
        if remaining_energy_kwh <= 0:
            break
        demand = float(slot["required_kwh"])
        full_draw = float(slot["draw_kwh"])
        debit = min(full_draw, remaining_energy_kwh)
        assigned_kwh = demand * (debit / full_draw) if limit_command_duration else debit
        planned_discharge[cast(datetime, slot["start"])] = assigned_kwh
        remaining_energy_kwh -= debit
    return planned_discharge


def merge_planned_windows(
    windows: list[dict[str, str | float]],
) -> list[dict[str, str | float]]:
    """Merge adjacent planned windows without requiring the same mode."""

    return merge_windows(windows, same_mode_only=False, pick_max_price=False)


def merge_windows(
    windows: list[dict[str, str | float]],
    *,
    same_mode_only: bool,
    pick_max_price: bool,
) -> list[dict[str, str | float]]:
    """Merge adjacent windows and combine their usable hours."""

    if not windows:
        return []

    merged: list[dict[str, str | float]] = []
    for window in sorted(windows, key=lambda item: str(item["start"])):
        if not merged:
            merged.append(dict(window))
            continue

        previous = merged[-1]
        previous_end = _parse_datetime(previous.get("end"))
        current_start = _parse_datetime(window.get("start"))
        if (
            previous_end is not None
            and current_start is not None
            and previous_end == current_start
            and (not same_mode_only or previous.get("mode") == window.get("mode"))
            and previous.get("standby") == window.get("standby")
        ):
            previous["end"] = window["end"]
            previous["usable_hours"] = round(
                float(previous.get("usable_hours", 0.0)) + float(window.get("usable_hours", 0.0)),
                3,
            )
            if "charge_kwh" in previous or "charge_kwh" in window:
                previous["charge_kwh"] = round(
                    float(previous.get("charge_kwh", 0.0)) + float(window.get("charge_kwh", 0.0)),
                    6,
                )
            prev_price = float(previous.get("price", 0.0))
            curr_price = float(window.get("price", 0.0))
            previous["price"] = max(prev_price, curr_price) if pick_max_price else min(prev_price, curr_price)
            continue

        merged.append(dict(window))

    return merged


def select_battery_discharge_windows(
    *,
    windows: list[Any],
    now: datetime,
    after: datetime | None,
    average_price: float,
) -> list[dict[str, str | float]]:
    """Select discharge windows after a given moment."""

    if after is None:
        return []

    discharge_windows = [
        {
            "start": window.start.isoformat(),
            "end": window.end.isoformat(),
            "price": round(window.price, 6),
            "usable_hours": round(max((window.end - max(window.start, now)).total_seconds() / 3600, 0.0), 3),
            "mode": BATTERY_MODE_DISCHARGE,
        }
        for window in windows
        if window.end > now and window.start >= after and window.price >= average_price
    ]
    return merge_planned_windows(discharge_windows)


def mark_discharge_window_modes(
    discharge_windows: list[dict[str, str | float]],
    charge_windows: list[dict[str, str | float]],
) -> list[dict[str, str | float]]:
    """Mark discharge windows that lead directly into a charge cycle as export."""

    if not discharge_windows:
        return []

    charge_starts = sorted(
        charge_start
        for window in charge_windows
        if (charge_start := _parse_datetime(window.get("start"))) is not None
    )

    marked: list[dict[str, str | float]] = []
    for window in discharge_windows:
        window_end = _parse_datetime(window.get("end"))
        mode = BATTERY_MODE_DISCHARGE
        if window_end is not None:
            next_charge_start = next((start for start in charge_starts if start >= window_end), None)
            if next_charge_start is not None and (next_charge_start - window_end).total_seconds() <= 90 * 60:
                mode = BATTERY_MODE_EXPORT

        marked.append({**window, "mode": mode})

    return marked


def _parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _neighbor_active_mode(
    windows: list[dict[str, str | float]],
    index: int,
) -> str | None:
    if not 0 <= index < len(windows):
        return None
    mode = str(windows[index].get("mode", BATTERY_MODE_OFF))
    return mode if mode != BATTERY_MODE_OFF else None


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
