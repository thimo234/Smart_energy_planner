"""Battery solar and demand forecast helpers."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime, timedelta
from typing import Any, cast

from .battery_models import SolarWindow


DEFAULT_BATTERY_DEMAND_SAFETY_MARGIN = 0.20
HOURS_PER_WEEK = 7 * 24
_DAY_TYPE_STAT_PREFIX = "daytype"
DEMAND_ADJUSTMENT_MIN_FACTOR = 0.25
DEMAND_ADJUSTMENT_MAX_FACTOR = 1.35


def build_hourly_home_demand_forecast(
    *,
    non_heating_daily_average_kwh: float,
    heating_estimate_kwh: float,
    hourly_demand_table: dict[str, float] | None = None,
    demand_adjustment_factor: float = 1.0,
    horizon_end: datetime | None = None,
) -> list[dict[str, str | float]]:
    """Build an hourly demand forecast from the 168-slot demand profile."""

    fallback_profile = _fallback_hourly_demand_profile(non_heating_daily_average_kwh)
    table = hourly_demand_table or {}
    adjustment_factor = min(
        DEMAND_ADJUSTMENT_MAX_FACTOR,
        max(DEMAND_ADJUSTMENT_MIN_FACTOR, demand_adjustment_factor),
    )

    heating_profile = [
        0.035, 0.03, 0.03, 0.03, 0.035, 0.045,
        0.06, 0.07, 0.06, 0.045, 0.035, 0.03,
        0.025, 0.025, 0.025, 0.03, 0.04, 0.055,
        0.07, 0.075, 0.065, 0.05, 0.04, 0.035,
    ]
    profile_sum = sum(heating_profile) or 1.0
    now = datetime.now().astimezone()
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    horizon_end = horizon_end or (today_start + timedelta(days=1))
    day_count = max(1, (horizon_end.date() - today_start.date()).days + 1)

    forecast: list[dict[str, str | float]] = []
    for day_offset in range(day_count):
        day_start = today_start + timedelta(days=day_offset)
        raw_non_heating_by_hour: list[float] = []
        for hour in range(24):
            slot_start = day_start + timedelta(hours=hour)
            slot_key = str(slot_start.weekday() * 24 + hour)
            raw_non_heating_by_hour.append(
                _hourly_demand_value(
                    table=table,
                    slot_key=slot_key,
                    weekday=slot_start.weekday(),
                    hour=hour,
                    fallback_hourly=fallback_profile[hour],
                )
            )

        day_adjustment_factor = adjustment_factor if day_offset == 0 else 1.0
        target_non_heating_kwh = max(0.0, non_heating_daily_average_kwh * day_adjustment_factor)
        raw_non_heating_total = sum(raw_non_heating_by_hour)
        if target_non_heating_kwh > 0 and raw_non_heating_total > 0:
            non_heating_scale = target_non_heating_kwh / raw_non_heating_total
        else:
            non_heating_scale = 1.0

        for hour, raw_non_heating_hourly in enumerate(raw_non_heating_by_hour):
            slot_start = day_start + timedelta(hours=hour)
            heating_hourly = heating_estimate_kwh * (heating_profile[hour] / profile_sum)
            non_heating_hourly = max(0.0, raw_non_heating_hourly * non_heating_scale)
            total_hourly = round(non_heating_hourly + heating_hourly, 3)
            forecast.append(
                {
                    "start": slot_start.isoformat(),
                    "end": (slot_start + timedelta(hours=1)).isoformat(),
                    "estimated_kwh": total_hourly,
                    # The weekday-specific excess is a routine, not evidence
                    # that the appliance can run at any cheapest hour.
                    "routine_kwh": round(max(0.0, raw_non_heating_hourly - _median(
                        _same_hour_values(table, hour=hour, weekdays=[
                            d for d in range(7) if d != slot_start.weekday()
                            and (d >= 5) == (slot_start.weekday() >= 5)
                        ]) or [raw_non_heating_hourly]
                    )) * non_heating_scale, 3),
                }
            )

    return forecast


def align_price_responsive_demand_to_cheap_hours(
    hourly_demand: list[dict[str, str | float]],
    price_windows: list[Any],
    *,
    now: datetime | None = None,
    flexible_hours: tuple[int, int] = (8, 23),
) -> list[dict[str, str | float]]:
    """Move learned flexible demand from expensive hours to cheap matching day hours."""

    if len(hourly_demand) < 3 or len(price_windows) < 3:
        return hourly_demand

    demand_by_day: dict[date, list[dict[str, str | float]]] = {}
    for slot in hourly_demand:
        slot_start = _parse_datetime(slot.get("start"))
        if slot_start is None:
            continue
        demand_by_day.setdefault(slot_start.date(), []).append(slot)

    adjusted = [dict(slot) for slot in hourly_demand]
    adjusted_by_start = {
        str(slot.get("start")): slot
        for slot in adjusted
    }
    for day_slots in demand_by_day.values():
        priced_slots: list[tuple[dict[str, str | float], datetime, datetime, float, float]] = []
        for slot in day_slots:
            slot_start = _parse_datetime(slot.get("start"))
            slot_end = _parse_datetime(slot.get("end"))
            demand_kwh = _coerce_float(slot.get("estimated_kwh"), default=0.0) or 0.0
            if slot_start is None or slot_end is None or demand_kwh <= 0:
                continue
            if now is not None and slot_start < now:
                continue
            if not flexible_hours[0] <= slot_start.hour < flexible_hours[1]:
                continue
            price = _optional_window_price(
                start=slot_start,
                end=slot_end,
                windows=price_windows,
            )
            if price is not None:
                priced_slots.append((slot, slot_start, slot_end, demand_kwh, price))

        if len(priced_slots) < 3:
            continue
        if max(item[4] for item in priced_slots) - min(item[4] for item in priced_slots) < 0.05:
            continue

        demand_values = [demand_kwh for _, _, _, demand_kwh, _ in priced_slots]
        median_demand = _median(demand_values)
        high_values = sorted(demand_values)
        upper_quartile = high_values[int(len(high_values) * 0.75)]
        peak_threshold = max(median_demand + 0.25, upper_quartile)
        flexible_by_start = {
            slot_start: max(0.0, demand_kwh - peak_threshold - float(slot.get("routine_kwh", 0)))
            for slot, slot_start, _, demand_kwh, _ in priced_slots
        }
        peak_flexible_kwh = sum(flexible_by_start.values())
        max_peak_flexible_kwh = sum(demand_values) * 0.35
        peak_flexible_kwh = min(peak_flexible_kwh, max_peak_flexible_kwh)
        source_total = sum(flexible_by_start.values())
        if peak_flexible_kwh > 0.05 and source_total > 0:
            target_count = max(1, min(len(priced_slots), sum(1 for value in flexible_by_start.values() if value > 0)))
            source_prices = [price for _, start, _, _, price in priced_slots
                             if flexible_by_start[start] > 0]
            cheapest_slots = sorted(
                [item for item in priced_slots if item[4] < min(source_prices)],
                key=lambda item: (item[4], item[1]),
            )[:target_count]
            if not cheapest_slots:
                continue
            per_target_kwh = peak_flexible_kwh / len(cheapest_slots)

            for slot, slot_start, _, demand_kwh, _ in priced_slots:
                slot_key = slot_start.isoformat()
                adjusted_slot = adjusted_by_start.get(str(slot.get("start")))
                if adjusted_slot is None:
                    continue
                source_flexible = flexible_by_start.get(slot_start, 0.0)
                removed_kwh = peak_flexible_kwh * (source_flexible / source_total) if source_flexible > 0 else 0.0
                adjusted_slot["estimated_kwh"] = round(max(0.0, demand_kwh - removed_kwh), 3)
                adjusted_by_start[slot_key] = adjusted_slot

            for slot, _, _, _, _ in cheapest_slots:
                adjusted_slot = adjusted_by_start.get(str(slot.get("start")))
                if adjusted_slot is None:
                    continue
                adjusted_slot["estimated_kwh"] = round(
                    float(adjusted_slot.get("estimated_kwh", 0.0)) + per_target_kwh,
                    3,
                )

        _shift_baseline_demand_away_from_expensive_hours(
            adjusted_by_start=adjusted_by_start,
            priced_slots=priced_slots,
        )
        rounding_delta = round(sum(item[3] for item in priced_slots) - sum(
            float(adjusted_by_start[str(item[0]['start'])]['estimated_kwh'])
            for item in priced_slots
        ), 3)
        if rounding_delta:
            target = min(priced_slots, key=lambda item: item[4])[0]
            adjusted_slot = adjusted_by_start[str(target['start'])]
            adjusted_slot['estimated_kwh'] = round(
                float(adjusted_slot['estimated_kwh']) + rounding_delta, 3)

    return adjusted


def _shift_baseline_demand_away_from_expensive_hours(
    *,
    adjusted_by_start: dict[str, dict[str, str | float]],
    priced_slots: list[tuple[dict[str, str | float], datetime, datetime, float, float]],
) -> None:
    prices = [price for _, _, _, _, price in priced_slots]
    price_spread = max(prices) - min(prices)
    if price_spread < 0.05:
        return

    bucket_size = max(1, len(priced_slots) // 4)
    sorted_by_price = sorted(priced_slots, key=lambda item: (item[4], item[1]))
    cheap_slots = sorted_by_price[:bucket_size]
    expensive_slots = sorted_by_price[-bucket_size:]
    median_price = _median(prices)
    max_price = max(prices)
    if max_price <= median_price:
        return

    before_total = sum(
        float(adjusted_by_start.get(str(slot.get("start")), {}).get("estimated_kwh", 0.0))
        for slot, _, _, _, _ in priced_slots
    )
    removals: list[tuple[dict[str, str | float], float]] = []
    for slot, _, _, _, price in expensive_slots:
        adjusted_slot = adjusted_by_start.get(str(slot.get("start")))
        if adjusted_slot is None:
            continue
        current_kwh = max(0.0, float(adjusted_slot.get("estimated_kwh", 0.0)))
        if current_kwh <= 0.05 or price <= median_price:
            continue
        price_weight = (price - median_price) / (max_price - median_price)
        flexible_kwh = max(0.0, current_kwh - float(slot.get("routine_kwh", 0)))
        removable_kwh = min(flexible_kwh * 0.25 * price_weight, max(0.0, flexible_kwh - 0.05))
        if removable_kwh > 0:
            removals.append((adjusted_slot, removable_kwh))

    shifted_kwh = min(sum(amount for _, amount in removals), before_total * 0.20)
    if shifted_kwh <= 0.05:
        return

    source_total = sum(amount for _, amount in removals)
    for adjusted_slot, removable_kwh in removals:
        removed_kwh = shifted_kwh * (removable_kwh / source_total)
        adjusted_slot["estimated_kwh"] = round(
            max(0.0, float(adjusted_slot.get("estimated_kwh", 0.0)) - removed_kwh),
            3,
        )

    cheap_weights = [
        max(0.0, median_price - price)
        for _, _, _, _, price in cheap_slots
    ]
    weight_total = sum(cheap_weights)
    if weight_total <= 0:
        cheap_weights = [1.0 for _ in cheap_slots]
        weight_total = float(len(cheap_slots))

    for (slot, _, _, _, _), weight in zip(cheap_slots, cheap_weights, strict=False):
        adjusted_slot = adjusted_by_start.get(str(slot.get("start")))
        if adjusted_slot is None:
            continue
        added_kwh = shifted_kwh * (weight / weight_total)
        adjusted_slot["estimated_kwh"] = round(
            float(adjusted_slot.get("estimated_kwh", 0.0)) + added_kwh,
            3,
        )

    after_total = sum(
        float(adjusted_by_start.get(str(slot.get("start")), {}).get("estimated_kwh", 0.0))
        for slot, _, _, _, _ in priced_slots
    )
    rounding_delta = round(before_total - after_total, 3)
    if abs(rounding_delta) >= 0.001:
        first_cheap_slot = adjusted_by_start.get(str(cheap_slots[0][0].get("start")))
        if first_cheap_slot is not None:
            first_cheap_slot["estimated_kwh"] = round(
                max(0.0, float(first_cheap_slot.get("estimated_kwh", 0.0)) + rounding_delta),
                3,
            )


def _optional_window_price(
    *,
    start: datetime,
    end: datetime,
    windows: list[Any],
    use_lowest: bool = False,
) -> float | None:
    weighted_price = 0.0
    weighted_hours = 0.0
    cursor = start
    lowest = float('inf')
    for window in sorted(windows, key=lambda w: w.start):
        overlap_hours = _overlap_hours(start, end, window.start, window.end)
        if overlap_hours <= 0:
            continue
        if not getattr(window, "price_known", True) or max(start, window.start) != cursor:
            return None
        cursor = min(end, window.end)
        price = float(window.price)
        weighted_price += price * overlap_hours
        lowest = min(lowest, price)
        weighted_hours += overlap_hours

    if weighted_hours <= 0 or cursor != end:
        return None
    return round(lowest if use_lowest else weighted_price / weighted_hours, 6)


def observed_hourly_demand_table(
    table: dict[str, Any] | None,
    observed_slots: Iterable[str] | None,
) -> dict[str, float]:
    """Return the planned demand table values that are available."""

    if not table:
        return {}

    observed_keys = {str(slot) for slot in (observed_slots or [])}
    if not observed_keys:
        observed_keys = set(table.keys())

    return {
        slot: value
        for slot in observed_keys
        if (value := _coerce_float(table.get(slot))) is not None and value >= 0
    }


def update_expected_hourly_demand_stats(
    stats: dict[str, dict[str, Any]],
    *,
    slot_key: str,
    measured_kwh: float,
) -> dict[str, dict[str, Any]]:
    """Update compact per-slot demand statistics with one completed hour."""

    measured_value = _coerce_float(measured_kwh)
    if measured_value is None or measured_value < 0:
        return stats

    updated = _update_demand_stat(stats, slot_key=slot_key, measured_value=measured_value)

    try:
        slot_index = int(slot_key)
    except (TypeError, ValueError):
        return updated
    if not 0 <= slot_index < HOURS_PER_WEEK:
        return updated

    weekday, hour = divmod(slot_index, 24)
    day_type = "weekend" if weekday >= 5 else "weekday"
    return _update_demand_stat(
        updated,
        slot_key=f"{_DAY_TYPE_STAT_PREFIX}:{day_type}:{hour}",
        measured_value=measured_value,
    )


def _update_demand_stat(
    stats: dict[str, dict[str, Any]],
    *,
    slot_key: str,
    measured_value: float,
) -> dict[str, dict[str, Any]]:
    """Update one exponentially weighted demand statistic."""

    updated = dict(stats)
    raw_slot = stats.get(slot_key, {})
    count = int(_coerce_float(raw_slot.get("count"), default=0.0) or 0)
    previous_mean = _coerce_float(raw_slot.get("mean_kwh"))

    if previous_mean is None:
        mean_kwh = measured_value
    else:
        alpha = 0.45 if count < 3 else 0.25 if count < 12 else 0.15
        mean_kwh = previous_mean + ((measured_value - previous_mean) * alpha)

    updated[slot_key] = {
        "count": count + 1,
        "mean_kwh": round(mean_kwh, 4),
    }
    if slot_key.isdigit():
        # Keep a few weekly samples to distinguish recurring peaks from one-offs.
        updated[slot_key]["recent_kwh"] = [
            *raw_slot.get("recent_kwh", [])[-3:], round(measured_value, 4),
        ]
    return updated


def build_expected_hourly_demand_table(
    stats: dict[str, dict[str, Any]] | None,
    *,
    daily_average_kwh: float,
) -> dict[str, float]:
    """Build a 168-slot expected demand profile from compact learned stats."""

    stats = stats or {}
    fallback_profile = _fallback_hourly_demand_profile(daily_average_kwh)
    table: dict[str, float] = {}
    for slot_index in range(HOURS_PER_WEEK):
        weekday = slot_index // 24
        hour = slot_index % 24
        baseline = fallback_profile[hour]
        table[str(slot_index)] = round(
            _expected_hourly_demand_value(
                stats=stats,
                weekday=weekday,
                hour=hour,
                baseline=baseline,
            ),
            4,
        )
    return table


def _expected_hourly_demand_value(
    *,
    stats: dict[str, dict[str, Any]],
    weekday: int,
    hour: int,
    baseline: float,
) -> float:
    slot_key = str(weekday * 24 + hour)
    exact = _stat_mean(stats.get(slot_key))
    day_type = "weekend" if weekday >= 5 else "weekday"
    day_type_mean = _stat_mean(
        stats.get(f"{_DAY_TYPE_STAT_PREFIX}:{day_type}:{hour}")
    )
    similar_weekdays = [5, 6] if weekday >= 5 else [0, 1, 2, 3, 4]
    similar_values = _stat_means_for_hour(stats, hour=hour, weekdays=similar_weekdays)
    all_hour_values = _stat_means_for_hour(stats, hour=hour, weekdays=range(7))

    if exact is not None:
        recent = stats.get(slot_key, {}).get("recent_kwh", [])
        peers = _stat_means_for_hour(stats, hour=hour, weekdays=[
            d for d in similar_weekdays if d != weekday
        ])
        peer = _median(peers) if peers else day_type_mean
        if (len(recent) >= 2 and peer is not None
                and min(recent) > peer + 0.25):
            # Require repeated elevation before letting the weekly routine
            # outweigh the fast day-type model. Old stores learn this gradually.
            return max(0.0, exact * 0.80 + peer * 0.20)
        # The exact weekday/hour slot only gets one observation per week.  Blend
        # it with the much faster adapting weekday/weekend hour statistic when
        # available, so changed routines are reflected within days, not weeks.
        if day_type_mean is not None and baseline > 0:
            return max(
                0.0,
                (exact * 0.35) + (day_type_mean * 0.50) + (baseline * 0.15),
            )
        if day_type_mean is not None:
            return max(0.0, (exact * 0.40) + (day_type_mean * 0.60))
        peer_values = _stat_means_for_hour(
            stats,
            hour=hour,
            weekdays=[peer_weekday for peer_weekday in similar_weekdays if peer_weekday != weekday],
        )
        peer = _median(peer_values) if len(peer_values) >= 2 else None
        if peer is not None and baseline > 0:
            return max(0.0, (exact * 0.65) + (peer * 0.20) + (baseline * 0.15))
        if baseline > 0:
            return max(0.0, (exact * 0.80) + (baseline * 0.20))
        return max(0.0, exact)

    if day_type_mean is not None:
        return (
            max(0.0, (day_type_mean * 0.80) + (baseline * 0.20))
            if baseline > 0
            else max(0.0, day_type_mean)
        )

    if len(similar_values) >= 2:
        peer = _median(similar_values)
        return max(0.0, (peer * 0.75) + (baseline * 0.25)) if baseline > 0 else max(0.0, peer)

    if len(all_hour_values) >= 2:
        peer = _median(all_hour_values)
        return max(0.0, (peer * 0.65) + (baseline * 0.35)) if baseline > 0 else max(0.0, peer)

    return max(0.0, baseline)


def _stat_mean(raw_stat: dict[str, Any] | None) -> float | None:
    if not raw_stat:
        return None
    count = int(_coerce_float(raw_stat.get("count"), default=0.0) or 0)
    if count <= 0:
        return None
    value = _coerce_float(raw_stat.get("mean_kwh"))
    return value if value is not None and value >= 0 else None


def _stat_means_for_hour(
    stats: dict[str, dict[str, Any]],
    *,
    hour: int,
    weekdays: Iterable[int],
) -> list[float]:
    return [
        value
        for weekday in weekdays
        if (value := _stat_mean(stats.get(str(weekday * 24 + hour)))) is not None
    ]


def _hourly_demand_value(
    *,
    table: dict[str, float],
    slot_key: str,
    weekday: int,
    hour: int,
    fallback_hourly: float,
) -> float:
    """Return the best historical hourly demand estimate for a forecast slot."""

    table_value = _coerce_float(table.get(slot_key))
    if table_value is not None:
        return min(table_value, 3.0)

    forecast_is_weekend = weekday >= 5
    similar_day_values = _same_hour_values(
        table,
        hour=hour,
        weekdays=[5, 6] if forecast_is_weekend else [0, 1, 2, 3, 4],
    )
    if similar_day_values:
        return min(_median(similar_day_values), 3.0)

    same_hour_values = _same_hour_values(table, hour=hour, weekdays=range(7))
    if same_hour_values:
        return min(_median(same_hour_values), 3.0)

    return fallback_hourly


def _fallback_hourly_demand_profile(daily_kwh: float) -> list[float]:
    """Return a non-flat default home demand profile scaled to the daily total."""

    if daily_kwh <= 0:
        return [0.0] * 24
    weights = [
        0.036, 0.031, 0.029, 0.029, 0.031, 0.035,
        0.044, 0.053, 0.063, 0.072, 0.078, 0.073,
        0.068, 0.068, 0.072, 0.067, 0.058, 0.050,
        0.046, 0.046, 0.050, 0.054, 0.053, 0.044,
    ]
    total_weight = sum(weights) or 1.0
    return [daily_kwh * weight / total_weight for weight in weights]


def _same_hour_values(
    table: dict[str, float],
    *,
    hour: int,
    weekdays: Iterable[int],
) -> list[float]:
    return [
        value
        for weekday in weekdays
        if (value := _coerce_float(table.get(str(weekday * 24 + hour)))) is not None
    ]


def build_expected_hourly_demand_table_from_observations(
    table: dict[str, float],
    *,
    observed_slots: Iterable[str] | None = None,
    daily_average_kwh: float = 0.0,
) -> dict[str, float]:
    """Build an expected table from legacy observed slots."""

    observed_keys = set(observed_slots or table.keys())
    observed_table = {
        slot: value
        for slot in observed_keys
        if (value := _coerce_float(table.get(slot))) is not None and value >= 0
    }
    if not observed_table:
        return {
            slot: value
            for slot, raw_value in table.items()
            if (value := _coerce_float(raw_value)) is not None and value >= 0
        }

    source_table = _stabilize_sparse_observed_table(observed_table)
    stats: dict[str, dict[str, Any]] = {}
    for slot_key, value in source_table.items():
        stats = update_expected_hourly_demand_stats(stats, slot_key=slot_key, measured_kwh=value)
    return build_expected_hourly_demand_table(stats, daily_average_kwh=daily_average_kwh)


def _stabilize_sparse_observed_table(table: dict[str, float]) -> dict[str, float]:
    stabilized = dict(table)
    for slot_key, value in table.items():
        try:
            slot_index = int(slot_key)
        except ValueError:
            continue
        if not 0 <= slot_index < HOURS_PER_WEEK:
            continue

        weekday = slot_index // 24
        hour = slot_index % 24
        similar_weekdays = [5, 6] if weekday >= 5 else [0, 1, 2, 3, 4]
        peer_values = [
            peer_value
            for peer_weekday in similar_weekdays
            if (peer_key := str(peer_weekday * 24 + hour)) != slot_key
            and (peer_value := _coerce_float(table.get(peer_key))) is not None
        ]
        if not peer_values:
            peer_values = [
                peer_value
                for peer_weekday in range(7)
                if (peer_key := str(peer_weekday * 24 + hour)) != slot_key
                and (peer_value := _coerce_float(table.get(peer_key))) is not None
            ]
        if not peer_values:
            continue

        peer_median = _median(peer_values)
        sparse_high_threshold = max(1.5, peer_median * 2.75)
        if value > sparse_high_threshold:
            stabilized[slot_key] = round(peer_median, 4)

    return stabilized


def _median(values: list[float]) -> float:
    sorted_values = sorted(values)
    midpoint = len(sorted_values) // 2
    if len(sorted_values) % 2:
        return sorted_values[midpoint]
    return (sorted_values[midpoint - 1] + sorted_values[midpoint]) / 2


def get_solar_day_end(solar_windows: list[SolarWindow]) -> datetime | None:
    productive_windows = [window for window in solar_windows if window.forecast_kwh > 0]
    if not productive_windows:
        return None
    return max(window.end for window in productive_windows)


def build_fallback_solar_windows(daily_forecast_kwh: float) -> list[SolarWindow]:
    """Approximate hourly solar windows when only the daily forecast total is available."""

    return build_fallback_solar_windows_for_day(daily_forecast_kwh, day_offset=0)


def build_fallback_solar_windows_for_day(
    daily_forecast_kwh: float,
    *,
    day_offset: int,
) -> list[SolarWindow]:
    """Approximate hourly solar windows when only the daily forecast total is available."""

    if daily_forecast_kwh <= 0:
        return []

    now = datetime.now().astimezone()
    day_start = (now + timedelta(days=day_offset)).replace(hour=0, minute=0, second=0, microsecond=0)
    hourly_weights = [
        0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        0.0, 0.02, 0.05, 0.09, 0.13, 0.16,
        0.17, 0.15, 0.11, 0.07, 0.04, 0.01,
        0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
    ]
    weight_sum = sum(hourly_weights) or 1.0
    windows: list[SolarWindow] = []

    for hour, weight in enumerate(hourly_weights):
        if weight <= 0:
            continue
        start = day_start + timedelta(hours=hour)
        end = start + timedelta(hours=1)
        if day_offset == 0 and end <= now:
            continue
        forecast_kwh = round(daily_forecast_kwh * (weight / weight_sum), 3)
        windows.append(
            SolarWindow(
                start=start,
                end=end,
                forecast_kwh=forecast_kwh,
                forecast_kwh_p10=None,
                forecast_kwh_p90=None,
            )
        )

    return windows


def extract_solar_windows(
    attributes: dict[str, Any],
    *,
    include_past: bool = False,
) -> list[SolarWindow]:
    # Use the same half-hourly source as Solcast's own example graph.  The
    # hourly series is only a fallback; preferring it changes both the shape
    # and timing of the curve compared with the source graph.
    raw_half_hourly = attributes.get("detailedForecast", [])
    raw_entries = raw_half_hourly if isinstance(raw_half_hourly, list) and raw_half_hourly else []
    interval_hours = 0.5
    if not raw_entries:
        raw_hourly = attributes.get("detailedHourly", [])
        if isinstance(raw_hourly, list):
            raw_entries = raw_hourly
            interval_hours = 1.0

    windows: list[SolarWindow] = []
    for entry in raw_entries:
        start_raw = entry.get("period_start")
        start = _parse_datetime(start_raw)
        if start is None:
            continue
        end = start + timedelta(hours=interval_hours)
        if not include_past and end <= datetime.now().astimezone():
            continue
        windows.append(
            SolarWindow(
                start=start,
                end=end,
                forecast_kwh=(_coerce_float(entry.get("pv_estimate"), default=0.0) or 0.0)
                * interval_hours,
                forecast_kwh_p10=_scale_optional_forecast(entry.get("pv_estimate10"), interval_hours),
                forecast_kwh_p90=_scale_optional_forecast(entry.get("pv_estimate90"), interval_hours),
            )
        )
    return merge_solar_windows(windows)


def _scale_optional_forecast(value: Any, interval_hours: float) -> float | None:
    forecast = _coerce_float(value)
    return forecast * interval_hours if forecast is not None else None


def merge_solar_windows(windows: list[SolarWindow]) -> list[SolarWindow]:
    """Deduplicate solar windows by time range and keep the strongest forecast."""

    merged: dict[tuple[datetime, datetime], SolarWindow] = {}
    for window in sorted(windows, key=lambda item: item.start):
        key = (window.start, window.end)
        previous = merged.get(key)
        if previous is None:
            merged[key] = window
            continue
        merged[key] = SolarWindow(
            start=window.start,
            end=window.end,
            forecast_kwh=max(previous.forecast_kwh, window.forecast_kwh),
            forecast_kwh_p10=window.forecast_kwh_p10
            if window.forecast_kwh_p10 is not None
            else previous.forecast_kwh_p10,
            forecast_kwh_p90=window.forecast_kwh_p90
            if window.forecast_kwh_p90 is not None
            else previous.forecast_kwh_p90,
        )

    return sorted(merged.values(), key=lambda item: item.start)


def select_best_solar_window(windows: list[SolarWindow]) -> SolarWindow | None:
    productive_windows = [window for window in windows if window.forecast_kwh > 0]
    if not productive_windows:
        return None
    return max(productive_windows, key=lambda item: item.forecast_kwh)


def sum_remaining_solar_until(
    solar_windows: list[SolarWindow],
    now: datetime,
    until: datetime | None,
) -> float:
    if until is None:
        return 0.0
    total = 0.0
    for window in solar_windows:
        overlap_hours = _overlap_hours(window.start, window.end, now, until)
        if overlap_hours <= 0:
            continue
        window_hours = max((window.end - window.start).total_seconds() / 3600, 0.0001)
        total += window.forecast_kwh * (overlap_hours / window_hours)
    return total


def sum_remaining_home_demand_until(
    hourly_demand: list[dict[str, str | float]],
    now: datetime,
    until: datetime | None,
) -> float:
    if until is None:
        return 0.0
    total = 0.0
    for slot in hourly_demand:
        start = _parse_datetime(slot.get("start"))
        end = _parse_datetime(slot.get("end"))
        estimated_kwh = _coerce_float(slot.get("estimated_kwh"), default=0.0) or 0.0
        if start is None or end is None:
            continue
        overlap_hours = _overlap_hours(start, end, now, until)
        if overlap_hours <= 0:
            continue
        slot_hours = max((end - start).total_seconds() / 3600, 0.0001)
        total += estimated_kwh * (overlap_hours / slot_hours)
    return total


def remaining_day_solar_covers_demand(
    *,
    slots: list[dict[str, Any]],
    start: datetime,
) -> bool:
    day_end = (start + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    remaining_solar_kwh = 0.0
    remaining_demand_kwh = 0.0

    for slot in slots:
        slot_start = cast(datetime, slot["start"])
        slot_end = cast(datetime, slot["end"])
        overlap_hours = _overlap_hours(slot_start, slot_end, start, day_end)
        if overlap_hours <= 0:
            continue
        slot_hours = max((slot_end - slot_start).total_seconds() / 3600, 0.0001)
        remaining_solar_kwh += float(slot["solar_kwh"]) * (overlap_hours / slot_hours)
        remaining_demand_kwh += float(slot["demand_kwh"]) * (overlap_hours / slot_hours)

    return remaining_solar_kwh >= remaining_demand_kwh - 1e-6


def build_energy_balance_slots(
    *,
    price_windows: list[Any],
    export_price_windows: list[Any],
    solar_windows: list[SolarWindow],
    hourly_demand: list[dict[str, str | float]],
    horizon_start: datetime,
    demand_safety_margin: float = DEFAULT_BATTERY_DEMAND_SAFETY_MARGIN,
    solar_transition_buffer_minutes: float = 0.0,
    require_export_tariff: bool = False,
) -> list[dict[str, Any]]:
    """Build battery planning slots and apply a demand safety margin.

    The margin is applied before net solar is calculated, so both charge planning
    and discharge planning account for the same extra expected home demand.
    """

    def export_value(start, end, import_price):
        if require_export_tariff:
            price = _optional_window_price(start=max(horizon_start, start), end=end, windows=export_price_windows)
            return 0.0 if price is None else price
        return match_window_price(start=start, end=end, windows=export_price_windows, default=import_price)

    # A tariff can span multiple demand/PV rates. Averaging those rates can
    # produce an apparently safe discharge that crosses the real reserve.
    from types import SimpleNamespace
    forecast_edges = {at for item in hourly_demand
                      for key in ('start', 'end')
                      if (at := _parse_datetime(item.get(key))) is not None}
    forecast_edges.update(at for item in solar_windows for at in (item.start, item.end)
                          if at is not None)
    aligned_prices = []
    for window in price_windows:
        edges = sorted({window.start, window.end,
                        *(at for at in forecast_edges if window.start < at < window.end)})
        aligned_prices.extend(SimpleNamespace(start=a, end=b, price=window.price,
                                              price_known=window.price_known)
                              for a, b in zip(edges, edges[1:]))
    demand_multiplier = 1.0 + max(0.0, min(1.0, float(demand_safety_margin)))
    slots: list[dict[str, Any]] = []
    missing_elapsed_demand = set()
    for window in aligned_prices:
        if window.end <= horizon_start and not solar_transition_buffer_minutes:
            continue
        slot_hours = max((window.end - window.start).total_seconds() / 3600, 0.0001)
        demand_kwh = 0.0
        demand_known = False
        for demand_slot in hourly_demand:
            demand_start = _parse_datetime(demand_slot.get("start"))
            demand_end = _parse_datetime(demand_slot.get("end"))
            estimated_kwh = _coerce_float(demand_slot.get("estimated_kwh"), default=None)
            if demand_start is None or demand_end is None:
                continue
            overlap_hours = _overlap_hours(window.start, window.end, demand_start, demand_end)
            if overlap_hours <= 0:
                continue
            demand_slot_hours = max((demand_end - demand_start).total_seconds() / 3600, 0.0001)
            demand_known |= estimated_kwh is not None
            demand_kwh += (estimated_kwh or 0.0) * (overlap_hours / demand_slot_hours)

        if solar_transition_buffer_minutes and window.start < horizon_start and not demand_known:
            missing_elapsed_demand.add(window.start)

        demand_kwh *= demand_multiplier

        solar_kwh = 0.0
        for solar_window in solar_windows:
            overlap_hours = _overlap_hours(window.start, window.end, solar_window.start, solar_window.end)
            if overlap_hours <= 0:
                continue
            solar_slot_hours = max((solar_window.end - solar_window.start).total_seconds() / 3600, 0.0001)
            solar_kwh += float(solar_window.forecast_kwh) * (overlap_hours / solar_slot_hours)
        net_solar_kwh = round(solar_kwh - demand_kwh, 3)
        export_price = export_value(window.start, window.end, window.price)
        slots.append(
            {
                "start": window.start,
                "end": window.end,
                "price": window.price,
                "import_price": window.price,
                "price_known": window.price_known,
                "export_price": export_price,
                # The blended export value can hide an unknown or losing
                # sub-interval. Retained commands need a floor for every instant.
                "export_price_floor": _optional_window_price(start=max(horizon_start, window.start),
                    end=window.end, windows=export_price_windows, use_lowest=True),
                "hours": slot_hours,
                "solar_kwh": round(solar_kwh, 3),
                "demand_kwh": round(demand_kwh, 3),
                "net_solar_kwh": net_solar_kwh,
                "demand_known": demand_known,
                "net_kw": (solar_kwh - demand_kwh) / slot_hours,
            }
        )

    if not solar_transition_buffer_minutes:
        return slots
    buffer = timedelta(minutes=solar_transition_buffer_minutes)
    # Use elapsed forecast only when both PV and demand support the run.
    # Missing historical demand is not evidence of historical surplus.
    buffered = []
    run = []

    def flush_run():
        if not run:
            return
        start, end = run[0]["start"], run[-1]["end"]
        inset = min(buffer, (end - start) / 2)
        lead_end, tail_start = start + inset, end - inset
        tail_tariffs = tuple(
            (max(slot["start"], tail_start), slot["end"], slot["import_price"])
            for slot in run if slot["price_known"] and slot["end"] > tail_start
        )
        for slot in run:
            edges = sorted({slot["start"], slot["end"], *(
                edge for edge in (lead_end, tail_start) if slot["start"] < edge < slot["end"]
            )})
            for left, right in zip(edges, edges[1:]):
                if right <= horizon_start:
                    continue
                hours = (right - left).total_seconds() / 3600
                fraction = hours / slot["hours"]
                part = {**slot, "start": left, "end": right, "hours": hours}
                for key in ("solar_kwh", "demand_kwh", "net_solar_kwh"):
                    part[key] *= fraction
                if left != slot["start"] or right != slot["end"]:
                    part["export_price"] = export_value(left, right, slot["import_price"])
                    part["export_price_floor"] = _optional_window_price(start=max(horizon_start, left),
                        end=right, windows=export_price_windows, use_lowest=True)
                if right <= lead_end:
                    part["solar_transition"] = "lead"
                elif left >= tail_start:
                    part["solar_transition"] = "tail"
                    part["solar_transition_start"] = tail_start
                    part["solar_tail_tariffs"] = tail_tariffs
                buffered.append(part)
        run.clear()

    for slot in slots:
        if slot["start"] in missing_elapsed_demand:
            flush_run()
            if slot["end"] <= horizon_start:
                continue
            hours = (slot["end"] - horizon_start).total_seconds() / 3600
            fraction = hours / slot["hours"]
            slot = {**slot, "start": horizon_start, "hours": hours}
            for key in ("solar_kwh", "demand_kwh", "net_solar_kwh"):
                slot[key] *= fraction
        if run and (run[-1]["end"] != slot["start"] or slot["net_solar_kwh"] <= 0):
            flush_run()
        if slot["net_solar_kwh"] > 0:
            run.append(slot)
        elif slot["end"] > horizon_start:
            buffered.append(slot)
    flush_run()
    return buffered


def chargeable_solar_kwh(slot: dict[str, Any]) -> float:
    """Surplus available to a solar-only charge command."""
    return 0.0 if slot.get("solar_transition") else max(0.0, float(slot["net_solar_kwh"]))


def match_window_price(
    *,
    start: datetime,
    end: datetime,
    windows: list[Any],
    default: float,
) -> float:
    weighted_price = 0.0
    weighted_hours = 0.0
    for window in windows:
        overlap_hours = _overlap_hours(start, end, window.start, window.end)
        if overlap_hours <= 0:
            continue
        weighted_price += float(window.price) * overlap_hours
        weighted_hours += overlap_hours

    if weighted_hours <= 0:
        return round(default, 6)
    return round(weighted_price / weighted_hours, 6)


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


def _coerce_float(value: Any, default: float | None = None) -> float | None:
    if value in (None, "unknown", "unavailable", ""):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None
