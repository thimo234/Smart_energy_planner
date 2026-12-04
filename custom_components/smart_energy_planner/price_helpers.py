"""Price window parsing and shaping helpers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from dataclasses import replace
from math import fsum, isfinite
from typing import Any

from .const import (
    PRICE_RESOLUTION_HOURLY, CONF_PRICE_SENSOR, CONF_EXPORT_PRICE_SENSOR,
    CONF_EXPORT_PRICE_TAX_DEDUCTION, DEFAULT_EXPORT_PRICE_TAX_DEDUCTION,
)
from .price_models import PlannerWindow


def _local_midnight(now: datetime) -> datetime:
    return now.replace(hour=0, minute=0, second=0, microsecond=0, fold=0)


def _finite_price_mean(weighted, total_weight):
    try:
        value = fsum(weighted) / total_weight
    except (OverflowError, ValueError):
        return None
    return value if isfinite(value) else None


def complete_daily_import_price(attributes, local_day):
    """Time-weight a complete tariff day without estimated or current-price tails."""
    midnight = _local_midnight(local_day)
    start = midnight.astimezone(UTC)
    end = (midnight + timedelta(days=1)).astimezone(UTC)
    # A Recorder update time does not date an untimestamped tariff list.
    raw = attributes.get('raw_today')
    if raw:
        if not isinstance(raw, (tuple, list)):
            return None
        try:
            intervals = []
            for row in raw:
                left, right = _parse_datetime(row['start']), _parse_datetime(row['end'])
                if left is None or right is None or left.tzinfo is None or right.tzinfo is None:
                    return None
                intervals.append((left.astimezone(UTC), right.astimezone(UTC), float(row['value'])))
        except (TypeError, ValueError, OverflowError, KeyError, AttributeError):
            return None
        cursor = start
        weighted = []
        for left, right, tariff in sorted(intervals):
            if left != cursor or not left < right <= end or not isfinite(tariff):
                return None
            weighted.append(tariff * (right - left).total_seconds())
            cursor = right
        return _finite_price_mean(weighted, (end - start).total_seconds()) if cursor == end else None

    return None


_QUARTER = timedelta(minutes=15)
_RECORDER_SETTLING_TIME = timedelta(seconds=10)


def quarter_hour_state_matches_tariff(attributes, now, value):
    """Use quarter-hour Recorder states only on the same basis as raw tariffs."""
    state_price = _coerce_float(value)
    if state_price is None or not isfinite(state_price):
        return False
    # Caller already validated complete, timestamped coverage for today.
    tick = now.astimezone(UTC)
    for row in attributes['raw_today']:
        start = _parse_datetime(row['start']).astimezone(UTC)
        end = _parse_datetime(row['end']).astimezone(UTC)
        if end - start != _QUARTER:
            return False
        if start <= tick < end:
            tariff = _coerce_float(row['value'])
            if tariff is None or not isfinite(tariff) or abs(tariff - state_price) > 1e-9:
                return False
    return True


def historical_import_price(states, now, *, from_quarter_states=False):
    """Use each of the prior seven complete local tariff days from Recorder."""
    midnight = _local_midnight(now)
    days = {(midnight - timedelta(days=i)).date(): midnight - timedelta(days=i)
            for i in range(1, 8)}
    samples = {}
    quarters = {}
    for state in sorted(states, key=lambda state: state.last_updated, reverse=True):
        day = state.last_updated.astimezone(now.tzinfo).date()
        if day in days and day not in samples:
            price = complete_daily_import_price(state.attributes, days[day])
            if price is not None:
                hours = ((days[day] + timedelta(days=1)).astimezone(UTC)
                         - days[day].astimezone(UTC)).total_seconds() / 3600
                samples[day] = (price, hours)
            elif from_quarter_states:
                tick = state.last_updated.astimezone(UTC)
                start = days[day].astimezone(UTC)
                boundary = start + ((tick - start) // _QUARTER) * _QUARTER
                if tick - boundary <= _RECORDER_SETTLING_TIME and boundary not in quarters:
                    quarters[boundary] = _coerce_float(state.state)
    for day, local_start in days.items():
        if day in samples:
            continue
        start = local_start.astimezone(UTC)
        end = (local_start + timedelta(days=1)).astimezone(UTC)
        count = (end - start) // _QUARTER
        values = [quarters.get(start + i * _QUARTER) for i in range(count)]
        if not values or any(value is None or not isfinite(value) for value in values):
            return None
        price = _finite_price_mean(values, count)
        if price is None:
            return None
        samples[day] = (price, count / 4)
    return _finite_price_mean((p * h for p, h in samples.values()), fsum(h for _, h in samples.values()))


def reserve_price_gate(today, week, minimum_increase_percent):
    """A positive, fully known week is required for a relative increase."""
    return (today is not None and week is not None and isfinite(today) and isfinite(week)
            and week > 0 and isfinite(minimum_increase_percent) and minimum_increase_percent >= 0
            and today + 1e-12 >= week * (1 + minimum_increase_percent / 100))


def export_price_deduction(config: dict[str, Any]) -> float:
    """Only derive export tariffs when there is no distinct export sensor."""
    export_sensor = config.get(CONF_EXPORT_PRICE_SENSOR)
    if export_sensor and export_sensor != config.get(CONF_PRICE_SENSOR):
        return 0.0
    return float(config.get(CONF_EXPORT_PRICE_TAX_DEDUCTION, DEFAULT_EXPORT_PRICE_TAX_DEDUCTION))


def deduct_export_prices(current, average, windows, all_windows, deduction):
    """Subtract once, after parsing; keep negative prices and source metadata."""
    return (
        current - deduction if current is not None else None,
        average - deduction if average is not None else None,
        [replace(w, price=w.price - deduction) for w in windows],
        [replace(w, price=w.price - deduction) for w in all_windows],
    )


def extract_price_windows(
    attributes: dict[str, Any],
    current_price: float | None,
    price_resolution: str,
    *,
    include_past: bool = False,
    now: datetime | None = None,
) -> list[PlannerWindow]:
    now = now or datetime.now().astimezone()
    raw_entries = list(attributes.get("raw_today", [])) + list(attributes.get("raw_tomorrow", []))
    windows: list[PlannerWindow] = []
    active_window: PlannerWindow | None = None

    for entry in raw_entries:
        start_raw = entry.get("start")
        end_raw = entry.get("end")
        price_raw = entry.get("value")
        if start_raw is None or end_raw is None or price_raw is None:
            continue
        try:
            start = _parse_datetime(start_raw)
            end = _parse_datetime(end_raw)
            price = float(price_raw)
        except (TypeError, ValueError):
            continue
        if start is None or end is None:
            continue
        if start <= now < end:
            active_window = PlannerWindow(start=start, end=end, price=price)
        if not include_past and end <= now:
            continue
        windows.append(PlannerWindow(start=start, end=end, price=price))

    if not windows:
        windows = extract_price_windows_from_series(attributes, now, include_past=include_past)

    if active_window and not any(w.start == active_window.start and w.end == active_window.end for w in windows):
        windows.insert(0, active_window)

    if not windows and current_price is not None:
        windows.append(PlannerWindow(start=now, end=now + timedelta(hours=1), price=current_price))

    if price_resolution == PRICE_RESOLUTION_HOURLY:
        windows = aggregate_price_windows_to_hourly(windows)

    return sorted(windows, key=lambda item: item.start)


def extract_price_average(
    attributes: dict[str, Any],
    windows: list[PlannerWindow],
) -> float | None:
    """Prefer the source sensor daily average, then fall back to the mean."""

    for key in ("average", "mean"):
        value = _coerce_float(attributes.get(key))
        if value is not None:
            return value
    if not windows:
        return None
    return sum(window.price for window in windows) / len(windows)


def extract_price_windows_from_series(
    attributes: dict[str, Any],
    now: datetime,
    *,
    include_past: bool = False,
) -> list[PlannerWindow]:
    """Build price windows from today/tomorrow lists when raw entries are unavailable."""

    today_values = attributes.get("today")
    tomorrow_values = attributes.get("tomorrow")
    if not isinstance(today_values, list):
        return []

    today_windows = series_to_price_windows(
        today_values,
        now.replace(hour=0, minute=0, second=0, microsecond=0),
    )
    tomorrow_windows: list[PlannerWindow] = []
    if isinstance(tomorrow_values, list) and tomorrow_values:
        tomorrow_start = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        tomorrow_windows = series_to_price_windows(tomorrow_values, tomorrow_start)

    if include_past:
        return [*today_windows, *tomorrow_windows]
    return [window for window in [*today_windows, *tomorrow_windows] if window.end > now]


def series_to_price_windows(
    values: list[Any],
    start_time: datetime,
) -> list[PlannerWindow]:
    """Convert a list of prices into planner windows."""

    if not values:
        return []

    interval_minutes = infer_series_interval_minutes(len(values))
    if interval_minutes is None:
        return []

    windows: list[PlannerWindow] = []
    interval = timedelta(minutes=interval_minutes)
    for index, raw_value in enumerate(values):
        price = _coerce_float(raw_value)
        if price is None:
            continue
        start = start_time + (interval * index)
        end = start + interval
        windows.append(PlannerWindow(start=start, end=end, price=price))
    return windows


def infer_series_interval_minutes(item_count: int) -> int | None:
    """Infer interval size from the number of prices in a daily list."""

    if item_count == 24:
        return 60
    if item_count == 48:
        return 30
    if item_count == 96:
        return 15
    return None


def build_neutral_price_windows(
    current_price: float | None,
    *,
    hours: int = 1,
    now: datetime | None = None,
) -> list[PlannerWindow]:
    """Build flat windows so planning can continue without price data."""

    now = now or datetime.now().astimezone()
    neutral_price = current_price if current_price is not None else 0.0
    window_count = max(1, hours)
    return [
        PlannerWindow(
            start=now + timedelta(hours=index),
            end=now + timedelta(hours=index + 1),
            price=neutral_price,
        )
        for index in range(window_count)
    ]


def extend_price_window_tail(
    *,
    windows: list[PlannerWindow],
    horizon_end: datetime,
    fallback_price: float | None,
) -> list[PlannerWindow]:
    if not windows:
        return windows

    extended_windows = sorted(windows, key=lambda item: item.start)
    last_window = extended_windows[-1]
    if last_window.end >= horizon_end:
        return extended_windows

    interval = last_window.end - last_window.start
    if interval <= timedelta(0):
        interval = timedelta(hours=1)
    # Use the last known day's duration-weighted mean, never the final expensive
    # evening slot or a mean contaminated by previously estimated prices.
    known = [w for w in extended_windows if w.price_known]
    known_end = max((w.end for w in known), default=last_window.end)
    day_start = known_end - timedelta(days=1)
    weighted = [(w.price, max(0.0, (min(w.end, known_end) - max(w.start, day_start)).total_seconds()))
                for w in known]
    duration = sum(seconds for _, seconds in weighted)
    fill_price = (sum(price * seconds for price, seconds in weighted) / duration
                  if duration else (fallback_price if fallback_price is not None else last_window.price))
    tail_start = last_window.end
    while tail_start < horizon_end:
        tail_end = min(tail_start + interval, horizon_end)
        extended_windows.append(
            PlannerWindow(
                start=tail_start,
                end=tail_end,
                price=fill_price,
                price_known=False,
            )
        )
        tail_start = tail_end

    return extended_windows


def select_contiguous_price_window(
    windows: list[PlannerWindow],
    *,
    now: datetime,
    duration_hours: float,
    cheapest: bool,
    whole_hour_start: bool,
    day_offset: int = 0,
) -> dict[str, str | float] | None:
    """Select the cheapest or most expensive contiguous window for a local day."""

    duration = timedelta(hours=max(duration_hours, 0.0))
    if duration <= timedelta(0):
        return None

    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=day_offset)
    day_end = day_start + timedelta(days=1)
    clipped_windows = _clip_windows_to_range(windows, day_start, day_end)
    if not clipped_windows:
        return None

    latest_start = day_end - duration
    candidate_starts = sorted(
        {
            window.start
            for window in clipped_windows
            if day_start <= window.start <= latest_start
            and (
                not whole_hour_start
                or (window.start.minute == 0 and window.start.second == 0 and window.start.microsecond == 0)
            )
        }
    )

    best: dict[str, str | float] | None = None
    for candidate_start in candidate_starts:
        candidate_end = candidate_start + duration
        weighted = _weighted_average_price(clipped_windows, candidate_start, candidate_end)
        if weighted is None:
            continue
        if best is None or (
            weighted < float(best["average_price"]) if cheapest else weighted > float(best["average_price"])
        ):
            best = {
                "start": candidate_start.isoformat(),
                "end": candidate_end.isoformat(),
                "average_price": round(weighted, 6),
                "duration_hours": round(duration.total_seconds() / 3600, 3),
            }

    return best


def aggregate_price_windows_to_hourly(windows: list[PlannerWindow]) -> list[PlannerWindow]:
    if not windows:
        return windows
    grouped: dict[datetime, list[PlannerWindow]] = {}
    for window in windows:
        hour_start = window.start.replace(minute=0, second=0, microsecond=0)
        grouped.setdefault(hour_start, []).append(window)

    aggregated: list[PlannerWindow] = []
    for hour_start, grouped_windows in grouped.items():
        grouped_windows = sorted(grouped_windows, key=lambda item: item.start)
        aggregated.append(
            PlannerWindow(
                start=hour_start,
                end=max(window.end for window in grouped_windows),
                price=round(sum(window.price for window in grouped_windows) / len(grouped_windows), 6),
            )
        )
    return sorted(aggregated, key=lambda item: item.start)


def _clip_windows_to_range(
    windows: list[PlannerWindow],
    start: datetime,
    end: datetime,
) -> list[PlannerWindow]:
    clipped: list[PlannerWindow] = []
    for window in windows:
        clipped_start = max(window.start, start)
        clipped_end = min(window.end, end)
        if clipped_end <= clipped_start:
            continue
        clipped.append(PlannerWindow(start=clipped_start, end=clipped_end, price=window.price))
    return sorted(clipped, key=lambda item: item.start)


def _weighted_average_price(
    windows: list[PlannerWindow],
    start: datetime,
    end: datetime,
) -> float | None:
    weighted_price = 0.0
    covered_seconds = 0.0
    expected_seconds = (end - start).total_seconds()

    for window in windows:
        overlap_start = max(start, window.start)
        overlap_end = min(end, window.end)
        if overlap_end <= overlap_start:
            continue
        overlap_seconds = (overlap_end - overlap_start).total_seconds()
        weighted_price += window.price * overlap_seconds
        covered_seconds += overlap_seconds

    if covered_seconds < expected_seconds - 1:
        return None
    return weighted_price / covered_seconds if covered_seconds > 0 else None


def _parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    return datetime.fromisoformat(value)


def _coerce_float(value: Any, default: float | None = None) -> float | None:
    if value in (None, "unknown", "unavailable", ""):
        return default
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return default
