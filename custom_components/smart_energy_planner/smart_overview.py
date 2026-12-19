"""Whole-home statistics, independent of price-window and battery policy."""
from datetime import datetime, timedelta, timezone
from math import isfinite

from .battery_forecast import extract_solar_windows
from .const import (
    CONF_EXPORT_PRICE_SENSOR, CONF_PRICE_RESOLUTION, CONF_PRICE_SENSOR,
    CONF_SOLCAST_TODAY_SENSOR, DEFAULT_PRICE_RESOLUTION, PRICE_RESOLUTION_HOURLY,
    PRICE_RESOLUTION_QUARTER_HOURLY, RUNTIME_STATE,
)
from .price_helpers import export_price_deduction
from .price_models import PlannerWindow

UTC = timezone.utc
HOUR = timedelta(hours=1)
WEEK_STATE = 'overview_daily_prices'


def day_bounds(now):
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return start.astimezone(UTC), (start + timedelta(days=1)).astimezone(UTC)


def _clip(rows, start, end, *, energy=False):
    """Normalize intervals onto UTC, preserving elapsed time across DST."""
    clipped = []
    for left, right, value in rows:
        left, right = left.astimezone(UTC), right.astimezone(UTC)
        a, b = max(left, start), min(right, end)
        if a < b and isfinite(value):
            clipped.append((a, b, value * ((b-a)/(right-left)) if energy else value))
    return sorted(set(clipped))


def _complete(rows, start, end):
    for left, right, _ in rows:
        if left != start:
            return False
        start = right
    return start == end


def _weighted(rows):
    return sum((right-left)/HOUR * value for left, right, value in rows)


def day_price_metrics(windows, now):
    start, end = day_bounds(now)
    rows = _clip(((w.start, w.end, w.price) for w in windows), start, end)
    if not _complete(rows, start, end):
        return {}
    result = {
        'average_price': _weighted(rows)/((end-start)/HOUR),
        'lowest_price': min(row[2] for row in rows),
        'highest_price': max(row[2] for row in rows),
    }
    hour_starts = (start+i*HOUR for i in range((end-start)//HOUR))
    hours = [(left, _weighted(_clip(rows, left, left+HOUR))) for left in hour_starts]
    result['cheapest_hour'] = min(hours, key=lambda pair: pair[1])[0]
    result['most_expensive_hour'] = max(hours, key=lambda pair: pair[1])[0]
    return result


def update_week(state, source, now, value):
    """Seven local dates, including today; never combine different tariffs."""
    dates = [(now.date()-timedelta(days=i)).isoformat() for i in range(7)]
    old = state.get('days', {}) if state.get('source') == source else {}
    days = {day: old[day] for day in dates if day in old}
    if value is not None:
        days[dates[0]] = value
    state.update(source=source, days=days)
    return sum(days.values())/len(dates) if len(days) == len(dates) else None


def remaining_grid(start, end, demand, solar, buy, sell):
    """Time-align generation, demand and tariffs. Costs exclude battery dispatch."""
    start = start.astimezone(UTC)
    demand = _clip(demand, start, end, energy=True)
    solar = _clip(solar, start, end, energy=True)
    if not _complete(demand, start, end) or not _complete(solar, start, end):
        return None, None
    buys = _clip(((w.start, w.end, w.price) for w in buy), start, end)
    sells = _clip(((w.start, w.end, w.price) for w in sell), start, end)
    boundaries = sorted({t for rows in (demand, solar, buys, sells) for row in rows for t in row[:2]})
    imported = cost = 0.
    known_cost = True
    for left, right in zip(boundaries, boundaries[1:]):
        net = sum(row[2] for row in _clip(demand, left, right, energy=True)) - sum(
            row[2] for row in _clip(solar, left, right, energy=True))
        imported += max(0., net)
        if abs(net) < 1e-10:
            continue
        tariff = _clip(buys if net > 0 else sells, left, right)
        if len(tariff) != 1 or not _complete(tariff, left, right):
            known_cost = False
        else:
            cost += net*tariff[0][2]
    return round(imported, 3), round(cost, 4) if known_cost else None


def _number(value):
    try:
        number = float(value)
        return number if isfinite(number) else None
    except (ValueError, TypeError):
        return None


def _timestamp(value):
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
        return parsed if parsed.tzinfo is not None else None
    except (ValueError, TypeError):
        return None


def _series_prices(values, start, end):
    if not isinstance(values, list) or not values:
        return []
    step = (end-start)/len(values)
    if step not in (HOUR, HOUR/4):
        return []
    return [PlannerWindow(start+i*step, start+(i+1)*step, price)
            for i, value in enumerate(values) if (price := _number(value)) is not None]


def _prices(state, now, resolution):
    if state is None or state.state in ('unknown', 'unavailable'):
        return []
    attributes = state.attributes
    raw = attributes.get('raw_today')
    raw = raw if isinstance(raw, (list, tuple)) else []
    windows = []
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        start, end = _timestamp(entry.get('start')), _timestamp(entry.get('end'))
        price = _number(entry.get('value'))
        if start is not None and end is not None and price is not None:
            windows.append(PlannerWindow(start.astimezone(UTC), end.astimezone(UTC), price))
    if not windows:
        start, end = day_bounds(now)
        windows = _series_prices(attributes.get('today'), start, end)
    if resolution == PRICE_RESOLUTION_HOURLY:
        start, end = day_bounds(now)
        rows = _clip(((w.start, w.end, w.price) for w in windows), start, end)
        hourly = []
        for i in range((end-start)//HOUR):
            left = start+i*HOUR
            right = left+HOUR
            hour = _clip(rows, left, right)
            if _complete(hour, left, right):
                hourly.append(PlannerWindow(left, right, _weighted(hour)))
        return hourly
    if resolution == PRICE_RESOLUTION_QUARTER_HOURLY:
        windows = [w for w in windows if w.end-w.start == HOUR/4]
    return windows


def _solar(state, now):
    if state is None or state.state in ('unknown', 'unavailable'):
        return None, []
    attrs = state.attributes
    total = _number(attrs.get('estimate'))
    if total is None:
        total = _number(state.state)
    start, end = day_bounds(now)
    if total == 0:
        return 0., [(start, end, 0.)]
    # The daily number can be usable even if the detailed curve is missing.
    detail = attrs.get('detailedForecast') or attrs.get('detailedHourly') or []
    if not isinstance(detail, list) or any(
            not isinstance(row, dict) or _timestamp(row.get('period_start')) is None
            or (value := _number(row.get('pv_estimate'))) is None or value < 0 for row in detail):
        return total if total is not None and total >= 0 else None, []
    windows = [(w.start, w.end, w.forecast_kwh) for w in extract_solar_windows(attrs, include_past=True)]
    if total is None:
        today = _clip(windows, start, end, energy=True)
        if _complete(today, start, end):
            total = sum(row[2] for row in today)
    return total if total is not None and total >= 0 else None, windows


async def async_overview_metrics(coordinator, now, result):
    config = coordinator._config
    def entity(key):
        return coordinator._config_entity_id(key)
    def state(key):
        return coordinator.hass.states.get(entity(key)) if entity(key) else None

    resolution = config.get(CONF_PRICE_RESOLUTION) or DEFAULT_PRICE_RESOLUTION
    prices = _prices(state(CONF_PRICE_SENSOR), now, resolution)
    metrics = day_price_metrics(prices, now)
    runtime = coordinator.hass.data[RUNTIME_STATE][coordinator.planner_entry.entry_id]
    week = dict(runtime.get(WEEK_STATE, {}))
    signature = f'{entity(CONF_PRICE_SENSOR)}:{resolution}:{now.tzinfo}'
    metrics['average_week_price'] = update_week(week, signature, now, metrics.get('average_price'))
    if week != runtime.get(WEEK_STATE):
        await coordinator._async_persist_runtime_state({**runtime, WEEK_STATE: week})
        runtime[WEEK_STATE] = week

    local = getattr(getattr(coordinator, 'shared_sources', None), 'solar', None)
    selected = config.get('solar_subentry_id')
    if local and not entity(CONF_SOLCAST_TODAY_SENSOR) and (not selected or selected == local.subentry_id):
        forecast = local.current(now)
        solar_total = forecast['today'] if forecast else None
        solar = [(w.start, w.end, w.forecast_kwh) for w in local.windows(now)]
    else:
        solar_total, solar = _solar(state(CONF_SOLCAST_TODAY_SENSOR), now)
    metrics['estimated_solar_today'] = solar_total
    metrics['estimated_home_demand_today'] = (result.estimated_total_home_demand_kwh
        if result.status in ('ready', 'ready_with_warnings') else None)
    demand = [(datetime.fromisoformat(row['start']), datetime.fromisoformat(row['end']), row['estimated_kwh'])
              for row in result.estimated_hourly_home_demand]
    if entity(CONF_EXPORT_PRICE_SENSOR) and entity(CONF_EXPORT_PRICE_SENSOR) != entity(CONF_PRICE_SENSOR):
        exports = _prices(state(CONF_EXPORT_PRICE_SENSOR), now, resolution)
    else:
        deduction = export_price_deduction(config)
        exports = [PlannerWindow(w.start, w.end, w.price-deduction) for w in prices]
    _, end = day_bounds(now)
    metrics['estimated_grid_remaining'], metrics['estimated_cost_remaining'] = remaining_grid(
        now, end, demand, solar, prices, exports)
    return metrics
