"""Learn when each load runs relative to the household price windows."""
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime, time, timedelta, timezone
from statistics import fmean


KINDS = {'cheapest': 'cheap', 'most_expensive': 'expensive'}
AFTER_START = 6  # hours after a cheap window opens, each with its own effect
MIN_DAYS = 7
HALF_LIFE = 14  # days
SHRINK = 1.5  # days of evidence that pull an effect towards zero


def select_sensors(states):
    candidates = defaultdict(list)
    for state in states:
        if state and state.attributes.get('planner_kind') == 'price_window':
            kind = KINDS.get(state.attributes.get('price_window_type'))
            if kind:
                candidates[kind].append(state)
    return {kind: items[0] for kind, items in candidates.items() if len(items) == 1
            and items[0].state in ('on', 'off') and not items[0].attributes.get('source_errors')}


def _grid(day, tz):
    start = datetime.combine(day, time(), tz)
    if start.utcoffset() != (start+timedelta(days=1)).utcoffset():
        return []
    return [(start+timedelta(minutes=15*q, seconds=450)).timestamp() for q in range(96)]


def past_days(rows, now):
    """Sample actual switches at quarter midpoints, allowing late HA updates."""
    rows = sorted(rows, key=lambda row: row.last_updated.timestamp())
    stamps = [row.last_updated.timestamp() for row in rows]
    result = {}
    if not stamps:
        return result
    for age in range(1, 29):
        day = now.date()-timedelta(days=age)
        grid = _grid(day, now.tzinfo)
        if not grid or stamps[0] > grid[0]:
            continue
        values = [rows[bisect_right(stamps, t)-1].state for t in grid]
        if 'off' in values and all(v in ('on', 'off') for v in values):
            result[day] = [int(v == 'on') for v in values]
    return result


def planned_days(kind, attrs, now):
    windows = ([attrs, attrs.get('tomorrow_cheapest_price_window')] if kind == 'cheap'
               else attrs.get('planned_price_peak_windows') or [])
    result = {}
    for window in windows:
        if not isinstance(window, Mapping):
            continue
        try:
            a, b = (datetime.fromisoformat(str(window[key])) for key in ('start', 'end'))
        except (KeyError, ValueError):
            continue
        if not a.tzinfo or not b.tzinfo or not 0 < b.timestamp()-a.timestamp() <= 86400:
            continue
        for offset in range(3):
            day = now.date()+timedelta(days=offset)
            grid = _grid(day, now.tzinfo)
            if any(a.timestamp() <= t < b.timestamp() for t in grid):
                mask = result.setdefault(day, [0]*96)
                for i, t in enumerate(grid):
                    if a.timestamp() <= t < b.timestamp():
                        mask[i] = 1
    return result


def _exposure(day, switches):
    """Per quarter: which effect applies, or None when a signal is unknown."""
    rows = [[0]*96 for _ in range(AFTER_START+1)]
    cheap = switches.get('cheap')
    if cheap is not None:
        if day not in cheap:
            return None
        # A window opened yesterday evening still counts after midnight.
        previous = cheap.get(day-timedelta(days=1)) or [cheap[day][0]]*96
        mask = previous + cheap[day]
        opened = None
        for q in range(1, 192):
            if mask[q] and not mask[q-1]:
                opened = q
            if q >= 96 and opened is not None and q-opened < 4*AFTER_START:
                rows[(q-opened)//4][q-96] = 1
        if mask[96] and cheap.get(day-timedelta(days=1)) is None:
            # Without yesterday, a window open at midnight starts there.
            for q in range(4*AFTER_START):
                if not any(row[q] for row in rows):
                    rows[q//4][q] = 1
    expensive = switches.get('expensive')
    if expensive is not None:
        if day not in expensive:
            return None
        rows[AFTER_START] = expensive[day]
    return rows


def _learn(days, switches, now):
    """Clock profile, energy after a cheap start and the share left at peak prices.

    A thermostat that is off removes nearly all use, whatever the hour: hence a
    share for peak windows and an amount for loads that a cheap window starts.
    Days are scaled to one energy level: this learns timing, not the amount.
    """
    known = {d: e for d in days if sum(days[d]) > .05 and (e := _exposure(d, switches))}
    if len(known) < MIN_DAYS:
        return None
    level = fmean(sum(days[d]) for d in known)
    data = []
    for d, exposure in known.items():
        hours = [[sum(row[q:q+4])/4 for q in range(0, 96, 4)] for row in exposure]
        data.append((.5**((now.date()-d).days/HALF_LIFE), [v*level/sum(days[d]) for v in days[d]],
                     [[(h, x) for h, x in enumerate(row) if x] for row in hours[:-1]], hours[-1]))
    clock, effects, left = [level/24]*24, [0.]*AFTER_START, 1.
    for _ in range(12):
        loads = []
        for *_, rows, _peak in data:
            load = [0.]*24
            for effect, row in zip(effects, rows):
                for h, x in row:
                    load[h] += effect*x
            loads.append(load)
        for h in range(24):
            # An hour that is nearly always switched off says little about itself.
            above, below = .2*level/24, .2
            for (weight, actual, _, peak), load in zip(data, loads):
                open_share = 1-(1-left)*peak[h]
                above += weight*open_share*(actual[h]-load[h])
                below += weight*open_share**2
            clock[h] = max(0., above/below)
        above = below = SHRINK*(level/24)**2
        for (weight, actual, _, peak), load in zip(data, loads):
            for h, x in enumerate(peak):
                if x:
                    base = x*clock[h]
                    above += weight*base*(actual[h]-load[h]-(1-x)*clock[h])
                    below += weight*base*base
        left = min(2., max(0., above/below))
        rests = [[actual[h]-load[h]-clock[h]*(1-(1-left)*peak[h]) for h in range(24)]
                 for (_, actual, _, peak), load in zip(data, loads)]
        for j, old in enumerate(effects):
            above, below = 0., SHRINK
            for (weight, _, rows, _peak), rest in zip(data, rests):
                for h, x in rows[j]:
                    above += weight*x*(rest[h] + old*x)
                    below += weight*x*x
            effects[j] = above/below
            for (*_, rows, _peak), rest in zip(data, rests):
                for h, x in rows[j]:
                    rest[h] -= (effects[j]-old)*x
    return clock, effects, left, len(known)


def adjust(profile, days, switches, now, *, intraday=1.):
    """Place each day's predicted energy around its known price windows.

    `intraday` is the factor already applied to the rest of today.
    """
    info = {'status': 'insufficient_signal', 'training_days': 0, 'days': []}
    learned = _learn({d: v for d, v in days.items() if d < now.date()}, switches, now) if switches else None
    if not learned:
        return dict(profile), info
    clock, effects, left, info['training_days'] = learned
    info.update(status='waiting_for_windows', share_left_in_expensive_window=round(left, 3),
                after_cheap_start_kwh=[round(v, 3) for v in effects])
    result = dict(profile)
    by_day = defaultdict(list)
    for t in sorted(profile):
        by_day[t.astimezone(now.tzinfo).date()].append(t)
    for day, grid in by_day.items():
        published = {kind: masks for kind, masks in switches.items() if day in masks}
        if len(grid) != 96 or not published:
            continue
        exposure = _exposure(day, published)
        shape = [max(0., clock[q//4]*(left if exposure[-1][q] else 1.)
                     + sum(e*row[q] for e, row in zip(effects, exposure)))/4 for q in range(96)]
        level = sum(profile[t] / (intraday if day == now.date() and t >= now else 1.) for t in grid)
        if sum(shape) <= 0:
            continue
        for t, value in zip(grid, shape):
            if t >= now:
                result[t] = value * level/sum(shape) * (intraday if day == now.date() else 1.)
        info['status'] = 'active'
        info['days'].append(day.isoformat())
    return result, info
