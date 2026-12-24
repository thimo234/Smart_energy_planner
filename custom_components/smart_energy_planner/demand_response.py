"""Conservative time shifting of demand using household switch history."""
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime, time, timedelta, timezone
from statistics import fmean


KINDS = {'cheapest': 'cheap', 'most_expensive': 'expensive'}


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


def _hours(mask):
    return [sum(mask[q:q+4])/4 for q in range(0, 96, 4)]


def _fit(kind, day, days, exposure, temperatures):
    """Match the same local hour on different days; ignore the other signal's hours."""
    prior = [d for d in exposure[kind] if d in days and d < day]
    other = exposure.get('cheap' if kind == 'expensive' else 'expensive', {})
    total = weight = 0.
    support, controls = set(), set()
    sign = 1 if kind == 'cheap' else -1
    means = {d: fmean(days[d]) for d in prior}
    for h in range(24):
        eligible = [d for d in prior if not other.get(d, (0,)*24)[h]]
        for a in eligible:
            active = exposure[kind][a][h]
            if active < .5:
                continue
            for b in eligible:
                if exposure[kind][b][h]:
                    continue
                diff = (days[a][h]-means[a]) - (days[b][h]-means[b])
                w = 1/(1+((day-a).days+(day-b).days)/14)
                if (a.weekday() < 5) != (b.weekday() < 5):
                    w *= .35
                if a in temperatures and b in temperatures:
                    w /= 1+abs(temperatures[a]-temperatures[b])/4
                total += w * max(-.6, min(.6, diff/active))
                weight += w
                if sign * diff > .01:
                    support.add(a)
                    controls.add(b)
    if len(prior) < 4 or min(len(support), len(controls)) < 2 or not weight:
        return 0.
    return sign * max(0., sign * total/weight) * .65


def _corrections(day, days, switches, exposure, temperatures, first=0, weight=1.):
    """Return only fitted signals with a window in the remaining quarters."""
    from .demand_forecast import _sample_dates
    samples = _sample_dates(days, day)
    if not samples or first >= 96:
        return {}
    corrections = {}
    for kind, masks in switches.items():
        if day not in masks or not any(masks[day][first:]):
            continue
        effect = weight * _fit(kind, day, days, exposure, temperatures)
        if not effect:
            continue
        # Subtract the signal already present in the baseline's clock-hour samples.
        previous = [exposure[kind][d] for d in samples if d in exposure[kind]]
        if not previous:
            continue
        usual = [fmean(hour) for hour in zip(*previous)]
        corrections[kind] = [effect*(masks[day][q]-usual[q//4])/4 for q in range(first, 96)]
    return corrections


def _shift(values, corrections, first=0):
    if not corrections:
        return values
    delta = [0.]*first + [sum(parts) for parts in zip(*corrections.values())]
    # Centre only on remaining quarters. Limit both the withdrawal and the gain;
    # scale the larger side down, never raise daily energy to fill a window.
    centre = fmean(delta[first:])
    limit = min(.075, .5*fmean(values[first:]))
    for q in range(first, 96):
        delta[q] = max(-min(limit, .4*values[q]), min(limit, delta[q]-centre))
    up = sum(max(0, v) for v in delta)
    down = -sum(min(0, v) for v in delta)
    if min(up, down) < 1e-8:
        return values
    return [v + x*min(up, down)/(up if x > 0 else down) for v, x in zip(values, delta)]


def _program(values, day, days, masks, first=0):
    """Shift half the flexible energy only for repeated short, start-aligned loads."""
    def start(d):
        mask = masks.get(d)
        if not mask or not any(mask):
            return None
        q = mask.index(1)
        if q == 0:
            # Midnight is a start only after a known off quarter.
            previous = masks.get(d-timedelta(days=1))
            if previous is None or len(previous) != 96 or previous[-1] != 0:
                return None
        # Avoid ambiguous split windows and programs crossing midnight.
        if q <= 84 and not any(mask[q+sum(mask):]):
            return q
        return None

    target = start(day)
    if target is None or target < first:
        return values
    shapes, starts = [], set()
    nearby = matches = 0
    for d, hours in days.items():
        if d >= day:
            continue
        q = start(d)
        if q is None:
            continue
        # Do not extrapolate a night routine to an unfamiliar evening window.
        close = abs(target-q) <= 8
        nearby += close
        floor = min(hours)
        excess = [v-floor for v in hours]
        block = excess[q//4:q//4+3]
        amount = sum(block)
        if amount > .1 and amount >= .6*sum(excess):
            shapes.append([v/amount for v in block])
            starts.add(q//4)
            matches += close
    if len(shapes) < 3 or len(starts) < 2 or matches < 2 or 2*matches <= nearby:
        return values
    floor = min(values[first:])
    shifted = values[:first] + [(v+floor)/2 for v in values[first:]]
    amount = sum(values[first:])-sum(shifted[first:])
    if amount < 1e-8:
        return values
    for i, parts in enumerate(zip(*shapes)):
        for q in range(target+4*i, target+4*i+4):
            shifted[q] += amount*fmean(parts)/4
    return shifted


def _replay(days, switches, exposure, temperatures, weight, *, program=False):
    """Paired clock-only baseline vs shift with observed switches, not saved forecasts."""
    from .demand_forecast import _samples
    errors = defaultdict(list)
    validated = defaultdict(int)
    for day in sorted(days):
        if not any(day in masks for masks in switches.values()):
            continue
        samples = _samples(days, day)
        if not samples:
            continue
        base = [fmean(hour)/4 for hour in zip(*samples) for _ in range(4)]
        corrections = _corrections(day, days, switches, exposure, temperatures, weight=weight)
        if program:
            if 'cheap' not in corrections:
                continue
            moved = _program(base, day, days, switches['cheap'])
        else:
            moved = _shift(base, corrections)
        if moved is base:
            continue
        # Redistribution can hurt a recorded window even when its own signal didn't fit.
        recorded = {kind: masks[day] for kind, masks in exposure.items() if day in masks}
        for h, actual in enumerate(days[day]):
            q = 4*h
            pair = (abs(sum(base[q:q+4])-actual), abs(sum(moved[q:q+4])-actual))
            errors['all'].append(pair)
            for kind, hours in recorded.items():
                if hours[h]:
                    errors[kind].append(pair)
                    if kind in corrections:
                        validated[kind] += 1
    replay = {key: dict(hours=len(pairs), before_mae_kwh=round(fmean(a for a, _ in pairs), 6),
                        after_mae_kwh=round(fmean(b for _, b in pairs), 6))
              for key, pairs in errors.items()}
    return replay, validated


def _validated_replay(corrections, days, switches, exposure, temperatures, cache, weight):
    """Removing a signal changes redistribution: replay the remaining model anew."""
    while corrections:
        kinds = tuple(corrections)
        if kinds not in cache:
            model = {kind: switches[kind] for kind in kinds}
            cache[kinds] = _replay(days, model, exposure, temperatures, weight)
        replay, validated = cache[kinds]
        eligible = {k: v for k, v in corrections.items() if validated[k] >= 2}
        if len(eligible) == len(corrections):
            return eligible, replay
        corrections = eligible
    return {}, {}


def _gain(replay):
    return (replay.get('all', {}).get('hours', 0) >= 48 and
            all(v['after_mae_kwh'] < v['before_mae_kwh'] for v in replay.values()))


def adjust(profile, days, switches, observed, now, *, device=False, scheduled=False):
    weight = 1.5 if device else 1.
    days = {d: v for d, v in days.items() if d < now.date()}
    temps = defaultdict(list)
    for at, value in observed.items():
        if value is not None:
            temps[at.astimezone(now.tzinfo).date()].append(value)
    temperatures = {d: fmean(v) for d, v in temps.items() if len(v) >= 12}
    exposure = {kind: {d: _hours(mask) for d, mask in masks.items()} for kind, masks in switches.items()}
    cache = {}
    info = {'replay': {}, 'shifted_kwh': 0., 'status': 'insufficient_signal'}
    info['matched_signals'] = [k for k in switches if _fit(k, now.date(), days, exposure, temperatures)]
    if scheduled:
        info['status'] = 'scheduled'
        return profile, info
    result = dict(profile)
    by_day = defaultdict(list)
    for t in sorted(profile):
        by_day[t.astimezone(now.tzinfo).date()].append(t)
    for day, grid in by_day.items():
        if len(grid) != 96:
            continue
        first = sum(t < now.astimezone(timezone.utc) for t in grid)
        corrections = _corrections(day, days, switches, exposure, temperatures, first, weight)
        values = [profile[t] for t in grid]
        if device and 'cheap' in corrections:
            moved = _program(values, day, days, switches['cheap'], first)
            if moved is not values:
                if 'program' not in cache:
                    cache['program'] = _replay(days, {'cheap': switches['cheap']}, exposure,
                                               temperatures, weight, program=True)
                trial, validated = cache['program']
                if validated['cheap'] >= 2 and _gain(trial):
                    result.update(zip(grid, moved))
                    info.update(status='active', model='cheap_start', replay=trial)
                    continue
        corrections, replay = _validated_replay(corrections, days, switches, exposure, temperatures, cache, weight)
        if replay.get('all', {}).get('hours', 0) < 48:
            if not info['replay']:
                info['replay'] = replay
            continue
        if not _gain(replay):
            if info['status'] == 'insufficient_signal':
                info.update(status='no_replay_gain', replay=replay)
            continue
        moved = _shift(values, corrections, first)
        if moved is not values and info['status'] != 'active':
            info.update(status='active', model='window', replay=replay)
        result.update(zip(grid, moved))
    info['shifted_kwh'] = round(sum(max(0, result[t]-v) for t, v in profile.items()), 6)
    return result, info
