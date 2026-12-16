"""Bounded optimizer over policy-validated battery command schedules."""

from collections import deque
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from math import isfinite
from statistics import median
from time import monotonic

SOLAR = 'laden_met_zonne_energie'
HOME = 'ontladen'
GRID = 'laden_van_net'
EXPORT = 'ontladen_naar_net'
IDLE = 'accu_uit'
EPSILON = .005
_PARTIAL_OVERNIGHT_UNUSED_LIMIT_KWH = .5
_SWITCH_COST = .01
_NORMAL_BUDGET = (12, .25)  # candidates, seconds per search
_MANUAL_BUDGET = (24, .50)

MIN_BATTERY_PAUSE = timedelta(minutes=30)


@dataclass(frozen=True, slots=True)
class BatteryScore:
    cost: float  # Incremental grid bill versus leaving the battery idle.
    peak: float
    end: float
    switches: int
    incomplete_grid_fill: bool
    completed_solar_fill: bool
    night_topup_completed: bool = False
    unspent_grid_kwh: float = 0.
    spent_grid_kwh: float = 0.
    retained_initial_kwh: float = 0.
    completed_grid_fill: bool = False
    reserve_grid_cost: float = 0.
    partial_solar_basis: float | None = None  # Foregone export; never a historical grid cost.
    peak_home_tariff: float = 0.
    measured_cost: float | None = None  # FIFO cost of metered household discharge only.
    opening_used_kwh: float = 0.
    refill_cost: float | None = None  # Opening stock consumed by a priced refill.


@dataclass(slots=True)
class _GridBatch:
    bought: float = 0.
    cost: float = 0.
    highest_price: float = float('-inf')
    used: float = 0.
    value: float = 0.


def instant(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(UTC) if value.tzinfo is not None else value


def battery_direction(mode):
    if mode in (GRID, SOLAR):
        return 'charge'
    if mode in (HOME, EXPORT):
        return 'discharge'
    return None


def _battery_blocks(windows):
    """Group adjacent commands by physical direction, not source or price."""
    block = []
    for window in windows:
        direction = battery_direction(window['mode'])
        if direction is None:
            continue
        if block and (instant(block[-1]['end']) != instant(window['start'])
                      or direction != battery_direction(block[-1]['mode'])):
            yield block
            block = []
        block.append(window)
    if block:
        yield block


def battery_timing_context(previous, now, wait_until=None):
    """Recover the active block at the boundary, or a real idle cooldown."""
    now = instant(now)
    wait_until = instant(wait_until) if wait_until else now
    last_end = None
    for block in _battery_blocks(previous):
        start, end = instant(block[0]['start']), instant(block[-1]['end'])
        if start >= now:
            break
        if end >= now:
            if wait_until > now:
                return None, wait_until
            return (battery_direction(block[0]['mode']), start, end), wait_until
        last_end = end
    if last_end is not None:
        wait_until = max(wait_until, last_end + MIN_BATTERY_PAUSE)
    return None, wait_until


def enforce_battery_block_timing(windows, *, now, context):
    """Only remove command time; the optimizer replays the retained commands."""
    running, available_at = context
    current = instant(now)
    last_active_end = current if running else None
    kept = []
    for block in _battery_blocks(windows):
        start, end = max(current, instant(block[0]['start'])), instant(block[-1]['end'])
        # Only an actual idle interval starts a pause. A direct change of
        # direction or source is not a stop, regardless of command duration.
        if last_active_end is not None and start > last_active_end:
            start = max(start, last_active_end + MIN_BATTERY_PAUSE)
        start = max(start, available_at)
        if end <= start:
            continue
        for window in block:
            begin = max(start, instant(window['start']))
            finish = min(end, instant(window['end']))
            if begin < finish:
                kept.append(_battery_slice(window, begin, finish, now.tzinfo))
        last_active_end = end

    # Return explicit idle intervals so the scheduler cannot hold a preceding
    # command across a skipped block or until the next tariff boundary.
    if not windows:
        return []
    if kept == [w for w in windows if battery_direction(w['mode'])]:
        return windows
    result = []
    cursor = max(current, instant(windows[0]['start']))
    for window in kept:
        start = instant(window['start'])
        if cursor < start:
            result.append(_battery_idle(cursor, start, now.tzinfo, window))
        result.append(window)
        cursor = instant(window['end'])
    end = instant(windows[-1]['end'])
    if cursor < end:
        result.append(_battery_idle(cursor, end, now.tzinfo, windows[-1]))
    return result


def _battery_slice(window, start, end, tz):
    if start == instant(window['start']) and end == instant(window['end']):
        return window
    return {**window, 'start': start.astimezone(tz).isoformat() if tz else start.isoformat(),
            'end': end.astimezone(tz).isoformat() if tz else end.isoformat(),
            'usable_hours': (end - start).total_seconds() / 3600}


def _battery_idle(start, end, tz, nearby):
    return {'start': start.astimezone(tz).isoformat() if tz else start.isoformat(),
            'end': end.astimezone(tz).isoformat() if tz else end.isoformat(),
            'mode': IDLE, 'price': nearby.get('price', 0.),
            'usable_hours': (end - start).total_seconds() / 3600}


def next_battery_timing_state(windows, now, context):
    """Remember elapsed time only for commands that were actually published."""
    running, wait_until = context
    previous = [w for w in windows if battery_direction(w['mode'])]
    if running:
        active = previous[0] if previous and instant(previous[0]['start']) == instant(now) else None
        if active and battery_direction(active['mode']) == running[0]:
            previous[0] = {**active, 'start': running[1].isoformat()}
        elif not active:
            wait_until = max(wait_until, instant(now) + MIN_BATTERY_PAUSE)
    return {'windows': previous, 'wait_until': wait_until.isoformat()}


def executable_windows(windows, cutoff):
    limit = instant(cutoff)
    result = []
    for window in windows:
        start, end = instant(window['start']), instant(window['end'])
        if start < limit:
            result.append(window if end <= limit else {**window, 'end': cutoff.isoformat(),
                          'usable_hours': (limit - start).total_seconds() / 3600})
    return result


def home_discharge_commitment(state, windows, now):
    """Keep the first published home block following a charge fixed."""
    now = instant(now)
    previous = state.get('windows', ())
    original = state.get('home_discharge_commitment')
    new_charges = [w for w in previous if original
                   and battery_direction(w['mode']) == 'charge'
                   and instant(original[2]) < instant(w['start']) <= now
                   and (instant(original[0]) <= instant(w['start'])
                        or any(home['mode'] == HOME and not home.get('standby')
                               and instant(home['start']) >= instant(w['end'])
                               for home in previous))]
    if original and not new_charges and (
            instant(original[2]) <= now or any(battery_direction(w['mode']) == 'charge'
                and instant(w['start']) == instant(original[2]) for w in windows)):
        return original
    boundary = max([now, *(instant(w['end']) for w in new_charges)])
    # A home-only schedule is not evidence that a specific charge was paired
    # with it. Seed only from a published charge and its subsequent home use.
    charge_start = instant(new_charges[0]['start']) if new_charges else None
    start = end = None
    for window in windows:
        begin, finish = instant(window['start']), instant(window['end'])
        if battery_direction(window['mode']) == 'charge' and start is None:
            charge_start = instant(window['start'])
            boundary = max(boundary, finish)
            continue
        if charge_start is None or finish <= boundary:
            continue
        if window['mode'] != HOME or window.get('standby') or (end and begin != end):
            if start is not None:
                break
            continue
        start = start or begin
        end = finish
    return [start.isoformat(), end.isoformat(), charge_start.isoformat()] if start is not None else None


def command_key(windows, now, *, include_standby=False):
    """Identify remaining mode transitions; economic replay also matches standby."""
    result = []
    for window in windows:
        if window.get('mode') not in (SOLAR, GRID, HOME, EXPORT) or not {'start', 'end'} <= window.keys():
            continue
        start, end = max(instant(now), instant(window['start'])), instant(window['end'])
        if end <= start:
            continue
        mode = window['mode'], include_standby and bool(window.get('standby'))
        if result and result[-1][1:] == (start, mode):
            start = result.pop()[0]
        result.append((start, end, mode))
    return tuple(result)


def feedback_pattern(windows):
    """A reusable preference: charge sources, night import and export use."""
    modes = {w.get('mode') for w in windows}
    night = any(w.get('mode') == GRID and 'start' in w and 0 <= datetime.fromisoformat(w['start']).hour < 7
                for w in windows)
    return GRID in modes, SOLAR in modes, night, EXPORT in modes


def night_topup_target(slots, now, initial, capacity, max_charge):
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    if now.hour >= 7:
        day += timedelta(days=1)
    night_end = day + timedelta(hours=7)
    solar = [s for s in slots if s['start'].date() == day.date()
             and instant(s['start']) >= instant(now) and s.get('price_known', True)
             and not s.get('solar_transition') and s['net_solar_kwh'] > 0
             and s['import_price'] >= 0 and s['hours'] > 0]
    pv = sum(min(max_charge * s['hours'], s['net_solar_kwh']) for s in solar)
    if not EPSILON < pv < capacity - initial - EPSILON:
        return None, ()
    night = tuple(s for s in slots if instant(day) <= instant(s['start'])
                  and instant(now) < instant(s['end']) <= min(instant(night_end), instant(solar[0]['start']))
                  and s.get('price_known', True))
    return (solar[0]['start'], solar[-1]['end'], pv), night


def dynamic_reserve_windows(slots, baseline, *, import_tariffs, now, initial, reserve, capacity,
                            max_charge, max_discharge, minimum_profit, timing,
                            cutoff, grid_cost=None, previous=(),
                            exceptional_day=False):
    """Use measured reserve stock only for exceptional household peaks."""
    if not (0 < initial <= capacity and reserve > 0 and max_discharge > 0
            and max_charge > 0 and minimum_profit >= 0):
        return baseline
    if not exceptional_day:
        return baseline
    # Keep today's charge/export and standby unchanged. A future partial
    # grid/home pair is an alternative, not a third executable cycle.
    active = [w for w in baseline if w['mode'] != IDLE]
    limit = instant(cutoff)
    modes = [w['mode'] for w in active]
    partial_next_day = (
        limit is not None and GRID in modes and HOME in modes
        and all(instant(w['start']) >= limit for w in active)
        and modes == [GRID] * modes.count(GRID) + [HOME] * modes.count(HOME)
        and not any(w.get('standby') for w in active)
    )
    if partial_next_day:
        active = []
    if any(w['mode'] != HOME or w.get('standby') or instant(w['end']) > limit
           for w in active):
        return baseline
    tick = instant(now)
    price_floor = 0. if grid_cost is None else max(0., grid_cost + minimum_profit)
    known = [(s, float(s['import_price'])) for s in slots
             if instant(s['end']) > tick and s.get('price_known', True)
             and isfinite(float(s['import_price']))]
    settings = dict(now=now, initial=initial, capacity=capacity, max_charge=max_charge,
                    max_discharge=max_discharge, allow_export=False)
    # Forecast boundaries can split one tariff into several balance slots.
    # Each source tariff contributes exactly once to the price reference.
    reference_prices = [float(w.price) for w in import_tariffs
                        if instant(w.end) > tick and w.price_known and isfinite(float(w.price))]
    threshold = median(reference_prices) + minimum_profit if len(reference_prices) >= 2 else float('inf')

    def eligible(price, reference):
        return price > 0 and price >= price_floor and price > reference + EPSILON

    def command(start, end, price, mode, reference=threshold):
        return dict(start=start.astimezone(now.tzinfo).isoformat(),
                    end=end.astimezone(now.tzinfo).isoformat(), mode=mode,
                    price=round(price, 6), usable_hours=(end-start).total_seconds()/3600,
                    **({'dynamic_reserve': True, 'reserve_price_threshold': reference}
                       if mode == HOME else {}))

    # Only finish our own published block; do not extend it or take over
    # another cycle. Recheck measured stock and every remaining tariff.
    running = timing[0]
    continuation = None
    if running:
        if running[0] != 'discharge' or active:
            return baseline
        index = next((i for i, w in enumerate(previous) if w['mode'] == HOME
                      and w.get('dynamic_reserve') and instant(w['start']) <= tick < instant(w['end'])), None)
        if index is None:
            return baseline
        old = previous[index]
        end = instant(old['end'])
        for window in previous[index + 1:]:
            if (window['mode'] != HOME or not window.get('dynamic_reserve')
                    or instant(window['start']) != end):
                break
            end = instant(window['end'])

        overlapping = [(s, price) for s, price in known
                       if instant(s['start']) < end and instant(s['end']) > tick]
        covered = tick
        for s, price in overlapping:
            if (instant(s['start']) > covered or not eligible(price, threshold)
                    or s['net_solar_kwh'] >= 0):
                return baseline
            covered = max(covered, instant(s['end']))
        if covered < end or (limit is not None and end > limit):
            return baseline
        continuation = command(tick, end, min(price for _, price in overlapping), HOME)

    choices = []
    for slot, price in known:
        start, end = max(tick, instant(slot['start'])), instant(slot['end'])
        if limit is not None:
            end = min(limit, end)
        if (start >= end or not eligible(price, threshold)
                or slot['net_solar_kwh'] >= 0
                or any(start < instant(w['end']) and end > instant(w['start']) for w in active)):
            continue
        # Rank eligible slots, not fixed-duration blocks. Replay each addition
        # against timing and worst-case physical demand.
        choices.append((price, start, end))
    if not choices and continuation is None:
        return baseline
    picked = [continuation, *active] if continuation is not None else list(active)
    def duration(window):
        return (instant(window['end']) - instant(window['start'])).total_seconds() / 3600
    if continuation is not None:
        if max_discharge * duration(continuation) > initial + 1e-9:
            return baseline
        if [w for w in enforce_battery_block_timing(picked, now=now, context=timing)
                if w['mode'] != IDLE] != picked:
            return baseline
    for price, start, end in sorted(choices if not running else [], key=lambda x: (-x[0], x[1])):
        remaining = initial / max_discharge - sum(duration(w) for w in picked)
        if remaining <= 0:
            break
        # Clip unavailable time before spending the remaining energy budget.
        previous_end = max((instant(w['end']) for w in picked
                            if instant(w['end']) <= start), default=None)
        if previous_end is not None and start > previous_end:
            start = max(start, previous_end + MIN_BATTERY_PAUSE)
        start = max(start, instant(timing[1]))
        end = min(end, start + timedelta(hours=remaining))
        if end <= start:
            continue
        if any(start < instant(w['end']) and end > instant(w['start']) for w in picked):
            continue
        trial = sorted([*picked, command(start, end, price, HOME)], key=lambda w: instant(w['start']))
        if max_discharge * sum(duration(w) for w in trial) > initial + 1e-9:
            continue
        timed = enforce_battery_block_timing(trial, now=now, context=timing)
        if [window for window in timed if window['mode'] != IDLE] == trial:
            picked = trial
    if picked == active:
        return baseline
    cursor, windows = tick, []
    for window in picked:
        start = instant(window['start'])
        if cursor < start:
            windows.append(command(cursor, start, window.get('price', 0.), IDLE))
        elif window.get('dynamic_reserve') and windows and windows[-1].get('dynamic_reserve'):
            # Publish adjacent eligible quarters as one physical command, as on restart.
            previous_peak = windows.pop()
            window = command(instant(previous_peak['start']), instant(window['end']),
                             min(previous_peak['price'], window['price']), HOME)
        windows.append(window)
        cursor = instant(window['end'])
    # The scheduler consumes transitions, not durations. Always publish the
    # stop, even if the peak is the last command in the planning horizon.
    stop = limit
    if cursor < stop:
        windows.append(command(cursor, stop, 0., IDLE))
    comparison = dict(bounded_grid_fill=True, discharge_floor=reserve) if partial_next_day else {}
    before = evaluate_battery_plan(slots, baseline, **settings, **comparison)
    after = evaluate_battery_plan(slots, windows, **settings)
    if before is None or after is None or after.cost >= before.cost - EPSILON:
        return baseline
    if partial_next_day:
        if before.completed_grid_fill:
            return baseline
        cloudy_before = evaluate_battery_plan(slots, baseline, solar_factor=.75, **settings, **comparison)
        cloudy_after = evaluate_battery_plan(slots, windows, solar_factor=.75, **settings)
        if cloudy_before is None or cloudy_after is None or cloudy_after.cost >= cloudy_before.cost - EPSILON:
            return baseline
    return windows


def reserve_night_start(night):
    """The overnight tariff band can start on the evening before midnight."""
    return instant((night - timedelta(days=1)).replace(hour=22))


def reserve_followup_in_cycle(window, night):
    """Match the delivery date, with mode-specific bounds for older plans."""
    if not window.get('reserve_followup'):
        return False
    cycle_date = window.get('reserve_followup_date')
    if cycle_date is not None and cycle_date != night.date().isoformat():
        return False
    start = instant(window['start'])
    if window['mode'] == GRID:
        return reserve_night_start(night) <= start < instant(night.replace(hour=7))
    return window['mode'] == HOME and instant(night) <= start < instant(night + timedelta(days=1))


def reserve_followup_windows(slots, baseline, peak, *, now, night, initial, reserve,
                             capacity, max_charge, max_discharge, minimum_profit, timing,
                             previous=(), grid_cost=None):
    """Size a full night fill after the peak and rank known household blocks."""
    tick = instant(now)
    midnight = instant(night)
    night_start = reserve_night_start(night)
    night_end = instant(night.replace(hour=7))
    followup_end = instant(night + timedelta(days=1))
    carried = [w for w in previous if reserve_followup_in_cycle(w, night)
               and instant(w['end']) > tick]
    if not (0 <= initial <= capacity and 0 < reserve < capacity
            and min(max_charge, max_discharge) > 0 and minimum_profit >= 0):
        return None
    if peak:
        if tick >= midnight or not any(w.get('dynamic_reserve') for w in peak):
            return None
        prefix = [w for w in peak if w['mode'] == HOME]
    elif carried and tick < followup_end:
        prefix = []
    else:
        return None
    prior_grid = next((w for w in carried if w['mode'] == GRID), None)
    prior_home = next((w for w in carried if w['mode'] == HOME), None)
    compare_baseline = bool(peak)
    if not peak:
        if prior_home is None:
            return None
        # A carry must not replace another published command or a new
        # executable charge/export. The ordinary planner can regenerate a
        # different, as yet unpublished, HOME alternative for this same fill.
        if any(w['mode'] != IDLE and instant(w['end']) > tick and w not in carried for w in previous):
            return None
        prior_by_mode = {GRID: prior_grid, HOME: prior_home}
        alternative_home_end = None
        alternative_refill = False
        for w in baseline:
            if w['mode'] == IDLE:
                continue
            old = prior_by_mode.pop(w['mode'], None)
            start, end = instant(w['start']), instant(w['end'])
            if w.get('standby'):
                return None
            if old is None:
                # With a full battery, a new fill after the alternative HOME
                # depends on that discharge. Compare the entire alternative;
                # do not drop a published or independently executable fill.
                if (w['mode'] != GRID or prior_grid is not None or alternative_refill
                        or initial < capacity - EPSILON or alternative_home_end is None
                        or not (alternative_home_end <= start < end <= followup_end)):
                    return None
                alternative_refill = True
                continue
            if max(tick, start) != max(tick, instant(old['start'])):
                if (w['mode'] != HOME or start <= tick or instant(old['start']) <= tick
                        or not (midnight <= start < end <= followup_end)):
                    return None
                alternative_home_end = end
                compare_baseline = True

    def command(start, end, mode, price):
        return {'start': start.astimezone(now.tzinfo).isoformat(),
                'end': end.astimezone(now.tzinfo).isoformat(), 'mode': mode, 'price': price,
                'usable_hours': (end-start).total_seconds()/3600,
                **({'reserve_followup': True, 'reserve_followup_date': night.date().isoformat()}
                   if mode != IDLE else {})}

    def with_idle(commands):
        result, cursor = [], tick
        for w in commands:
            start = instant(w['start'])
            if cursor < start:
                result.append(command(cursor, start, IDLE, 0.))
            result.append(w)
            cursor = instant(w['end'])
        return result

    def band(start, end):
        return [(max(start, instant(s['start'])), min(end, instant(s['end'])), s)
                for s in slots if s.get('price_known', True) and isfinite(s['import_price'])
                and instant(s['start']) < end and start < instant(s['end'])]

    settings = dict(now=now, initial=initial, capacity=capacity, max_charge=max_charge,
                    max_discharge=max_discharge, allow_export=False)
    peak_score = evaluate_battery_plan(slots, prefix, **settings)
    peak_cloud = evaluate_battery_plan(slots, prefix, **settings, solar_factor=.75)
    if peak_score is None or peak_cloud is None:
        return None
    if compare_baseline:
        baseline_settings = {**settings, 'bounded_grid_fill': True, 'discharge_floor': reserve}
        before = evaluate_battery_plan(slots, baseline, **baseline_settings)
        before_cloud = evaluate_battery_plan(slots, baseline, **baseline_settings, solar_factor=.75)
        if before is None or before_cloud is None:
            return None
    else:
        before, before_cloud = peak_score, peak_cloud

    need = capacity - peak_score.end
    fills = []
    historical_basis = grid_cost if not peak and initial > EPSILON else None
    # Once the fill has ended, don't start another on the strength of the old
    # exception. Revalidate only its remaining household block against live SOC.
    if not peak and (prior_grid is None or need <= EPSILON):
        fills.append((None, tick, 0., grid_cost or 0., initial))
    elif need > EPSILON and tick < night_end:
        earliest = max(night_start, tick, timing[1])
        if prefix:
            earliest = max(earliest, instant(prefix[-1]['end']))
        continuing = (not peak and timing[0] and timing[0][0] == 'charge'
                      and instant(prior_grid['start']) <= tick < instant(prior_grid['end']))
        if continuing:
            earliest = tick
        charge_time = timedelta(hours=need/max_charge)
        # Keep the immediate switch and price a restart exactly when the
        # pause expires, even when that falls inside a tariff interval.
        resume = instant(prefix[-1]['end']) + MIN_BATTERY_PAUSE if prefix else earliest
        if not continuing and earliest < resume < night_end:
            rows = band(earliest, resume) + band(resume, night_end)
        else:
            rows = band(earliest, night_end)
        for i, (start, _, _) in enumerate(rows):
            if continuing and start != tick:
                break  # Never interrupt an active fill to hunt for a better rate.
            end = start + charge_time
            if end > night_end:
                break
            cursor, cost, rate = start, 0., float('-inf')
            for begin, until, row in rows[i:]:
                if begin != cursor:
                    break
                cursor = min(end, until)
                tariff = row['import_price']
                cost += (cursor-begin).total_seconds()/3600 * max_charge * tariff
                rate = max(rate, tariff)
                if cursor == end:
                    grid = command(start, end, GRID, cost/need)
                    # The outlet must pay for existing stock as well as
                    # the most expensive remaining purchase quarter.
                    basis = max(rate, historical_basis) if historical_basis is not None else rate
                    fills.append((grid, end, cost, basis, capacity))
                    break

    rows = band(max(tick, midnight), followup_end)
    best = None
    best_rank = (True, float('inf'))
    for grid, fill_end, cost, rate, stock in fills:
        if peak and stock < capacity-EPSILON:
            continue
        start_from = fill_end if grid else tick
        stop_at = followup_end
        if not peak and grid is None:
            start_from = max(start_from, instant(prior_home['start']))
            stop_at = min(stop_at, instant(prior_home['end']))
        for i, (start, row_end, _) in enumerate(rows):
            if row_end <= start_from:
                continue
            start = max(start, start_from)
            # Direct switching is valid. After actual idle time, price only
            # the executable remainder of the quarter where the pause ends.
            if grid and start > fill_end:
                start = max(start, fill_end + MIN_BATTERY_PAUSE)
                if start >= row_end:
                    continue
            remaining = max(0., stock-reserve)
            cursor, avoided, lowest_tariff = start, 0., float('inf')
            for begin, end, row in rows[i:]:
                begin, end = max(begin, start), min(end, stop_at)
                if end <= begin or begin != cursor or remaining <= 1e-9:
                    break
                tariff = row['import_price']
                load = min(max_discharge, max(0., -row['net_solar_kwh']/row['hours']))
                if tariff <= 0 or tariff + 1e-9 < rate + minimum_profit or load <= 0:
                    break
                # Bound by forecast coverage before converting energy to time.
                hours = (end-begin).total_seconds()/3600
                cursor = end if hours * load <= remaining else begin + timedelta(hours=remaining/load)
                drawn = (cursor-begin).total_seconds()/3600 * load
                if drawn <= 0.:
                    break
                remaining -= drawn
                lowest_tariff = min(lowest_tariff, tariff)
                avoided += drawn * tariff
                if cursor < end or cursor == stop_at:
                    break
            if cursor <= start or avoided <= cost + EPSILON:
                continue
            home = command(start, cursor, HOME, lowest_tariff)
            suffix = [*([grid] if grid else []), home]
            commands = [*prefix, *suffix]
            candidate = with_idle(commands)
            checked = enforce_battery_block_timing(candidate, now=now, context=timing)
            if [w for w in checked if w['mode'] != IDLE] != commands:
                continue
            # Score the refill as a separate leg so it cannot borrow the peak's
            # savings to justify an unprofitable purchase. Do not book any value
            # for charge left at the ordinary reserve tomorrow.
            scores = []
            for factor, peak_only, comparator in ((1., peak_score, before), (.75, peak_cloud, before_cloud)):
                score = evaluate_battery_plan(slots, suffix, **{**settings, 'initial': peak_only.end},
                                              discharge_floor=reserve, solar_factor=factor,
                                              bounded_grid_fill=True)
                if (score is None or (grid and not score.completed_grid_fill) or score.cost >= -EPSILON
                        or peak_only.cost + score.cost >= comparator.cost - EPSILON):
                    break
                scores.append((score.end, peak_only.cost + score.cost))
            if len(scores) == 2:
                # Prefer reaching the reserve in both forecasts. Rank savings
                # only among plans with the same target-completion status.
                rank = (any(end > reserve + EPSILON for end, _ in scores),
                        max(cost for _, cost in scores))
                if rank < best_rank:
                    best, best_rank = candidate, rank
    return best


def evaluate_battery_plan(slots, windows, *, now, initial, capacity, max_charge,
                          max_discharge, solar_factor=1., solar_factors=None,
                          allow_export=True, discharge_floor=0., fallback_reserve=None,
                          committed_full=False, topup_target=None, pv_reserve_cost=None,
                          minimum_profit=None, allow_refill_backed_discharge=False,
                          committed_grid_fill=False, bounded_grid_fill=False, on_reject=None,
                          fixed_history=None, require_known_export=False, physical_reserve=None, partial_solar=False,
                          acquired_pv=None, released_home_kwh=0., soc_uncertainty=0.,
                          on_home_limit=None, protect_opening_stock=True):
    """Replay published commands using import and export rates separately.

    Baseline and candidates have identical idle-grid costs, so only battery
    transactions are scored. In the cloud replay, SOC limits actual delivery;
    this is a dispatch sensitivity check, not a forecast of future replans.
    """
    if not (all(isfinite(x) for x in (initial, capacity, max_charge, max_discharge, solar_factor))
            and 0 <= initial <= capacity + EPSILON and min(max_charge, max_discharge) > 0
            and 0 <= solar_factor <= 1):
        return None
    if solar_factors is not None and (len(solar_factors) != len(slots) or not all(
            isfinite(factor) and 0 <= factor <= 1 for factor in solar_factors)):
        return None
    def reject(reason):
        if on_reject is not None:
            on_reject(reason)
        return None

    nominal = solar_factor == 1. and solar_factors is None
    now = instant(now)
    reserve = discharge_floor if fallback_reserve is None else fallback_reserve
    held_floor = reserve if physical_reserve is None or not bounded_grid_fill else physical_reserve
    initial_full = committed_full or initial >= capacity - EPSILON
    # Below reserve, only a fresh household drain to minimum followed by
    # one uninterrupted solar refill can release stock (not a grid promise).
    prove_pv = (pv_reserve_cost is not None and allow_refill_backed_discharge and not initial_full
                and initial < reserve - EPSILON and next((w['mode'] for w in windows
                    if w['mode'] != IDLE and not w.get('standby')), None) == HOME)
    pv_until = None
    provisional_floor = allow_refill_backed_discharge and not initial_full and (initial >= reserve - EPSILON or prove_pv)
    floor = discharge_floor if initial_full or provisional_floor else max(discharge_floor, reserve)
    needs_refill = False
    solar_start, solar_end, target_pv = (None, None, 0.) if topup_target is None else (
        instant(topup_target[0]), instant(topup_target[1]), topup_target[2])
    solar_in_fill = 0.
    night_grid = topup_completed = False
    stock = peak = initial
    peak_home_tariff = 0.
    check_margin = (nominal or bounded_grid_fill) and minimum_profit is not None
    # Reserve stock is not an outlet for new purchases. Only the initially
    # dispatchable stock competes with new energy for scheduled demand. Retained
    # initial stock is decremented if commands actually discharge below it.
    # A bounded refill can hold more than the physical reserve to match the
    # no-buy plan. That opening stock cannot serve demand under this floor.
    # Only the physical reserve (held_floor) can exempt new grid purchases.
    opening_floor = reserve if protect_opening_stock else held_floor
    retained_initial = min(initial, max(0., opening_floor)) if check_margin else 0.
    opening_left = initial - retained_initial
    inventory = deque([(initial - retained_initial, None)]) if check_margin else deque()
    batches = []
    # For a partial PV trial prove that the *commands* sell the new lot after
    # existing free stock, at its own margin (not just a profitable total bill).
    pv_check = partial_solar and nominal
    old_free = max(0., initial - reserve)
    pv_bought = pv_used = 0.
    pv_cost = pv_stock = 0.
    historical_quantity = acquired_pv['quantity'] if acquired_pv else 0.
    historical_basis = acquired_pv['basis'] if acquired_pv else 0.
    historical_reserve = acquired_pv['reserve'] if acquired_pv else 0.
    grid_basis = acquired_pv.get('grid_basis') if acquired_pv else None
    pv_left = historical_quantity
    # Clouds can remove cheap surplus first. Price the PV actually delivered
    # in every replay; only nominal must prove the source and full turnover.
    blend_pv = partial_solar
    if blend_pv and pv_left:
        old_free = max(0., old_free - pv_left)
        pv_stock = pv_left
        pv_cost = pv_left * historical_basis
    pv_peak_basis = None
    grid_batch = None
    cost = reserve_grid_cost = 0.
    switches = 0
    grid_fill = committed_grid_fill and initial < capacity - EPSILON
    incomplete_grid_fill = False
    completed_solar_fill = completed_grid_fill = False
    last_mode, last_end = IDLE, now
    previous_end = now
    standby_energy = 0.
    fixed_basis = fixed_history['basis'] if fixed_history is not None else None
    home_basis = fixed_history.get('home_basis') if fixed_history is not None else None
    # Only measured opening stock can qualify, never a later purchase.
    # Check the first contiguous grid refill on actual kWh, also on replay.
    released_price = float('inf')
    replacement_end = None
    replacement_cost = replacement_kwh = 0.
    unmeasured_draw_kwh = soc_uncertainty
    released_kwh = (min(released_home_kwh, max(0., initial - max(reserve, historical_reserve)))
                    if released_home_kwh > 0. and not partial_solar else 0.)
    i = 0
    for window in windows:
        mode = window['mode']
        if mode not in (IDLE, SOLAR, GRID, HOME, EXPORT):
            return reject('unknown_command')
        start = max(now, instant(window['start']))
        end = instant(window['end'])
        if end <= start or start < previous_end:
            return reject('command_time_order')
        previous_end = end
        standby = mode == HOME and window.get('standby')
        if mode == IDLE or (standby and fixed_history is None and not historical_quantity):
            continue
        if mode == EXPORT and not allow_export:
            return reject('export_disabled')
        if not standby:
            if last_mode != IDLE:
                switches += 2 if start > last_end else int(mode != last_mode)
            elif start > now:
                switches += 1
            last_mode, last_end = mode, end
        while i < len(slots) and instant(slots[i]['end']) <= start:
            i += 1
        cursor = start
        while i < len(slots) and instant(slots[i]['start']) < end:
            slot = slots[i]
            slot_end = instant(slot['end'])
            begin, until = max(start, instant(slot['start'])), min(end, slot_end)
            if (begin != cursor or not slot.get('price_known', True)
                    or slot.get('import_price') is None or slot.get('export_price') is None):
                return reject('missing_executable_tariff')
            hours = (until - begin).total_seconds() / 3600
            duration = float(slot['hours'])
            production, demand = float(slot['solar_kwh']), float(slot['demand_kwh'])
            tariff_in, tariff_out = float(slot['import_price']), float(slot['export_price'])
            if not (duration > 0 and production >= 0 and demand >= 0
                    and all(isfinite(v) for v in (duration, production, demand, tariff_in, tariff_out))):
                return None
            factor = solar_factor if solar_factors is None else solar_factors[i]
            net = (float(slot['net_solar_kwh']) - (1 - factor) * production) / duration
            if not isfinite(net):
                return None
            if mode in (SOLAR, GRID):
                released_kwh = 0.
                if mode == SOLAR and (slot.get('solar_transition') or tariff_in < 0
                                      or (fixed_history is not None and nominal and net <= 0.)):
                    return reject('solar_charge_not_allowed')
                solar_kw = min(max_charge, max(0., net))
                power = max_charge if mode == GRID else solar_kw
                energy = power * hours
                if nominal and stock + energy > capacity + EPSILON:
                    return reject('maximum_soc')
                energy = min(max(0., capacity - stock), energy)
                solar = energy * (solar_kw / power) if power else 0.
                grid = energy - solar
                if (mode == GRID and isfinite(released_price)
                        and (replacement_end is None or begin == replacement_end)):
                    replacement_cost += grid * tariff_in
                    replacement_kwh += grid
                    replacement_end = until
                if prove_pv and not nominal:
                    # Replay the same initial household draw in cloud. Later
                    # discharge still needs the ordinary reserve unless full.
                    floor = max(discharge_floor, reserve)
                    prove_pv = provisional_floor = False
                if prove_pv:
                    if (mode != SOLAR or net <= 0. or (pv_until is None and stock > EPSILON)
                            or (pv_until is not None and begin != pv_until)):
                        return reject('reserve_requires_full_solar_from_minimum')
                    pv_until = until
                if pv_check:
                    known_export = slot.get('export_price_floor', tariff_out)
                    if mode != SOLAR or net <= 0 or known_export is None or not isfinite(known_export):
                        return reject('partial_solar_source')
                if blend_pv:
                    pv_bought += solar
                    pv_stock += solar
                    pv_cost += solar * tariff_out
                deficit = max(0., held_floor - stock) if bounded_grid_fill else 0.
                solar_to_reserve = min(solar, deficit)
                grid_to_reserve = min(grid, deficit - solar_to_reserve)
                trade_grid = grid - grid_to_reserve
                if fixed_history is not None and trade_grid > 1e-9:
                    fixed_basis = tariff_in if fixed_basis is None else max(tariff_in, fixed_basis)
                    if home_basis is not None:
                        home_basis = max(home_basis, tariff_in)
                    elif fixed_history.get('pending_refill'):
                        home_basis = tariff_in
                if energy > EPSILON:
                    provisional_floor = False
                    floor = reserve
                grid_fill |= grid > 1e-9
                if solar_start is not None and solar_end is not None:
                    if grid > EPSILON:
                        night_grid = (night_grid or until <= solar_start) and begin < solar_start
                    if begin >= solar_start and until <= solar_end:
                        solar_in_fill += solar
                stock += energy
                if check_margin:
                    # In a bounded refill the physical reserve cannot be sold.
                    # Credit simultaneous solar to that reserve first; only
                    # newly purchased dispatchable energy needs to earn margin.
                    reserve_grid_cost += grid_to_reserve * tariff_in
                    if solar > solar_to_reserve:
                        inventory.append((solar - solar_to_reserve, None))
                    if trade_grid > 0:
                        if grid_batch is None:
                            grid_batch = _GridBatch()
                            batches.append(grid_batch)
                        grid_batch.bought += trade_grid
                        grid_batch.cost += trade_grid * tariff_in
                        grid_batch.highest_price = max(grid_batch.highest_price, tariff_in)
                        inventory.append((trade_grid, grid_batch))
                cost += tariff_out * solar + tariff_in * grid
                if stock >= capacity - EPSILON:
                    if prove_pv:
                        prove_pv = provisional_floor = False
                    needs_refill = False
                    floor = (0. if fallback_reserve is not None and not bounded_grid_fill
                             else discharge_floor)
                    topup_completed |= night_grid and solar_in_fill >= target_pv - EPSILON
                    night_grid, solar_in_fill = False, 0.
                    completed_grid_fill |= grid_fill
                    grid_fill = False
                    completed_solar_fill |= mode == SOLAR and energy > 1e-9
            else:
                if prove_pv and (mode != HOME or pv_until is not None
                        or (pv_reserve_cost is not None and tariff_in + 1e-9 < pv_reserve_cost)):
                    return reject('reserve_requires_full_solar_from_minimum')
                home_kw = min(max_discharge, max(0., -net))
                export_floor = slot.get('export_price_floor', tariff_out)
                if mode == EXPORT and (bounded_grid_fill or require_known_export or fixed_history is not None or pv_left) and (
                        export_floor is None or not isfinite(export_floor) or export_floor <= 0):
                    return reject('missing_or_nonpositive_export_tariff')
                released_home = (not standby and mode == HOME and tariff_in > 0 and home_kw > 0
                                 and released_kwh > 0. and max_discharge * hours <= min(released_kwh,
                                     max(0., stock - max(floor, reserve, historical_reserve)
                                         - standby_energy - unmeasured_draw_kwh)) + 1e-9)
                if released_home:
                    released_price = min(released_price, tariff_in)
                if pv_left and not released_home:
                    # Even a fresh command using a different recipe/end must pay
                    # the measured PV stock's margin and respect its original floor.
                    basis = pv_cost / pv_stock if blend_pv and pv_stock > 1e-9 else historical_basis
                    if grid_basis is not None:
                        basis = max(basis, grid_basis)
                    if (minimum_profit is None or (mode == HOME and not standby and home_kw <= 1e-9)
                            or ((mode == HOME or home_kw > 1e-9) and tariff_in + 1e-9 < basis + minimum_profit)
                            or (mode == EXPORT and export_floor + 1e-9 < basis + minimum_profit)):
                        return reject('partial_solar_margin')
                if fixed_history is not None:
                    if (fixed_history.get('require_home_outlet') and mode == HOME and not standby
                            and home_kw <= 1e-9):
                        return reject('published_discharge_no_outlet')
                    uses_home = mode == HOME or home_kw > 1e-9
                    # Only pure household use above a protected refill floor
                    # may use the new purchase basis. Exports retain all costs.
                    basis = home_basis if mode == HOME and home_basis is not None else fixed_basis
                    margin = (basis + minimum_profit if basis is not None else 0.)
                    # Preserve the committed full cycle's below-reserve export
                    # exception, but never waive the simultaneous home margin.
                    loss_completion = committed_full and not grid_fill and stock <= reserve + 1e-9
                    if ((uses_home and (tariff_in <= 0 or (not released_home and tariff_in + 1e-9 < margin)))
                            or (mode == EXPORT and not loss_completion and export_floor + 1e-9 < margin)):
                        return reject('published_discharge_tariff')
                protected_floor = max(floor, historical_reserve) if historical_quantity else floor
                if standby:
                    released_kwh = max(0., released_kwh - max_discharge * hours)
                    standby_energy += max_discharge * hours
                    if (slot.get('solar_transition') != 'tail' or grid_fill
                            or standby_energy > max(0., min(initial, stock)
                            - max(protected_floor, reserve)) + EPSILON):
                        return reject('published_standby_reserve')
                    cursor = until
                    if slot_end > end:
                        break
                    i += 1
                    continue
                energy = (max_discharge if mode == EXPORT else home_kw) * hours
                available = max(0., stock - protected_floor)
                budget = max(0., available - standby_energy)
                # The nominal replay must cover the whole command. Under cloud
                # the same command can hit the reserve earlier; only delivery
                # above that floor earns revenue or consumes a purchased lot.
                if nominal and energy > budget + EPSILON:
                    # Report the exact point of exhaustion, not a rounded slot end.
                    # The original command still fails; a shorter one needs a full replay.
                    if mode == HOME and on_home_limit is not None:
                        on_home_limit(begin + timedelta(hours=budget / home_kw))
                    return reject('discharge_reserve')
                energy = min(budget, energy)
                if energy > 1e-9 and grid_fill and bounded_grid_fill:
                    grid_fill = False
                if grid_fill and (energy > 1e-9 or fixed_history is not None):
                    if nominal:
                        return reject('unfinished_grid_fill_discharge')
                    incomplete_grid_fill = True
                if energy > EPSILON:
                    night_grid, solar_in_fill = False, 0.
                stock -= energy
                unmeasured_draw_kwh += max(0., max_discharge * hours - energy)
                released_kwh = max(0., released_kwh - max_discharge * hours)
                if pv_left:
                    pv_left = min(pv_left, max(0., stock - historical_reserve))
                if fixed_history is not None and stock <= .01:
                    fixed_basis = None
                if provisional_floor and energy > 1e-9 and stock < reserve - EPSILON:
                    needs_refill = True
                home = min(energy, home_kw * hours)
                if blend_pv:
                    existing = min(old_free, energy)
                    old_free -= existing
                    if energy - existing > 1e-9:
                        if minimum_profit is None or pv_stock <= 0. or energy - existing > pv_stock + EPSILON:
                            return reject('partial_solar_margin')
                        pv_basis = pv_cost / pv_stock
                        pv_peak_basis = pv_basis if pv_peak_basis is None else max(pv_peak_basis, pv_basis)
                        if ((home > 1e-9 and tariff_in + 1e-9 < pv_basis + minimum_profit)
                                or (energy - home > 1e-9 and (
                                    export_floor is None or not isfinite(export_floor) or export_floor <= 0
                                    or export_floor + 1e-9 < pv_basis + minimum_profit))):
                            return reject('partial_solar_margin')
                        used = energy - existing
                        pv_used += used
                        pv_stock = max(0., pv_stock - used)
                        pv_cost = pv_stock * pv_basis
                if check_margin and energy > 1e-9:
                    grid_batch = None
                    export_basis = max((batch.highest_price for quantity, batch in inventory
                                        if quantity > 1e-9 and batch is not None), default=None)
                    if export_basis is not None and energy - home > 1e-9:
                        required = export_basis + minimum_profit
                        if (tariff_out + 1e-9 < required
                                or (bounded_grid_fill and export_floor + 1e-9 < required)
                                or (home > 1e-9 and tariff_in + 1e-9 < required)):
                            return reject('grid_minimum_profit')
                    remaining = energy
                    while inventory and remaining > 1e-9:
                        quantity, batch = inventory.popleft()
                        used = min(quantity, remaining)
                        remaining -= used
                        if batch is not None:
                            unit_value = (home * tariff_in + (energy - home) * tariff_out) / energy
                            if (bounded_grid_fill and check_margin and unit_value + 1e-9
                                    < batch.highest_price + minimum_profit):
                                return reject('grid_minimum_profit')
                            batch.used += used
                            batch.value += used * unit_value
                        if quantity - used > 1e-9:
                            inventory.appendleft((quantity - used, batch))
                    # Opening energy precedes all new purchases and solar gains.
                    opening_left = max(0., opening_left - energy)
                    retained_initial = max(0., retained_initial - remaining)
                if home > 1e-9:
                    peak_home_tariff = max(peak_home_tariff, tariff_in)
                cost -= tariff_in * home + tariff_out * (energy - home)
            peak = max(peak, stock)
            cursor = until
            if slot_end > end:
                break
            i += 1
        if cursor != end:
            return reject('missing_executable_tariff')
    if replacement_kwh > 1e-9 and released_price <= replacement_cost / replacement_kwh + 1e-9:
        return reject('released_home_replacement_price')
    if pv_check and (pv_bought <= EPSILON or pv_used <= 0.
                     or pv_used + EPSILON < pv_bought + historical_quantity):
        return reject('partial_solar_unused')
    if nominal and needs_refill:
        return reject('reserve_refill_not_executable')
    if any(batch.value + 1e-9 < batch.used * (batch.cost / batch.bought + minimum_profit)
           for batch in batches):
        return reject('grid_minimum_profit')
    # Use the same FIFO order as MarginStock.discharge, without touching the
    # ledger or changing the grid bill. Never value an unproven remainder.
    measured_cost = None
    refill = (fixed_history or {}).get('refill_lots')
    if refill and initial > stock + 1e-9 and all(w['mode'] in (HOME, IDLE) for w in windows):
        measured_cost = _fifo_cost(refill, initial - stock)
    unspent_grid = sum(quantity for quantity, batch in inventory if batch is not None)
    return BatteryScore(cost, peak, stock, switches, incomplete_grid_fill or grid_fill,
                        completed_solar_fill, topup_completed, unspent_grid, sum(batch.used for batch in batches),
                        retained_initial, completed_grid_fill, reserve_grid_cost, pv_peak_basis, peak_home_tariff,
                        measured_cost, initial - opening_left - retained_initial)


def _beats_priced_refill(trial, previous):
    # The objective already includes switching and the mean opening cost.
    def bill(score):
        return score.cost + (score.refill_cost or 0.)
    return (trial[1] < previous[1] - .01 - 1e-9
            and all(bill(trial[i]) <= bill(previous[i]) + 1e-9 for i in (0, 2)))


def _fifo_cost(lots, quantity):
    """Value only a fully evidenced FIFO prefix; never mutate the ledger."""
    purchase = 0.
    for available, price in lots:
        if price is None or not isfinite(price):
            return None
        used = min(quantity, available)
        purchase += used * price
        quantity -= used
        if quantity <= 1e-9:
            return purchase
    return None


def optimize_battery_plan(*, candidates, simulate, settings, clock=monotonic,
                          cloudy_solar_factors=None, feedback=(), topup_target=None,
                          rejection_reasons=None, candidate_settings=None, manual_refresh=False,
                          cycle_from=None, held_plan=None, replay_incumbent=None,
                          deadline_fallback=None, validate_first_continuation=False,
                          active_home_discharge_end=None, published_plan=(),
                          replay_published=None, replay_proposal=None, validate_published=None,
                          validate_discharge_prefix=None, record_partial_solar_proof=None,
                          resize_published_home=None,
                          replay_baseline='reserve_only', repair_active_bounded_fill=False,
                          background_search=False, stop_requested=lambda: False):
    """Return the best validated candidate found within the search budget.

    Offline replay can supply a slot-aligned cloud scenario; the live caller
    uses the original fixed factor. Nominal scoring and guards are unchanged.
    """
    approved = ()
    latest = {}
    for record in feedback:
        windows = record.get('plan', {}).get('planned_battery_mode_windows') or ()
        vote = record.get('vote')
        if vote == 'approved' and windows and all({'start', 'end'} <= w.keys() for w in windows):
            fingerprint = tuple((w['start'], w['end'], w.get('mode'), bool(w.get('standby'))) for w in windows)
            latest[fingerprint] = feedback_pattern(windows)
            approved = command_key(windows, settings['now'])
    preferences = {}
    for pattern in latest.values():
        preferences[pattern] = preferences.get(pattern, 0) + 1
    current = None if cycle_from is None else command_key(cycle_from, settings['now'])
    held = command_key(held_plan, settings['now']) if held_plan else ()
    track_commands = current is not None or bool(held or approved)
    max_candidates, max_seconds = _MANUAL_BUDGET if manual_refresh or track_commands else _NORMAL_BUDGET
    check_incumbent = bool(current and replay_incumbent is not None)
    if background_search:
        max_seconds = 60.
    deadline = None if check_incumbent else clock() + max_seconds
    published_key = (command_key(published_plan, settings['now'], include_standby=True)
                     if published_plan else ())

    def expired():
        return stop_requested() or (deadline is not None and clock() >= deadline)

    published_checks = None
    home_limits = []
    def mark(reason):
        if published_checks is not None:
            published_checks.add(reason)
        if rejection_reasons is not None:
            rejection_reasons.add(reason)

    reserve_outlook = None
    reserve_commands = None

    def assess(candidate, windows, *, validated_outlook=None, solar_readmitted=False):
        nonlocal reserve_outlook, reserve_commands
        if windows is None:
            mark('source_admission')
            return None
        policy = {**settings, 'topup_target': topup_target, 'require_known_export': bool(published_key)}
        if candidate_settings is not None:
            policy.update(candidate_settings(candidate))
        if candidate[0] == 'partial_solar':
            policy['partial_solar'] = True
            policy['allow_refill_backed_discharge'] = False
            policy['discharge_floor'] = policy['fallback_reserve']
        partial = candidate[0] == 'partial_overnight_refill'
        bounded_continuation = candidate[0] == 'bounded_grid_continuation'
        bounded = partial or bounded_continuation
        continuing = candidate[0] in ('continuation', 'bounded_grid_continuation')
        policy['committed_grid_fill'] = continuing
        policy['bounded_grid_fill'] = bounded
        if bounded:
            policy['physical_reserve'] = settings.get('fallback_reserve')
            policy['discharge_floor'] = policy.get('fallback_reserve') or 0.
            policy['allow_refill_backed_discharge'] = False
        opening_lots = policy.pop('opening_lots', None)
        profit_outlook = policy.pop('profit_outlook', windows)
        if validated_outlook is not None:
            profit_outlook = validated_outlook
        if bounded:
            # This exception authorizes one continuous purchase, not a series
            # of incomplete cycles hidden behind a profitable final sale.
            grid = [w for w in profit_outlook if w['mode'] == GRID]
            if any(datetime.fromisoformat(a['end']) != datetime.fromisoformat(b['start'])
                   for a, b in zip(grid, grid[1:])):
                mark('grid_unproven_profit')
                return None
        check_reversal = policy.pop('check_solar_reversal', False)
        require_solar_completion = policy.pop('require_solar_completion', False)
        if published_checks is not None and resize_published_home is not None:
            policy['on_home_limit'] = home_limits.append
        normal = evaluate_battery_plan(windows=windows, on_reject=mark, **policy)
        # Another recipe may emit precisely the same partial PV reversal. Its
        # name cannot exempt the surviving commands from the NEW-PV proof.
        if (normal is not None and check_reversal and not policy.get('partial_solar')
                and not normal.completed_solar_fill and any(w['mode'] == SOLAR for w in windows)
                and not any(w['mode'] == GRID for w in windows)):
            policy.update(partial_solar=True, allow_refill_backed_discharge=False,
                          discharge_floor=policy['fallback_reserve'])
            normal = evaluate_battery_plan(windows=windows, on_reject=mark, **policy)
        if normal is None:
            mark('invalid_executable_plan')
            return None
        if record_partial_solar_proof is not None and normal.partial_solar_basis is not None:
            record_partial_solar_proof(candidate, normal.partial_solar_basis)
        if normal.incomplete_grid_fill and not (partial or continuing):
            mark('grid_fill_does_not_reach_full')
            return None
        # A fresh PV charge after discharging is a separate cycle, not a
        # restart of the released fill on the same remaining sunlight.
        first_active = next((w['mode'] for w in windows
                             if w['mode'] != IDLE and not w.get('standby')), None)
        if (candidate[0] == 'solar' or (require_solar_completion and first_active == SOLAR)
                ) and not normal.completed_solar_fill:
            mark('solar_candidate_does_not_reach_full')
            return None
        if (policy.get('fixed_history') is not None and not solar_readmitted
                and any(w['mode'] == SOLAR for w in windows)):
            # Surplus and SOC headroom prove feasibility, not the value of
            # diverting PV from export. Reapply the source's admission rules.
            mark('solar_unproven_profit')
            return None
        if candidate[0] == 'night_topup' and not normal.night_topup_completed:
            mark('night_topup_does_not_complete_with_solar')
            return None
        executable_nominal = normal
        if bounded or ((not continuing or policy.get('fixed_history') is not None)
                       and policy.get('minimum_profit') is not None
                       and (candidate[0] == 'night_topup' or normal.unspent_grid_kwh > EPSILON)):
            # Publication can end at the fill. Require downstream profitability
            # on the same commands, not on an unrelated forecast-only plan.
            profit = normal
            if profit_outlook != windows:
                cutoff = datetime.fromisoformat(windows[-1]['end'])
                if (command_key(executable_windows(profit_outlook, cutoff), policy['now'], include_standby=True)
                        == command_key(windows, policy['now'], include_standby=True)):
                    profit = evaluate_battery_plan(windows=profit_outlook, on_reject=mark, **policy)
                else:
                    profit = None
            held_reserve = policy.get('fallback_reserve', 0.) or 0.
            grid_reserve_room = (0. if bounded or profit is None
                                 else max(0., held_reserve - profit.retained_initial_kwh))
            # Only bounded overnight fills may carry a small unused purchase.
            # Its cost stays in both the savings check and candidate ranking.
            unused_limit = (_PARTIAL_OVERNIGHT_UNUSED_LIMIT_KWH + 1e-9 if bounded
                            else grid_reserve_room + EPSILON)
            if (profit is None or profit.spent_grid_kwh <= EPSILON
                    or profit.unspent_grid_kwh > unused_limit):
                mark('night_topup_unproven_profit' if candidate[0] == 'night_topup'
                     else 'grid_unproven_profit')
                return None
            if bounded:
                # Compare dispatch savings separately from the authorized
                # purchase to replenish reserve. Keep the actual bill for ranking.
                cloudy_outlook = evaluate_battery_plan(windows=profit_outlook, solar_factor=.75,
                    solar_factors=cloudy_solar_factors, **policy)
                if (cloudy_outlook is None
                        or cloudy_outlook.spent_grid_kwh <= EPSILON
                        or cloudy_outlook.unspent_grid_kwh > unused_limit):
                    mark('grid_unproven_profit')
                    return None
                measured_home = (repair_active_bounded_fill
                    and (policy.get('fixed_history') or {}).get('home_basis') is not None
                    and all(w['mode'] in (GRID, HOME, IDLE) for w in profit_outlook))

                if reserve_outlook is None:
                    mark('partial_grid_no_equivalent_savings')
                    return None
                normal, cloudy = profit, cloudy_outlook
                # The forecast may finish below waiting only for an evidenced
                # home draw before the refill. Never credit unused imports as
                # restored opening stock. Keep executable bills unmodified.
                if (partial and opening_lots and first_active == HOME
                        and all(w['mode'] in (HOME, GRID, IDLE) for w in profit_outlook)
                        and any(s.end < w.end - EPSILON
                                for s, w in zip((normal, cloudy), reserve_outlook))):
                    priced = []
                    for score, wait in zip((normal, cloudy), reserve_outlook):
                        used = score.opening_used_kwh
                        cost = _fifo_cost(opening_lots, max(0., used))
                        if (cost is None or wait.end > policy['initial'] + 1e-9
                                or score.end < held_reserve - 1e-9):
                            mark('partial_grid_no_equivalent_savings')
                            return None
                        priced.append(replace(score, refill_cost=cost))
                    normal, cloudy = priced

                def saves(trial, waiting):
                    if trial.refill_cost is not None:
                        return trial.cost + trial.refill_cost < waiting.cost - 1e-9
                    cost = trial.cost - trial.reserve_grid_cost
                    gap = waiting.end - trial.end
                    if gap > EPSILON:
                        # Stopping can strand a measured slice due to minimum block
                        # or pause duration. Exclude its entire potential saving
                        # at the highest home tariff from the remaining purchase.
                        if not (measured_home and waiting.end <= policy['initial'] + 1e-9
                                and trial.end >= held_reserve - 1e-9):
                            return False
                        cost += gap * trial.peak_home_tariff
                    return cost < waiting.cost - 1e-9

                if not saves(normal, reserve_outlook[0]) or not saves(cloudy, reserve_outlook[1]):
                    mark('partial_grid_no_equivalent_savings')
                    return None
                objective = .5 * (normal.cost + cloudy.cost) + normal.switches * _SWITCH_COST
                waiting = .5 * sum(w.cost for w in reserve_outlook) + reserve_outlook[0].switches * _SWITCH_COST
                if normal.refill_cost is not None:
                    objective += .5 * (normal.refill_cost + cloudy.refill_cost)
                    if objective >= waiting - .01 - 1e-9:
                        mark('partial_grid_no_equivalent_savings')
                        return None
                elif partial:
                    # Turnover must also cover the extra switches versus holding.
                    # Only reserve restoration is exempt; rank on the actual bill.
                    reserve_cost = .5 * (normal.reserve_grid_cost + cloudy.reserve_grid_cost)
                    if objective - reserve_cost >= waiting - 1e-9:
                        mark('partial_grid_no_equivalent_savings')
                        return None
                    # A sale only in the outlook must not displace cheaper
                    # executable discharge before the purchase. Compare the
                    # same interval, excluding the cost of the new stock.
                    if (first_active in (HOME, EXPORT) and grid
                            and executable_nominal.spent_grid_kwh <= EPSILON
                            and executable_nominal.unspent_grid_kwh > unused_limit):
                        start = datetime.fromisoformat(grid[0]['start'])
                        before = executable_windows(windows, start)
                        hold = executable_windows(reserve_commands, start)
                        if before != hold:
                            draw = evaluate_battery_plan(windows=before, **policy)
                            wait = evaluate_battery_plan(windows=hold, **policy)
                            if draw is not None and wait is not None and draw.cost > wait.cost + 1e-9:
                                mark('partial_grid_no_equivalent_savings')
                                return None
                execution_cloud = evaluate_battery_plan(windows=windows, solar_factor=.75,
                    solar_factors=cloudy_solar_factors, **policy) if partial or published_key else cloudy
                if published_key and execution_cloud is None:
                    return None
                return normal, objective, cloudy, (executable_nominal, execution_cloud)
        cloudy = evaluate_battery_plan(windows=windows, solar_factor=.75,
                                       solar_factors=cloudy_solar_factors, **policy)
        if cloudy is None:
            mark('cloud_replay_invalid')
            return None
        if candidate[0] in ('reserve_only', 'finish_partial_grid_fill'):
            clear = evaluate_battery_plan(windows=profit_outlook, **policy)
            cloud = evaluate_battery_plan(windows=profit_outlook, solar_factor=.75,
                                          solar_factors=cloudy_solar_factors, **policy)
            reserve_outlook = (clear, cloud) if clear is not None and cloud is not None else None
            reserve_commands = windows
        objective = .5 * (normal.cost + cloudy.cost) + normal.switches * _SWITCH_COST
        return normal, objective, cloudy, (normal, cloudy)

    def comparable_cost(new, old):
        gap = old.end - new.end
        if gap <= EPSILON:
            return new.cost
        # A full refill may leave less of the *new purchase* unused. Do not
        # fund an improvement by consuming more opening stock or PV instead.
        if (not new.completed_grid_fill
                or new.retained_initial_kwh < old.retained_initial_kwh - EPSILON
                or gap > old.unspent_grid_kwh - new.unspent_grid_kwh + EPSILON):
            return float('inf')
        replacement = max((s['import_price'] for s in settings['slots']
                           if s.get('price_known', True) and isfinite(s['import_price'])), default=0.)
        return new.cost + gap * max(0., replacement)

    def strictly_better(trial, previous, *, fresh_preference=None):
        if ((trial[0].refill_cost is not None or previous[0].refill_cost is not None)
                and not _beats_priced_refill(trial, previous)):
            return False
        # Compare actual executable commands only, not differing forecast-only tails.
        clear, cloud = trial[3]
        old_clear, old_cloud = previous[3]
        if all(s is not None and s.measured_cost is not None for s in (clear, cloud, old_clear, old_cloud)):
            # Both draw from proven purchases. Price the consumed quantities
            # instead of requiring equal end stock or treating them as free.
            deltas = [new.cost + new.measured_cost - old.cost - old.measured_cost
                      for new, old in ((clear, old_clear), (cloud, old_cloud))]
            extra_switches = clear.switches - old_clear.switches
            return (max(deltas) <= 1e-9
                    and .5 * sum(deltas) + extra_switches * _SWITCH_COST < -.01 - 1e-9)
        if fresh_preference is not None:
            # Required charge targets have already been checked by assess().
            # A transient stock peak is not a saving on the executable bill.
            nominal, value, cloudy, _ = trial
            return (nominal.cost <= previous[0].cost + 1e-9
                    and cloudy.cost <= previous[2].cost + 1e-9
                    and nominal.end >= previous[0].end - EPSILON
                    and cloudy.end >= previous[2].end - EPSILON
                    and (value < previous[1] - .01 or (fresh_preference > incumbent_preference
                        and nominal.peak >= previous[0].peak - EPSILON
                        and value <= previous[1] + 1e-9)))
        if cloud is None or old_cloud is None:
            return False
        clear_cost = comparable_cost(clear, old_clear)
        cloud_cost = comparable_cost(cloud, old_cloud)
        return (clear_cost <= old_clear.cost + 1e-9
                and cloud_cost <= old_cloud.cost + 1e-9
                and .5 * (clear_cost + cloud_cost) + clear.switches * _SWITCH_COST
                    < .5 * (old_clear.cost + old_cloud.cost) + old_clear.switches * _SWITCH_COST - .01)

    def replay(get_candidate, *, needs_baseline=True):
        nonlocal published_checks
        if get_candidate is None:
            return None, None, ()
        # Bounded variants require a reserve-only baseline under the same
        # inputs. Also populate the generator's projected-stock cache.
        if needs_baseline:
            baseline = (replay_baseline, None)
            assess(baseline, simulate(baseline))
        candidate = get_candidate()
        if candidate is None:
            return None, None, ()
        if not needs_baseline and candidate[0] in ('partial_overnight_refill', 'bounded_grid_continuation'):
            baseline = (replay_baseline, None)
            capture, published_checks = published_checks, None
            assess(baseline, simulate(baseline))
            published_checks = capture
        windows = simulate(candidate)
        return candidate, assess(candidate, windows), command_key(
            windows or (), settings['now'], include_standby=True)

    published = published_score = better = better_score = None
    retained_key = published_key
    rejected_published = False
    if published_key and not (background_search and expired()):
        if validate_published is not None:
            published_checks = set()
            candidate, score, key = replay(validate_published, needs_baseline=False)
            # Lack of economic proof on a truncated prefix is not the same
            # as a locally unsafe command. Source admission can still prove
            # the former with its normal look-ahead; it cannot waive the latter.
            rejected_published = candidate is None or bool(published_checks & {
                'missing_executable_tariff', 'missing_or_nonpositive_export_tariff',
                'published_discharge_tariff', 'published_discharge_no_outlet', 'published_standby_reserve',
                'maximum_soc', 'discharge_reserve', 'unfinished_grid_fill_discharge',
                'reserve_refill_not_executable', 'solar_charge_not_allowed', 'export_disabled',
            })
            needs_profit_proof = bool(published_checks & {
                'grid_unproven_profit', 'night_topup_unproven_profit', 'solar_unproven_profit',
            })
            published_checks = None
            if (score is None and not rejected_published and needs_profit_proof
                    and key == published_key and candidate_settings is not None
                    and not (background_search and expired())):
                exact_windows = simulate(candidate)
                source, source_score, source_key = replay(replay_published)
                if source_score is not None and source_key == key:
                    outlook = candidate_settings(source).get('profit_outlook')
                    score = assess(candidate, exact_windows, validated_outlook=outlook, solar_readmitted=True)
        else:
            candidate, score, key = replay(replay_published)
        if score is not None and key == published_key:
            published, published_score = candidate, score
        else:
            mark('published_plan_not_revalidated')
            if (resize_published_home is not None and home_limits
                    and len(published_key) == 1 and published_key[0][2] == (HOME, False)
                    and not (background_search and expired())):
                start, end, mode = published_key[0]
                limit = home_limits[0]
                if start < limit < end:
                    candidate, score, key = replay(lambda: resize_published_home(limit), needs_baseline=False)
                    if score is not None and key == ((start, limit, mode),):
                        published, published_score, retained_key = candidate, score, key
                        mark('published_home_shortened')
            if published is None and validate_discharge_prefix is not None and not (background_search and expired()):
                candidate, score, key = replay(validate_discharge_prefix, needs_baseline=False)
                if (score is not None and 0 < len(key) < len(published_key)
                        and key == published_key[:len(key)]):
                    published, published_score, retained_key = candidate, score, key
                    mark('published_discharge_prefix_revalidated')
    # Keep a validated user choice even if a proposal arrives after the vote.
    if (published is not None and retained_key == published_key and current is None
            and (held or approved) and command_key(published_plan, settings['now']) in (held, approved)):
        return published, 'plan_retained'
    if not background_search:
        candidate, score, key = replay(replay_proposal)
        if (score is not None and not (rejected_published and key == published_key)
                and (bool(key) if published is None
                     else key != retained_key and strictly_better(score, published_score))):
            return candidate, 'plan_improved' if published else 'background_plan_validated'
        if published is not None:
            return published, 'plan_retained'
        if repair_active_bounded_fill and published_key and not check_incumbent:
            # Exact revalidation can use up the budget before the live fill
            # gets a chance to rebuild its downstream discharge.
            deadline = clock() + max_seconds

    def repeats_rejected_commands(windows):
        return rejected_published and command_key(
            windows or (), settings['now'], include_standby=True) == published_key

    priced_partials = []
    best = incumbent = reserve_only = preferred_topup = preferred_partial = None
    validated = {}
    candidate_keys = {}
    keeps_active_home = {}  # Retain candidate objects so their IDs cannot be reused.

    def matches_active_home(windows, active_end):
        now = instant(settings['now'])
        end = instant(active_end)
        if end <= now or any(not s.get('price_known', True) or float(s['import_price']) <= 0.
                for s in settings['slots'] if instant(s['start']) < end and instant(s['end']) > now):
            return False
        return command_key(windows, settings['now'], include_standby=True)[:1] == (
            (now, end, (HOME, False)),)

    # Give the published source one fresh, fully assessed replay of its own.
    # A changed or invalid result is not the current plan and cannot be retained.
    if check_incumbent:
        candidate = replay_incumbent()
        if candidate is not None:
            windows = simulate(candidate)
            if assess(candidate, windows) is not None and command_key(windows, settings['now']) == current:
                validated[current] = candidate
        deadline = clock() + max_seconds
    best_has_commands = reserve_has_commands = fallback_tested = False
    incumbent_preference = 0
    complete_refill_found = False
    timed_out = False
    candidates = iter(candidates)
    index = -1
    while background_search or index + 1 < max_candidates:
        index += 1
        if expired():
            timed_out = True
            if background_search or not (index == 0 and validate_first_continuation):
                break
            # One fresh replay for a running command; never a new purchase
            # candidate or a blind copy of the old command.
            candidate = next(candidates, None)
            if candidate is None or candidate[0] != 'continuation':
                break
        else:
            candidate = next(candidates, None)
        if candidate is None:
            break
        fallback_tested |= candidate is deadline_fallback
        windows = simulate(candidate)
        trial = assess(candidate, windows)
        if repeats_rejected_commands(windows):
            trial = None
        if trial is not None:
            nominal, value, cloudy, _ = trial
            if published is not None:
                key = command_key(windows, settings['now'], include_standby=True)
                if key != retained_key and strictly_better(trial, better_score or published_score):
                    better, better_score = candidate, trial
                if expired():
                    timed_out = True
                    break
                continue
            if active_home_discharge_end is not None and matches_active_home(windows, active_home_discharge_end):
                keeps_active_home[id(candidate)] = candidate
            if candidate[0] == 'bounded_grid_continuation':
                return candidate, 'battery_cost_and_cloud_risk'
            if candidate[0] != 'partial_overnight_refill':
                complete_refill_found |= nominal.completed_grid_fill or nominal.completed_solar_fill
            if track_commands:
                key = command_key(windows, settings['now'])
                if key:
                    validated.setdefault(key, candidate)
                    candidate_keys[id(candidate)] = key
            preference = preferences.get(feedback_pattern(windows), 0) if preferences else 0
            if (candidate[0] == 'night_topup' and nominal.night_topup_completed
                  and (preferred_topup is None or value < preferred_topup[0])):
                preferred_topup = value, candidate
            elif candidate[0] == 'partial_overnight_refill' and nominal.refill_cost is not None:
                priced_partials.append((trial, candidate))
            elif candidate[0] == 'partial_overnight_refill':
                # Equal forecast bills can hide different costs in the commands
                # actually published. Don't let round-off or generator order
                # displace the cheaper prefix at equivalent forecast stock.
                previous = preferred_partial[0] if preferred_partial else None
                tied = previous is not None and nominal.switches == previous[0].switches and all(
                    abs(new.cost - old.cost) <= 1e-9 and abs(new.end - old.end) <= EPSILON
                    for new, old in ((nominal, previous[0]), (cloudy, previous[2])))
                if previous is None or (strictly_better(trial, previous) if tied else value < previous[1]):
                    preferred_partial = trial, candidate
            elif candidate[0] == 'reserve_only':
                reserve_only = candidate
                reserve_has_commands = any(w['mode'] != IDLE for w in windows)
            elif incumbent is None or strictly_better(trial, incumbent, fresh_preference=preference):
                best, incumbent = candidate, trial
                best_has_commands = any(w['mode'] != IDLE for w in windows)
                incumbent_preference = preference
        if timed_out or expired():
            timed_out = True
            break
    if published is not None:
        if background_search and better is not None and not stop_requested():
            return better, 'plan_improved'
        if timed_out:
            return published, 'plan_retained_timeout'
        return (better, 'plan_improved') if better else (published, 'plan_retained')
    if background_search and timed_out:
        # A first plan may still use an already validated winner; never run
        # additional simulations after the background deadline.
        active_home_discharge_end = deadline_fallback = None
    if priced_partials and not complete_refill_found:
        previous = preferred_partial[0] if preferred_partial else incumbent
        for trial, candidate in sorted(priced_partials, key=lambda pair: pair[0][1]):
            if previous is None or _beats_priced_refill(trial, previous):
                preferred_partial = trial, candidate
                break
    if complete_refill_found:
        validated = {key: candidate for key, candidate in validated.items()
                     if candidate[0] != 'partial_overnight_refill'}
    if current is not None and validated:
        # Use the automatic winner first, then a stable ordering of distinct
        # executable commands. Idle is a safety fallback, not a way to cycle.
        primary = (preferred_topup[1] if preferred_topup else
                   preferred_partial[1] if preferred_partial and not complete_refill_found else
                   best if best_has_commands else reserve_only)
        first = candidate_keys.get(id(primary))
        ordered = sorted(validated)
        if first is not None:
            ordered.remove(first)
            ordered.insert(0, first)
        if current in validated and timed_out and len(ordered) == 1:
            return validated[current], 'time_budget'
        index = (ordered.index(current) + 1) % len(ordered) if current in validated else 0
        reason = 'plan_retained' if ordered[index] == current else 'manual_plan_selected'
        return validated[ordered[index]], reason
    if current is None:
        for key in (held, approved):
            if key in validated:
                return validated[key], 'manual_plan_selected' if key == held else 'approved_plan'
    if timed_out and active_home_discharge_end is not None:
        winner = (preferred_topup[1] if preferred_topup else
                  preferred_partial[1] if preferred_partial and not complete_refill_found else
                  best if best_has_commands else reserve_only)
        if id(winner) not in keeps_active_home:
            candidate = ('active_home_replay', None)
            windows = simulate(candidate)
            if (windows and not repeats_rejected_commands(windows) and matches_active_home(windows, active_home_discharge_end)
                    and len(command_key(windows, settings['now'], include_standby=True)) == 1
                    and assess(candidate, windows) is not None):
                return candidate, 'time_budget'
    if preferred_topup is not None:
        return preferred_topup[1], 'time_budget' if timed_out else 'night_topup_with_solar'
    if (timed_out and deadline_fallback is not None and not fallback_tested
            and not best_has_commands and not reserve_has_commands):
        # Allow one solar-only safety trial, never another speculative purchase.
        windows = simulate(deadline_fallback)
        if (windows and not repeats_rejected_commands(windows) and any(w['mode'] == SOLAR for w in windows)
                and assess(deadline_fallback, windows) is not None):
            return deadline_fallback, 'time_budget'
    if preferred_partial is not None and not complete_refill_found:
        return preferred_partial[1], 'time_budget' if timed_out else 'battery_cost_and_cloud_risk'
    if best is None:
        best, best_has_commands = reserve_only, reserve_has_commands
    if best is not None:
        if not best_has_commands:
            return best, 'no_battery_action_timeout' if timed_out else 'no_battery_action'
        return best, 'time_budget' if timed_out else 'battery_cost_and_cloud_risk'
    return None, 'time_budget' if timed_out else 'no_valid_plan'
