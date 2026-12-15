"""Measured charge receipts; published commands identify origin, never quantity."""

from datetime import datetime, timezone
from math import isfinite

from .battery_optimizer import EXPORT, GRID, HOME, IDLE, SOLAR


def _time(value):
    value = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError('missing timestamp')
    return value.astimezone(timezone.utc)


def _number(value):
    return type(value) in (int, float) and isfinite(value) and value >= 0.


def soc_step_percent(raw, attributes=None):
    """Only a declared native SOC increment bounds quantization error."""
    try:
        if not attributes or attributes.get('restored'):
            return None
        raw_step = attributes['step']
        if isinstance(raw_step, bool):
            return None
        value, step = float(raw), float(raw_step)
        return step if 0 <= value <= 100 and 0 < step <= 100 else None
    except (KeyError, ValueError, TypeError, OverflowError):
        return None


def recent_sample(sample_at, now, max_age):
    try:
        at, tick = _time(sample_at), _time(now)
        return at if tick - max_age <= at <= tick else None
    except (ValueError, OverflowError):
        return None


def restore(state, now, max_age):
    """Reject malformed or impossible persisted receipts, independently of cycle state."""
    try:
        held = 'held_at' in state
        if state['version'] != (3 if held else 2):
            return None  # Old readers must not authorize held stock either.
        at = _time(state['at'])
        checked = _time(state.get('held_at', state['at']))
        if not at <= checked <= _time(now) <= checked + max_age:
            return None
        if not state['half_step'] and not (held and not state['lots'] and not state['redemptions']):
            return None
        if held and 'pending' in state and state['pending'][3] != 0.:
            return None
        if not (state['meter'] and _number(state['energy']) and
                _number(state['kw']) and state['kw'] > 0.):
            return None
        if not all(_number(state[k]) for k in ('half_step', 'draw_from', 'reserve')):
            return None
        if ('anchor' in state) != ('pending' in state) or ('anchor' in state and not _number(state['anchor'])):
            return None
        for start, end, power in state['redemptions']:
            if _time(start) >= _time(end) or not _number(power) or power <= 0:
                return None
        previous_end = None
        for command in state['charges']:
            origin, start, end = map(_time, (command['origin'], command['start'], command['end']))
            if not (origin <= start < end and command['mode'] in (GRID, SOLAR)):
                return None
            if previous_end and start < previous_end:
                return None
            previous_end = end
            if command['outlet'] is not None:
                home, expiry = map(_time, command['outlet'])
                if not origin < home < expiry:
                    return None
        for origin, home, expiry, quantity in state['lots'] + (
                [state['pending']] if 'pending' in state else []):
            origin, home, expiry = map(_time, (origin, home, expiry))
            max_from_charge = state['kw'] * (min(at, home) - origin).total_seconds() / 3600
            if (not origin < home < expiry or not _number(quantity)
                    or quantity > max_from_charge + 1e-9):
                return None
        if sum(lot[3] for lot in state['lots']) > max(0., state['energy'] - state['half_step'] - state['reserve']) + 1e-9:
            return None
        return state
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OverflowError):
        return None


def cap_lots(lots, free):
    """A reserve increase permanently retires any stock it now covers."""
    excess = max(0., sum(lot[3] for lot in lots) - max(0., free))
    kept = []
    for *key, amount in sorted(lots, key=lambda lot: (lot[2], lot[0])):
        debit = min(excess, amount)
        if amount-debit > 1e-9:
            kept.append([*key, amount-debit])
        excess -= debit
    return kept


def hold(state, now, reserve=None):
    """Keep the last measured bounds separate from a refresh without evidence."""
    if not state:
        return None
    try:
        tick = _time(now)
    except (ValueError, OverflowError):
        return None
    if tick < _time(state.get('held_at', state['at'])):
        return None
    floor = max(state['reserve'], reserve or 0.)
    kept = cap_lots(state['lots'], state['energy'] - state['half_step'] - floor)
    held = dict(state, version=3, held_at=tick.isoformat(), reserve=floor, lots=kept)
    if 'pending' in state:
        # Keep the high-water mark, not unused charging headroom.
        held['pending'] = [*state['pending'][:3], 0.]
        held['anchor'] = max(state['anchor'], floor)
    return held


def observe(previous, now, energy, kw, meter, step, reserve, *, published_at=None):
    """Settle the previous publication before replacing it, using absolute SOC kWh."""
    if not (_number(kw) and kw > 0 and meter and _number(reserve)):
        return None
    if previous and previous['meter'] != meter:
        previous = None
    try:
        refresh = _time(published_at if published_at is not None else now)
        tick = _time(now) if now is not None else None
    except (ValueError, OverflowError):
        return None
    interrupted = previous and 'held_at' in previous
    if (not tick or tick > refresh or not _number(energy) or not _number(step) or not step
            or interrupted and (tick <= _time(previous['at']) or tick < _time(previous['held_at']))):
        if not previous or not previous['half_step']:
            # Commands only: carry their origin, never an estimated baseline.
            previous = dict(at=refresh.isoformat(), energy=0., kw=kw, meter=meter,
                            half_step=0., reserve=reserve, draw_from=0., lots=[],
                            charges=(previous or {}).get('charges', []), redemptions=[])
        return hold(previous, refresh, reserve)
    half = step / 2.
    low, high = max(0., energy-half), energy+half
    state = dict(version=2, at=tick.isoformat(), energy=energy, kw=kw, meter=meter, half_step=half, reserve=reserve,
                 draw_from=high, charges=[], lots=[], redemptions=[])
    if not previous:
        return state
    if not previous['half_step']:
        state['charges'] = previous['charges']
        return state
    left = _time(previous['at'])
    if left > tick:
        return state
    delta = energy - previous['energy']
    if left == tick:
        if delta != 0 or half != previous['half_step']:
            return state
        if reserve == previous['reserve']:
            return previous
        # A settings change is not a meter report. Never recreate stock when
        # reserve falls, or forget elapsed commands awaiting that report.
        previous = dict(previous, lots=cap_lots(previous['lots'], low-reserve),
                        reserve=max(previous['reserve'], reserve))
        if 'anchor' in previous:
            previous['anchor'] = max(previous['anchor'], reserve)
        return previous
    state['redemptions'] = [w for w in previous['redemptions'] if _time(w[1]) > tick]
    state['charges'] = previous['charges']
    elapsed = [(c, max(left, _time(c['start'])), min(tick, _time(c['end'])))
               for c in previous['charges'] if left < _time(c['end']) and _time(c['start']) < tick]
    limit = min(kw, previous['kw']) * (tick-left).total_seconds() / 3600
    sole = len(elapsed) == 1 and elapsed[0][1:] == (left, tick)
    lots = {tuple(lot[:3]): lot[3] for lot in previous['lots']}
    # A net delta spanning charge and other activity can conceal consumption
    # of earlier receipts. Debit the largest compatible draw; never assign an
    # ambiguous rise to a particular charge. Without charge, debit every drop.
    hidden_inflow = (sum((end-start).total_seconds() for _, start, end in elapsed)
                     * max(kw, previous['kw']) / 3600 if not sole else 0.)
    # From a linked charge, the guarantee is measured at its lower SOC
    # endpoint: any energy above that endpoint was never credited. After an
    # unrelated fill, the upper endpoint can instead conceal a later draw.
    booked = sum(power * max(0., (min(tick, _time(b))-max(left, _time(a))).total_seconds()) / 3600
                 for a, b, power in previous['redemptions'])
    spent = max(0., hidden_inflow + previous['draw_from'] - low, booked)
    state['draw_from'] = low if not elapsed and delta <= 0 else high
    for key in sorted(lots, key=lambda k: (k[2], k[0])):
        debit = min(spent, lots[key])
        lots[key] -= debit
        spent -= debit
    if sole and elapsed[0][0]['outlet'] and tick <= _time(elapsed[0][0]['outlet'][0]):
        charge = elapsed[0][0]
        key = (charge['origin'], *charge['outlet'])
        # Accumulate against the original upper endpoint, not each rounded
        # change, and never award a previously crossed level a second time.
        pending = previous.get('pending')
        continuing = pending and tuple(pending[:3]) == key
        anchor = previous['anchor'] if continuing else previous['energy'] + previous['half_step']
        if continuing:
            limit += pending[3]
        anchor = max(anchor, previous['reserve'], reserve)
        if interrupted:
            # Never grant new stock or carry power headroom across a gap.
            anchor = max(anchor, high)
            limit = 0.
        gain = max(0., low-anchor)
        if gain <= limit + 1e-9:
            lots[key] = lots.get(key, 0.) + min(gain, limit)
            state['anchor'] = max(anchor, low)
            state['pending'] = [*key, max(0., limit-gain)]
            state['draw_from'] = low
    state['lots'] = cap_lots([[*key, amount] for key, amount in lots.items()], low-reserve)
    return state


def publish(state, now, windows, actions=(), max_draw=0.):
    """Pair each final executable charge with its original real home block."""
    if not state or not _number(max_draw) or max_draw <= 0:
        return None
    tick = _time(now)
    charges = []
    # Fold adjacent identical modes (including their standby distinction).
    blocks = []
    for w in windows:
        try:
            start, end, mode = _time(w['start']), _time(w['end']), w['mode']
        except (KeyError, TypeError, ValueError, OverflowError):
            return None
        if start >= end or mode not in (GRID, SOLAR, HOME, EXPORT, IDLE):
            return None
        if end <= tick:
            continue
        start = max(start, tick)
        ordinary = not (w.get('standby') or w.get('dynamic_reserve'))
        if blocks and start < blocks[-1][1]:
            return None  # Overlapping commands cannot identify measured energy.
        if blocks and blocks[-1][1:] == (start, mode, ordinary):
            start = blocks.pop()[0]
        blocks.append((start, end, mode, ordinary))
    for i, (start, end, mode, ordinary) in enumerate(blocks):
        if mode not in (GRID, SOLAR):
            continue
        origin, outlet = start.isoformat(), None
        for a, b, next_mode, eligible in blocks[i+1:]:
            if next_mode in (IDLE, EXPORT) or (next_mode == HOME and not eligible):
                continue
            if next_mode == HOME:
                outlet = [a.isoformat(), b.isoformat()]
            break
        # A clipped/revalidated copy of the running charge is not a new lot.
        for old in state['charges']:
            if old['mode'] == mode and (_time(old['start']) == start or
                    _time(old['start']) <= tick <= _time(old['end']) and start == tick):
                origin, outlet = old['origin'], old['outlet']
                break
        charges.append(dict(start=start.isoformat(), end=end.isoformat(), mode=mode,
                            origin=origin, outlet=outlet if ordinary else None))
    # A sensor report can predate this publication. Preserve only the elapsed
    # part of the old commands still awaiting measurement, never their future.
    measured = _time(state['at'])
    if measured < tick:
        history = []
        for old in state['charges']:
            start = max(measured, _time(old['start']))
            end = min(tick, _time(old['end']))
            if start < end:
                history.append(dict(old, start=start.isoformat(), end=end.isoformat()))
        if history and charges and history[-1]['end'] == charges[0]['start'] and all(
                history[-1][k] == charges[0][k] for k in ('origin', 'outlet', 'mode')):
            charges[0]['start'] = history.pop()['start']
        charges = history + charges
    # Preserve elapsed release commands even when a cached refresh withdraws
    # them. A report predating their execution cannot authorize more energy.
    redemptions = [(start, min(tick, _time(end)).isoformat(), power)
                   for start, end, power in state['redemptions'] if _time(start) < tick and _time(end) > measured]
    if any(_time(lot[2]) <= measured for lot in state['lots']):
        # HOME is a mode, not a power setpoint. A low demand forecast cannot
        # limit what the inverter may have drawn between two meter reports.
        redemptions.extend((a.isoformat(), b.isoformat(), max_draw)
                           for a, b, mode, _ in blocks if mode in (HOME, EXPORT))
    return dict(state, charges=charges, redemptions=redemptions)


def released(state, now):
    """Expiry needs a measurement at/after the end, not just a forecast clock."""
    if not state or 'held_at' in state:
        return 0.
    measured, now = _time(state['at']), _time(now)
    if any(max(measured, _time(start)) < min(now, _time(end)) for start, end, _ in state['redemptions']):
        return 0.
    tick = min(now, measured)
    return sum(lot[3] for lot in state['lots'] if _time(lot[2]) <= tick)