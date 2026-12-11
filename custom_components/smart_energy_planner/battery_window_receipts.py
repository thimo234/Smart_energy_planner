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


def recent_sample(sample_at, now, max_age):
    try:
        at, tick = _time(sample_at), _time(now)
        return at if tick - max_age <= at <= tick else None
    except (ValueError, OverflowError):
        return None


def restore(state, now, max_age):
    """Reject malformed or impossible persisted receipts, independently of cycle state."""
    try:
        at = _time(state['at'])
        if not at <= _time(now) <= at + max_age:
            return None
        if not (state['meter'] and _number(state['energy']) and
                _number(state['kw']) and state['kw'] > 0.):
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
        if sum(lot[3] for lot in state['lots']) > state['energy'] + 1e-9:
            return None
        return state
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OverflowError):
        return None


def observe(previous, now, energy, kw, meter):
    """Settle the previous publication before replacing it, using absolute SOC kWh."""
    if not (_number(energy) and _number(kw) and kw > 0 and meter):
        return None
    try:
        tick = _time(now)
    except (ValueError, OverflowError):
        return None
    state = dict(at=tick.isoformat(), energy=energy, kw=kw, meter=meter, charges=[], lots=[])
    if not previous or previous['meter'] != meter:
        return state
    left = _time(previous['at'])
    if left > tick:
        return state
    delta = energy - previous['energy']
    if left == tick:
        return previous if delta == 0 else state
    state['charges'] = previous['charges']
    elapsed = [(c, max(left, _time(c['start'])), min(tick, _time(c['end'])))
               for c in previous['charges'] if left < _time(c['end']) and _time(c['start']) < tick]
    limit = min(kw, previous['kw']) * (tick-left).total_seconds() / 3600
    sole = (len(elapsed) == 1 and elapsed[0][1:] == (left, tick))
    lots = {tuple(lot[:3]): lot[3] for lot in previous['lots']}
    # A net delta spanning charge and other activity can conceal consumption
    # of earlier receipts. Debit the largest compatible draw; never assign an
    # ambiguous rise to a particular charge. Without charge, debit every drop.
    hidden_inflow = (sum((end-start).total_seconds() for _, start, end in elapsed)
                     * max(kw, previous['kw']) / 3600 if not sole else 0.)
    spent = max(0., hidden_inflow - delta)
    for key in sorted(lots, key=lambda k: (k[2], k[0])):
        debit = min(spent, lots[key])
        lots[key] -= debit
        spent -= debit
    if sole and elapsed[0][0]['outlet'] and tick <= _time(elapsed[0][0]['outlet'][0]):
        charge = elapsed[0][0]
        key = (charge['origin'], *charge['outlet'])
        # Quantized SOC may not change on every tick. Carry only the physical
        # headroom of the same continuously observed charge; it is not stock.
        pending = previous.get('pending')
        if pending and tuple(pending[:3]) == key:
            limit += pending[3]
        if delta == 0.:
            state['pending'] = [*key, limit]
        elif 0 < delta <= limit + 1e-9:
            lots[key] = lots.get(key, 0.) + min(delta, limit)
    state['lots'] = [[*key, amount] for key, amount in lots.items() if amount > 1e-9]
    return state


def publish(state, now, windows):
    """Pair each final executable charge with its original real home block."""
    if not state:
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
    return dict(state, charges=charges)


def released(state, now):
    """Expiry needs a measurement at/after the end, not just a forecast clock."""
    if not state:
        return 0.
    tick = min(_time(now), _time(state['at']))
    return sum(lot[3] for lot in state['lots'] if _time(lot[2]) <= tick)
