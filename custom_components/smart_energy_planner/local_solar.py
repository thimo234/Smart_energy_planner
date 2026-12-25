"""Local PV model. UTC interval keys, local days; all energy is AC kWh."""
from datetime import datetime, timedelta
from math import isfinite
from statistics import mean


QUARTER = 900
HOUR = 3600


def query(lat, lon, roof):
    return dict(latitude=round(lat, 2), longitude=round(lon, 2),
                tilt=roof['tilt'], azimuth=roof['orientation'] - 180,
                minutely_15='global_tilted_irradiance,temperature_2m,cloud_cover',
                timeformat='unixtime', past_days=1, forecast_days=5)


def combine(responses):
    """Sum matching roof intervals only. GTI is the preceding quarter mean.

    Clouds already affect GTI, so use cloudiness only as a learning feature.
    Temperature coefficient -0.4%/K, module rise 30K at 1000 W/m².
    """
    combined = None
    for roof, response in responses:
        data = response['minutely_15']
        rows = {}
        for end, gti, temp, cover in zip(*(data[k] for k in (
                'time', 'global_tilted_irradiance', 'temperature_2m', 'cloud_cover')), strict=True):
            if not all(isinstance(v, (int, float)) and isfinite(v) for v in (end, gti, temp, cover)):
                continue
            if end % QUARTER or not 0 <= gti <= 1800 or not -90 <= temp <= 65 or not 0 <= cover <= 100:
                continue
            correction = 1 - .004 * (temp + .03*gti - 25)
            kw = roof['panels'] * roof['wp'] * gti * correction * .90 / 1e6
            rows[int(end)-QUARTER] = kw, cover
        if combined is None:
            combined = rows
        else:
            combined = {t: (rows[t][0] + combined[t][0], rows[t][1]) for t in rows.keys() & combined.keys()}
    return combined or {}


def meter_value(state):
    """Return a cumulative kWh reading and its JSON-safe reset marker, or None."""
    if not state or state.attributes.get('restored'):
        return None
    unit = state.attributes.get('unit_of_measurement')
    kind = state.attributes.get('state_class')
    if unit not in ('kWh', 'Wh') or kind not in ('total', 'total_increasing'):
        return None
    try:
        value = float(state.state)
    except (TypeError, ValueError):
        return None
    if isfinite(value) and value >= 0:
        reset = state.attributes.get('last_reset') if kind == 'total' else None
        if isinstance(reset, datetime):
            reset = reset.isoformat()
        return value / (1000 if unit == 'Wh' else 1), str(reset) if reset is not None else None
    return None


def read_meter(state, now, *, daily=False):
    """Apply live freshness checks in addition to meter validation."""
    reported = getattr(state, 'last_reported', None) or getattr(state, 'last_updated', None)
    if not isinstance(reported, datetime) or reported.tzinfo is None:
        return None
    if daily and reported.astimezone(now.tzinfo).date() < now.date():
        return None
    age = now.timestamp() - reported.timestamp()
    if age < -5 or age > 600:
        return None
    # The :00:15 sample must represent the exact hour, not the scheduler's run time.
    if not now.minute and abs(reported.timestamp() - now.replace(second=0, microsecond=0).timestamp()) > 60:
        return None
    return meter_value(state)


def observe(log, sample):
    """Reject the open hour on any gap, decrease or explicit reset, even after recovery."""
    value, reset = sample if isinstance(sample, tuple) else (sample, None)
    if 'reading' in log:
        start, initial = log['reading']
        last = log.get('last_value', initial)
        if value is None or reset != log.get('last_reset') or (last is not None and value < last):
            log['reading'] = [start, None]
    log['last_value'] = value
    log['last_reset'] = reset
    return value


def measure(log, now, sample, capacity_kw):
    """Only use consecutive on-the-hour cumulative readings, never bridge gaps."""
    value = observe(log, sample)
    if now.minute:
        return
    t = int(now.replace(second=0, microsecond=0).timestamp())
    previous, meter = log.get('reading', (0, None))
    if t <= previous:
        return
    log['reading'] = [t, value]
    if t-previous == HOUR and value is not None and meter is not None:
        delta = value - meter
        if 0 <= delta <= capacity_kw*1.35:
            log.setdefault('actual', {})[str(previous)] = round(delta, 6)


def bounds(now):
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return [int((start+timedelta(days=i)).timestamp()) for i in range(4)]


def _reference(rows, start, end):
    """Ignore missing, overlapping or incomplete reference periods, not zero."""
    cursor, total = start, 0.
    for a, b, energy in sorted(rows, key=lambda row: row[0].timestamp()):
        left, right = max(a.timestamp(), start), min(b.timestamp(), end)
        if right <= left:
            continue
        if left != cursor or not isfinite(energy) or energy < 0:
            return None
        total += energy*(right-left)/(b.timestamp()-a.timestamp())
        cursor = right
    return total if cursor == end else None


def freeze(log, result, now, reference):
    """Seal next hour and, just before midnight, tomorrow from one issue."""
    if now.minute < 45:
        return
    start = int(now.replace(minute=0, second=0, microsecond=0).timestamp()) + HOUR
    end = start + HOUR
    quarters = range(start, end, QUARTER)
    raw = mean(min(result['base'][k][0], result['cap_kw']) for k in quarters)
    cover = mean(result['base'][k][1] for k in quarters)
    estimate = sum(result['quarters'][k] for k in quarters)
    log.setdefault('hour', {}).setdefault(str(start), [raw, cover, estimate, _reference(reference, start, end)])
    _, tomorrow, after, _ = bounds(now)
    if start == tomorrow:
        log.setdefault('day', {}).setdefault(str(start), [after, result['tomorrow'],
                                                        _reference(reference, start, after)])


def prune(log, now):
    """Keep only intervals starting within the rolling 120-day history."""
    cutoff = now.timestamp() - 120 * 86400
    for key in ('hour', 'day', 'actual'):
        if key in log:
            log[key] = {k: v for k, v in log[key].items() if int(k) >= cutoff}


def _scores(log, now):
    actual = log.get('actual', {})
    paired, daily, errors, train = [], [], [], []
    for key, (raw, cloud, issued, other) in log.get('hour', {}).items():
        if key not in actual or int(key)+HOUR > now.timestamp():
            continue
        observed = actual[key]
        if other is not None:
            paired.append((abs(issued-observed), abs(other-observed)))
        if max(raw, observed) > .02:
            errors.append(abs(issued-observed))
        if raw >= .05:
            train.append((int(key), cloud, raw, observed))
    for key, (end, issued, other) in log.get('day', {}).items():
        if other is None or end > now.timestamp():
            continue
        readings = [actual.get(str(t)) for t in range(int(key), end, HOUR)]
        if None not in readings:
            daily.append((abs(issued-sum(readings)), abs(other-sum(readings))))
    comparison = {'hours': len(paired), 'days': len(daily)}
    for period, series in [('hour', paired), ('day', daily)]:
        for i, source in enumerate(('local', 'solcast')):
            comparison[source+'_'+period] = mean(x[i] for x in series) if series else None
    return comparison, errors, train


def _factors(train, now):
    # Shrink sparse samples toward unity; local hour captures repeating shadows.
    sums = {}
    recent = None
    for t, cloud, raw, observed in train:
        at = datetime.fromtimestamp(t, now.tzinfo)
        age = (now.timestamp()-t)/86400
        weight = min(raw, 2.) * .5**(age/30)
        ratio = min(1.6, max(.35, observed/raw))
        for group in ('all', at.hour, (at.hour, at.month), ('cloud', int(cloud//35))):
            pair = sums.setdefault(group, [0., 0.])
            pair[0] += weight*ratio
            pair[1] += weight
        if at.date() == now.date() and (not recent or recent[0] < t):
            recent = (t, ratio)

    def factor(t, cloud):
        at = datetime.fromtimestamp(t, now.tzinfo)
        value = 1.
        for key, prior in [('all', 8), (('cloud', int(cloud//35)), 12),
                           (at.hour, 5), ((at.hour, at.month), 4)]:
            total, weight = sums.get(key, (0, 0))
            value = (prior*value+total)/(prior+weight)
        if recent and at.date() == now.date() and t >= recent[0]+HOUR:
            influence = .35*max(0, 1-(t-recent[0]-HOUR)/(4*HOUR))
            value += influence*(recent[1]-value)
        return max(.5, min(1.4, value))
    return factor


def predict(base, log, now, limit_w):
    prune(log, now)
    start, tomorrow, after, end = bounds(now)
    stamps = range(start, end, QUARTER)
    if any(t not in base for t in stamps):
        return None
    comparison, errors, train = _scores(log, now)
    factor = _factors(train, now)
    quarters = {}
    cap_kw = limit_w/1000 if limit_w else float('inf')
    for t in stamps:
        raw, cloud = base[t]
        kw = min(raw, cap_kw) * factor(t, cloud)
        quarters[t] = min(kw, cap_kw)/4
    current = int(now.timestamp())//QUARTER*QUARTER
    def energy(left, right):
        return sum(quarters[t] for t in range(left, right, QUARTER))
    mae = mean(errors) if errors else None
    # An empirical quality indicator, not a probability or a planner margin.
    typical = mean(x[2] for x in train) if train else 0
    quality = 100*min(1, len(train)/100)*max(0, 1-mae/typical) if typical else 0
    return dict(quarters=quarters, base=base, cap_kw=cap_kw, power=quarters[current]*4000,
                today=energy(start, tomorrow), tomorrow=energy(tomorrow, after),
                day_after=energy(after, end), remaining=energy(current, tomorrow)
                - quarters[current]*(now.timestamp()-current)/QUARTER,
                factor=factor(current, base[current][1]), samples=len(train),
                mae=mae, reliability=quality, comparison=comparison)
