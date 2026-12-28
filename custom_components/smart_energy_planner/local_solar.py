"""Local PV model. UTC interval keys, local days; all energy is AC kWh."""
from datetime import datetime, timedelta
from math import asin, atan2, cos, degrees, exp, isfinite, radians, sin, tan
from statistics import mean, median


QUARTER = 900
HOUR = 3600


# Independent weather models. One model alone changes its mind every run.
MODELS = ('knmi_seamless', 'dmi_seamless', 'icon_seamless', 'meteofrance_seamless',
          'ecmwf_ifs025', 'gfs_seamless', 'ukmo_seamless', 'gem_seamless')
MIN_MODELS = 3
WEATHER = ('global_tilted_irradiance', 'temperature_2m', 'cloud_cover', 'shortwave_radiation')
REFRESH_SHARE = .4  # weight of each new hourly forecast against the previous one
ARCHIVE_DAYS = 240
HALF_LIFE = 60  # days
PRIOR = 15.  # kWh of evidence needed before a learned factor counts for half


def query(lat, lon, roof):
    return dict(latitude=round(lat, 2), longitude=round(lon, 2),
                tilt=roof['tilt'], azimuth=roof['orientation'] - 180,
                minutely_15=','.join(WEATHER), models=','.join(MODELS),
                timeformat='unixtime', past_days=1, forecast_days=5)


def archive_query(lat, lon, roof, now):
    """Hourly past forecasts of the same models, to learn from the meter history."""
    args = query(lat, lon, roof)
    for key in ('minutely_15', 'past_days', 'forecast_days'):
        del args[key]
    day = now.date()
    return dict(args, hourly=','.join(WEATHER), start_date=(day-timedelta(days=ARCHIVE_DAYS)).isoformat(),
                end_date=(day-timedelta(days=1)).isoformat())


def sun(t, lat, lon):
    """Solar elevation and azimuth (0 = north) in degrees, accurate to about 0.1."""
    n = (t - 946728000) / 86400
    g = radians(357.529 + .98560028*n)
    ecliptic = radians(280.459 + .98564736*n + 1.915*sin(g) + .02*sin(2*g))
    tilt = radians(23.439)
    ascension = atan2(cos(tilt)*sin(ecliptic), cos(ecliptic))
    declination = asin(sin(tilt)*sin(ecliptic))
    angle = radians((18.697374558 + 24.06570982441908*n) % 24 * 15 + lon) - ascension
    lat = radians(lat)
    elevation = asin(sin(lat)*sin(declination) + cos(lat)*cos(declination)*cos(angle))
    azimuth = atan2(-sin(angle), tan(declination)*cos(lat) - sin(lat)*cos(angle))
    return degrees(elevation), degrees(azimuth) % 360


def clarity(ghi, elevation):
    """Share of the irradiance under a clear sky (Haurwitz), 0 to about 1."""
    height = sin(radians(max(1., elevation)))
    return min(1.2, ghi / max(20., 1098*height*exp(-.057/height)))


def combine(responses, location=None, step=QUARTER, field='minutely_15'):
    """Median model output per interval, for matching roof intervals only.

    GTI is the preceding interval mean. Clouds already affect GTI, so use
    cloudiness and clarity only as learning features.
    Temperature coefficient -0.4%/K, module rise 30K at 1000 W/m².
    A row is (kW, cloud cover %, clarity).
    """
    combined = None
    for roof, response in responses:
        data = response[field]
        models = {}
        for name in ('', *('_' + m for m in MODELS)):
            if any(key + name not in data for key in WEATHER[:3]):
                continue
            radiation = data.get(WEATHER[3] + name) or [None] * len(data['time'])
            rows = models[name] = {}
            for end, gti, temp, cover, ghi in zip(data['time'], *(data[k + name] for k in WEATHER[:3]),
                                                  radiation, strict=True):
                if not all(isinstance(v, (int, float)) and isfinite(v) for v in (end, gti, temp, cover)):
                    continue
                if end % step or not 0 <= gti <= 1800 or not -90 <= temp <= 65 or not 0 <= cover <= 100:
                    continue
                correction = 1 - .004 * (temp + .03*gti - 25)
                kw = roof['panels'] * roof['wp'] * gti * correction * .90 / 1e6
                rows[int(end)-step] = kw, cover, ghi if isinstance(ghi, (int, float)) and 0 <= ghi <= 1500 else None
        if combined is None:
            combined = models
        else:
            combined = {name: {t: (rows[t][0] + combined[name][t][0], *rows[t][1:])
                               for t in rows.keys() & combined[name].keys()}
                        for name, rows in models.items() if name in combined}
    combined = combined or {}
    needed = 1 if '' in combined else MIN_MODELS
    result = {}
    for t in sorted(set().union(*combined.values())):
        rows = [model[t] for model in combined.values() if t in model]
        if len(rows) < needed:
            continue
        ghi = [row[2] for row in rows if row[2] is not None]
        clear = clarity(median(ghi), sun(t + step/2, *location)[0]) if ghi and location else None
        result[t] = median(row[0] for row in rows), mean(row[1] for row in rows), clear
    return result


def settle(previous, new, now):
    """Move gradually to a new forecast; keep what was issued for elapsed quarters."""
    current = int(now.timestamp()) // QUARTER * QUARTER
    result = dict(new)
    for t, row in new.items():
        old = previous.get(t)
        if old is None:
            continue
        share = REFRESH_SHARE if t >= current else 0.
        result[t] = tuple(b if a is None or b is None else a + share*(b-a) for a, b in zip(old, row))
    return result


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
    clear = [result['base'][k][2] for k in quarters if len(result['base'][k]) > 2 and result['base'][k][2] is not None]
    estimate = sum(result['quarters'][k] for k in quarters)
    log.setdefault('hour', {}).setdefault(str(start), [raw, cover, estimate, _reference(reference, start, end),
                                                    mean(clear) if clear else None])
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
    if 'archive' in log:
        cutoff = now.timestamp() - ARCHIVE_DAYS * 86400
        log['archive'] = {k: v for k, v in log['archive'].items() if int(k) >= cutoff}


def _scores(log, now):
    actual = log.get('actual', {})
    paired, daily, errors, train = [], [], [], []
    hours = log.get('hour', {})
    for key, (raw, cloud, issued, other, *extra) in hours.items():
        if key not in actual or int(key)+HOUR > now.timestamp():
            continue
        observed = actual[key]
        if other is not None:
            paired.append((abs(issued-observed), abs(other-observed)))
        if max(raw, observed) > .02:
            errors.append(abs(issued-observed))
        # Rows without a clarity field came from the former single model. Use
        # them only until the archive of the current models has been learned.
        if raw >= .05 and (extra or not log.get('archive')):
            train.append((int(key), cloud, extra[0] if extra else None, raw, observed))
    live = {t for t, *_ in train}
    for key, (raw, cloud, clear, observed) in log.get('archive', {}).items():
        if raw >= .05 and int(key) not in live:
            train.append((int(key), cloud, clear, raw, observed))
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


# Learned variables: label, bin width. Neighbouring bins share each sample, so
# a factor changes smoothly while the sun moves.
VARIABLES = (('zonkracht', .8), ('bewolking', 20.), ('helderheid', .2), ('zonhoogte', 8.), ('zonrichting', 20.))


def _features(t, cloud, clear, raw, location):
    elevation, azimuth = sun(t, *location) if location else (None, None)
    return raw, cloud, clear, elevation, azimuth


def _bins(value, width):
    if value is None:
        return ()
    place = max(0., value) / width - .5
    left = int(place // 1)
    share = place - left
    return ((left, 1-share), (left+1, share)) if left >= 0 else ((0, 1.),)


def _factors(train, now, location=None, limit=0):
    """Learn one factor per variable from earlier hours; sparse data stays near one."""
    rows = []
    for t, cloud, clear, raw, observed in train:
        weight = .5**(max(0., now.timestamp()-t) / 86400 / HALF_LIFE)
        value = min(raw, limit) if limit else raw
        bins = [_bins(v, width) for v, (_, width) in
                zip(_features(t+HOUR/2, cloud, clear, raw, location), VARIABLES)]
        rows.append([weight*value, weight*observed, bins])
    produced, measured = sum(r[0] for r in rows), sum(r[1] for r in rows)
    overall = min(1.5, max(.5, (measured+PRIOR/3) / (produced+PRIOR/3)))
    for row in rows:
        row[0] *= overall
    learned = [{} for _ in VARIABLES]
    for _ in range(2):
        for index in range(len(VARIABLES)):
            sums = {}
            for value, observed, bins in rows:
                for key, share in bins[index]:
                    pair = sums.setdefault(key, [PRIOR, PRIOR])
                    pair[0] += share*observed
                    pair[1] += share*value
            step = {key: min(1.5, max(.5, a/b)) for key, (a, b) in sums.items()}
            table = learned[index]
            for key, value in step.items():
                table[key] = table.get(key, 1.) * value
            for row in rows:
                if row[2][index]:
                    row[0] *= sum(share*step[key] for key, share in row[2][index])

    def details(t, cloud, clear, raw):
        """Factors at time t; shows what each variable contributes."""
        values = {'algemeen': overall}
        for value, (name, width), table in zip(_features(t, cloud, clear, raw, location), VARIABLES, learned):
            bins = _bins(value, width)
            values[name] = sum(share*table.get(key, 1.) for key, share in bins) if bins else 1.
        return values

    # Today's last two measured hours adjust the rest of the day, fading out.
    recent = sorted((t, cloud, clear, raw, observed) for t, cloud, clear, raw, observed in train
                    if now.timestamp()-6*HOUR <= t
                    and datetime.fromtimestamp(t, now.tzinfo).date() == now.date())[-2:]
    shift = last = 0.

    def factor(t, cloud, clear=None, raw=1.):
        value = 1.
        for part in details(t+QUARTER/2, cloud, clear, raw).values():
            value *= part
        if recent and t >= last+HOUR and datetime.fromtimestamp(t, now.tzinfo).date() == now.date():
            value *= 1 + shift*max(0., 1-(t-last-HOUR) / (6*HOUR))
        return max(.35, min(1.6, value))
    if recent:
        # Not yet adjusted: `recent` is only applied after `last`.
        expected = sum(min(raw, limit or raw)*factor(t, cloud, clear, raw)
                       for t, cloud, clear, raw, _ in recent)
        last = recent[-1][0]
        shift = .5*((sum(row[4] for row in recent)+1) / (expected+1) - 1)
    factor.details = details
    return factor


def predict(base, log, now, limit_w, location=None):
    prune(log, now)
    start, tomorrow, after, end = bounds(now)
    stamps = range(start, end, QUARTER)
    if any(t not in base for t in stamps):
        return None
    comparison, errors, train = _scores(log, now)
    cap_kw = limit_w/1000 if limit_w else float('inf')
    factor = _factors(train, now, location, limit_w/1000 if limit_w else 0)
    quarters = {}
    for t in stamps:
        raw, cloud, clear = (*base[t], None)[:3]
        kw = min(raw, cap_kw) * factor(t, cloud, clear, raw)
        quarters[t] = min(kw, cap_kw)/4
    current = int(now.timestamp())//QUARTER*QUARTER
    def energy(left, right):
        return sum(quarters[t] for t in range(left, right, QUARTER))
    mae = mean(errors) if errors else None
    # An empirical quality indicator, not a probability or a planner margin.
    typical = mean(x[3] for x in train) if train else 0
    quality = 100*min(1, len(train)/100)*max(0, 1-mae/typical) if typical and errors else 0
    raw, cloud, clear = (*base[current], None)[:3]
    return dict(quarters=quarters, base=base, cap_kw=cap_kw, power=quarters[current]*4000,
                today=energy(start, tomorrow), tomorrow=energy(tomorrow, after),
                day_after=energy(after, end), remaining=energy(current, tomorrow)
                - quarters[current]*(now.timestamp()-current)/QUARTER,
                factor=factor(current, cloud, clear, raw), samples=len(train),
                factors=factor.details(current+QUARTER/2, cloud, clear, raw),
                mae=mae, reliability=quality, comparison=comparison)
