"""One shared, optional household forecast. Only weather leaves Home Assistant."""
from __future__ import annotations

import asyncio
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
import logging
from math import isfinite

from . import local_solar as pv
from .battery_models import SolarWindow

_LOGGER = logging.getLogger(__name__)
URL = 'https://api.open-meteo.com/v1/forecast'
ARCHIVE_URL = 'https://previous-runs-api.open-meteo.com/v1/forecast'


def reference(state):
    """Solcast means are kW. Do not extend an interval over missing rows."""
    if not state or state.state in ('unknown', 'unavailable', ''):
        return []
    rows = state.attributes.get('detailedForecast')
    seconds = 1800
    if not rows:
        rows = state.attributes.get('detailedHourly')
        seconds = 3600
    result = []
    for row in rows if isinstance(rows, (list, tuple)) else ():
        try:
            start = row['period_start']
            if isinstance(start, str):
                start = datetime.fromisoformat(start)
            kw = float(row['pv_estimate'])
            if not isinstance(start, datetime) or not start.tzinfo or not isfinite(kw) or kw < 0:
                continue
            end = datetime.fromtimestamp(start.timestamp() + seconds, start.tzinfo)
            result.append((start, end, kw * seconds / 3600))
        except (ValueError, KeyError, TypeError, OverflowError, OSError):
            continue
    return result


def _recorded_delta(bins, events, times, start, capacity_kw, protected):
    """Compare end-of-bin statistics with raw meter events over [start, end)."""
    end = start + pv.HOUR
    first = bisect_left(times, start) - 1
    stop = bisect_left(times, end)
    if first < 0:
        return None
    # Statistics alone can conceal a reset or short unavailable period.
    raw = events[first:stop]
    if any(sample is None for sample in raw):
        return None
    if any(b[0] < a[0] or b[1] != a[1] for a, b in zip(raw, raw[1:])):
        return None
    # Live readings can include a step up to a minute after the boundary.
    # Never count that step twice or lose it at a live/history transition.
    for t, index in ((start, first+1), (end, stop)):
        if t in protected:
            limit = bisect_left(times, t+61, index)
            if any(sample != events[index-1] for sample in events[index:limit]):
                return None
    if len(raw) == 1:
        # Do not infer a zero hour from indefinitely carried-forward values.
        if (times[first] < start - 2*pv.HOUR or stop == len(events)
                or times[stop] > end + 2*pv.HOUR or events[stop] is None
                or events[stop][0] < raw[0][0] or events[stop][1] != raw[0][1]):
            return None
    previous = None
    for t in range(start-300, end, 300):
        row = bins.get(t)
        if not row:
            return None
        value, total = row.get('state'), row.get('sum')
        if value is None or total is None or not isfinite(value) or not isfinite(total) or value < 0:
            return None
        if previous is not None:
            change = value - previous['state']
            added = total - previous['sum']
            if (change < 0 or added < 0 or abs(change-added) > 1e-5
                    or row.get('last_reset') != previous.get('last_reset')):
                return None
        # Check each five-minute boundary, not just the hour total.
        if abs(events[bisect_left(times, t+300)-1][0] - value) > 1e-5:
            return None
        previous = row
    delta = raw[-1][0] - raw[0][0]
    return round(delta, 6) if delta <= capacity_kw*1.35 else None


def recorded_hours(rows, states, starts, capacity_kw, protected=frozenset()):
    """Recover only hours with independent, consistent Recorder evidence."""
    bins = {}
    for row in rows:
        t = row['start']
        bins[t] = row if t not in bins else None
    ordered = sorted(states, key=lambda s: s.last_updated)
    times = [s.last_updated.timestamp() for s in ordered]
    events = [pv.meter_value(s) for s in ordered]
    result = {}
    for start in starts:
        delta = _recorded_delta(bins, events, times, start, capacity_kw, protected)
        if delta is not None:
            result[str(start)] = delta
    return result


async def async_recorded_hours(hass, meter, starts, capacity_kw, now, protected):
    """Read only this lifetime production meter, off the HA event loop."""
    from homeassistant.components.recorder import get_instance, history
    from homeassistant.components.recorder.statistics import statistics_during_period

    def load():
        begin = datetime.fromtimestamp(min(starts), timezone.utc)
        end = datetime.fromtimestamp(max(starts)+pv.HOUR, timezone.utc)
        rows = statistics_during_period(
            hass, begin-timedelta(minutes=5), end, {meter}, '5minute', {'energy': 'kWh'},
            {'state', 'sum', 'last_reset'}).get(meter, [])
        # Recorder may timestamp a carried-forward state at the query start.
        # Keep that artificial boundary outside the two-hour zero check.
        states = history.get_significant_states(
            hass, begin-timedelta(hours=2, minutes=5), min(now.astimezone(timezone.utc), end+timedelta(hours=2)),
            [meter], include_start_time_state=True, significant_changes_only=False).get(meter, [])
        return recorded_hours(rows, states, starts, capacity_kw, protected)

    return await get_instance(hass).async_add_executor_job(load)


async def async_hourly_production(hass, meter, start, end):
    """Hourly production in kWh from long-term statistics, off the event loop."""
    from homeassistant.components.recorder import get_instance
    from homeassistant.components.recorder.statistics import statistics_during_period

    def load():
        rows = statistics_during_period(
            hass, start.astimezone(timezone.utc), end.astimezone(timezone.utc), {meter}, 'hour',
            {'energy': 'kWh'}, {'change'}).get(meter, [])
        return {int(row['start']): row['change'] for row in rows if row.get('change') is not None}

    return await get_instance(hass).async_add_executor_job(load)


class SolarSource:
    household_device_id = None

    def __init__(self, hass, config):
        self.hass = hass
        self.reference_ids = [config.get('solcast_today_sensor'), config.get('solcast_tomorrow_sensor')]
        self.primary = False
        self.subentry_id = None
        self.title = 'Zonneprognose'
        self.roofs = config['pv_roofs']
        self.limit = config.get('pv_limit', 0)
        # Keep daily-only installations running until a lifetime meter is chosen.
        self.daily = not config.get('solar_energy_sensor') and bool(config.get('solar_daily_energy_sensor'))
        self.meter = config['solar_daily_energy_sensor'] if self.daily else config['solar_energy_sensor']
        self.location = [round(hass.config.latitude, 2), round(hass.config.longitude, 2)]
        self.signature = [self.roofs, self.limit, self.meter, self.location, hass.config.time_zone]
        self.capacity = sum(r['panels'] * r['wp'] for r in self.roofs) / 1000
        self.listeners = set()
        self.log = {}
        self.base = {}
        self.result = None
        self.fetched = None
        self.lock = asyncio.Lock()
        self.closed = False
        self.clock = None
        self.history_slot = None
        self.archive_day = None
        self.temperatures = {}
        self.temperature_slot = None

    def restore(self, saved):
        if saved and saved.get('signature') == self.signature:
            self.log = dict(saved['history'])
            # Never bridge an unmonitored period across a restart.
            self.log.pop('reading', None)
            self.log.pop('last_value', None)
            self.log.pop('last_reset', None)
            if self.clock:
                pv.prune(self.log, self.clock())
            if saved.get('reference_ids') != self.reference_ids:
                # Only drop Solcast's estimate; local learning is independent.
                for key, place in (('hour', 3), ('day', 2)):
                    if key in self.log:
                        self.log[key] = {t: [*row[:place], None, *row[place+1:]]
                                         for t, row in self.log[key].items()}

    async def start(self, entry, children):
        from homeassistant.core import callback
        from homeassistant.helpers.event import async_track_state_change_event, async_track_utc_time_change
        from homeassistant.helpers.storage import Store
        from homeassistant.util import dt as dt_util
        from .const import DOMAIN

        self.store = Store(self.hass, 1, f'{DOMAIN}.solar.{entry.entry_id}')
        self.clock = dt_util.now
        self.restore(await self.store.async_load())

        @callback
        def changed(event):
            if not self.closed:
                sample = pv.read_meter(event.data.get('new_state'), self.clock(), daily=self.daily)
                pv.observe(self.log, sample)

        entry.async_on_unload(async_track_state_change_event(self.hass, [self.meter], changed))

        async def tick(_utc=None):
            async with self.lock:
                if self.closed:
                    return
                await self.update(dt_util.now())
                if self.closed:
                    return
                for listener in tuple(self.listeners):
                    listener()
            await self.learn_archive(dt_util.now())
            async with self.lock:
                if self.closed:
                    return
                await asyncio.gather(*(c.async_request_refresh() for c in children.values()
                                       if c._config.get('planner_kind') == 'demand'
                                       or (self.subentry_id and c._config.get('solar_subentry_id') == self.subentry_id)))

        entry.async_on_unload(async_track_utc_time_change(
            self.hass, tick, minute=[0, 15, 30, 45], second=15))
        entry.async_on_unload(self.close)
        entry.async_create_background_task(self.hass, tick(), 'Initial solar forecast')

    def close(self):
        self.closed = True

    async def _request(self, url, params, seconds):
        from homeassistant.helpers.aiohttp_client import async_get_clientsession

        async with asyncio.timeout(seconds):
            async with async_get_clientsession(self.hass).get(
                    url, params=params, allow_redirects=False) as response:
                response.raise_for_status()
                return await response.json()

    async def _responses(self, url, params, seconds=30):
        async with asyncio.timeout(seconds):
            return [(roof, await self._request(url, params(roof), seconds)) for roof in self.roofs]

    async def fetch(self):
        return pv.combine(await self._responses(URL, lambda roof: pv.query(*self.location, roof)), self.location)

    async def past_temperatures(self, now):
        """Hourly outdoor °C of the last 28 days, to complete missed measurements.

        Refreshed once a day; a failure keeps the previous values and is
        retried the next hour.
        """
        hour = int(now.timestamp()) // pv.HOUR
        if self.temperature_slot is None or hour >= self.temperature_slot:
            self.temperature_slot = hour + 1
            try:
                query = dict(latitude=self.location[0], longitude=self.location[1], hourly='temperature_2m',
                             timeformat='unixtime', past_days=28, forecast_days=1)
                data = (await self._request(URL, query, 10))['hourly']
                rows = {datetime.fromtimestamp(t, timezone.utc): value
                        for t, value in zip(data['time'], data['temperature_2m'], strict=True)
                        if isinstance(value, (int, float)) and -80 <= value <= 60}
                if rows:
                    self.temperatures = rows
                    self.temperature_slot = hour + 24
            except Exception as exc:
                _LOGGER.warning('Past temperatures unavailable (%s)', type(exc).__name__)
        return {t: value for t, value in self.temperatures.items() if t.timestamp() < hour*pv.HOUR}

    async def learn_archive(self, now):
        """Learn once from past forecasts and the existing meter history.

        Failure only postpones learning to the next day, never the forecast.
        """
        if self.daily or self.closed or self.log.get('archive') or self.archive_day == now.date():
            return False
        self.archive_day = now.date()
        try:
            begin = pv.bounds(now)[0] - pv.ARCHIVE_DAYS * 86400
            produced = await async_hourly_production(
                self.hass, self.meter, datetime.fromtimestamp(begin, timezone.utc), now)
            if not produced:
                return False
            responses = await self._responses(
                ARCHIVE_URL, lambda roof: pv.archive_query(*self.location, roof, now), 90)
            weather = await self.hass.async_add_executor_job(
                lambda: pv.combine(responses, self.location, pv.HOUR, 'hourly'))
        except Exception as exc:
            _LOGGER.warning('Solar learning archive unavailable (%s)', type(exc).__name__)
            return False
        archive = {}
        for t, (kw, cover, clear) in weather.items():
            energy = produced.get(t)
            raw = min(kw, self.limit/1000) if self.limit else kw
            if energy is not None and raw >= .05 and 0 <= energy <= self.capacity*1.35:
                archive[str(t)] = [round(raw, 4), round(cover, 1), None if clear is None else round(clear, 3),
                                   round(energy, 4)]
        async with self.lock:
            if self.closed or not archive:
                return False
            self.log['archive'] = archive
            if self.result:
                self.result = pv.predict(self.base, self.log, now, self.limit, self.location)
            await self.store.async_save({'signature': self.signature, 'reference_ids': self.reference_ids,
                                         'history': self.log})
        return True

    async def recover(self, now):
        """Allow the last five-minute bin to settle. Retry older gaps once a day."""
        slot = int(now.timestamp()-300) // pv.HOUR
        if self.daily or slot == self.history_slot:
            return False
        full = self.history_slot is None or self.history_slot // 24 != slot // 24
        self.history_slot = slot
        cutoff = (slot - (7*24 if full else 4)) * pv.HOUR
        actual = self.log.setdefault('actual', {})
        starts = [int(t) for t in self.log.get('hour', {})
                  if t not in actual and cutoff <= int(t) <= (slot-1)*pv.HOUR]
        if not starts:
            return False
        # Stored hours may be live, including hours saved before this version.
        protected = {boundary for t in starts for boundary, neighbor in (
            (t, t-pv.HOUR), (t+pv.HOUR, t+pv.HOUR)) if str(neighbor) in actual}
        if 'reading' in self.log and self.log['reading'][1] is not None:
            protected.add(self.log['reading'][0])
        try:
            values = await async_recorded_hours(self.hass, self.meter, starts, self.capacity, now, protected)
        except Exception as exc:
            _LOGGER.warning('Solar history unavailable (%s)', type(exc).__name__)
            return False
        actual.update(values)
        return bool(values)

    async def update(self, now):
        stamp = now.timestamp()
        meter = self.hass.states.get(self.meter)
        # A day meter starts a new series at local midnight, even if a reset
        # does not produce a visible decrease (e.g. after a zero-yield day).
        if self.daily and 'reading' in self.log and self.log['reading'][0] < pv.bounds(now)[0]:
            self.log.pop('reading')
        pv.measure(self.log, now, pv.read_meter(meter, now, daily=self.daily), self.capacity)
        recovered = await self.recover(now)
        sampled = now
        if self.fetched is None or stamp - self.fetched >= 3600:
            try:
                base = await self.fetch()
                if pv.predict(base, self.log, self.clock() if self.clock else now, self.limit, self.location) is None:
                    raise ValueError('incomplete irradiance forecast')
                self.base, self.fetched = pv.settle(self.base, base, now), stamp
            except Exception as exc:
                # Avoid logging URLs with coordinates. A partial set never replaces all roofs.
                _LOGGER.warning('Open-Meteo forecast unavailable (%s)', type(exc).__name__)
        # Both predictions must actually be available before the interval starts.
        if self.clock:
            now = self.clock()
            stamp = now.timestamp()
        self.result = None
        if self.fetched is not None and 0 <= stamp - self.fetched < 10800:
            self.result = pv.predict(self.base, self.log, now, self.limit, self.location)
        else:
            pv.prune(self.log, now)
        if self.result and now.minute >= 45:
            other = []
            for entity in self.reference_ids:
                if entity:
                    other.extend(reference(self.hass.states.get(entity)))
            pv.freeze(self.log, self.result, now, other)
        if not self.closed and (recovered or not sampled.minute or now.minute >= 45):
            await self.store.async_save({'signature': self.signature, 'reference_ids': self.reference_ids,
                                         'history': self.log})

    def current(self, now):
        if not self.result or not 0 <= now.timestamp() - self.fetched < 10800:
            return None
        start = next(iter(self.result['quarters']))
        today = pv.bounds(now)[0]
        if start > today:
            return None
        if start < today:
            # A planner event can precede the midnight tick. Roll the horizon
            # forward without refreshing the cache or issuing comparisons.
            self.result = pv.predict(self.base, self.log, now, self.limit, self.location)
        return self.result

    def windows(self, now):
        data = self.current(now)
        if not data:
            return []
        # Distinct fixed offsets preserve the repeated local hour during DST changes.
        def local(t):
            return datetime.fromisoformat(datetime.fromtimestamp(t, now.tzinfo).isoformat())
        cutoff = pv.bounds(now)[2]
        return [SolarWindow(local(t), local(t+900), amount, None, None)
                for t, amount in data['quarters'].items() if t < cutoff]
