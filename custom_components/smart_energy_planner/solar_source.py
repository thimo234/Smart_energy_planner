"""One shared, optional household forecast. Only weather leaves Home Assistant."""
from __future__ import annotations

import asyncio
from datetime import datetime
import logging
from math import isfinite

from . import local_solar as pv
from .battery_models import SolarWindow

_LOGGER = logging.getLogger(__name__)
URL = 'https://api.open-meteo.com/v1/forecast'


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


class SolarSource:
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
                # The last field is Solcast's estimate; local learning is independent.
                for key in ('hour', 'day'):
                    if key in self.log:
                        self.log[key] = {t: [*row[:-1], None] for t, row in self.log[key].items()}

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
                await asyncio.gather(*(c.async_request_refresh() for c in children.values()
                                       if c._config.get('planner_kind') == 'demand'
                                       or (self.subentry_id and c._config.get('solar_subentry_id') == self.subentry_id)))

        entry.async_on_unload(async_track_utc_time_change(
            self.hass, tick, minute=[0, 15, 30, 45], second=15))
        entry.async_on_unload(self.close)
        entry.async_create_background_task(self.hass, tick(), 'Initial solar forecast')

    def close(self):
        self.closed = True

    async def fetch(self):
        from homeassistant.helpers.aiohttp_client import async_get_clientsession

        session = async_get_clientsession(self.hass)
        responses = []
        async with asyncio.timeout(30):
            for roof in self.roofs:
                async with session.get(URL, params=pv.query(*self.location, roof),
                                       allow_redirects=False) as response:
                    response.raise_for_status()
                    responses.append((roof, await response.json()))
        return pv.combine(responses)

    async def update(self, now):
        stamp = now.timestamp()
        meter = self.hass.states.get(self.meter)
        # A day meter starts a new series at local midnight, even if a reset
        # does not produce a visible decrease (e.g. after a zero-yield day).
        if self.daily and 'reading' in self.log and self.log['reading'][0] < pv.bounds(now)[0]:
            self.log.pop('reading')
        pv.measure(self.log, now, pv.read_meter(meter, now, daily=self.daily), self.capacity)
        sampled = now
        if self.fetched is None or stamp - self.fetched >= 3600:
            try:
                base = await self.fetch()
                if pv.predict(base, self.log, self.clock() if self.clock else now, self.limit) is None:
                    raise ValueError('incomplete irradiance forecast')
                self.base, self.fetched = base, stamp
            except Exception as exc:
                # Avoid logging URLs with coordinates. A partial set never replaces all roofs.
                _LOGGER.warning('Open-Meteo forecast unavailable (%s)', type(exc).__name__)
        # Both predictions must actually be available before the interval starts.
        if self.clock:
            now = self.clock()
            stamp = now.timestamp()
        self.result = None
        if self.fetched is not None and 0 <= stamp - self.fetched < 10800:
            self.result = pv.predict(self.base, self.log, now, self.limit)
        else:
            pv.prune(self.log, now)
        if self.result and now.minute >= 45:
            other = []
            for entity in self.reference_ids:
                if entity:
                    other.extend(reference(self.hass.states.get(entity)))
            pv.freeze(self.log, self.result, now, other)
        if not self.closed and (not sampled.minute or now.minute >= 45):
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
            self.result = pv.predict(self.base, self.log, now, self.limit)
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
