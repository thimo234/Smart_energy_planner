"""Dutch day-ahead prices as one purchase and one feed-in tariff.

Only the market price is fetched and stored; the tariffs are derived from it, so
a changed fee or a new tax year also applies to prices that are already known.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta
import logging
from math import isfinite

_LOGGER = logging.getLogger(__name__)
URL = 'https://dataportal-api.nordpoolgroup.com/api/DayAheadPrices'
AREA = 'NL'
VAT = 1.21
QUARTER = 900
# Energy tax on electricity up to 10,000 kWh, EUR/kWh excluding VAT.
ENERGY_TAX = {2026: .09161, 2027: .08802}
PUBLISHED = (12, 55)  # Nord Pool publishes tomorrow shortly before 13:00.


def energy_tax(year):
    """The newest known rate stays in use until this table has the next year."""
    return ENERGY_TAX[min(max(year, min(ENERGY_TAX)), max(ENERGY_TAX))]


def tariffs(market, year, config):
    """EUR/kWh for buying and for feeding in.

    Buying costs energy tax and VAT. Neither comes back for electricity that is
    fed in, now that netting ends on 1 January 2027.
    """
    tax = config.get('price_energy_tax')
    if tax is None:
        tax = energy_tax(year) * VAT
    buy = market * VAT + tax + config.get('price_markup', 0)
    return {'buy': round(buy, 5), 'sell': round(market + config.get('price_feed_in', 0), 5)}


def parse(data, start, end):
    """Accept only a complete day: gapless, in order and with sane prices."""
    rows = []
    at = start
    for entry in data['multiAreaEntries']:
        left, right = (int(datetime.fromisoformat(entry[key].replace('Z', '+00:00')).timestamp())
                       for key in ('deliveryStart', 'deliveryEnd'))
        price = float(entry['entryPerArea'][AREA])
        if left != at or right <= left or (right - left) % QUARTER or not isfinite(price) or abs(price) > 10000:
            raise ValueError('incomplete price day')
        rows.append([left, right, price])
        at = right
    if at != end:
        raise ValueError('incomplete price day')
    return rows


def day_bounds(day, tzinfo):
    """Local midnights as timestamps; a day has 23 or 25 hours around DST."""
    return tuple(int(datetime(d.year, d.month, d.day, tzinfo=tzinfo).timestamp())
                 for d in (day, day + timedelta(days=1)))


class PriceSource:
    household_device_id = None
    savings = None

    def __init__(self, hass, config, title, subentry_id):
        self.hass = hass
        self.config = config
        self.title = title
        self.subentry_id = subentry_id
        self.days = {}
        self.listeners = set()
        self.lock = asyncio.Lock()
        self.closed = False
        self.failing = False

    async def load(self, entry_id):
        from homeassistant.helpers.storage import Store
        from .const import DOMAIN

        self.store = Store(self.hass, 1, f'{DOMAIN}.prices.{entry_id}')
        self.days = (await self.store.async_load() or {}).get('days', {})

    def start(self, entry):
        from homeassistant.core import callback
        from homeassistant.helpers.event import async_track_utc_time_change
        from homeassistant.util import dt as dt_util

        @callback
        def quarter(_utc):
            self.publish()

        async def tick(_utc=None):
            await self.update(dt_util.now())

        entry.async_on_unload(async_track_utc_time_change(self.hass, quarter, minute=[0, 15, 30, 45], second=0))
        # Only asks for days that are still missing, so usually not at all.
        entry.async_on_unload(async_track_utc_time_change(self.hass, tick, minute=list(range(0, 60, 5)), second=20))
        entry.async_on_unload(self.close)
        entry.async_create_background_task(self.hass, tick(), 'Initial electricity prices')

    def close(self):
        self.closed = True

    def publish(self):
        for listener in tuple(self.listeners):
            listener()

    def missing(self, now):
        today = now.date()
        days = [today, today - timedelta(days=1)]
        if (now.hour, now.minute) >= PUBLISHED:
            days.insert(1, today + timedelta(days=1))
        return [day for day in days if day.isoformat() not in self.days]

    async def update(self, now):
        async with self.lock:
            changed = False
            for day in self.missing(now):
                try:
                    rows = await self.fetch(day, now.tzinfo)
                except Exception as exc:
                    if not self.failing:
                        _LOGGER.warning('Electricity prices for %s unavailable (%s); retrying every five minutes',
                                        day, type(exc).__name__)
                    self.failing = True
                    break
                self.failing = False
                if self.closed:
                    return
                if rows:
                    self.days[day.isoformat()] = rows
                    changed = True
            if changed and not self.closed:
                first = (now.date() - timedelta(days=1)).isoformat()
                self.days = {day: rows for day, rows in self.days.items() if day >= first}
                self.publish()
                await self.store.async_save({'days': self.days})

    async def fetch(self, day, tzinfo):
        """None means not published yet."""
        from homeassistant.helpers.aiohttp_client import async_get_clientsession

        params = {'date': day.isoformat(), 'market': 'DayAhead', 'deliveryArea': AREA, 'currency': 'EUR'}
        async with asyncio.timeout(20):
            async with async_get_clientsession(self.hass).get(URL, params=params) as response:
                if response.status == 204:
                    return None
                response.raise_for_status()
                data = await response.json()
        states = [row['state'] for row in data.get('areaStates', ()) if AREA in row['areas']]
        if states and states != ['Final']:
            return None
        return parse(data, *day_bounds(day, tzinfo))

    def rows(self, key, day, tzinfo):
        """One day in the format of the Nord Pool integration."""
        # Distinct fixed offsets preserve the repeated local hour during DST changes.
        def local(t):
            return datetime.fromisoformat(datetime.fromtimestamp(t, tzinfo).isoformat())
        return [dict(start=local(left), end=local(right),
                     value=tariffs(price / 1000, day.year, self.config)[key])
                for left, right, price in self.days.get(day.isoformat(), ())]

    def current(self, key, now):
        stamp = now.timestamp()
        day: date = now.date()
        for left, right, price in self.days.get(day.isoformat(), ()):
            if left <= stamp < right:
                return tariffs(price / 1000, day.year, self.config)[key]
        return None

    def attributes(self, key, now):
        day = now.date()
        yesterday, today, tomorrow = (self.rows(key, day + timedelta(days=i), now.tzinfo) for i in (-1, 0, 1))
        return {
            'average': round(sum(row['value'] for row in today) / len(today), 5) if today else None,
            'tomorrow_valid': bool(tomorrow),
            'raw_yesterday': yesterday, 'raw_today': today, 'raw_tomorrow': tomorrow,
        }
