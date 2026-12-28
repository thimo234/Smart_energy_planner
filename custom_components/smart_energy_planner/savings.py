"""What solar, the battery and well-timed appliances save, per completed quarter.

The grid meter is the reference. Removing the battery and then the panels from
it gives what the same quarter would have cost, so the parts add up exactly.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
from math import isfinite

from .prices import tariffs

_LOGGER = logging.getLogger(__name__)
QUARTER = 900
SLOT = 300
# The inverter does not meter what it takes from the grid to charge.
CHARGE_EFFICIENCY = .95
NETTING_ENDS = 2027
# More than any household connection delivers in a quarter: a meter glitch.
MAX_QUARTER_KWH = 50.
FLOWS = ('import', 'export', 'solar', 'charge', 'discharge')


def energy_meters(preferences):
    """The cumulative meters that the user selected for the energy dashboard."""
    meters = {flow: [] for flow in FLOWS}
    fields = {'grid': ('import', 'export'), 'solar': ('solar', None), 'battery': ('discharge', 'charge')}
    for source in (preferences or {}).get('energy_sources', ()):
        for key, flow in zip(('stat_energy_from', 'stat_energy_to'), fields.get(source.get('type'), ())):
            meter = source.get(key)
            if flow and meter and meter not in meters[flow]:
                meters[flow].append(meter)
    return meters


async def async_energy_meters(hass):
    from homeassistant.components.energy.data import async_get_manager

    return energy_meters((await async_get_manager(hass)).data)


def _without(bought, sold, produced):
    """Grid flows if a source had not produced (or, when negative, used) this."""
    if produced >= 0:
        kept = min(sold, produced)
        return bought + produced - kept, sold - kept
    avoided = min(bought, -produced)
    return bought - avoided, sold - produced - avoided


def quarter_savings(flow, buy, sell):
    """EUR: what was paid, and what the battery and the panels made cheaper."""
    bought, sold, solar, charge, discharge = (flow[key] for key in FLOWS)
    from_grid = max(0., charge - solar)
    if flow.get('output') is None:
        battery = discharge * CHARGE_EFFICIENCY - (charge - from_grid)
    else:
        battery = flow['output'] - solar
    battery -= from_grid / CHARGE_EFFICIENCY
    cost = bought * buy - sold * sell
    bought, sold = _without(bought, sold, battery)
    no_battery = bought * buy - sold * sell
    bought, sold = _without(bought, sold, solar)
    return {'cost': cost, 'battery': no_battery - cost, 'solar': bought * buy - sold * sell - no_battery}


def feed_in_price(price, year):
    """Until 2027 netting makes a returned kWh worth as much as a bought one."""
    return price['buy'] if year < NETTING_ENDS else price['sell']


def day_prices(rows, year, config):
    """Tariffs per quarter start and the average purchase price of that day."""
    prices = {at: tariffs(market / 1000, year, config)
              for left, right, market in rows for at in range(left, right, QUARTER)}
    return prices, sum(price['buy'] for price in prices.values()) / len(prices) if prices else None


class SavingsSource:
    """Keep running totals across restarts; every quarter counts exactly once."""

    household_device_id = None

    def __init__(self, hass, prices, *, battery=None, solar=None, smart=None):
        self.hass = hass
        self.prices = prices
        self.devices = {'solar': solar, 'battery': battery}
        self.output = battery.data.get('inverter_output_sensor') if battery else None
        self.smart = smart
        self.appliances = list(smart.data.get('appliances', ())) if smart else []
        self.status = 'waiting_for_first_quarter'
        self.state = {}
        self.listeners = set()
        self.lock = asyncio.Lock()
        self.closed = False

    @property
    def starts(self):
        """Savings before counting began; None until the user has entered them."""
        result = {key: device.data.get('savings_start') for key, device in self.devices.items() if device}
        result.update({'smart:' + a['entity_id']: a.get('savings_start') for a in self.appliances})
        return result

    async def load(self, entry_id):
        from homeassistant.helpers.storage import Store
        from .const import DOMAIN

        self.store = Store(self.hass, 1, f'{DOMAIN}.savings.{entry_id}')
        self.state = await self.store.async_load() or {}
        if self.state:
            self.status = 'ok'

    def start(self, entry):
        from homeassistant.helpers.event import async_track_utc_time_change
        from homeassistant.util import dt as dt_util

        async def tick(_utc=None):
            try:
                await self.update(dt_util.now())
            except Exception:
                # Nothing was stored, so the next run counts these quarters again.
                _LOGGER.exception('Savings were not updated; retrying')

        # Home Assistant completes its five-minute statistics just after :00 and :05.
        entry.async_on_unload(async_track_utc_time_change(
            self.hass, tick, minute=list(range(1, 60, 5)), second=30))
        entry.async_on_unload(self.close)
        entry.async_create_background_task(self.hass, tick(), 'Initial savings')

    def close(self):
        self.closed = True

    def publish(self):
        for listener in tuple(self.listeners):
            listener()

    async def read(self, meters, start, end):
        """kWh per meter and per five minutes."""
        from homeassistant.components.recorder import get_instance
        from homeassistant.components.recorder.statistics import statistics_during_period

        def load():
            return statistics_during_period(
                self.hass, datetime.fromtimestamp(start, timezone.utc), datetime.fromtimestamp(end, timezone.utc),
                meters, '5minute', {'energy': 'kWh'}, {'change'})
        rows = await get_instance(self.hass).async_add_executor_job(load)
        return {meter: {int(row['start']): row['change'] for row in values if row.get('change') is not None}
                for meter, values in rows.items()}

    async def update(self, now):
        async with self.lock:
            changed, before = False, self.status
            meters = await async_energy_meters(self.hass)
            if not meters['import']:
                self.status = 'energy_dashboard_grid_required'
            else:
                changed = await self._count(meters, now)
            if self.closed:
                return
            if changed:
                await self.store.async_save(self.state)
            if changed or before != self.status:
                self.publish()

    async def _count(self, meters, now):
        end = int(now.timestamp()) // QUARTER * QUARTER
        midnight = int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
        cursor = self.state.get('until', midnight)
        if cursor >= end:
            return False
        appliances = [a['entity_id'] for a in self.appliances]
        wanted = {meter for group in meters.values() for meter in group} | set(appliances)
        if self.output:
            wanted.add(self.output)
        energy = await self.read(wanted, cursor, end)
        complete = any(end - SLOT in energy.get(meter, {}) for meter in meters['import'])
        if not complete and now.timestamp() - end < 1800:
            return False

        def used(meter, at):
            rows = energy.get(meter, {})
            return sum(rows.get(slot, 0.) for slot in range(at, at + QUARTER, SLOT))

        totals = dict(self.state.get('totals', {}))
        today = dict(self.state.get('today', {}))
        days, reached = {}, cursor
        for at in range(cursor, end, QUARTER):
            local = datetime.fromtimestamp(at, now.tzinfo)
            day = local.date()
            if day not in days:
                days[day] = day_prices(self.prices.days.get(day.isoformat(), ()), day.year, self.prices.config)
            prices, average = days[day]
            if at not in prices:
                if day >= now.date() - timedelta(days=1):
                    break  # These prices are still being fetched.
                reached = at + QUARTER
                continue
            reached = at + QUARTER
            flow = {key: sum(used(meter, at) for meter in group) for key, group in meters.items()}
            flow['output'] = used(self.output, at) if self.output else None
            amounts = {}
            if all(value is None or isfinite(value) and -.01 <= value <= MAX_QUARTER_KWH for value in flow.values()):
                price = prices[at]
                amounts = quarter_savings(flow, price['buy'], feed_in_price(price, day.year))
            for meter in appliances:
                if 0 <= (kwh := used(meter, at)) <= MAX_QUARTER_KWH:
                    amounts['smart:' + meter] = kwh * (average - prices[at]['buy'])
            if today.get('date') != day.isoformat():
                today = {'date': day.isoformat()}
            for key, amount in amounts.items():
                totals[key] = totals.get(key, 0.) + amount
                today[key] = today.get(key, 0.) + amount
        if reached == cursor:
            self.status = 'waiting_for_prices'
            return False
        self.state = {'since': self.state.get('since', cursor), 'until': reached, 'totals': totals, 'today': today}
        self.status = 'ok'
        return True

    def today(self, key, now):
        if 'until' not in self.state:
            return None
        today = self.state['today']
        keys = self.starts if key == 'total' else (key,)
        return round(sum(today.get(k, 0.) for k in keys), 4) if today.get('date') == now.date().isoformat() else 0.

    def total(self, key):
        """Unknown until the user entered a start, or the statistics would show it as one day's saving."""
        starts = self.starts
        keys = list(starts) if key == 'total' else [key]
        if 'until' not in self.state or not keys or any(starts.get(k) is None for k in keys):
            return None
        return round(sum(starts[k] + self.state['totals'].get(k, 0.) for k in keys), 4)


def sensor_keys(source):
    """Every saving sensor as (key, scope); the entity ID never depends on a name."""
    keys = [key for key in source.starts] + ['total']
    return [(key, scope) for key in keys for scope in ('today', 'total')] + [('cost', 'today')]


def unique_id(entry_id, key, scope):
    return f'{entry_id}_savings_{key}_{scope}'


def remove_stale_sensors(entry, source, registry):
    """An appliance that is no longer selected must not leave dead sensors behind."""
    wanted = {unique_id(entry.entry_id, *pair) for pair in sensor_keys(source)}
    prefix = f'{entry.entry_id}_savings_'
    for entity in list(registry.entities.values()):
        if (entity.config_entry_id == entry.entry_id and entity.unique_id.startswith(prefix)
                and entity.unique_id not in wanted):
            registry.async_remove(entity.entity_id)
