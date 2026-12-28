"""Bridge a restart: keep the last inverter command until the first real plan.

The inverter keeps executing its last command while Home Assistant is down.
Publishing "off" only because sources are still loading would really switch it
off, which takes minutes to undo.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

_LOGGER = logging.getLogger(__name__)
RESUME_LIMIT = timedelta(minutes=5)
# A command expires early to be renewed by the next plan; downtime prevents that.
RENEWAL_GRACE = timedelta(minutes=15)
OFF = 'accu_uit'


def _instant(value) -> datetime | None:
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return parsed.astimezone(timezone.utc)


def is_pending(data) -> bool:
    """Tell a plan that still waits for its sources from a real decision."""
    status = getattr(data, 'status', None) or ''
    return (data is None or getattr(data, 'battery_soc_percent', None) is None
            or status.startswith('waiting_') or status == 'planner_runtime_error')


def command_record(mode, data, now: datetime) -> dict:
    """Describe the published command and how long it may be resumed."""
    if mode == OFF:
        return {'mode': OFF}
    until = expiry = None
    direction = None
    for window in data.planned_battery_mode_windows:
        start, end = _instant(window.get('start')), _instant(window.get('end'))
        if start is None or end is None or end <= now:
            continue
        if until is None:
            if start > now:
                break
            direction = window.get('mode')
            expiry = _instant(window.get('execute_until')) or end
        elif start > until or window.get('mode') != direction:
            break
        else:
            renewed = _instant(window.get('execute_until'))
            if renewed and renewed > start:
                expiry = max(expiry, renewed)
        until = end
    if until is None:
        return {'mode': OFF}
    floor = max(float(getattr(data, key, 0) or 0) for key in (
        'battery_min_soc_percent', 'battery_no_charge_min_soc_percent'))
    return {'mode': mode, 'until': min(until, expiry + RENEWAL_GRACE).isoformat(), 'floor': floor}


class LastCommand:
    """Keep the published command on disk, also through a crash."""

    def __init__(self, store) -> None:
        self._store = store
        self._loaded = False
        self.record = None

    async def async_load(self) -> None:
        try:
            self.record = await self._store.async_load()
            self._loaded = True
        except Exception:  # Storage trouble must not take the battery down.
            _LOGGER.warning("Last battery command could not be read", exc_info=True)

    def save(self, record: dict) -> None:
        if self._loaded and record != self.record:
            self.record = record
            self._store.async_delay_save(lambda: record, 1)


class ResumedCommand:
    """A stored command that is still valid after a restart."""

    def __init__(self, mode: str, until: datetime, floor: float) -> None:
        self.mode, self.until, self.floor = mode, until, floor

    @classmethod
    def restore(cls, record, now: datetime, modes) -> ResumedCommand | None:
        if not isinstance(record, dict):
            return None
        mode, until, floor = record.get('mode'), _instant(record.get('until')), record.get('floor')
        if mode == OFF or mode not in modes or until is None or not isinstance(floor, (int, float)):
            return None
        until = min(until, now + RESUME_LIMIT)
        return cls(mode, until, floor) if now < until else None

    def allows(self, state, now: datetime) -> bool:
        """An unread SOC may still arrive; a measured limit always stops."""
        if now >= self.until:
            return False
        if state is None or state.attributes.get('restored'):
            return True
        try:
            soc = float(state.state)
        except (TypeError, ValueError):
            return True
        return 0 <= soc < 100 if self.mode.startswith('laden') else self.floor < soc <= 100
