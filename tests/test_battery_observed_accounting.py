"""Measured SOC, not an idle demand forecast, must drive stock reconciliation."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any
import unittest

from test_battery_energy_accounting import coordinator  # HA module harness


class ObservedPersistenceTest(unittest.IsolatedAsyncioTestCase):
    async def test_ledger_save_restore_keeps_unconfirmed_execution(self):
        import json
        from types import SimpleNamespace
        from unittest.mock import patch

        now = datetime.fromisoformat('2026-09-17T12:33:32+02:00')
        start = now - timedelta(seconds=360)
        c = coordinator()
        c._battery_margin_state = dict(
            at=start.isoformat(), energy=4.8, reserve=0., lots=[[4.8, .4]], credit=-.5,
            actions=[dict(start=start.isoformat(), end=(now + timedelta(minutes=15)).isoformat(),
                          mode='ontladen', power=1., sale_price=.2,
                          solar_kw=0., grid_kw=0., import_price=.2)])
        c._battery_margin_state.update(at=now.isoformat(), actions=[], pending_actions=c._battery_margin_state['actions'])
        c.config_entry = SimpleNamespace()
        self.assertTrue(c._battery_margin_state.get('pending_actions'))
        self.assertEqual(c._battery_margin_state['credit'], -.5)
        c.hass = SimpleNamespace(data={})
        c.config_entry.entry_id = 'observed'
        c._store_battery_cycle_state_snapshot(now)
        namespace = c._async_persist_runtime_state.__globals__
        stored = {'observed': {'battery_profit_total_eur': 5.9}}

        class JsonStore:
            def __init__(self, *args):
                pass
            def __class_getitem__(cls, _):
                return cls
            async def async_load(self):
                return json.loads(json.dumps(stored))
            async def async_save(self, data):
                stored.update(json.loads(json.dumps(data)))

        with patch.dict(namespace, Store=JsonStore):
            await c._async_persist_runtime_state(c.hass.data[namespace['RUNTIME_STATE']]['observed'])
        self.assertNotIn('battery_profit_total_eur', stored['observed'])
        restarted = coordinator()
        restarted.config_entry = c.config_entry
        restarted.hass = SimpleNamespace(data={namespace['RUNTIME_STATE']: stored})
        with patch.object(namespace['dt_util'], 'now', return_value=now):
            restarted._restore_recent_battery_cycle_state()
        self.assertEqual(restarted._battery_margin_state, c._battery_margin_state)


if __name__ == '__main__':
    unittest.main()
