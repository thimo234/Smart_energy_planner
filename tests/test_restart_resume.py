"""A restart must not switch the inverter off while the sources still load."""

import asyncio
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import test_sensor  # noqa: F401 - installs the Home Assistant stubs

from custom_components.smart_energy_planner import sensor
from custom_components.smart_energy_planner.command_resume import LastCommand, RESUME_LIMIT

HOME, GRID, SOLAR, EXPORT, OFF = (
    'ontladen', 'laden_van_net', 'laden_met_zonne_energie', 'ontladen_naar_net', 'accu_uit')
SOC = 'sensor.soc'


class RestartTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.now = datetime(2026, 12, 28, 16, 7, tzinfo=timezone.utc)
        self.disk, self.timers, self.states = {}, [], {}
        test = self

        class Store:
            def __init__(self, hass, version, key):
                self.key = key

            async def async_load(self):
                await asyncio.sleep(0)
                return test.disk.get(self.key)

            def async_delay_save(self, data, delay):
                test.disk[self.key] = data()

        def track(hass, action, at):
            timer = [at, action]
            self.timers.append(timer)
            return lambda: timer in self.timers and self.timers.remove(timer)

        event = sys.modules['homeassistant.helpers.event']
        self.Store = Store
        self.enterContext(patch.object(event, 'async_track_state_change_event', Mock(), create=True))
        self.enterContext(patch.object(sensor, 'async_track_point_in_time', track))
        self.enterContext(patch.object(sensor.dt_util, 'now', lambda: self.now))

    def at(self, minutes):
        return (self.now + timedelta(minutes=minutes)).isoformat()

    def plan(self, mode=HOME, end=120, execute=30, soc=95, floor=60):
        return types.SimpleNamespace(
            status='ready', battery_soc_percent=soc, battery_planner_engine='dispatch_v3',
            battery_min_soc_percent=20, battery_no_charge_min_soc_percent=floor,
            battery_energy_available_kwh=5, battery_total_energy_kwh=5, battery_remaining_capacity_kwh=4,
            planned_battery_mode_windows=[] if mode == OFF else [
                dict(start=self.at(-5), end=self.at(end), mode=mode, execute_until=self.at(execute))])

    @staticmethod
    def pending(status='waiting_for_solar_forecast'):
        return types.SimpleNamespace(
            status=status, battery_soc_percent=None, planned_battery_mode_windows=[])

    def soc(self, value, **attributes):
        self.states[SOC] = types.SimpleNamespace(state=str(value), attributes=attributes)

    async def boot(self, data, *, success=True):
        self.timers.clear()
        coordinator = Mock(data=data, last_update_success=success, _config={'battery_soc_sensor': SOC})
        coordinator.standby_soc.return_value = None
        coordinator.last_command = LastCommand(self.Store(None, 1, 'smart_energy_planner.last_command.b'))
        await coordinator.last_command.async_load()
        entity = sensor.BatteryStrategySensor(
            coordinator, Mock(spec=['entry_id', 'title'], entry_id='b', title='Accu'))
        entity.hass = Mock(is_stopping=False)
        entity.hass.states.get = self.states.get
        entity.async_on_remove = Mock()
        entity.published = []
        entity.async_write_ha_state = lambda: entity.published.append(entity.native_value)
        # Waiting here makes Home Assistant reject the sensors that follow.
        with self.assertRaises(StopIteration):
            entity.async_added_to_hass().send(None)
        entity.async_write_ha_state()
        return entity

    def update(self, entity, data, success=True):
        entity.coordinator.data, entity.coordinator.last_update_success = data, success
        entity._handle_coordinator_update()

    async def running(self, **plan):
        self.soc(plan.get('soc', 95))
        entity = await self.boot(self.plan(**plan))
        self.states.clear()
        return entity

    async def test_every_command_survives_loading_sources_without_off(self):
        for mode in (HOME, GRID, SOLAR, EXPORT):
            with self.subTest(mode):
                self.assertEqual((await self.running(mode=mode)).published, [mode])
                self.now += timedelta(seconds=20)
                entity = await self.boot(self.pending())
                self.assertEqual(entity.extra_state_attributes['status'], 'resuming_after_restart')
                self.update(entity, self.pending('waiting_for_demand_forecast'))
                self.update(entity, self.pending('planner_runtime_error'), success=False)
                self.soc(95)
                self.update(entity, self.plan(mode=mode))
                self.assertEqual(entity.published, [mode] * 4)
                self.assertIsNone(entity._resumed)

    async def test_first_real_plan_decides(self):
        await self.running()
        entity = await self.boot(self.pending())
        self.soc(95)
        self.update(entity, self.plan(OFF))
        self.assertEqual(entity.published, [HOME, OFF])
        # Later source trouble is no restart.
        self.update(entity, self.pending())
        self.assertEqual(entity.published[-1], OFF)
        self.assertEqual((await self.boot(self.pending())).published, [OFF])

    async def test_sources_that_never_return_end_in_off(self):
        await self.running()
        entity = await self.boot(self.pending())
        at, action = self.timers[-1]
        self.assertEqual(at, self.now + RESUME_LIMIT)
        self.now = at
        with self.assertLogs(sensor.__name__, 'WARNING'):
            action(at)
        self.assertEqual(entity.published, [HOME, OFF])

    async def test_ended_window_is_not_resumed(self):
        await self.running(end=10, execute=10)
        self.now += timedelta(minutes=10)
        self.assertEqual((await self.boot(self.pending())).published, [OFF])

    async def test_resume_never_passes_the_window_end(self):
        await self.running(end=2, execute=2)
        end = self.now + timedelta(minutes=2)
        self.now += timedelta(seconds=30)
        await self.boot(self.pending())
        self.assertEqual(self.timers[-1][0], end)

    async def test_renewal_missed_while_down_is_bridged_but_not_for_long(self):
        await self.running(execute=1)
        self.now += timedelta(minutes=3)
        self.assertEqual((await self.boot(self.pending())).published, [HOME])
        self.now += timedelta(minutes=14)
        self.assertEqual((await self.boot(self.pending())).published, [OFF])

    async def test_measured_limit_stops_immediately(self):
        for mode, limit in ((HOME, 60), (GRID, 100)):
            with self.subTest(mode):
                await self.running(mode=mode)
                entity = await self.boot(self.pending())
                self.soc(limit, restored=True)
                self.assertEqual(entity.native_value, mode)
                self.soc(limit)
                with self.assertLogs(sensor.__name__, 'WARNING'):
                    entity._soc_changed(types.SimpleNamespace(data={'new_state': self.states[SOC]}))
                self.assertEqual(entity.published, [mode, OFF])
                self.states.clear()

    async def test_second_restart_while_resuming_and_shutdown_keep_the_command(self):
        entity = await self.running()
        entity.hass.is_stopping = True
        self.update(entity, self.pending('waiting_for_battery_soc'))
        for _ in range(2):
            self.now += timedelta(seconds=30)
            self.assertEqual((await self.boot(self.pending())).published, [HOME])

    async def test_broken_or_missing_storage_starts_off(self):
        for record in (None, [], {'mode': HOME}, {'mode': 'x', 'until': self.at(5), 'floor': 1},
                       {'mode': HOME, 'until': 'x', 'floor': 1}):
            self.disk['smart_energy_planner.last_command.b'] = record
            self.assertEqual((await self.boot(self.pending())).published, [OFF])


if __name__ == '__main__':
    unittest.main()
