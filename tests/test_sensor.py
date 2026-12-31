import json
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import Mock, patch
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

# Load the real coordinator with the replay stubs before installing sensor stubs.
import test_battery_dispatch as dispatch_cases


def _install_homeassistant_stubs() -> None:
    sys.modules.setdefault("homeassistant", types.ModuleType("homeassistant"))
    sys.modules.setdefault("homeassistant.components", types.ModuleType("homeassistant.components"))
    sensor = sys.modules.setdefault(
        "homeassistant.components.sensor",
        types.ModuleType("homeassistant.components.sensor"),
    )
    sensor.SensorDeviceClass = types.SimpleNamespace(TIMESTAMP="timestamp", MONETARY="monetary")
    sensor.SensorEntity = object

    config_entries = sys.modules.setdefault(
        "homeassistant.config_entries",
        types.ModuleType("homeassistant.config_entries"),
    )
    config_entries.ConfigEntry = object

    const = sys.modules.setdefault("homeassistant.const", types.ModuleType("homeassistant.const"))
    const.UnitOfEnergy = types.SimpleNamespace(KILO_WATT_HOUR="kWh")

    core = sys.modules.setdefault("homeassistant.core", types.ModuleType("homeassistant.core"))
    core.HomeAssistant = object
    core.callback = lambda function: function

    sys.modules.setdefault("homeassistant.helpers", types.ModuleType("homeassistant.helpers"))
    event = sys.modules.setdefault("homeassistant.helpers.event", types.ModuleType("homeassistant.helpers.event"))
    if not hasattr(event, "async_track_point_in_time"):
        setattr(event, "async_track_point_in_time", Mock())
    sys.modules.setdefault("homeassistant.helpers.entity_registry", types.ModuleType("homeassistant.helpers.entity_registry"))
    entity_platform = sys.modules.setdefault(
        "homeassistant.helpers.entity_platform",
        types.ModuleType("homeassistant.helpers.entity_platform"),
    )
    entity_platform.AddEntitiesCallback = object
    update_coordinator = sys.modules.setdefault(
        "homeassistant.helpers.update_coordinator",
        types.ModuleType("homeassistant.helpers.update_coordinator"),
    )

    class CoordinatorEntity:
        async_on_remove = Mock()
        async_write_ha_state = Mock()

        def __init__(self, coordinator):
            self.coordinator = coordinator

        @property
        def available(self):
            return self.coordinator.last_update_success

        async def async_added_to_hass(self):
            self.async_on_remove(self.coordinator.async_add_listener(self._handle_coordinator_update))

        def _handle_coordinator_update(self):
            self.async_write_ha_state()

        @classmethod
        def __class_getitem__(cls, item):
            return cls

    update_coordinator.CoordinatorEntity = CoordinatorEntity

    util = sys.modules.setdefault("homeassistant.util", types.ModuleType("homeassistant.util"))
    dt_module = sys.modules.setdefault("homeassistant.util.dt", types.ModuleType("homeassistant.util.dt"))
    dt_module.as_local = lambda value: value.astimezone(ZoneInfo('Europe/Amsterdam'))
    setattr(dt_module, "now", lambda: datetime.now(ZoneInfo("Europe/Amsterdam")))
    util.dt = dt_module


_install_homeassistant_stubs()

from custom_components.smart_energy_planner.sensor import (
    BatteryStrategySensor,
    CheapestPriceWindowStartSensor,
)


class BatteryStrategyAttributesTest(unittest.TestCase):
    """The planner publishes its plan, not a second copy of the forecasts."""

    def setUp(self):
        self.forecast = json.loads(
            (Path(__file__).parent / "fixtures/battery_2026_09_24_cheap_solar.json").read_text(encoding="utf-8"))
        data = types.SimpleNamespace(
            **self.forecast, status='ready', planner_kind="battery", source_status={'price_sensor': 'ok'},
            source_errors=[], current_price=0.30, price_resolution="quarter_hourly", battery_strategy="ontladen")
        self.states = {}
        self.config = {'battery_soc_sensor': {'entity_id': 'sensor.soc'}, 'solcast_tomorrow_sensor': 'sensor.sun'}
        coordinator = types.SimpleNamespace(
            data=data, _config=self.config, config_entry=types.SimpleNamespace(entry_id='home'),
            standby_soc=lambda *args: None, revoke_standby_soc=lambda *args: None)
        self.entity = BatteryStrategySensor(coordinator, types.SimpleNamespace(entry_id="battery", title="Battery"))
        self.entity.hass = types.SimpleNamespace(states=self.states)
        self.entity._command_revoked = lambda: False
        from custom_components.smart_energy_planner import sensor
        registry = types.SimpleNamespace(
            async_get_entity_id=lambda platform, domain, unique_id: f'{platform}.{unique_id}')
        self.enterContext(patch.object(sensor.er, 'async_get', return_value=registry, create=True))

    def test_forecasts_with_their_own_sensor_are_only_referred_to(self):
        self.config.update(demand_forecast_sensor='sensor.use', solar_subentry_id='pv')
        days = [f'sensor.home_solar_{day}' for day in ('today', 'tomorrow', 'day_after')]
        self.states.update({day: object() for day in days})
        live = self.entity.extra_state_attributes
        self.assertEqual(live['source_entities'], {
            'battery_soc_sensor': 'sensor.soc', 'demand_forecast_sensor': 'sensor.use', 'solar_forecast_sensors': days})
        self.assertEqual(set(live), {
            'status', 'battery_planner_engine', 'battery_planner_engine_reason', 'battery_plan_rejection_reasons',
            'source_entities', 'source_errors', 'price_resolution',
            # The user's dashboard reads these four; do not remove them.
            'current_price', 'next_charge_window_start', 'next_discharge_window_start', 'battery_reserved_energy_kwh',
            'planned_battery_mode_windows', 'upcoming_energy_price_windows'})
        self.assertEqual(live['upcoming_energy_price_windows'], self.forecast['upcoming_energy_price_windows'])
        self.assertEqual([w['mode'] for w in live['planned_battery_mode_windows']],
                         [w['mode'] for w in self.forecast['planned_battery_mode_windows']])
        for window in live['planned_battery_mode_windows']:
            self.assertLessEqual(set(window), {'start', 'end', 'mode', 'execute_until'})
        recorded = {k: v for k, v in live.items() if k not in self.entity._unrecorded_attributes}
        self.assertLess(len(json.dumps(recorded)), 2048)

    def test_only_prices_missing_from_the_price_sensor_are_published(self):
        midnight = datetime(2026, 12, 28, tzinfo=timezone.utc)

        def row(quarter, price=.2, known=True):
            at = midnight + timedelta(minutes=15 * quarter)
            return dict(start=at.isoformat(), end=(at + timedelta(minutes=15)).isoformat(),
                        price=price, price_known=known)

        yesterday, today, tail = [row(-1)], [row(i, round(.1 + i / 100, 2)) for i in range(4)], [row(4, .3, False)]
        self.entity.coordinator.data.upcoming_energy_price_windows = yesterday + today + tail
        self.config['price_sensor'] = 'sensor.price'
        shown = lambda: self.entity.extra_state_attributes.get('upcoming_energy_price_windows')
        self.assertEqual(shown(), yesterday + today + tail)
        raw = [dict(start=datetime.fromisoformat(w['start']), end=datetime.fromisoformat(w['end']), value=w['price'])
               for w in today]
        state = self.states['sensor.price'] = types.SimpleNamespace(state='.1', attributes={'raw_today': raw})
        self.assertEqual(shown(), yesterday + tail, 'this sensor forgets yesterday')
        state.attributes['raw_yesterday'] = [dict(raw[0], start=raw[0]['start'] - timedelta(minutes=15),
                                                  end=raw[0]['start'], value=.2)]
        self.assertEqual(shown(), tail)
        # A price that differs from the feed, e.g. an hourly average, stays visible.
        raw[1]['value'] = .5
        self.assertEqual(shown(), [today[1], *tail])
        raw[1]['value'] = today[1]['price']
        state.attributes['raw_tomorrow'] = [dict(raw[0], start=raw[3]['end'], end=raw[3]['end'] + timedelta(minutes=15), value=.3)]
        self.assertIsNone(shown())
        state.attributes = {}
        self.assertEqual(shown(), yesterday + today + tail)

    def test_series_without_a_complete_sensor_of_their_own_stay_available(self):
        self.config['solar_subentry_id'] = 'pv'
        self.states['sensor.home_solar_today'] = object()
        live = self.entity.extra_state_attributes
        self.assertNotIn('solar_forecast_sensors', live['source_entities'])
        self.assertEqual(live['estimated_hourly_solar_forecast'], self.forecast['estimated_hourly_solar_forecast'])
        self.assertAlmostEqual(sum(w['estimated_kwh'] for w in live['estimated_hourly_home_demand']),
                               sum(w['estimated_kwh'] for w in self.forecast['estimated_hourly_home_demand']))
        del self.config['solar_subentry_id']
        self.assertEqual(self.entity.extra_state_attributes['source_entities']['solcast_tomorrow_sensor'], 'sensor.sun')


class BatteryStrategyBoundaryTest(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def window(start, end, mode):
        return dict(start=start, end=end, mode=mode)

    async def asyncSetUp(self):
        from custom_components.smart_energy_planner import sensor

        self.now = datetime.fromisoformat("2026-11-30T07:36:00+01:00")
        self.data = types.SimpleNamespace(
            battery_strategy="accu_uit", battery_soc_percent=60,
            battery_energy_available_kwh=5, battery_remaining_capacity_kwh=4,
            planned_battery_mode_windows=[], estimated_battery_mode_windows=[],
        )
        self.coordinator = Mock(
            data=self.data, last_update_success=True, last_command=None, async_add_listener=Mock(),
            async_request_refresh=Mock(),
        )
        self.entity = BatteryStrategySensor(
            self.coordinator, Mock(spec=["entry_id", "title"], entry_id="b", title="Accu"),
        )
        self.entity.hass = object()
        self.entity.async_on_remove = Mock()
        self.writes = []
        self.entity.async_write_ha_state = lambda: self.writes.append(self.entity.native_value)
        self.cancellations = []

        def track(*args):
            cancel = Mock()
            self.cancellations.append(cancel)
            return cancel

        self.track = Mock(side_effect=track)
        self.enterContext(patch.object(sensor, "async_track_point_in_time", self.track))
        self.enterContext(patch.object(sensor.dt_util, "now", side_effect=lambda: self.now))

    def fire_at(self, at):
        _, action, scheduled = self.track.call_args.args
        self.now = datetime.fromisoformat(at)
        self.assertGreaterEqual(self.now.astimezone(timezone.utc), scheduled)
        action(scheduled)

    async def test_apx_discharge_sensor_stays_on_until_end_of_peak(self):
        from test_battery_dispatch import HomeStandbyTest, HOME, OFF
        replay = HomeStandbyTest()
        replay.evening_peak()
        self.now = replay.start
        self.coordinator.data = replay.tick(0, 74, replay.start)
        self.entity.hass = Mock()
        await self.entity.async_added_to_hass()
        self.fire_at('2026-12-20T19:30:00+01:00')
        self.assertEqual(self.entity.native_value, HOME)
        self.coordinator.data = replay.tick(295, 74, replay.start)
        self.entity._schedule_boundary()
        self.now = datetime.fromisoformat('2026-12-20T19:33:05+01:00')
        self.assertEqual(self.entity.native_value, HOME)
        end = '2026-12-20T19:45:00+01:00'
        self.assertEqual(self.track.call_args.args[2], datetime.fromisoformat(end))
        self.fire_at(end)
        self.assertEqual(self.entity.native_value, OFF)

    async def test_solar_plan_near_full_reaches_sensor_then_expires(self):
        from test_battery_dispatch import HomeStandbyTest, SUN, OFF
        replay = HomeStandbyTest()
        replay.near_full()
        self.now = replay.start
        self.coordinator.data = replay.tick(0, 94)
        self.entity.hass = Mock()
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, SUN)
        self.fire_at(self.coordinator.data.planned_battery_mode_schedule[1]['at'])
        self.assertEqual(self.entity.native_value, OFF)

    async def test_soc_limit_survives_missing_report_and_replan(self):
        from test_battery_dispatch import HomeStandbyTest, SUN, GRID, HOME, OFF
        for mode, limit, expired in (
            (SUN, 100, False), (GRID, 100, False), (HOME, 60, False),
            (SUN, 100, True), (HOME, 60, True), (HOME, 61, False),
        ):
            with self.subTest(mode=mode, limit=limit, expired=expired):
                replay = HomeStandbyTest()
                if mode == HOME:
                    replay.setUp()
                    replay.options = {'battery_apx_control': True}
                else:
                    replay.near_full(grid=mode == GRID)
                self.now = replay.start
                self.entity._running = True
                self.coordinator.data = replay.tick(0, 94)
                self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
                self.coordinator.standby_soc = replay.c.standby_soc
                self.coordinator.revoke_standby_soc = replay.c.revoke_standby_soc
                state = types.SimpleNamespace(state='94', attributes={}, last_changed=replay.old)
                self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
                self.assertEqual(self.entity.native_value, mode)
                if expired:
                    self.now = datetime.fromisoformat(self.coordinator.data.planned_battery_mode_schedule[1]['at'])
                    self.assertEqual(self.entity.native_value, OFF)
                state.state, state.last_changed = str(limit), self.now
                self.entity._soc_changed(types.SimpleNamespace(data={'new_state': state}))
                self.assertEqual(self.entity.native_value, HOME if limit == 61 else OFF)
                state.state = 'unavailable'
                for reload in (False, True):
                    if reload:
                        replay.snapshot(0)
                        replay.reload_snapshot(60)
                    self.assertEqual(replay.c._planning_soc('sensor.soc', state, self.now), (None, None))
                state.state = '93'
                self.assertEqual(replay.c._planning_soc('sensor.soc', state, self.now)[0], 93)
                self.assertEqual(replay.c.standby_soc('sensor.soc', None, self.now), 93)

    async def test_unavailable_inverter_does_not_cancel_apx_plan(self):
        from test_battery_dispatch import HomeStandbyTest, SUN, OFF
        replay = HomeStandbyTest()
        replay.near_full()
        self.now = replay.start
        self.coordinator.data = replay.tick(0, 94)
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
        self.coordinator.standby_soc = replay.c.standby_soc
        state = types.SimpleNamespace(state='unavailable', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
        self.assertEqual(self.entity.native_value, SUN)
        state.state = '100'
        self.assertEqual(self.entity.native_value, OFF)
        state.state = 'unavailable'
        self.assertEqual(self.entity.native_value, OFF)

    async def test_retired_fault_cannot_revoke_grid_start(self):
        from test_battery_dispatch import GridWakeTest
        replay = GridWakeTest()
        replay.setUp()
        self.now = replay.start + timedelta(minutes=14)
        self.coordinator.data = replay.tick(840)
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc',
                                    'battery_fault_sensor': 'sensor.fault'}
        fault = types.SimpleNamespace(state='0', attributes={}, last_changed=replay.start)
        soc = types.SimpleNamespace(state='20', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': soc, 'sensor.fault': fault})
        with patch.object(sys.modules['homeassistant.helpers.event'], 'async_track_state_change_event', create=True):
            await self.entity.async_added_to_hass()
        fault.state = '411'
        self.now += timedelta(minutes=1)
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        fault.state = '0'
        self.assertEqual(self.entity.native_value, 'laden_van_net')

    async def test_real_grid_start_crosses_boundary_without_refresh(self):
        from test_battery_dispatch import GridWakeTest
        replay = GridWakeTest()
        replay.setUp()
        self.now = replay.start + timedelta(minutes=14)
        self.coordinator.data = replay.tick(840)
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
        state = types.SimpleNamespace(state='20', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
        with patch.object(sys.modules['homeassistant.helpers.event'], 'async_track_state_change_event', create=True):
            await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        self.fire_at((replay.start + timedelta(minutes=15)).isoformat())
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        self.assertNotIn('accu_uit', self.writes)
        self.now = replay.start + timedelta(minutes=24)  # former trial cutoff
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        self.fire_at((replay.start + timedelta(minutes=30)).isoformat())
        self.assertEqual(self.writes[-1], 'accu_uit')

    async def test_real_grid_start_expires_even_without_refresh(self):
        from test_battery_dispatch import GridWakeTest
        replay = GridWakeTest()
        replay.setUp()
        self.now = replay.start
        self.coordinator.data = replay.tick(0)
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
        state = types.SimpleNamespace(state='20', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
        with patch.object(sys.modules['homeassistant.helpers.event'], 'async_track_state_change_event', create=True):
            await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        self.fire_at((replay.start + timedelta(minutes=15)).isoformat())
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        deadline = replay.start + timedelta(minutes=16)
        self.assertEqual(self.track.call_args.args[2], deadline)
        self.fire_at(deadline.isoformat())
        self.assertEqual(self.writes[-1], 'accu_uit')

    async def test_full_interrupts_grid_before_replanning(self):
        event = sys.modules['homeassistant.helpers.event']
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
        self.data.battery_planner_engine = 'dispatch_v3'
        self.data.battery_soc_percent = 20
        end = self.now + timedelta(minutes=5)
        self.data.planned_battery_mode_windows = [dict(
            start=self.now, end=end, execute_until=end, mode='laden_van_net')]
        state = types.SimpleNamespace(state='20', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
        with patch.object(event, 'async_track_state_change_event', create=True) as listen:
            await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'laden_van_net')
        changed = listen.call_args.args[2]
        state.state = '100'
        changed(types.SimpleNamespace(data={'new_state': state}))
        self.assertEqual(self.writes, ['accu_uit'])
        self.assertEqual(self.entity.native_value, 'accu_uit')

    async def test_floor_interrupts_pending_discharge_before_replanning(self):
        event = sys.modules['homeassistant.helpers.event']
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
        self.data.battery_planner_engine = 'dispatch_v3'
        self.data.battery_min_soc_percent = self.data.battery_no_charge_min_soc_percent = 20
        self.data.battery_soc_percent = 21
        end = self.now + timedelta(minutes=5)
        self.data.planned_battery_mode_windows = [dict(
            start=self.now, end=end, execute_until=end, mode='ontladen')]
        state = types.SimpleNamespace(state='21', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
        with patch.object(event, 'async_track_state_change_event', create=True) as listen:
            await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'ontladen')
        listen.assert_called_once()
        _, sources, changed = listen.call_args.args
        self.assertIn('sensor.soc', sources)
        old_timer = self.track.call_args.args[1]
        state.state = '20'
        changed(types.SimpleNamespace(data={'new_state': state}))
        self.assertEqual(self.writes, ['accu_uit'])
        self.assertEqual(self.entity.extra_state_attributes['planned_battery_mode_windows'], [])
        self.assertEqual(self.entity.native_value, 'accu_uit')
        self.cancellations[0].assert_called_once()
        state.state = '21'
        changed(types.SimpleNamespace(data={'new_state': state}))
        old_timer(end)
        self.assertEqual(self.entity.native_value, 'accu_uit')
        self.assertEqual(self.writes, ['accu_uit'])
        # A new, independently authorized charge must not be latched out.
        self.coordinator.data = types.SimpleNamespace(**vars(self.data))
        self.coordinator.data.battery_soc_percent = 20
        state.state = '20'
        self.coordinator.data.planned_battery_mode_windows = [dict(
            start=self.now, end=end, execute_until=end, mode='laden_met_zonne_energie')]
        self.assertEqual(self.entity.native_value, 'laden_met_zonne_energie')

    async def test_skipped_floor_and_unavailable_interrupt_an_active_command(self):
        event = sys.modules['homeassistant.helpers.event']
        self.coordinator._config = {'battery_soc_sensor': 'sensor.soc'}
        self.data.battery_min_soc_percent = 20
        self.data.battery_soc_percent = 21
        self.data.battery_planner_engine = 'dispatch_v3'
        end = self.now + timedelta(minutes=5)
        state = types.SimpleNamespace(state='21', attributes={})
        self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
        with patch.object(event, 'async_track_state_change_event', create=True) as listen:
            await self.entity.async_added_to_hass()
        changed = listen.call_args.args[2]
        for level in ('19', 'unavailable', 'nan', 'restored', None):
            for mode in ('ontladen', 'ontladen_naar_net'):
                self.coordinator.data = types.SimpleNamespace(**vars(self.data))
                self.coordinator.data.planned_battery_mode_windows = [dict(
                    start=self.now, end=end, execute_until=end, mode=mode)]
                self.writes.clear()
                self.assertEqual(self.entity.native_value, mode)
                update = types.SimpleNamespace(state='21' if level == 'restored' else level,
                    attributes={'restored': level == 'restored'}) if level else None
                changed(types.SimpleNamespace(data={'new_state': update}))
                self.assertEqual(self.writes, ['accu_uit'], level)

    async def test_no_stale_discharge_at_or_below_floor_on_attach(self):
        self.coordinator._config = {'battery_soc_sensor': {'entity_id': 'sensor.soc'}}
        self.data.battery_planner_engine = 'dispatch_v3'
        self.data.battery_min_soc_percent = self.data.battery_no_charge_min_soc_percent = 20
        end = self.now + timedelta(minutes=10)
        self.data.planned_battery_mode_windows = [dict(
            start=self.now, end=end, execute_until=end, mode='ontladen')]
        for level in ('20', '19', 'unavailable'):
            self.coordinator.data = types.SimpleNamespace(**vars(self.data))
            state = types.SimpleNamespace(state=level, attributes={})
            self.entity.hass = types.SimpleNamespace(states={'sensor.soc': state})
            self.assertEqual(self.entity.native_value, 'accu_uit', level)

    async def test_discharge_meter_deadline_publishes_off_without_refresh(self):
        session = dispatch_cases.DischargeFeedbackTest()
        session.setUp()
        deadline = session.delayed_meter_session()
        self.now = session.start + timedelta(seconds=2100)
        self.coordinator.data = session.c.data
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'ontladen')
        self.assertEqual(self.track.call_args.args[2], deadline)
        self.fire_at(deadline.isoformat())
        self.assertEqual(self.writes, ['accu_uit'])
        self.coordinator.async_request_refresh.assert_not_called()

    async def test_standby_timeout_publishes_off_without_refresh(self):
        session = dispatch_cases.WakeTest()
        session.setup_session()
        self.now = session.start
        self.coordinator.data = session.step(0)
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'ontladen')
        self.fire_at((session.start + timedelta(minutes=15)).isoformat())
        self.assertEqual(self.entity.native_value, 'ontladen')
        deadline = session.start + timedelta(minutes=16)
        self.assertEqual(self.track.call_args.args[2], deadline)
        self.fire_at(deadline.isoformat())
        self.assertEqual(self.writes[-1], 'accu_uit')
        self.coordinator.async_request_refresh.assert_not_called()

    async def test_reconnect_rechecks_once_after_guard_without_granting_a_start(self):
        self.entity.hass = Mock()
        self.data.battery_planner_engine = 'dispatch_v3'
        self.data.battery_planner_engine_reason = 'battery_home_settling'
        retry = self.now + timedelta(minutes=5)
        self.data.planned_battery_mode_windows = [dict(
            start=self.now.isoformat(), end=(retry + timedelta(minutes=10)).isoformat(),
            mode='ontladen', execute_until=self.now.isoformat(), recheck_at=retry.isoformat())]
        await self.entity.async_added_to_hass()
        self.track.assert_called_once()
        self.assertEqual(self.track.call_args.args[2], retry)
        self.fire_at(retry.isoformat())
        self.assertEqual(self.writes, ['accu_uit'])
        self.coordinator.async_request_refresh.assert_called_once_with()
        self.track.assert_called_once()

    async def test_preview_requests_replan_without_grant_or_duplicate_timer(self):
        self.entity.hass = Mock()
        self.data.battery_planner_engine = 'dispatch_v3'
        start = self.now + timedelta(minutes=9)
        end = start + timedelta(minutes=15)
        self.data.planned_battery_mode_windows = [
            dict(start=a.isoformat(), end=b.isoformat(), mode=mode, execute_until=a.isoformat())
            for a, b, mode in [(self.now, start, 'accu_uit'), (start, end, 'ontladen'),
                               (end, end + timedelta(minutes=15), 'ontladen')]]
        await self.entity.async_added_to_hass()
        self.track.assert_called_once()
        self.assertEqual(self.track.call_args.args[2], start)
        old = self.track.call_args.args[1]
        self.entity._schedule_boundary()
        old(start)
        self.coordinator.async_request_refresh.assert_not_called()
        self.fire_at(start.isoformat())
        self.assertEqual(self.writes[-1], 'accu_uit')
        self.coordinator.async_request_refresh.assert_called_once_with()
        self.entity.hass.async_create_task.assert_called_once_with(
            self.coordinator.async_request_refresh.return_value)
        self.assertEqual(self.track.call_count, 2)

    async def test_late_execution_end_crossing_preview_requests_replan_only(self):
        self.entity.hass = Mock()
        self.data.battery_planner_engine = 'dispatch_v3'
        stop = self.now + timedelta(minutes=5)
        start = self.now + timedelta(minutes=9)
        self.data.planned_battery_mode_windows = [
            dict(start=a.isoformat(), end=b.isoformat(), mode=mode, execute_until=expiry.isoformat())
            for a, b, mode, expiry in [(self.now, stop, 'ontladen', stop),
                                       (stop, start, 'accu_uit', stop),
                                       (start, start + timedelta(minutes=15), 'ontladen', start)]]
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'ontladen')
        self.assertEqual(self.track.call_args.args[2], stop)
        self.fire_at((start + timedelta(seconds=1)).isoformat())
        self.assertEqual(self.writes, ['accu_uit'])
        self.track.assert_called_once()
        self.coordinator.async_request_refresh.assert_called_once_with()
        self.entity.hass.async_create_task.assert_called_once_with(
            self.coordinator.async_request_refresh.return_value)

    async def test_standby_has_no_timer_until_live_feedback(self):
        from custom_components.smart_energy_planner.battery_dispatch import dispatch, HOME, OFF
        slot = dict(start=self.now, end=self.now + timedelta(minutes=15), net_kw=-1,
                    demand_known=True, price_known=True, import_price=.55)
        self.data.battery_planner_engine = 'dispatch_v3'
        def update(sample):
            self.data.planned_battery_mode_windows, _ = dispatch(
                [slot], self.now, 9.9, 10, 6, 2.5, 3, .02, reference=.2, sample_at=sample,
                dc_limits=(4., 6.))
        update(self.now - timedelta(hours=12))
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, OFF)
        self.track.assert_not_called()
        update(self.now)
        self.entity._schedule_boundary()
        self.assertEqual(self.entity.native_value, HOME)
        self.track.assert_called_once()

    async def test_dispatch_stops_at_physical_power_boundary_without_refresh(self):
        from custom_components.smart_energy_planner.battery_dispatch import dispatch, HOME, ETA

        slot = dict(start=self.now, end=self.now + timedelta(minutes=15), net_kw=-1,
                    demand_known=True, price_known=True, import_price=.55)
        self.data.battery_planner_engine = 'dispatch_v3'
        self.data.planned_battery_mode_windows, _ = dispatch(
            [slot], self.now, 6.5, 10, 6, 2.5, 3, .02, reference=.2, continuing=HOME,
            sample_at=self.now, dc_limits=(2.5, 3 / ETA))
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, 'ontladen')
        # 6.5 kWh minus 6 kWh reserve and one percent of 10 kWh.
        stop = self.track.call_args.args[2]
        # Integrate the scheduled duration plus five minutes of residual draw.
        draw_seconds = (stop - self.now).total_seconds() + 300
        self.assertAlmostEqual(6.5 - .1 - draw_seconds * (3 / ETA) / 3600, 6.)
        self.fire_at(stop.isoformat())
        self.assertEqual(self.writes, ['accu_uit'])
        self.coordinator.async_request_refresh.assert_not_called()

    async def test_starts_and_stops_without_replanning_and_switches_directly(self):
        self.data.planned_battery_mode_windows = [
            self.window("2026-11-30T07:45+01:00", "2026-11-30T08:00+01:00", "ontladen"),
            self.window("2026-11-30T08:00+01:00", "2026-11-30T08:30+01:00", "laden_van_net"),
        ]
        self.data.estimated_battery_mode_windows = [
            self.window("2026-11-30T08:30+01:00", "2026-11-30T09:00+01:00", "ontladen_naar_net"),
        ]
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, "accu_uit")
        for at in ("07:45", "07:45:30", "08:00", "08:30"):
            self.assertEqual(self.track.call_args.args[2], datetime.fromisoformat(f"2026-11-30T{at}+01:00"))
            self.fire_at(f"2026-11-30T{at}+01:00")
        self.assertEqual(self.writes, ["accu_uit", "ontladen", "laden_van_net", "accu_uit"])
        self.assertEqual(self.track.call_count, 4)
        self.assertEqual(self.data.battery_strategy, "accu_uit")
        self.coordinator.async_request_refresh.assert_not_called()

    async def planned_solar_start(self, engine_start="2026-11-30T07:45+01:00"):
        self.data.planned_battery_mode_windows = [
            self.window(engine_start, "2026-11-30T08:15+01:00", "laden_met_zonne_energie")]
        await self.entity.async_added_to_hass()
        return self.coordinator.async_add_listener.call_args.args[0]

    def update_at(self, listener, at, *windows):
        self.now = datetime.fromisoformat(f"2026-11-30T{at}+01:00")
        self.data.planned_battery_mode_windows = [self.window(*w) for w in windows]
        listener()

    async def test_start_withdrawn_by_first_plan_of_the_quarter_never_reaches_the_inverter(self):
        # 31-12-2026 09:30: the plan of 09:30:00.2 started, the plan of 09:30:15.7 stopped again.
        solar = ("2026-11-30T07:45+01:00", "2026-11-30T08:00+01:00", "laden_met_zonne_energie")
        listener = await self.planned_solar_start()
        self.fire_at("2026-11-30T07:45:00.005+01:00")
        self.update_at(listener, "07:45:00.190", solar)
        self.assertEqual(self.track.call_args.args[2], datetime.fromisoformat("2026-11-30T07:45:30+01:00"))
        self.update_at(listener, "07:45:15.678")
        self.assertEqual(set(self.writes), {"accu_uit"})

    async def test_start_follows_as_soon_as_a_plan_with_new_sources_confirms_it(self):
        solar = ("2026-11-30T07:45+01:00", "2026-11-30T08:00+01:00", "laden_met_zonne_energie")
        listener = await self.planned_solar_start()
        self.fire_at("2026-11-30T07:45:00.005+01:00")
        self.update_at(listener, "07:45:15.678", solar)
        self.assertEqual(self.writes, ["accu_uit", "laden_met_zonne_energie"])
        # A running command is not held at the next quarter, nor is its stop.
        self.update_at(listener, "08:00:00.190", ("2026-11-30T08:00+01:00", "2026-11-30T08:15+01:00", "ontladen"))
        self.update_at(listener, "08:00:01")
        self.assertEqual(self.writes[2:], ["ontladen", "accu_uit"])

    async def test_start_without_a_new_plan_waits_thirty_seconds_at_most(self):
        await self.planned_solar_start()
        self.fire_at("2026-11-30T07:45+01:00")
        self.assertEqual(self.writes, ["accu_uit"])
        self.assertEqual(self.track.call_args.args[2], datetime.fromisoformat("2026-11-30T07:45:30+01:00"))
        self.fire_at("2026-11-30T07:45:30+01:00")
        self.assertEqual(self.writes[-1], "laden_met_zonne_energie")

    async def test_start_halfway_a_quarter_is_not_held(self):
        listener = await self.planned_solar_start("2026-11-30T08:00+01:00")
        self.update_at(listener, "07:38", ("2026-11-30T07:38+01:00", "2026-11-30T07:45+01:00", "ontladen"))
        self.assertEqual(self.writes, ["ontladen"])

    async def test_replacement_unavailability_and_unload_cancel_pending_callbacks(self):
        self.data.planned_battery_mode_windows = [
            self.window("2026-11-30T07:45+01:00", "2026-11-30T08:15+01:00", "ontladen"),
        ]
        await self.entity.async_added_to_hass()
        listener = self.coordinator.async_add_listener.call_args.args[0]
        _, stale, at = self.track.call_args.args
        self.data.planned_battery_mode_windows = [
            self.window("2026-11-30T07:50+01:00", "2026-11-30T08:20+01:00", "ontladen_naar_net"),
        ]
        listener()
        self.cancellations[0].assert_called_once_with()
        stale(at)
        self.assertEqual(self.writes, ["accu_uit"])
        self.assertEqual(self.track.call_args.args[2], datetime.fromisoformat("2026-11-30T07:50+01:00"))
        self.now = datetime.fromisoformat("2026-11-30T07:51+01:00")
        self.coordinator.last_update_success = False
        listener()
        self.assertTrue(self.entity.available)
        self.assertEqual(self.writes[-1], "accu_uit")
        self.cancellations[1].assert_called_once_with()
        self.assertEqual(self.track.call_count, 2)
        self.coordinator.last_update_success = True
        self.now = datetime.fromisoformat("2026-11-30T07:51+01:00")
        listener()
        self.assertEqual(self.writes[-1], "ontladen_naar_net")
        _, stale, at = self.track.call_args.args
        cleanup = self.entity.async_on_remove.call_args.args[0]
        cleanup()
        self.cancellations[2].assert_called_once_with()
        before = len(self.writes)
        stale(at)
        self.assertEqual(len(self.writes), before)
        self.assertEqual(self.track.call_count, 3)

    async def test_late_callback_skips_elapsed_block_and_handles_repeated_hour(self):
        self.now = datetime.fromisoformat("2026-10-25T02:05+02:00").astimezone(ZoneInfo("Europe/Amsterdam"))
        self.data.planned_battery_mode_windows = [
            self.window("2026-10-25T02:15+02:00", "2026-10-25T02:45+02:00", "ontladen"),
            self.window("2026-10-25T02:15+01:00", "2026-10-25T02:45+01:00", "laden_met_zonne_energie"),
        ]
        await self.entity.async_added_to_hass()
        self.assertEqual(self.track.call_args.args[2].isoformat(), "2026-10-25T00:15:00+00:00")
        self.fire_at("2026-10-25T02:10+01:00")
        self.assertEqual(self.writes, ["accu_uit"])
        self.fire_at("2026-10-25T02:15+01:00")
        self.fire_at("2026-10-25T02:15:30+01:00")
        self.assertEqual(self.writes[-1], "laden_met_zonne_energie")

    async def test_empty_replacement_plan_stops_and_cancels(self):
        self.data.planned_battery_mode_windows = [
            self.window("2026-11-30T07:30+01:00", "2026-11-30T08:15+01:00", "ontladen"),
        ]
        await self.entity.async_added_to_hass()
        self.assertEqual(self.entity.native_value, "ontladen")
        self.data.planned_battery_mode_windows = []
        self.coordinator.async_add_listener.call_args.args[0]()
        self.cancellations[0].assert_called_once_with()
        self.assertEqual(self.track.call_count, 1)
        self.assertEqual(self.writes, ["accu_uit"])

    async def test_missing_soc_disables_timer_and_full_battery_does_not_grid_charge(self):
        self.data.planned_battery_mode_windows = [
            self.window("2026-11-30T07:45+01:00", "2026-11-30T08:15+01:00", "laden_van_net"),
            self.window("2026-11-30T08:15+01:00", "2026-11-30T08:45+01:00", "ontladen"),
        ]
        self.data.next_discharge_window_start = "2026-11-30T08:15+01:00"
        self.data.battery_soc_percent = None
        await self.entity.async_added_to_hass()
        self.track.assert_not_called()
        self.assertEqual(self.entity.native_value, "accu_uit")
        self.data.battery_soc_percent = 100
        self.data.battery_remaining_capacity_kwh = 0
        self.coordinator.async_add_listener.call_args.args[0]()
        self.fire_at("2026-11-30T07:45+01:00")
        self.fire_at("2026-11-30T07:45:30+01:00")
        self.assertEqual(self.writes[-1], "laden_met_zonne_energie")
        self.fire_at("2026-11-30T08:15+01:00")
        self.assertEqual(self.writes[-1], "ontladen")


class CheapestPriceWindowStartSensorTest(unittest.TestCase):
    def test_following_block_is_after_selected_block_or_empty(self):
        current = dict(start="2026-10-18T18:30:00+02:00",end="2026-10-18T21:30:00+02:00")
        following = dict(start="2026-10-19T07:00:00+02:00",end="2026-10-19T09:00:00+02:00")
        data = types.SimpleNamespace(planner_kind="price_window",source_status={},source_errors=[],
            price_window_type="most_expensive",selected_price_window=current,
            planned_price_peak_windows=[following,current])
        entity = CheapestPriceWindowStartSensor(types.SimpleNamespace(data=data),
            types.SimpleNamespace(entry_id="p",title="Prices"))
        self.assertEqual(entity.extra_state_attributes['next_price_window_start'],following['start'])
        self.assertEqual(entity.extra_state_attributes['next_price_window_end'],following['end'])
        data.planned_price_peak_windows=[current]
        self.assertIsNone(entity.extra_state_attributes['next_price_window_start'])
        data.price_window_type='cheapest'
        data.tomorrow_cheapest_price_window=following
        self.assertEqual(entity.extra_state_attributes['next_price_window_end'],following['end'])

    def test_exposes_cheapest_block_start_as_timestamp(self):
        start = "2026-08-07T02:00:00+02:00"
        data = types.SimpleNamespace(
            selected_price_window={
                "start": start,
                "end": "2026-08-07T05:00:00+02:00",
                "average_price": 0.12,
                "duration_hours": 3.0,
            },
            planner_kind="price_window",
            source_status={},
            source_errors=[],
        )
        coordinator = types.SimpleNamespace(data=data)
        entry = types.SimpleNamespace(entry_id="entry-1", title="Energy Prices")

        entity = CheapestPriceWindowStartSensor(coordinator, entry)

        self.assertEqual(entity.native_value, datetime.fromisoformat(start))
        self.assertEqual(entity._attr_device_class, "timestamp")
        self.assertEqual(entity.extra_state_attributes["end"], "2026-08-07T05:00:00+02:00")

    def test_expensive_selection_and_updates_follow_the_selected_block(self):
        cheap = dict(start="2026-10-16T11:30:00+02:00", end="2026-10-16T16:30:00+02:00", average_price=.3449, duration_hours=5)
        peak = dict(start="2026-10-16T16:45:00+02:00", end="2026-10-16T21:45:00+02:00", average_price=.4305, duration_hours=5)
        data = types.SimpleNamespace(planner_kind="price_window", source_status={}, source_errors=[],
                                     price_window_type="most_expensive", cheapest_price_window=cheap,
                                     selected_price_window=peak)
        entity = CheapestPriceWindowStartSensor(types.SimpleNamespace(data=data),
                                               types.SimpleNamespace(entry_id="entry-1", title="Prices"))
        for block in (peak, cheap, None):
            data.selected_price_window = block
            self.assertEqual(entity.native_value, datetime.fromisoformat(block["start"]) if block else None)
            attrs = entity.extra_state_attributes
            for key in ("end", "average_price", "duration_hours"):
                self.assertEqual(attrs[key], block[key] if block else None)
            self.assertEqual(attrs["selected_price_window_start"], block["start"] if block else None)
        self.assertEqual(entity._attr_unique_id, "entry-1_cheapest_price_window_start")


class LocalSolarSensorTest(unittest.TestCase):
    def test_solar_device_translations_and_angle_help(self):
        import json
        from pathlib import Path
        root = Path(__file__).resolve().parents[1] / 'custom_components' / 'smart_energy_planner'
        for path in ('strings.json', 'translations/en.json', 'translations/nl.json'):
            with self.subTest(path=path):
                labels = json.loads((root / path).read_text(encoding='utf-8'))
                for section, step in (('config', 'user'), ('options', 'init')):
                    self.assertEqual('roof' in labels[section]['step'], section == 'options')
                    self.assertNotIn('pv_count', labels[section]['step'][step]['data'])
                devices = labels['config_subentries']
                self.assertIn('solar_forecast', devices['battery']['step']['configure']['data'])
                help_text = devices['solar']['step']['roof']['data_description']
                self.assertIn('90° vertica', help_text['tilt'])
                self.assertIn('180° zuid' if 'nl.json' in path else '180° south', help_text['orientation'])

    def test_quarter_data_on_separate_device(self):
        from custom_components.smart_energy_planner import sensor
        now = sensor.dt_util.now()
        current = int(now.timestamp()) // 900 * 900
        source = types.SimpleNamespace(household_device_id='root', title='Dak garage', subentry_id='pv', primary=False, listeners=set(), fetched=current,
            current=lambda at: dict(today=2.1, samples=5, quarters={current: .12, current+86400*2: .4}))
        entity = sensor.LocalSolarSensor('house', source, 'today', 'Today', 'kWh')
        self.assertIn((sensor.DOMAIN, 'house_solar'), entity._attr_device_info['identifiers'])
        self.assertEqual(entity._attr_device_info['name'], 'Dak garage')
        # via_device is refused as soon as Home Assistant adds a renamed entity again.
        self.assertEqual(entity._attr_device_info['via_device_id'], 'root')
        self.assertAlmostEqual(entity.native_value, 2.1)
        self.assertEqual(len(entity.extra_state_attributes['quarters']), 1)
        source.log = {'archive': {'1': []}}
        source.current = lambda at: dict(factor=.8, samples=5, factors={'algemeen': .9, 'zonrichting': .88888})
        attrs = sensor.LocalSolarSensor('house', source, 'factor', 'Leerfactor', None).extra_state_attributes
        self.assertEqual((attrs['algemeen'], attrs['zonrichting'], attrs['archive_hours']), (.9, .889, 1))
        source.current = lambda at: None
        self.assertFalse(entity.available)
        self.assertIsNone(entity.native_value)


class IndependentDemandSensorTest(unittest.TestCase):
    def test_hourly_totals_keep_both_fall_back_hours_separate(self):
        from datetime import timedelta, timezone

        from custom_components.smart_energy_planner import sensor

        zone = ZoneInfo('Europe/Amsterdam')
        for day, hours in ((datetime(2026, 3, 29), 23), (datetime(2026, 10, 25), 25),
                           (datetime(2026, 11, 28), 24)):
            with self.subTest(day=day):
                start = day.replace(tzinfo=zone).astimezone(timezone.utc)
                boundaries = [(start + timedelta(minutes=15*i)).astimezone(zone).isoformat()
                              for i in range(hours*4+1)]
                rows = [dict(start=a,end=b,estimated_kwh=.25)
                        for a,b in zip(boundaries,boundaries[1:])]
                with patch.object(sensor.dt_util, 'as_local', side_effect=lambda t:t.astimezone(zone), create=True):
                    result = sensor._hourly_demand(rows)
                self.assertEqual(len(result), hours)
                self.assertEqual(sum(r['estimated_kwh'] for r in result), hours)
                self.assertEqual([r['start'] for r in result], boundaries[:-1:4])
                self.assertEqual([r['end'] for r in result], boundaries[4::4])

    def test_full_horizon_components_stay_live_but_unrecorded(self):
        from custom_components.smart_energy_planner.sensor import DemandForecastSensor
        rows = [{'start': '2026-10-19T12:00:00+02:00', 'end': '2026-10-19T12:15:00+02:00', 'estimated_kwh': .3}]
        data = types.SimpleNamespace(status='ready', estimated_total_home_demand_kwh=12,
            estimated_hourly_home_demand=rows, demand_components={'pump':rows},
            forecast_generated_at='2026-10-18T12:00:00+02:00', source_status={},source_errors=[])
        coordinator = types.SimpleNamespace(data=data, _config={'total_energy_sensor': {'entity_id': 'sensor.house'}})
        entity = DemandForecastSensor(coordinator, types.SimpleNamespace(entry_id='a',title='Vraag'))
        self.assertTrue(entity.available)
        self.assertEqual(entity.native_value,12)
        attrs = entity.extra_state_attributes
        self.assertEqual(attrs['estimated_hourly_home_demand'], [dict(rows[0], end='2026-10-19T13:00:00+02:00')])
        self.assertEqual(attrs['demand_components']['pump'], attrs['estimated_hourly_home_demand'])
        self.assertEqual(attrs['demand_forecast_intervals'], rows)
        self.assertEqual(attrs['source_entities'], {'total_energy_sensor': 'sensor.house'})
        self.assertEqual(entity.extra_state_attributes['forecast_version'],1)
        self.assertIn('demand_components',entity._unrecorded_attributes)
        data.status='waiting_for_demand_sources'
        data.source_errors=['pump: insufficient_history']
        self.assertTrue(entity.available)
        self.assertIsNone(entity.native_value)
        attrs=entity.extra_state_attributes
        self.assertEqual(attrs['status'],'waiting_for_demand_sources')
        self.assertEqual(attrs['source_errors'],['pump: insufficient_history'])
        self.assertEqual(attrs['estimated_hourly_home_demand'],[])
        self.assertEqual(attrs['demand_forecast_intervals'],[])
        self.assertIsNone(attrs['forecast_generated_at'])
        entity.coordinator.last_update_success=False
        self.assertFalse(entity.available)
        self.assertIsNone(entity.native_value)



class RetiredEntitiesTest(unittest.IsolatedAsyncioTestCase):
    async def test_setup_removes_only_this_entries_retired_entities_and_does_not_recreate_them(self):
        from custom_components.smart_energy_planner import sensor
        registry=Mock()
        registry.async_get_entity_id.side_effect=lambda platform,domain,uid: (
            None if uid=='a_reject_plan' else f'{platform}.{uid}')
        entry=types.SimpleNamespace(entry_id='a',title='Accu',data={'planner_kind':'battery'},options={})
        coordinator=types.SimpleNamespace(_config={'planner_kind':'battery'},
                                          data=types.SimpleNamespace(planner_kind='battery'))
        hass=types.SimpleNamespace(data={sensor.DOMAIN:{'a':coordinator}})
        add=Mock()
        with patch.object(sensor.er,'async_get',return_value=registry,create=True):
            await sensor.async_setup_entry(hass,entry,add)
        self.assertEqual([c.args[0] for c in registry.async_remove.call_args_list],
                         ['sensor.a_score','sensor.a_estimated_home_demand_today','sensor.a_battery_profit_total_eur',
                          'button.a_approve_plan','button.a_release_remainder'])
        self.assertEqual([type(x).__name__ for x in add.call_args.args[0]],
                         ['BatteryStrategySensor'])


if __name__ == "__main__":
    unittest.main()
