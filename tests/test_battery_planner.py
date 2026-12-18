import unittest
from datetime import datetime, timedelta
import sys
import types

from test_support import install_package_stub

install_package_stub()
from custom_components.smart_energy_planner.battery_planner import BATTERY_MODE_OFF


def _install_homeassistant_stubs() -> None:
    homeassistant = sys.modules.setdefault("homeassistant", types.ModuleType("homeassistant"))

    components = sys.modules.setdefault("homeassistant.components", types.ModuleType("homeassistant.components"))
    recorder = sys.modules.setdefault("homeassistant.components.recorder", types.ModuleType("homeassistant.components.recorder"))
    recorder.get_instance = lambda *args, **kwargs: None
    recorder.history = types.SimpleNamespace()
    components.recorder = recorder

    config_entries = sys.modules.setdefault(
        "homeassistant.config_entries",
        types.ModuleType("homeassistant.config_entries"),
    )
    config_entries.ConfigEntry = object

    const = sys.modules.setdefault("homeassistant.const", types.ModuleType("homeassistant.const"))
    const.STATE_OFF = "off"
    const.STATE_ON = "on"
    const.STATE_UNAVAILABLE = "unavailable"
    const.STATE_UNKNOWN = "unknown"

    core = sys.modules.setdefault("homeassistant.core", types.ModuleType("homeassistant.core"))
    core.HomeAssistant = object
    core.callback = lambda func: func

    helpers = sys.modules.setdefault("homeassistant.helpers", types.ModuleType("homeassistant.helpers"))
    event = sys.modules.setdefault("homeassistant.helpers.event", types.ModuleType("homeassistant.helpers.event"))
    event.async_track_time_interval = lambda *args, **kwargs: None
    storage = sys.modules.setdefault("homeassistant.helpers.storage", types.ModuleType("homeassistant.helpers.storage"))
    storage.Store = object
    update_coordinator = sys.modules.setdefault(
        "homeassistant.helpers.update_coordinator",
        types.ModuleType("homeassistant.helpers.update_coordinator"),
    )

    class DataUpdateCoordinator:
        @classmethod
        def __class_getitem__(cls, item):
            return cls

    update_coordinator.DataUpdateCoordinator = DataUpdateCoordinator
    helpers.event = event
    helpers.storage = storage
    helpers.update_coordinator = update_coordinator

    util = sys.modules.setdefault("homeassistant.util", types.ModuleType("homeassistant.util"))
    dt = sys.modules.setdefault("homeassistant.util.dt", types.ModuleType("homeassistant.util.dt"))
    dt.now = datetime.now
    dt.as_local = lambda value: value
    dt.parse_datetime = datetime.fromisoformat
    util.dt = dt
    homeassistant.components = components
    homeassistant.config_entries = config_entries
    homeassistant.const = const
    homeassistant.core = core
    homeassistant.helpers = helpers
    homeassistant.util = util


_install_homeassistant_stubs()
from custom_components.smart_energy_planner.coordinator import SmartEnergyPlannerCoordinator


class BatteryPlannerTest(unittest.TestCase):

    def test_today_demand_adjustment_uses_partial_current_hour(self):
        now = datetime(2026, 6, 30, 11, 30)
        coordinator = SmartEnergyPlannerCoordinator.__new__(SmartEnergyPlannerCoordinator)
        runtime_state = {
            "expected_hourly_demand_adjustment_factor": 1.0,
            "expected_hourly_demand_today": {
                "date": now.date().isoformat(),
                "actual_kwh": 1.0,
                "expected_kwh": 2.0,
                "completed_hours": 2,
                "seen_slots": ["225", "226"],
            },
        }

        changed = SmartEnergyPlannerCoordinator._refresh_today_demand_adjustment(
            coordinator,
            runtime_state,
            now=now,
            partial_actual_kwh=0.1,
            partial_expected_kwh=0.5,
        )

        self.assertTrue(changed)
        self.assertLess(runtime_state["expected_hourly_demand_adjustment_factor"], 0.75)

    def test_recent_battery_cycle_state_is_restored_after_restart(self):
        now = datetime.now()
        coordinator = SmartEnergyPlannerCoordinator.__new__(SmartEnergyPlannerCoordinator)
        coordinator.config_entry = types.SimpleNamespace(entry_id="entry-1")
        coordinator.hass = types.SimpleNamespace(
            data={
                "smart_energy_planner_runtime": {
                    "entry-1": {
                        "battery_cycle_state": {
                            "charge_session_started": True,
                            "discharge_session_started": False,
                            "initialized": True,
                            "updated_at": (now - timedelta(minutes=10)).isoformat(),
                        }
                    }
                }
            }
        )
        coordinator._charge_session_started = False
        coordinator._discharge_session_started = False
        coordinator._battery_cycle_state_initialized = False

        SmartEnergyPlannerCoordinator._restore_recent_battery_cycle_state(coordinator)

        self.assertTrue(coordinator._charge_session_started)
        self.assertFalse(coordinator._discharge_session_started)
        self.assertTrue(coordinator._battery_cycle_state_initialized)
        self.assertTrue(coordinator._battery_cycle_state_restored_recent)

    def test_stale_battery_cycle_state_is_recomputed_after_restart(self):
        now = datetime.now()
        coordinator = SmartEnergyPlannerCoordinator.__new__(SmartEnergyPlannerCoordinator)
        coordinator.config_entry = types.SimpleNamespace(entry_id="entry-1")
        coordinator.hass = types.SimpleNamespace(
            data={
                "smart_energy_planner_runtime": {
                    "entry-1": {
                        "battery_cycle_state": {
                            "charge_session_started": True,
                            "discharge_session_started": False,
                            "initialized": True,
                            "updated_at": (now - timedelta(minutes=31)).isoformat(),
                        }
                    }
                }
            }
        )
        coordinator._charge_session_started = False
        coordinator._discharge_session_started = False
        coordinator._battery_cycle_state_initialized = False

        SmartEnergyPlannerCoordinator._restore_recent_battery_cycle_state(coordinator)

        self.assertFalse(coordinator._charge_session_started)
        self.assertFalse(coordinator._discharge_session_started)
        self.assertFalse(coordinator._battery_cycle_state_initialized)

    def test_runtime_error_fallback_uses_valid_battery_enum_mode(self):
        coordinator = SmartEnergyPlannerCoordinator.__new__(SmartEnergyPlannerCoordinator)
        coordinator.config_entry = types.SimpleNamespace(data={}, options={})

        result = SmartEnergyPlannerCoordinator._build_pending_result(
            coordinator,
            "planner_runtime_error",
            "battery",
            {"price_sensor": "unknown"},
            ["planner_runtime_error: boom"],
        )

        self.assertEqual(result.battery_strategy, BATTERY_MODE_OFF)
