"""Persistent plan feedback shared by the runtime and button platform."""

from __future__ import annotations

from asyncio import Lock
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any

from homeassistant.helpers.storage import Store

from .const import DOMAIN

FEEDBACK_LIMIT = 50
_FEEDBACK_FIELDS = (
    "forecast_generated_at", "status", "rationale", "price_resolution",
    "battery_planner_engine", "battery_planner_engine_reason",
    "battery_soc_percent", "battery_min_soc_percent", "battery_total_energy_kwh",
    "battery_reserved_energy_kwh", "battery_min_profit_per_kwh",
    "battery_charge_cycle_active", "battery_discharge_cycle_active", "source_errors",
    "upcoming_energy_price_windows", "upcoming_export_price_windows",
    "estimated_hourly_solar_forecast", "estimated_hourly_home_demand",
    "planned_grid_charge_windows", "planned_solar_charge_windows",
    "planned_battery_mode_windows", "estimated_battery_mode_windows",
)


class NoBatteryPlanError(RuntimeError):
    """No published plan is available to rate."""


class PlanFeedback:
    """Serialize votes for one planner and keep them separate from runtime state."""

    def __init__(self, hass, identity: str, coordinator) -> None:
        self.coordinator = coordinator
        self._store: Store[dict[str, Any]] = Store(hass, 1, f"{DOMAIN}.plan_feedback.{identity}")
        self._lock = Lock()

    async def async_load(self) -> None:
        data = await self._store.async_load() or {}
        self.coordinator._battery_plan_feedback = tuple(data.get("records", []))

    async def async_vote(self, *, reject: bool) -> None:
        async with self._lock:
            plan = self.coordinator.data
            if plan is None or plan.battery_planner_engine != "v2":
                raise NoBatteryPlanError("No battery plan is available to rate")
            if reject:
                # Keep the existing entity ID, but cycling never writes a vote.
                self.coordinator._manual_battery_refresh_pending = True
                await self.coordinator.async_request_refresh()
                return
            record = {
                "timestamp": datetime.now(UTC).isoformat(),
                "vote": "approved",
                "plan": deepcopy({field: getattr(plan, field, None) for field in _FEEDBACK_FIELDS}),
            }
            data = await self._store.async_load() or {}
            records = [*data.get("records", []), record][-FEEDBACK_LIMIT:]
            await self._store.async_save({"records": records})
            self.coordinator._battery_plan_feedback = tuple(records)
            self.coordinator._battery_held_plan = None