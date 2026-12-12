"""Manual feedback on an accuplanner's published plan."""

from __future__ import annotations

from homeassistant.components.button import ButtonEntity
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN, PLANNER_KIND_BATTERY
from .household import async_setup_platform
from .plan_feedback import NoBatteryPlanError, PlanFeedback


async def async_setup_entry(hass, entry, async_add_entities) -> None:
    """Set up feedback for standalone and household battery planners."""
    await async_setup_platform(hass, entry, async_add_entities, _async_setup_buttons)


async def _async_setup_buttons(hass, entry, async_add_entities) -> None:
    coordinator = hass.data[DOMAIN][entry.entry_id]
    feedback = getattr(coordinator, '_plan_feedback', None)
    if feedback is None:
        return
    async_add_entities([PlanFeedbackButton(entry, feedback, reject=False),
                        PlanFeedbackButton(entry, feedback, reject=True),
                        PlanFeedbackButton(entry, feedback, reject=False, release=True)])


class PlanFeedbackButton(CoordinatorEntity, ButtonEntity):
    """A vote on the currently published plan for this planner only."""

    _attr_has_entity_name = True

    def __init__(self, entry, feedback: PlanFeedback, *, reject: bool, release: bool = False) -> None:
        super().__init__(feedback.coordinator)
        self._feedback = feedback
        self._reject = reject
        key = "reject_plan" if reject else "approve_plan"
        self._release = release
        if release:
            key = 'release_remainder'
        self._attr_unique_id = f"{entry.entry_id}_{key}"
        self._attr_translation_key = key
        self._attr_icon = "mdi:skip-next" if reject else "mdi:thumb-up-outline"
        if release:
            self._attr_icon = 'mdi:battery-lock-open'
        if hasattr(entry, "subentry_id"):
            self._attr_device_info = {
                "identifiers": {(DOMAIN, entry.entry_id)}, "name": entry.title,
                "manufacturer": "Smart Energy Planner", "model": PLANNER_KIND_BATTERY,
                "via_device": (DOMAIN, entry.parent.entry_id),
            }
        else:
            self._attr_translation_key = f"{key}_standalone"
            self._attr_translation_placeholders = {"planner": entry.title}

    async def async_press(self) -> None:
        """Approve the displayed plan or ask for the next valid one."""
        if self._release:
            coordinator = self._feedback.coordinator
            if not coordinator.confirm_home_remainder():
                raise HomeAssistantError('Geen eenduidige, stilstaande restlading om vrij te geven.')
            coordinator._manual_battery_refresh_pending = True
            await coordinator.async_request_refresh()
            return
        try:
            await self._feedback.async_vote(reject=self._reject)
        except NoBatteryPlanError as err:
            raise HomeAssistantError(str(err)) from err
