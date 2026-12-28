"""Household composition, stable planner identities and explicit legacy adoption.

This module deliberately does not import Home Assistant: the composition and
migration invariants can be exercised with serialized real-shaped entries.
"""
from __future__ import annotations

import asyncio
import logging
from copy import deepcopy
from time import monotonic
from types import SimpleNamespace

from .const import (
    CONF_EXPORT_PRICE_TAX_DEDUCTION, CONF_PLANNER_KIND, CONF_PLANNER_NAME, CONF_PRICE_RESOLUTION,
    DEFAULT_PRICE_RESOLUTION, PRICE_RESOLUTION_HOURLY, PRICE_RESOLUTION_QUARTER_HOURLY, RETIRED_CONFIG_KEYS,
    DEFAULT_EXPORT_PRICE_TAX_DEDUCTION, DOMAIN, PLANNER_KIND_DEMAND, PLANNER_KIND_HOUSEHOLD, PRICE_SOURCE_KEYS, SHARED_SOURCE_KEYS,
    CONF_TOTAL_ENERGY_SENSOR, CONF_DEMAND_DEVICES, CONF_DEMAND_ENERGY_SENSORS, CONF_TEMPERATURE_HISTORY_SENSOR,
    CONF_PRICE_WINDOW_DURATION_HOURS, CONF_PRICE_WINDOW_WHOLE_HOUR_START,
)


_LOGGER = logging.getLogger(__name__)
PRICE_WINDOW_MEMBERS = '_price_window_planners'
_GROUP_SOURCES = '_price_window_group_sources'
_RETIRED_SOURCES = '_price_window_retired_sources'


def battery_device(parent):
    return next((s for s in getattr(parent, 'subentries', {}).values() if s.subentry_type == 'battery'), None)


def solar_device(parent):
    return next((s for s in getattr(parent, 'subentries', {}).values() if s.subentry_type == 'solar'), None)


def price_device(parent):
    return next((s for s in getattr(parent, 'subentries', {}).values() if s.subentry_type == 'prices'), None)


def use_own_prices(hass, parent, registry):
    """Point every planner at the household's own price sensors, also after a rename."""
    device = price_device(parent)
    if device is None:
        return
    own = {}
    for key, kind, name in (('price_sensor', 'buy', 'Inkoopprijs'),
                            ('export_price_sensor', 'sell', 'Terugleverprijs')):
        identity = f'{parent.entry_id}_prices_{kind}'
        # Planners start before the sensors do, so reserve the entity IDs first.
        own[key] = registry.async_get_entity_id('sensor', DOMAIN, identity) or registry.async_get_or_create(
            'sensor', DOMAIN, identity, suggested_object_id=f"{device.title or 'Stroomprijzen'} {name}",
            config_entry=parent, config_subentry_id=device.subentry_id).entity_id
    current = merged_data(parent)
    if any(_source_value(current, key) != value for key, value in own.items()):
        hass.config_entries.async_update_entry(parent, options={**parent.options, **own})


def smart_device(parent):
    return next((s for s in getattr(parent, 'subentries', {}).values() if s.subentry_type == 'smart'), None)


_OVERVIEW_SOLAR = '_overview_solar'
_SOLAR_MIGRATION_ID = '_solar_migration_id'
SOLAR_MIGRATED = '_solar_migrated'
SOLAR_METERS = ('solcast_today_sensor', 'solcast_tomorrow_sensor', 'solar_energy_sensor')
SOLAR_FIELDS = frozenset((*SOLAR_METERS, 'pv_count', 'pv_roofs', 'pv_primary', 'pv_limit'))


def migrate_household_solar(hass, parent, registry, devices):
    """Move v1 sources before setup. Clear the old keys last so interrupted moves retry."""
    old = merged_data(parent)
    if not SOLAR_FIELDS.intersection(old):
        return
    for key in SOLAR_METERS:
        if key in old:
            old[key] = _source_value(old, key)
    api = hass.config_entries
    # A deleted destination remains selected until explicit reselection. Only
    # the original live subentry may receive registry ownership on retry.
    solar_id = parent.data.get(_SOLAR_MIGRATION_ID)
    solar = parent.subentries.get(solar_id) if solar_id else solar_device(parent)
    if not solar_id and not solar and old.get('pv_count') and old.get('pv_roofs'):
        from types import MappingProxyType
        from homeassistant.config_entries import ConfigSubentry
        data = {k: v for k, v in old.items() if k in SOLAR_FIELDS and k != 'pv_primary'}
        data['planner_name'] = 'Zonneprognose'
        solar = ConfigSubentry(data=MappingProxyType(data), subentry_type='solar',
                               title=data['planner_name'], unique_id=None)
        api.async_add_subentry(parent, solar)
    if solar and not solar_id:
        solar_id = solar.subentry_id
        api.async_update_entry(parent, data={**parent.data, _SOLAR_MIGRATION_ID: solar_id})
    if solar and solar.subentry_type == 'solar':
        for entity in list(registry.entities.values()):
            if (entity.config_entry_id == parent.entry_id and entity.config_subentry_id is None
                    and entity.unique_id.startswith(parent.entry_id + '_solar_')):
                registry.async_update_entity(entity.entity_id, config_entry_id=parent.entry_id,
                                             config_subentry_id=solar.subentry_id)
        for device in list(devices.devices.values()):
            if (DOMAIN, parent.entry_id + '_solar') not in device.identifiers:
                continue
            if hasattr(device, 'config_entries_subentries'):
                owners = device.config_entries_subentries.get(parent.entry_id, set())
                if None in owners:
                    devices.async_update_device(device.id, new_config_entry_id=parent.entry_id,
                                                new_config_subentry_id=solar.subentry_id)
            elif device.config_entry_id == parent.entry_id and device.config_subentry_id is None:
                devices.async_update_device(device.id, new_config_entry_id=parent.entry_id,
                                            new_config_subentry_id=solar.subentry_id)
    # Keep the overview's original choice even without any battery. The device
    # owns its production meter; only standalone meters need a persisted copy.
    if solar_id and old.get('pv_primary'):
        overview = {'solar_subentry_id': solar_id}
    else:
        overview = {k: old[k] for k in SOLAR_METERS if old.get(k)}
        if solar_id:
            overview.pop('solar_energy_sensor', None)
    for child in list(parent.subentries.values()):
        if (child.subentry_type != 'battery' or child.data.get(SOLAR_MIGRATED)
                or child.data.get('solar_subentry_id')):
            continue
        data = dict(child.data)
        if 'solar_subentry_id' in overview:
            for key in SOLAR_METERS:
                data.pop(key, None)
        elif solar_id:
            data.pop('solar_energy_sensor', None)
        # Commit the marker alongside the choice, not during parent cleanup.
        api.async_update_subentry(parent, child, data={**data, **overview, SOLAR_MIGRATED: True})
    parent_data = {k: v for k, v in parent.data.items() if k not in SOLAR_FIELDS}
    parent_data.pop(_SOLAR_MIGRATION_ID, None)
    if overview:
        parent_data[_OVERVIEW_SOLAR] = overview
    api.async_update_entry(parent, data=parent_data,
                           options={k: v for k, v in parent.options.items() if k not in SOLAR_FIELDS})


def price_window_source_retired(entry, subentry_id):
    """Source ownership survives deletion of its authoritative destination."""
    return (subentry_id in entry.data.get(_RETIRED_SOURCES, {})
            or any(subentry_id in child.data.get(_GROUP_SOURCES, [])
                   for child in entry.subentries.values()))


def _price_window_owner(entry, subentry_id):
    """Resolve archive ownership even before the destination snapshot is saved."""
    return entry.data.get(_RETIRED_SOURCES, {}).get(subentry_id, next(
        (child.subentry_id for child in entry.subentries.values()
         if subentry_id in child.data.get(_GROUP_SOURCES, [])), subentry_id))


def price_window_members(subentry):
    """Detach member data; legacy flat subentries are one-member groups."""
    if PRICE_WINDOW_MEMBERS in subentry.data:
        return deepcopy(subentry.data[PRICE_WINDOW_MEMBERS])
    identity = subentry.data.get('_legacy_entry_id', subentry.subentry_id)
    return {identity: {**child_data(subentry.data), '_legacy_entry_id': identity,
                       CONF_PLANNER_NAME: subentry.data.get(CONF_PLANNER_NAME, subentry.title)}}


def consolidate_price_windows(hass, parent, registry, devices):
    """Consolidate this household's price planners without yielding or new IDs.

    Retire sources in the parent before persisting the destination retry journal.
    A deleted destination must never make an interrupted source authoritative.
    Transfer ALL entities before devices (HA device events can delete old owners).
    Remove source subentries only after every registry move and archive retarget.
    A failed callback leaves the journal and source entries for the next setup.
    """
    retired = dict(parent.data.get(_RETIRED_SOURCES, {}))
    for source_id, owner_id in retired.items():
        if owner_id not in parent.subentries and source_id in parent.subentries:
            # HA's normal removal listeners clean entities/devices. Never move
            # these records to a newly created group or replay their old members.
            hass.config_entries.async_remove_subentry(parent, source_id)
    groups = [s for s in parent.subentries.values() if s.subentry_type == 'price_window']
    destinations = [s for s in groups if s.subentry_id not in retired]
    if not destinations:
        return
    target = next((s for s in destinations if _GROUP_SOURCES in s.data), destinations[0])
    sources = list(dict.fromkeys([*target.data.get(_GROUP_SOURCES, []),
                                *(s.subentry_id for s in groups if s is not target)]))
    members = price_window_members(target)
    for source in groups:
        # Journaled sources were already snapshotted. The destination may have
        # been edited since interruption; never replay stale members/removals.
        if source is target or source.subentry_id in target.data.get(_GROUP_SOURCES, []):
            continue
        for identity, data in price_window_members(source).items():
            if identity in members and members[identity] != data:
                raise ValueError('Conflicting price planner identities')
            members.setdefault(identity, data)
    removed = list(dict.fromkeys(identity for group in groups
                   for identity in group.data.get('_removed_price_window_planners', [])))
    final_payload = {PRICE_WINDOW_MEMBERS: members}
    if removed:
        final_payload['_removed_price_window_planners'] = removed
    payload = {**final_payload, _GROUP_SOURCES: sources}
    if sources:
        ownership = {**retired, **dict.fromkeys(sources, target.subentry_id)}
        if ownership != retired:
            # One synchronous persistent write, before the destination becomes
            # authoritative. Failure before it changes nothing; failure after it
            # can resume copying sources unless the user deleted their owner.
            hass.config_entries.async_update_entry(parent, data={
                **parent.data, _RETIRED_SOURCES: ownership})
    if sources and target.data != payload:
        hass.config_entries.async_update_subentry(parent, target, data=payload, title='Price Windows')
        target = parent.subentries[target.subentry_id]
    elif not sources:
        # A singleton can stay flat until another planner is added.
        return
    for entity in list(registry.entities.values()):
        if entity.config_entry_id == parent.entry_id and entity.config_subentry_id in sources:
            registry.async_update_entity(entity.entity_id, config_entry_id=parent.entry_id,
                                         config_subentry_id=target.subentry_id)
    for device in list(devices.devices.values()):
        if device.config_entry_id == parent.entry_id and device.config_subentry_id in sources:
            devices.async_update_device(device.id, new_config_entry_id=parent.entry_id,
                                        new_config_subentry_id=target.subentry_id)
    for identity in members:
        archive = hass.config_entries.async_get_entry(identity)
        adopted = archive.data.get('_adopted_by') if archive else None
        if adopted and adopted['entry_id'] == parent.entry_id and adopted['subentry_id'] in sources:
            hass.config_entries.async_update_entry(archive, data={**archive.data, '_adopted_by': {
                'entry_id': parent.entry_id, 'subentry_id': target.subentry_id}})
    for source_id in sources:
        if source_id in parent.subentries:
            hass.config_entries.async_remove_subentry(parent, source_id)
    hass.config_entries.async_update_subentry(parent, parent.subentries[target.subentry_id],
        data=final_payload, title='Price Windows')


def cleanup_removed_price_windows(hass, parent, registry, devices):
    """After parent unload, delete only explicitly removed members' records.

    Tombstones survive interruption; entities are removed before devices. Stored
    runtime history is deliberately retained, just as for removed HA subentries.
    """
    for group in list(parent.subentries.values()):
        removed = group.data.get('_removed_price_window_planners', [])
        if group.subentry_type != 'price_window' or not removed:
            continue
        active = price_window_members(group)
        identities = set(removed) - active.keys()
        for entity in list(registry.entities.values()):
            if (entity.config_entry_id == parent.entry_id
                    and entity.config_subentry_id == group.subentry_id
                    and any(entity.unique_id.startswith(identity + '_') for identity in identities)):
                registry.async_remove(entity.entity_id)
        for device in list(devices.devices.values()):
            if (device.config_entry_id == parent.entry_id
                    and device.config_subentry_id == group.subentry_id
                    and any((DOMAIN, identity) in device.identifiers for identity in identities)):
                # Never remove a device that still hosts unrelated entities.
                if not any(getattr(e, 'device_id', None) == device.id for e in registry.entities.values()):
                    devices.async_remove_device(device.id)
        payload = {k: v for k, v in group.data.items() if k != '_removed_price_window_planners'}
        hass.config_entries.async_update_subentry(parent, group, data=payload)


def _meter_settings(*layers):
    """Use the latest explicit selection, including removal and pre-selector records."""
    for layer in reversed(layers):
        if CONF_DEMAND_ENERGY_SENSORS in layer:
            meters = list(layer[CONF_DEMAND_ENERGY_SENSORS] or [])
        elif CONF_DEMAND_DEVICES in layer:
            meters = [record['entity_id'] for record in layer[CONF_DEMAND_DEVICES] or []]
        else:
            continue
        return {CONF_DEMAND_ENERGY_SENSORS: meters,
                CONF_DEMAND_DEVICES: [{'entity_id': entity} for entity in meters]}
    return {}


def merged_data(entry):
    data = {**entry.data, **entry.options, **_meter_settings(entry.data, entry.options)}
    data.pop(CONF_TEMPERATURE_HISTORY_SENSOR, None)
    return data


def migrate_household_price_resolution(hass, entry):
    """Preserve a unanimous old contract before any price-window regrouping."""
    if CONF_PRICE_RESOLUTION in merged_data(entry):
        return
    resolutions = set()
    for child in entry.subentries.values():
        if price_window_source_retired(entry, child.subentry_id):
            continue
        if child.subentry_type == 'battery':
            configurations = [child.data]
        elif child.subentry_type == 'price_window':
            configurations = (child.data[PRICE_WINDOW_MEMBERS].values()
                              if PRICE_WINDOW_MEMBERS in child.data else [child.data])
        else:
            continue
        resolutions.update(data.get(CONF_PRICE_RESOLUTION, DEFAULT_PRICE_RESOLUTION)
                           for data in configurations)
    supported = {PRICE_RESOLUTION_HOURLY, PRICE_RESOLUTION_QUARTER_HOURLY}
    resolution = next(iter(resolutions)) if len(resolutions) == 1 and resolutions <= supported else DEFAULT_PRICE_RESOLUTION
    if len(resolutions) > 1:
        _LOGGER.warning('Existing planners have different contract intervals; select the correct interval in household settings')
    if resolution != DEFAULT_PRICE_RESOLUTION:
        hass.config_entries.async_update_entry(entry, data={**entry.data, CONF_PRICE_RESOLUTION: resolution})


def is_self_forecast(hass, identity, entity_id):
    """Use stable registry identity, not names, to reject an own forecast source."""
    if not identity or not entity_id:
        return False
    from homeassistant.helpers import entity_registry as er
    record = er.async_get(hass).async_get(entity_id)
    return bool(record and record.unique_id.startswith(identity + '_'))


def child_data(data):
    """Remove household-owned fields, retaining all planner policy and metadata."""
    local = {k: v for k, v in data.items() if k not in SHARED_SOURCE_KEYS and k not in RETIRED_CONFIG_KEYS}
    local.update(_meter_settings(data))
    return local


class PlannerBinding:
    """Planner-facing identity/config; HA itself always receives the real parent."""

    def __init__(self, parent, subentry, member=None):
        self.parent = parent
        self.subentry_id = subentry.subentry_id
        self.runtime_key = subentry.subentry_id
        if member is not None:
            identity, data = member
            self.runtime_key = identity
            subentry = SimpleNamespace(subentry_id=subentry.subentry_id,
                subentry_type=subentry.subentry_type, data=data,
                title=data.get(CONF_PLANNER_NAME, identity))
        self.subentry = subentry
        self.entry_id = subentry.data.get('_legacy_entry_id', subentry.subentry_id)
        self.title = subentry.title
        self.options = {}

    @property
    def data(self):
        shared = merged_data(self.parent)
        data = child_data(self.subentry.data)
        if self.subentry.subentry_type == 'battery':
            selected = data.get('solar_subentry_id')
            for key in SOLAR_METERS:
                if selected:
                    data.pop(key, None)
                elif key in data:
                    data[key] = _source_value(data, key)
            # Measured production is independent of the selected forecast, but
            # a missing local ID must never silently bind to a replacement.
            device = solar_device(self.parent)
            if device and (not selected or selected == device.subentry_id):
                data['solar_energy_sensor'] = _source_value(device.data, 'solar_energy_sensor')
        return {**data,
                **{k: v for k, v in shared.items() if k in SHARED_SOURCE_KEYS},
                CONF_PLANNER_KIND: self.subentry.subentry_type}

    def async_on_unload(self, func):
        return self.parent.async_on_unload(func)


HOME_CONSUMPTION = '_home_consumption'
CONF_HOME_CONSUMPTION_ENERGY_SENSOR = 'home_consumption_energy_sensor'
DEMAND_SETTINGS = (CONF_TOTAL_ENERGY_SENSOR, CONF_DEMAND_DEVICES, CONF_DEMAND_ENERGY_SENSORS,
                   CONF_PRICE_WINDOW_DURATION_HOURS, CONF_PRICE_WINDOW_WHOLE_HOUR_START)


FORECAST_TYPE = 'energy_forecast'
FORECAST_TITLE = 'Energieoverzicht'
OLD_FORECAST_TITLE = 'Energievoorspelling'


def forecast_subentry(parent):
    return next((child for child in getattr(parent, 'subentries', {}).values()
                 if child.subentry_type == FORECAST_TYPE), None)


def ensure_forecast_device(hass, parent, devices):
    """Keep the existing household device and the links to it under one managed child."""
    from types import MappingProxyType
    from homeassistant.config_entries import ConfigSubentry

    child = forecast_subentry(parent)
    if child is None:
        child = ConfigSubentry(data=MappingProxyType({}), subentry_type=FORECAST_TYPE,
                               title=FORECAST_TITLE, unique_id=None)
        hass.config_entries.async_add_subentry(parent, child)
    elif child.title == OLD_FORECAST_TITLE:
        hass.config_entries.async_update_subentry(parent, child, title=FORECAST_TITLE)
    identifier = (DOMAIN, parent.entry_id)
    for device in list(devices.devices.values()):
        if identifier not in device.identifiers:
            continue
        if hasattr(device, 'config_entry_id'):
            owned = device.config_entry_id == parent.entry_id and device.config_subentry_id is None
        else:
            owned = None in device.config_entries_subentries.get(parent.entry_id, set())
        if owned:
            devices.async_update_device(device.id, new_config_entry_id=parent.entry_id,
                                        new_config_subentry_id=child.subentry_id)
    return devices.async_get_or_create(
        config_entry_id=parent.entry_id, config_subentry_id=child.subentry_id,
        identifiers={identifier}, name=FORECAST_TITLE, manufacturer='Smart Energy Planner',
        model='Household',
    )


def link_forecast_entities(overview, registry, root):
    """Include disabled sensors and resume interrupted transfers without changing IDs."""
    for entity in list(registry.entities.values()):
        if (entity.config_entry_id == overview.parent.entry_id and entity.config_subentry_id is None
                and entity.device_id == root.id):
            registry.async_update_entity(entity.entity_id, config_entry_id=overview.parent.entry_id,
                                         config_subentry_id=overview.subentry_id)


class HouseholdOverview:
    """Keep forecast configuration on the household, but group its sensors separately."""

    runtime_key = HOME_CONSUMPTION

    def __init__(self, parent):
        self.parent = parent
        child = forecast_subentry(parent)
        self.subentry_id = child.subentry_id if child else None
        self.title = FORECAST_TITLE
        self.options = {}
        self.entry_id = parent.data.get(HOME_CONSUMPTION, {}).get('identity', parent.entry_id + '_home')

    @property
    def data(self):
        shared = merged_data(self.parent)
        settings = self.parent.data.get(HOME_CONSUMPTION, {}).get('settings', {})
        data = {k: shared[k] for k in SHARED_SOURCE_KEYS if k in shared}
        data.update({k: shared[k] for k in DEMAND_SETTINGS if k in shared})
        data.update({k: settings[k] for k in DEMAND_SETTINGS if k in settings})
        data.update({k: self.parent.options[k] for k in DEMAND_SETTINGS if k in self.parent.options})
        if CONF_HOME_CONSUMPTION_ENERGY_SENSOR in shared:
            data[CONF_TOTAL_ENERGY_SENSOR] = shared[CONF_HOME_CONSUMPTION_ENERGY_SENSOR]
        elif CONF_TOTAL_ENERGY_SENSOR in settings:
            data[CONF_TOTAL_ENERGY_SENSOR] = settings[CONF_TOTAL_ENERGY_SENSOR]
        data.update(_meter_settings(self.parent.data, settings, self.parent.options))
        if binding := self.parent.data.get(_OVERVIEW_SOLAR):
            data.update(binding)
        else:
            for key in SOLAR_METERS:
                values = {_source_value(s.data, key) for s in getattr(self.parent, 'subentries', {}).values()
                          if s.subentry_type == 'battery' and not s.data.get('solar_subentry_id')}
                if len(values) == 1:
                    data[key] = values.pop()
        device = solar_device(self.parent)
        if device and data.get('solar_subentry_id', device.subentry_id) == device.subentry_id:
            data['solar_energy_sensor'] = _source_value(device.data, 'solar_energy_sensor')
        return {**data, CONF_PLANNER_KIND: PLANNER_KIND_DEMAND}

    def async_on_unload(self, func):
        return self.parent.async_on_unload(func)


def household_overview(entry):
    return HouseholdOverview(entry)


def home_consumption_setup_lock(hass):
    """Prevent a standalone demand entry from starting while ownership moves."""
    return hass.data.setdefault(f'{DOMAIN}_home_consumption_setup_lock', asyncio.Lock())


async def async_migrate_home_consumption(hass, parent, registry, root):
    """Transfer registry ownership without changing unique IDs or Recorder history."""
    async with home_consumption_setup_lock(hass):
        await _async_migrate_home_consumption(hass, parent, registry, root)


async def _async_migrate_home_consumption(hass, parent, registry, root):
    journal = parent.data.get(HOME_CONSUMPTION)
    manager = hass.config_entries
    if journal is None:
        child = next((s for s in parent.subentries.values() if s.subentry_type == PLANNER_KIND_DEMAND), None)
        if child is None:
            entries = manager.async_entries(DOMAIN)
            households = [e for e in entries if merged_data(e).get(CONF_PLANNER_KIND) == PLANNER_KIND_HOUSEHOLD]
            standalone = [e for e in entries if merged_data(e).get(CONF_PLANNER_KIND) == PLANNER_KIND_DEMAND
                          and not e.data.get('_adopted_by') and not legacy_claims(hass, e.entry_id)]
            shared = merged_data(parent)
            has_forecast = (shared.get(CONF_HOME_CONSUMPTION_ENERGY_SENSOR)
                            or shared.get(CONF_DEMAND_ENERGY_SENSORS)
                            or shared.get(CONF_DEMAND_DEVICES))
            if len(households) != 1 or has_forecast:
                return
            legacy = next((candidate for candidate in standalone if not (
                set(adoption_conflicts(parent, candidate)) - {CONF_TOTAL_ENERGY_SENSOR})), None)
            if legacy is None:
                return
        else:
            legacy = None
        data = child_data(child.data) if child else merged_data(legacy)
        identity = (data.get('_legacy_entry_id', child.subentry_id) if child
                    else legacy.entry_id if legacy else parent.entry_id + '_home')
        journal = {'identity': identity, 'subentry': child.subentry_id if child else None,
                   'legacy': identity if legacy or '_legacy_entry_id' in data else None,
                   'pending': True,
                   'settings': {k: data[k] for k in DEMAND_SETTINGS if k in data
                                and (not child or k not in SHARED_SOURCE_KEYS)}}
        parent_data = {**parent.data, HOME_CONSUMPTION: journal}
        if child is None:
            # Empty form defaults must not override the incoming forecast settings.
            overrides = (set(DEMAND_SETTINGS) - set(SHARED_SOURCE_KEYS)) | {CONF_HOME_CONSUMPTION_ENERGY_SENSOR}
            parent_data = {k: v for k, v in parent_data.items() if k not in overrides}
            manager.async_update_entry(parent, data=parent_data,
                                       options={k: v for k, v in parent.options.items() if k not in overrides})
        else:
            manager.async_update_entry(parent, data=parent_data)

    legacy_id, subentry_id = journal.get('legacy'), journal.get('subentry')
    legacy = manager.async_get_entry(legacy_id) if legacy_id else None
    if (journal.get('pending') and legacy_id and legacy is None and subentry_id is None
            and not any(entity.config_entry_id == parent.entry_id
                        and entity.unique_id == f'{legacy_id}_demand_forecast'
                        for entity in registry.entities.values())):
        # A legacy source intentionally deleted before transfer is not a forecast to restore.
        manager.async_update_entry(parent, data={k: v for k, v in parent.data.items() if k != HOME_CONSUMPTION})
        return
    target = {'entry_id': parent.entry_id, 'subentry_id': None}
    if legacy is not None and legacy.data.get('_adopted_by') != target:
        adopted = legacy.data.get('_adopted_by')
        if adopted and adopted != {'entry_id': parent.entry_id, 'subentry_id': subentry_id}:
            raise ValueError('Consumption forecast is already owned by another planner')
        state = getattr(legacy.state, 'value', legacy.state)
        live = legacy_id in hass.data.get(DOMAIN, {})
        if not adopted and (live or state in ('loaded', 'setup_retry')) and not await manager.async_unload(legacy_id):
            raise ValueError('Unable to unload legacy consumption forecast')
    if legacy_id and legacy is None and legacy_id in hass.data.get(DOMAIN, {}):
        raise ValueError('Legacy consumption forecast still owns the live identity')
    original = []
    try:
        for entity in list(registry.entities.values()):
            if ((legacy_id and entity.config_entry_id == legacy_id)
                    or (subentry_id and entity.config_entry_id == parent.entry_id
                        and entity.config_subentry_id == subentry_id)):
                original.append((entity.entity_id, entity.config_entry_id, entity.config_subentry_id, entity.device_id))
                registry.async_update_entity(entity.entity_id, config_entry_id=parent.entry_id,
                                             config_subentry_id=None, device_id=root.id)
        # A removable archive must never own any of the transferred entities.
        if legacy is not None and legacy.data.get('_adopted_by') != target:
            manager.async_update_entry(legacy, data={**legacy.data, '_adopted_by': target})
    except Exception:
        for eid, owner, child_id, device_id in reversed(original):
            current = registry.entities.get(eid)
            if current is not None and (current.config_entry_id, current.config_subentry_id, current.device_id) != (
                    owner, child_id, device_id):
                registry.async_update_entity(eid, config_entry_id=owner, config_subentry_id=child_id, device_id=device_id)
        raise
    if subentry_id is not None and subentry_id in parent.subentries:
        manager.async_remove_subentry(parent, subentry_id)
    if journal.get('pending'):
        manager.async_update_entry(parent, data={**parent.data, HOME_CONSUMPTION: {**journal, 'pending': False}})


def planner_bindings(entry):
    if merged_data(entry).get(CONF_PLANNER_KIND) != PLANNER_KIND_HOUSEHOLD:
        return [entry]
    result = []
    for subentry in entry.subentries.values():
        if subentry.subentry_type in ('solar', 'prices', FORECAST_TYPE):
            continue
        if price_window_source_retired(entry, subentry.subentry_id):
            continue
        if subentry.subentry_type == 'price_window' and PRICE_WINDOW_MEMBERS in subentry.data:
            result.extend(PlannerBinding(entry, subentry, member)
                          for member in price_window_members(subentry).items())
        else:
            result.append(PlannerBinding(entry, subentry))
    return result


async def async_setup_platform(hass, entry, async_add_entities, setup):
    """Register each successful child's entities with its actual HA subentry."""
    planners = hass.data[DOMAIN]
    bindings = planner_bindings(entry)
    if merged_data(entry).get(CONF_PLANNER_KIND) == PLANNER_KIND_HOUSEHOLD:
        bindings.append(household_overview(entry))
    for binding in bindings:
        if isinstance(binding, (PlannerBinding, HouseholdOverview)):
            owned = planners.get(entry.entry_id, {}).get(binding.runtime_key)
            if owned is None or planners.get(binding.entry_id) is not owned:
                continue
        elif binding.entry_id not in planners:
            continue
        def add(entities, binding=binding):
            if isinstance(binding, (PlannerBinding, HouseholdOverview)) and binding.subentry_id is not None:
                async_add_entities(entities, config_subentry_id=binding.subentry_id)
            else:
                async_add_entities(entities)
        try:
            await setup(hass, binding, add)
        except Exception:
            if not isinstance(binding, (PlannerBinding, HouseholdOverview)):
                raise
            _LOGGER.exception('Could not set up entities for planner %s', binding.title)


def _source_value(data, key):
    value = data.get(key)
    if isinstance(value, dict):
        value = value.get('entity_id')
    if key == CONF_EXPORT_PRICE_TAX_DEDUCTION and value is None:
        return DEFAULT_EXPORT_PRICE_TAX_DEDUCTION
    return None if value == '' else value


def adoption_conflicts(parent, legacy):
    """Missing legacy sources inherit; configured differing sources need resolution.

    An unset household source must not silently erase a configured legacy source.
    The export tax default is only relevant to batteries.
    """
    shared, old = merged_data(parent), merged_data(legacy)
    conflicts = {}
    own_prices = price_device(parent) is not None
    for key in SHARED_SOURCE_KEYS:
        if own_prices and key in PRICE_SOURCE_KEYS:
            continue
        if key == CONF_EXPORT_PRICE_TAX_DEDUCTION and old.get(CONF_PLANNER_KIND, 'battery') != 'battery':
            continue
        before, after = _source_value(old, key), _source_value(shared, key)
        if key == CONF_PRICE_RESOLUTION and after is None:
            after = DEFAULT_PRICE_RESOLUTION
        if before is not None and before != after:
            conflicts[key] = (before, after)
    return conflicts


def legacy_claims(hass, legacy_id):
    """Find configured owners, including failed setup and pending snapshots."""
    claims = []
    for entry in hass.config_entries.async_entries(DOMAIN):
        if merged_data(entry).get(CONF_PLANNER_KIND) != PLANNER_KIND_HOUSEHOLD:
            continue
        if entry.data.get(HOME_CONSUMPTION, {}).get('legacy') == legacy_id:
            claims.append((entry.entry_id, None))
        claims.extend((entry.entry_id, child.subentry_id) for child in planner_bindings(entry)
                      if child.data.get('_legacy_entry_id') == legacy_id)
        for source_id, owner_id in entry.data.get(_RETIRED_SOURCES, {}).items():
            owner = entry.subentries.get(owner_id)
            source = entry.subentries.get(source_id)
            if (owner is None or source is None
                    or source_id in owner.data.get(_GROUP_SOURCES, [])):
                continue
            # Retirement precedes the snapshot. An intervening edit can group
            # the destination without copying this source; only its explicit
            # snapshot journal makes member absence authoritative for removal.
            if legacy_id in price_window_members(source):
                claims.append((entry.entry_id, owner_id))
    return list(dict.fromkeys(claims))


def legacy_available(hass, legacy):
    """An orphan archive needs explicit adoption; never restart it on its own."""
    if legacy_claims(hass, legacy.entry_id):
        return False
    adopted = legacy.data.get('_adopted_by')
    if not adopted:
        return True
    owner = hass.config_entries.async_get_entry(adopted['entry_id'])
    owner_id = _price_window_owner(owner, adopted.get('subentry_id')) if owner else None
    if owner is None or owner_id not in owner.subentries:
        return True
    child = owner.subentries[owner_id]
    return PRICE_WINDOW_MEMBERS in child.data and legacy.entry_id not in price_window_members(child)


async def async_adopt_legacy(hass, parent, subentry, registry, devices):
    """Resume explicit adoption idempotently; keep the old entry as an archive.

    No entities or persisted planner state are deleted. The old entry is marked
    inert before registry reassociation, so interrupted migrations cannot start
    two controllers. Repeated setup resumes any remaining registry moves.
    """
    legacy_id = subentry.data.get('_legacy_entry_id')
    if not legacy_id:
        return
    target = {'entry_id': parent.entry_id, 'subentry_id': subentry.subentry_id}
    claims = legacy_claims(hass, legacy_id)
    if any(claim != (parent.entry_id, subentry.subentry_id) for claim in claims):
        raise ValueError('Legacy planner is already claimed by another child')
    legacy = hass.config_entries.async_get_entry(legacy_id)
    adopted = legacy.data.get('_adopted_by') if legacy else None
    if adopted and adopted != target:
        owner = hass.config_entries.async_get_entry(adopted['entry_id'])
        owner_id = _price_window_owner(owner, adopted['subentry_id']) if owner else None
        if (owner is not None and owner_id in owner.subentries
                and (owner.entry_id, owner_id) != (parent.entry_id, subentry.subentry_id)):
            child = owner.subentries[owner_id]
            if PRICE_WINDOW_MEMBERS not in child.data or legacy_id in price_window_members(child):
                raise ValueError('Legacy planner is already adopted by another child')
    live = hass.data.get(DOMAIN, {}).get(legacy_id)
    if live is not None and (legacy is None or adopted):
        raise ValueError('Legacy planner still has a live controller')
    if legacy is None:
        # The user may have removed the inert archive after successful adoption.
        return
    if adopted != target:
        if adoption_conflicts(parent, legacy):
            raise ValueError('Shared sources changed or conflict; resolve before adoption')
        if not adopted and not await hass.config_entries.async_unload(legacy_id):
            raise ValueError('Legacy planner could not be unloaded')
        hass.config_entries.async_update_entry(legacy, data={**legacy.data, '_adopted_by': target})
    # Transfer ALL entities before any device. HA's queued device-update handler
    # deletes entries still owned by the device's old config entry/subentry. An
    # exception partway through either loop must leave that cleanup harmless.
    # HA validates the target entry/subentry and device existence, not matching
    # device ownership, so keeping each stable device link here is supported.
    # Both registry APIs are synchronous callbacks: do not yield between moves.
    for entity in list(registry.entities.values()):
        if entity.config_entry_id == legacy_id:
            registry.async_update_entity(entity.entity_id, config_entry_id=parent.entry_id,
                                         config_subentry_id=subentry.subentry_id)
    # Devices must also move before the inert archive can be safely removed.
    for device in list(devices.devices.values()):
        if device.config_entry_id == legacy_id:
            devices.async_update_device(device.id, new_config_entry_id=parent.entry_id,
                                        new_config_subentry_id=subentry.subentry_id)


class SharedSources:
    """Coalesce identical expensive source reads, not planner results or policy."""

    household_device_id = None

    def __init__(self):
        self._cache = {}
        self._pending = {}
        self._generation = 0

    def invalidate(self):
        self._generation += 1
        self._cache.clear()

    async def async_cached(self, key, load, *, ttl=60):
        key = (self._generation, key)
        cached = self._cache.get(key)
        if cached and monotonic() - cached[0] < ttl:
            return deepcopy(cached[1])
        task = self._pending.get(key)
        if task is None:
            task = self._pending[key] = asyncio.create_task(load())
        try:
            value = await asyncio.shield(task)
            if key[0] == self._generation:
                self._cache[key] = (monotonic(), value)
            return deepcopy(value)
        finally:
            if task.done():
                self._pending.pop(key, None)
