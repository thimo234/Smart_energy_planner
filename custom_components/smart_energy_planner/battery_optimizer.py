"""Bounded optimizer over policy-validated battery command schedules."""

from datetime import UTC, datetime

SOLAR = 'laden_met_zonne_energie'
HOME = 'ontladen'
GRID = 'laden_van_net'
EXPORT = 'ontladen_naar_net'
IDLE = 'accu_uit'


def instant(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(UTC) if value.tzinfo is not None else value


def battery_direction(mode):
    if mode in (GRID, SOLAR):
        return 'charge'
    if mode in (HOME, EXPORT):
        return 'discharge'
    return None


