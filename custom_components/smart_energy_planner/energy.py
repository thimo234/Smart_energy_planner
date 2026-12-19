"""Expose the household solar forecast to Home Assistant's Energy dashboard."""
from datetime import datetime

from .const import DOMAIN


async def async_get_solar_forecast(
    hass, config_entry_id: str
) -> dict[str, dict[str, float | int]] | None:
    """Return learned production in Wh by local hour start, without fetching weather."""
    source = hass.data.get(f'{DOMAIN}_solar', {}).get(config_entry_id)
    if source is None or source.closed or source.clock is None:
        return None

    now = source.clock()
    forecast = source.current(now)
    if not forecast:
        return None

    hours: dict[str, float | int] = {}
    for stamp, kwh in forecast['quarters'].items():
        # Include the UTC offset so the two autumn hours remain distinct.
        hour = datetime.fromtimestamp(stamp, now.tzinfo).replace(minute=0).isoformat()
        hours[hour] = hours.get(hour, 0) + kwh * 1000
    return {'wh_hours': hours}
