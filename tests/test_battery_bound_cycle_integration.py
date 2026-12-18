"""Independent physical checks through the complete production coordinator."""
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from test_battery_energy_accounting import coordinator, replay_full_plan

NOW = datetime(2026, 11, 14, 16, tzinfo=timezone.utc)


def scenario(count=16, demand_hours=12, charging=False, unknown_from=None):
    rows = []
    for i in range(count):
        home = 1. if i < demand_hours and not charging else 0.
        if charging and 4 <= i < 12:
            home = 1.
        rows.append(dict(start=NOW + timedelta(hours=i), end=NOW + timedelta(hours=i+1),
            hours=1., import_price=.10 if charging and i < 4 else .80,
            export_price=.01, price_known=unknown_from is None or i < unknown_from,
            solar_kwh=0., demand_kwh=home, net_solar_kwh=-home))
    return rows


def replay(c, slots, soc=100., reserve=70., now=NOW, max_charge=2.5, live=False, profit=.10):
    with patch('test_battery_energy_accounting.feedback_slots', return_value=(now, slots)):
        return replay_full_plan('2026_09_19_morning', now.isoformat(), soc=soc,
            reserve=reserve, profit=profit, max_charge=max_charge,
            tax_deduction=.79, external_demand=[dict(start=s['start'].isoformat(),
                end=s['end'].isoformat(), estimated_kwh=s['demand_kwh']) for s in slots],
            instance=c, isolated_cycles=True, live_battery_replan=live)[2]


class BoundCycleIntegrationTest:
    def new(self, charging=False):
        c = coordinator()
        c._charge_session_started = charging
        c._discharge_session_started = not charging
        c._battery_cycle_discharge_floor_kwh = None
        return c
