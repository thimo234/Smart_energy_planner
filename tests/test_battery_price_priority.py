from datetime import datetime, timedelta


def scenario(grid_price=.10, solar_price=.40, simultaneous_solar=False):
    now = datetime(2026, 9, 25, 6)
    slots = []
    for i in range(16):
        grid = 2 <= i < 6
        solar = 6 <= i < 10 or (grid and simultaneous_solar)
        price = grid_price if grid else solar_price if solar else .50
        slots.append(dict(start=now + timedelta(hours=i), end=now + timedelta(hours=i+1),
                          hours=1., import_price=price, export_price=price-.11, price_known=True,
                          net_solar_kwh=2. if solar else -2., solar_kwh=3. if solar else 0.,
                          demand_kwh=1. if solar else 2.))
    return now, slots
