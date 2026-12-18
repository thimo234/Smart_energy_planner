"""Independent accounting of actual emitted partial-cycle commands.

No planner profit helper or projected/clamped SOC is used in these checks.
Reserve stock is valued at acquisition cost, never at a future sale price.
"""
from datetime import datetime


def imported_margin(slots, windows, *, initial_usable, reserve_usable, charge_kw=2.5):
    from collections import deque
    imported = sold = cost = value = 0.
    reserve_deficit = max(0., reserve_usable-initial_usable)
    lots = deque([[max(0., initial_usable-reserve_usable), None]])

    def add(amount, price):
        nonlocal reserve_deficit, imported
        if price is not None:
            imported += amount
        held = min(reserve_deficit, amount)
        reserve_deficit -= held
        if amount > held+1e-9:
            lots.append([amount-held, price])

    # FIFO keeps pre-existing stock's earlier household use out of the
    # subsequent grid purchase's realized margin. Never retroactively assign
    # that already-consumed stock to higher-price later sales.
    for window in sorted(windows, key=lambda w: w['start']):
        start, end = (datetime.fromisoformat(window[k]) for k in ('start', 'end'))
        for slot in slots:
            hours = max(0., (min(end, slot['end']) - max(start, slot['start'])).total_seconds()/3600)
            net = float(slot['net_solar_kwh'])/float(slot['hours'])
            mode = window['mode']
            if mode == 'laden_van_net':
                solar_kw = min(charge_kw, max(0., net))
                add(solar_kw*hours, None)
                add((charge_kw-solar_kw)*hours, slot['import_price'])
            elif mode == 'laden_met_zonne_energie':
                add(min(charge_kw, max(0., net))*hours, None)
            elif mode.startswith('ontladen') and hours > 0:
                home_kw = min(3., max(0., -net))
                power = 3. if mode == 'ontladen_naar_net' else home_kw
                remaining = power*hours
                sale_price = ((home_kw*slot['import_price'] +
                    (power-home_kw)*slot['export_price'])/power) if power else 0.
                while remaining > 1e-7 and lots:
                    amount, acquisition = lots[0]
                    used = min(remaining, amount)
                    if acquisition is not None:
                        sold += used
                        value += used*sale_price
                        cost += used*acquisition
                    remaining -= used
                    lots[0][0] -= used
                    if lots[0][0] <= 1e-7:
                        lots.popleft()
                if remaining > 1e-5:
                    raise AssertionError(f'Unfunded commanded discharge: {remaining} kWh')
    return dict(imported=imported, sold=sold, value=value,
                average_cost=cost/sold if sold else 0.,
                margin=(value-cost)/sold if sold > 1e-6 else None)
