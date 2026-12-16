"""Continuous stock optimization for draw → contiguous purchase → draw.

This solves the household relaxation. Only the coordinator's command replay
can authorize a purchase (FIFO, timing, PV, margin and weather scenarios).
"""
from bisect import bisect_left

from .battery_optimizer import instant


class _Demand:
    """Value of supplying x kWh, highest avoided tariffs first."""

    def __init__(self, rows):
        self.kwh = [0.]
        self.eur = [0.]
        self.prices = [None]
        for price, amount, *_ in rows:  # already sorted by decreasing price
            if price == self.prices[-1]:
                self.kwh[-1] += amount
                self.eur[-1] += amount * price
            else:
                self.kwh.append(self.kwh[-1] + amount)
                self.eur.append(self.eur[-1] + amount * price)
                self.prices.append(price)

    def value(self, amount):
        if amount <= 0.:
            return 0.
        i = min(bisect_left(self.kwh, amount), len(self.kwh) - 1)
        return self.eur[i] - (self.kwh[i] - amount) * self.prices[i]


def _draws(before, after, low, high, available, limit):
    # With a fixed last purchase tariff, buying up to demand or capacity
    # cannot hurt: each later outlet pays at least the highest buy tariff.
    # Later delivery is min(limit, available - draw). Between the two
    # demand curves' knots and the capacity kink, net benefit is linear.
    yield low
    yield high
    kink = available - limit
    if low < kink < high:
        yield kink
    for kwh in before.kwh:
        if kwh >= high:
            break
        if kwh > low:
            yield kwh
    for kwh in after.kwh:
        draw = available - kwh
        if draw <= max(low, kink):
            break
        if draw < high:
            yield draw


def optimize_refills(plan, terminal_floor, measured_basis=None):
    """Return ranked (start, purchase kWh, pre-purchase stock) proposals."""
    now = instant(plan['now'])
    slots = [s for s in plan['slots'] if instant(s['end']) > now]
    initial = plan['initial_usable_energy_kwh']
    power = plan['max_charge_kw']
    measured = measured_basis is not None
    # Generic full fills are handled by the dedicated full-cycle replay.
    ceiling = plan['usable_capacity_kwh'] - (0. if measured else .006)
    floor = terminal_floor if measured else plan['no_charge_reserve_kwh']
    margin = plan['battery_min_profit']
    outlets = []
    for slot in slots:
        limit = plan['max_discharge_kw'] * float(slot['hours'])
        demand = min(limit, -float(slot['net_solar_kwh']))
        if demand > 0. and slot.get('price_known', True):
            cloud = min(limit - demand, .25 * float(slot.get('solar_kwh', 0.)))
            outlets.append((float(slot['import_price']), demand, instant(slot['start']), instant(slot['end']), cloud))
    if len(outlets) < 2 or power <= 0. or initial <= floor + .005:
        return []
    outlets.sort(reverse=True)
    last = max(row[2] for row in outlets)
    cache = {}
    ranked = {}
    for i, first in enumerate(slots):
        start = instant(first['start'])
        if start < now or start >= last:
            continue
        before = _Demand(o for o in outlets if o[3] <= start
                         and (not measured or o[0] + 1e-9 >= measured_basis + margin))
        max_draw = min(initial - floor, before.kwh[-1])
        if max_draw <= .005:
            continue
        cursor, cost, bought, highest = start, 0., 0., -float('inf')
        for slot in slots[i:]:
            end = instant(slot['end'])
            if (instant(slot['start']) != cursor or not slot.get('price_known', True)
                    or end > last):
                break
            price = float(slot['import_price'])
            highest = max(highest, price)
            key = end, highest
            if key not in cache:
                cutoff = end
                cache[key] = _Demand(o for o in outlets if o[2] >= cutoff and o[0] + 1e-9 >= highest + margin)
            after = cache[key]
            if after.kwh[-1] <= .005:
                break
            limit = min(ceiling - terminal_floor, after.kwh[-1])
            # Restore the terminal stock without treating the restoration
            # itself as a profitable outlet for additional purchased kWh.
            maximum = min((end - start).total_seconds() / 3600. * power, after.kwh[-1])
            minimum = max(bought, .005)
            opening = initial - terminal_floor
            low = max(.005, opening + minimum - limit)
            high = min(max_draw, opening + maximum)
            if maximum >= minimum and high + 1e-9 >= low:
                # Measured FIFO bands have a fixed protected tail; the replay
                # chooses the actual draw, not an arbitrary fractional lot.
                draws = (max_draw,) if measured else _draws(before, after, low, high, opening + maximum, limit)
                for draw in draws:
                    amount = min(maximum, limit - opening + draw)
                    delivered = opening - draw + amount
                    if amount <= bought + 1e-9 or delivered < -1e-9:
                        continue
                    score = before.value(draw) + after.value(delivered) - cost - (amount - bought) * price
                    shape = round(draw, 6), round(amount, 6)
                    if shape not in ranked or score > ranked[shape][0] + 1e-9:
                        ranked[shape] = score, first['start'], amount, initial - draw, end, highest
            cost += (maximum - bought) * price
            cursor, bought = end, maximum
            if bought >= min(ceiling - initial + max_draw, after.kwh[-1]):
                break
    # Leave replay budget for safety checks and the independent PV alternatives.
    best = sorted(ranked.values(), key=lambda row: -row[0])[:4 if measured else 2]
    offers = []
    for _, start, amount, remaining, end, highest in best:
        if not measured and not offers:
            # Keep enough opening stock to serve the same deficit slots at
            # 75% PV. Do not inflate the purchase with speculative demand.
            draw, extra = initial - remaining, 0.
            for price, demand, begin, until, cloud in outlets:
                if until <= instant(start) and draw > 0.:
                    draw -= demand
                    extra += cloud
                elif begin >= end and price + 1e-9 >= highest + margin:
                    extra += cloud
            held = terminal_floor + extra
            if extra > 0. and remaining < held < initial and held + amount <= ceiling:
                offers.append((start, amount, held))
        offers.append((start, amount, remaining))
    return offers
