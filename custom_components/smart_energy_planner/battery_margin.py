"""FIFO conservation of purchased stock and already realized margin.

Unknown/pre-existing and solar stock never subsidize grid-import profits.
Only observed execution (not a future projection) is carried across replans.
"""
from datetime import datetime
from math import isfinite


# Quantized SOC may lag execution. Keep only recent attribution evidence, never
# forecast debt: expiry affects attribution, not purchased lots or realized credit.
_PROVENANCE_VERSION = 1


def _unattributed(state, index):
    # Legacy prices can be fallback estimates. Only a source-aware snapshot
    # can establish that an unmarked lot is a measured purchase.
    return (state.get('provenance_version') != _PROVENANCE_VERSION or
            index in state.get('unattributed_lots', ()) or
            (index == len(state['lots']) - 1 and bool(state.get('unattributed_tail'))))


def home_remainder(state, now, energy, reserve):
    """Return only explicitly confirmed, still unspent household inventory.

    This is not an inference from SOC, age, or an unknown meter resolution.
    An elapsed draw spends the permission even if the SOC reading lags.
    A later purchase must never inherit it.
    """
    grant = (state or {}).get('home_remainder')
    if not isinstance(grant, dict):
        return None
    amount, cost = grant.get('quantity'), grant.get('cost')
    if (not all(type(v) in (float, int) and isfinite(v) for v in (amount, cost, grant.get('reserve')))
            or amount <= 0 or abs(grant['reserve'] - reserve) > 1e-9
            or min(energy, state['energy']) < reserve + amount - 1e-9
            or energy < state['energy'] - 1e-9 or now < datetime.fromisoformat(state['at'])
            or any(a['mode'].startswith('ontladen') and datetime.fromisoformat(a['start']) < now
                   for a in state['actions'] + state.get('pending_actions', []))):
        return None
    # The authorized lot must be the first lot immediately above the reserve.
    offset = state['reserve']
    for index, (quantity, basis) in enumerate(state['lots']):
        if abs(offset - reserve) < 1e-9:
            if not _unattributed(state, index) and basis == cost and abs(quantity - amount) < 1e-9:
                return grant
            break
        offset += quantity
    return None


class MarginStock:
    def __init__(self, energy, reserve, lots=None, credit=0.):
        self.reserve = reserve
        self.energy = energy
        self.lots = [lot[:] for lot in lots if lot[0] > 1e-9] if lots is not None else (
            [[energy-reserve, None]] if energy-reserve > 1e-9 else [])
        self.credit = credit
        self.held_cost = None
        self.pending_actions = []
        # Keep origin separate from the conservative price and the public
        # [quantity, cost] lot format. Partial draws leave the marker intact.
        # Opening SOC without stored lots has no source evidence, even if
        # the coordinator later supplies the last known grid price.
        self.unattributed = [lots is None] * len(self.lots)


    def _remove_lot(self, index):
        self.lots.pop(index)
        self.unattributed.pop(index)

    def charge(self, amount, cost, *, unattributed=False):
        held = min(amount, max(0., self.reserve-self.energy))
        if held > 1e-9 and cost is not None:
            self.held_cost = cost if self.held_cost is None else max(cost, self.held_cost)
        self.energy += amount
        if amount-held > 1e-9:
            self.lots.append([amount-held, cost])
            self.unattributed.append(unattributed)

    def _closing_count(self, closing):
        """Match whole equal-price trailing lots without merging their provenance."""
        if type(closing) not in (int, float) or not isfinite(closing) or closing < 0:
            return None
        if not closing:
            return 0
        total = 0.
        for count, (quantity, price) in enumerate(reversed(self.lots), 1):
            if price != self.lots[-1][1]:
                break
            total += quantity
            if abs(total - closing) <= 1e-9:
                return count
            if total > closing:
                break
        return None


    def refill_costs(self, floor, closing=0.):
        lots = self.refill_lots(floor, closing)
        return None if lots is None else [cost for _, cost in lots]

    def refill_lots(self, floor, closing=0.):
        """Prove a contiguous purchase between whole protected lots."""
        if floor <= self.reserve + 1e-9:
            return None
        if abs(sum(q for q, _ in self.lots) - (self.energy - self.reserve)) > 1e-6:
            return None
        count = self._closing_count(closing)
        if count is None:
            return None
        end = len(self.lots) - count
        offset = self.reserve + closing
        for index in range(end + 1):
            if abs(offset - floor) < 1e-9:
                if any(self.unattributed[index:end]):
                    return None
                costs = [cost for _, cost in self.lots[index:end]]
                if None in costs:
                    return None
                if closing and costs:
                    price = self.lots[-1][1]
                    if price is None or not isfinite(price) or price <= max(costs):
                        return None
                return tuple((q, price) for q, price in self.lots[index:end])
            if index < end:
                offset += self.lots[index][0]
        return None

    def available(self, price, minimum, future=(), requested=None):
        """Largest FIFO prefix retaining a funded, reachable weighted cycle.

        Earlier low-price household use may borrow from a later peak, but its
        debt survives replanning and only remaining purchased stock may repay
        it. Solar and old stock never create grid-margin credit.
        """
        limit = max(0., self.energy-self.reserve)
        if requested is not None:
            limit = min(limit, max(0., requested))

        def feasible(amount):
            stock = MarginStock(self.energy, self.reserve, self.lots, self.credit)
            stock.discharge(amount, price, minimum)
            if stock.credit >= -1e-9:
                return True
            for sale, capacity in sorted(future, reverse=True):
                if sale <= 0 or not stock.lots:
                    continue
                remaining = capacity
                while remaining > 1e-9 and stock.lots:
                    quantity, cost = stock.lots[0]
                    used = min(quantity, remaining)
                    # A costly FIFO prefix may be funded by cheaper purchased
                    # lots behind it. Check cumulative margin, not each lot.
                    stock.discharge(used, sale, minimum)
                    remaining -= used
                    if stock.credit >= -1e-9:
                        return True
            return False

        if feasible(limit):
            return limit
        if feasible(0.):
            low, high = 0., limit
            for _ in range(36):
                middle = (low+high)/2
                if feasible(middle):
                    low = middle
                else:
                    high = middle
            return low
        # A changed forecast must not block profitable recovery of earlier debt.
        amount = 0.
        for quantity, cost in self.lots:
            if cost is not None and price-cost-minimum < -1e-9:
                break
            amount += quantity
        return min(amount, limit)

    def discharge(self, amount, price, minimum, refill_floor=None, closing=0.):
        # FIFO within the refill. If the measured draw exceeds it, account
        # for the excess against old stock rather than hiding a real loss.
        costs = self.refill_costs(refill_floor, closing) if refill_floor is not None else None
        count = (self._closing_count(closing) or 0) if costs else 0
        end = len(self.lots) - count
        index = end - len(costs) if costs else 0
        remaining = amount
        while remaining > 1e-9 and self.lots:
            if index >= len(self.lots) - count:
                index = 0
            quantity, cost = self.lots[index]
            used = min(quantity, remaining)
            if cost is not None:
                self.credit += used*(price-cost-minimum)
            self.lots[index][0] -= used
            remaining -= used
            if self.lots[index][0] <= 1e-9:
                self._remove_lot(index)
        self.energy -= amount


def observed_partial_pv(previous, now, energy):
    """Close the old publication at now; only SOC changes establish inventory."""
    if not previous:
        return None
    pending = []
    for start, end, kw, price in previous['pending']:
        end = min(now, datetime.fromisoformat(end))
        if datetime.fromisoformat(start) < end:
            pending.append((start, end.isoformat(), kw, price))
    delta = 0. if energy is None else energy - previous['energy']
    if abs(delta) <= 1e-9:
        # A missing/unchanged sample tells us nothing about the split. Keep
        # elapsed tariffs until a measurement settles them, never future ones.
        return dict(previous, pending=pending) if pending or previous['quantity'] else None
    acquired = max(0., delta) if pending else 0.
    quantity = previous['quantity'] + acquired
    if quantity <= 1e-9 or energy <= previous['reserve'] + 1e-9:
        return None
    # Forecast power is not a meter or a physical delivery limit. In the
    # absence of a boundary reading, price the entire observed gain at the
    # dearest possible elapsed tariff. Only separately measured gains blend.
    new_cost = acquired * max(row[3] for row in pending) if acquired else 0.
    basis = (previous['quantity'] * previous['basis'] + new_cost) / quantity
    return dict(quantity=min(quantity, energy - previous['reserve']), basis=basis,
                reserve=previous['reserve'], energy=energy, pending=[])


