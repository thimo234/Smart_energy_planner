"""FIFO conservation of purchased stock and already realized margin.

Unknown/pre-existing and solar stock never subsidize grid-import profits.
Only observed execution (not a future projection) is carried across replans.
"""
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta
from math import isfinite


# Quantized SOC may lag execution. Keep only recent attribution evidence, never
# forecast debt: expiry affects attribution, not purchased lots or realized credit.
_UNCONFIRMED_WINDOW = timedelta(hours=1)
_MAX_UNCONFIRMED_ACTIONS = 360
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

    def provenance(self):
        indices = [i for i, unknown in enumerate(self.unattributed) if unknown]
        state = {'provenance_version': _PROVENANCE_VERSION, 'unattributed_lots': indices}
        if indices and self.unattributed[-1]:
            state['unattributed_tail'] = True
        return state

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

    def home_refill_floors(self, closing=0.):
        """Protect whole older lots; try the largest measured purchase first.

        Dropping a lot only adds a new price opportunity when it lowers the
        maximum basis. Never look through a lot of uncertain provenance.
        """
        floor = self.energy
        peak = None
        floors = []
        count = self._closing_count(closing)
        if count is None:
            return iter(())
        for i in reversed(range(len(self.lots) - count)):
            quantity, cost = self.lots[i]
            unknown = self.unattributed[i] or cost is None
            if peak is not None and (unknown or cost > peak):
                floors.append(floor)
            if unknown:
                break
            peak = cost if peak is None else max(cost, peak)
            floor -= quantity
        else:
            if closing and peak is not None:
                floors.append(floor)
        return reversed(floors)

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


def observed_stock(previous, now, energy, reserve, minimum):
    """Replay only elapsed commands, then reconcile against measured stock.

    A mismatch cannot mint profit credit. Unexplained energy is conservatively
    valued at the highest known acquisition cost rather than marked as free PV.
    """
    if not previous or previous['at'] > now.isoformat():
        return MarginStock(energy, reserve)
    stock = MarginStock(previous['energy'], previous['reserve'], previous['lots'], previous['credit'])
    stock.held_cost = previous.get('held_cost')
    stock.unattributed = [_unattributed(previous, i) for i, (q, _) in enumerate(previous['lots'])
                          if q > 1e-9]
    at = datetime.fromisoformat(previous['at'])
    evidence = []
    # Previously clipped intervals retain their historical prices even when
    # the coordinator replaces the future action plan on every refresh.
    for action in previous.get('pending_actions', []):
        start = max(now - _UNCONFIRMED_WINDOW, datetime.fromisoformat(action['start']))
        end = min(at, datetime.fromisoformat(action['end']))
        if end > start:
            evidence.append({**action, 'start': start.isoformat(), 'end': end.isoformat()})
    for action in previous['actions']:
        start = max(at, datetime.fromisoformat(action['start']))
        end = min(now, datetime.fromisoformat(action['end']))
        if end > start and action['mode'].startswith(('laden', 'ontladen')):
            evidence.append({**action, 'start': start.isoformat(), 'end': end.isoformat()})
    elapsed = [(a, (datetime.fromisoformat(a['end']) - datetime.fromisoformat(a['start'])).total_seconds()/3600)
               for a in evidence]
    # Commands and demand forecasts are not energy meters. In particular, a
    # stationary/quantized SOC must not repeatedly sell and rebuy the same
    # stock, accumulating invented debt at every coordinator refresh. With
    # SOC alone, only the net observed change is evidence of execution.
    delta = energy - previous['energy']
    if abs(delta) <= 1e-9:
        delta = 0.
        for action in evidence[-_MAX_UNCONFIRMED_ACTIONS:]:
            start = max(now - _UNCONFIRMED_WINDOW, datetime.fromisoformat(action['start']))
            if start < datetime.fromisoformat(action['end']):
                stock.pending_actions.append({**action, 'start': start.isoformat()})
    # A measured change consumes the evidence once, including any excess or
    # opposite-direction forecast. Never carry forecast debt past confirmation.
    predicted_charge = sum((a['solar_kw'] + a['grid_kw']) * h for a, h in elapsed
                           if a['mode'].startswith('laden'))
    predicted_discharge = sum(a['power'] * h for a, h in elapsed
                              if a['mode'].startswith('ontladen'))
    charge_scale = min(1., max(0., delta) / predicted_charge) if predicted_charge > 0 else 0.
    # Forecast power is not a cap on measured solar production. If the only
    # elapsed source commands were solar-only, all confirmed gain has that
    # source even when sunshine or quantized SOC exceeds the forecast. Mixed
    # or unknown execution remains conservative and cannot acquire free stock.
    solar_only = bool(elapsed) and all(
        a['mode'] == 'laden_met_zonne_energie' and a['grid_kw'] == 0
        for a, _ in elapsed)
    if solar_only and predicted_charge > 0:
        charge_scale = max(0., delta) / predicted_charge
    elif solar_only and delta > 0:
        stock.charge(delta, None)
    discharge_scale = min(1., max(0., -delta) / predicted_discharge) if predicted_discharge > 0 else 0.
    # Resolve each boundary before replay. A different command may spend part
    # of its protected prefix. The lot quantities shrink in place, even when
    # the exhausted lot is subsequently removed from stock.lots.
    protected = {}
    if delta < 0:
        for action, _ in elapsed:
            floor = action.get('refill_floor')
            closing = action.get('closing_kwh', 0.)
            if (action['mode'] == 'ontladen' and isinstance(floor, (int, float))
                    and isinstance(closing, (int, float)) and (floor, closing) not in protected):
                costs = stock.refill_costs(floor, closing)
                if costs:
                    end = len(stock.lots) - (stock._closing_count(closing) or 0)
                    protected[floor, closing] = (stock.lots[:end-len(costs)], stock.lots[end:])

    def remaining_bounds(floor, closing):
        if not isinstance(floor, (int, float)) or not isinstance(closing, (int, float)):
            return None, 0.
        lots = protected.get((floor, closing))
        if lots is None:
            return floor, closing
        prefix, tail = lots
        trailing = sum(q for q, _ in tail)
        return previous['reserve'] + sum(q for q, _ in prefix) + trailing, trailing

    for action, hours in elapsed:
        if action['mode'].startswith('laden'):
            stock.charge(action['solar_kw'] * hours * charge_scale, None)
            stock.charge(action['grid_kw'] * hours * charge_scale, action['import_price'])
        elif action['mode'].startswith('ontladen'):
            stock.discharge(action['power'] * hours * discharge_scale,
                            action['sale_price'], minimum, *remaining_bounds(
                                action.get('refill_floor'), action.get('closing_kwh', 0.)))
    if stock.reserve > reserve:
        # Full-cycle accounting exposes stock previously hidden by the reserve.
        # Retain purchased FIFO lots and realized debt; a policy migration is
        # not a new free battery. Price untracked stock conservatively.
        costs = [cost for _, cost in stock.lots if cost is not None]
        if stock.held_cost is not None:
            costs.append(stock.held_cost)
        costs += [a['import_price'] for a in previous['actions'] if a['grid_kw'] > 0]
        exposed = max(0., stock.energy-reserve) - sum(q for q, _ in stock.lots)
        if exposed > 1e-9:
            stock.unattributed.insert(0, True)
            stock.lots.insert(0, [exposed, max(costs) if costs else None])
        stock.reserve = reserve
    difference = energy-stock.energy
    if abs(difference) > 1e-6:
        stock.credit = min(0., stock.credit)
        costs = [cost for _, cost in stock.lots if cost is not None]
        if stock.held_cost is not None:
            costs.append(stock.held_cost)
        costs += [a['import_price'] for a in previous['actions'] if a['grid_kw'] > 0]
        if difference > 0:
            stock.charge(difference, max(costs) if costs else None, unattributed=True)
        else:
            # Demand can outrun the forecast. Spend the bounded refills first,
            # highest floor first if the elapsed commands span several plans.
            # This extra draw is not evidence of a sale at any tariff.
            credit = stock.credit
            for boundary in sorted(protected, reverse=True):
                floor, closing = remaining_bounds(*boundary)
                amount = stock.energy - max(energy, floor)
                if amount > 1e-9:
                    stock.discharge(amount, 0., minimum, floor, closing)
            stock.discharge(stock.energy - energy, 0., minimum)
            stock.credit = credit
    stock.energy = energy
    if stock.reserve < reserve:
        # Hide the bottom of the FIFO inventory only while it is reserved.
        held = min(energy, reserve) - min(energy, stock.reserve)
        while held > 1e-9 and stock.lots:
            quantity, cost = stock.lots[0]
            used = min(held, quantity)
            if cost is not None:
                stock.held_cost = cost if stock.held_cost is None else max(cost, stock.held_cost)
            stock.lots[0][0] -= used
            held -= used
            if stock.lots[0][0] <= 1e-9:
                stock._remove_lot(0)
        stock.reserve = reserve
    return stock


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


def charge_stock(stock, slots, start, end, mode, max_charge):
    ceiling = None
    for action in execution_actions([dict(start=start.isoformat(), end=end.isoformat(), mode=mode)],
                                    slots, max_charge, 0.):
        hours = (datetime.fromisoformat(action['end'])-datetime.fromisoformat(action['start'])).total_seconds()/3600
        stock.charge(action['solar_kw']*hours, None)
        if action['grid_kw']*hours > max(0., stock.reserve - stock.energy) + 1e-9:
            price = action['import_price']
            ceiling = price if ceiling is None else max(ceiling, price)
        stock.charge(action['grid_kw']*hours, action['import_price'])
    return ceiling


def execution_actions(windows, slots, max_charge, max_discharge, *, refill_floor=None, closing_kwh=0.):
    actions = []
    # Index the overlapping slots once per replay, retaining input order for
    # unsorted forecasts. A full horizon scan per window starves later plans.
    slots = list(slots)
    begins = [s['start'] for s in slots]
    ends = [s['end'] for s in slots]
    ordered = begins == sorted(begins) and ends == sorted(ends)
    for window in windows:
        # Standby does not establish a sale or a completed discharge phase.
        # Reconciliation still observes any corresponding drop in SOC.
        if window.get('standby'):
            continue
        left = datetime.fromisoformat(window['start'])
        right = datetime.fromisoformat(window['end'])
        overlaps = slots[bisect_right(ends, left):bisect_left(begins, right)] if ordered else slots
        for slot in overlaps:
            start = max(left, slot['start'])
            end = min(right, slot['end'])
            if end <= start:
                continue
            mode = window['mode']
            net = float(slot['net_solar_kwh'])/float(slot['hours'])
            solar = min(max_charge, max(0., net)) if mode.startswith('laden') else 0.
            grid = max_charge-solar if mode == 'laden_van_net' else 0.
            home = min(max_discharge, max(0., -net))
            power = max_discharge if mode == 'ontladen_naar_net' else home
            sale = ((home*slot['import_price']+(power-home)*slot['export_price'])/power) if power else 0.
            actions.append(dict(start=start.isoformat(), end=end.isoformat(), mode=mode,
                solar_kw=solar, grid_kw=grid, power=power, sale_price=sale,
                import_price=slot['import_price'], export_price=slot['export_price']))
            if mode == 'ontladen' and refill_floor is not None:
                actions[-1]['refill_floor'] = refill_floor
                if closing_kwh:
                    actions[-1]['closing_kwh'] = closing_kwh
    return sorted(actions, key=lambda a: a['start'])