"""Finite horizon battery dispatch. Revalidate outstanding reserve purchases on every pass."""
from datetime import datetime
from math import isfinite, sqrt

OFF, HOME, SUN, GRID = 'accu_uit', 'ontladen', 'laden_met_zonne_energie', 'laden_van_net'
ETA = sqrt(.90)  # 90% round trip, symmetric conversion losses
START_COST = .01  # euro per new command; avoid fragmenting equivalent sessions
STEPS = 96
# Observed OFF acknowledgement took up to 136s, not a physical cutoff.
# Reserve five minutes at full power both ways, including the wake path.
# This is a tested delay envelope, not a guarantee from the hardware.
STOP_GUARD = 300


def _intervals(slots, now, charge, discharge, margin):
    """Use a contiguous known prefix only. Power is AC, inventory is DC."""
    # Margin is per AC kWh delivered later. Each new DC kWh supplies ETA
    # AC kWh. Price it once at acquisition, never on existing inventory.
    acquisition_margin = margin * ETA
    cursor = now.timestamp()
    for slot in slots:
        start, end = slot['start'].timestamp(), slot['end'].timestamp()
        if end <= now.timestamp():
            continue
        if (max(start, now.timestamp()) != cursor or end <= cursor or not slot.get('price_known')
                or not slot.get('demand_known')):
            break
        price = slot.get('import_price')
        net = slot.get('net_kw')
        export = slot.get('export_price')
        if not all(v is not None and isfinite(v) for v in (price, net)):
            break
        hours = (end - cursor) / 3600
        options = []
        if net < 0 and discharge > 0:
            options.append((HOME, -min(-net, discharge) * hours / ETA, price * ETA))
        # Never assume that unpriced solar would otherwise be given away.
        if net > 0:
            if export is not None and isfinite(export) and slot.get('export_price_floor') is not None:
                options.append((SUN, min(net, charge) * hours * ETA, export / ETA + acquisition_margin))
        elif charge > 0:
            options.append((GRID, charge * hours * ETA, price / ETA + acquisition_margin))
        yield cursor, end, price, options
        cursor = end


def _choice(stock, capacity, floor, options, future, continuing):
    """Evaluate exact inventory against interpolated cost-to-go curves."""
    scale = STEPS / capacity
    best = None
    for mode, change, rate in ((OFF, 0., 0.), *options):
        delta = (min(capacity - stock, change) if change >= 0
                 else max(change, -max(0., stock - floor)))
        if mode != OFF and abs(delta) < 1e-8:
            continue
        target = stock + delta
        x = target * scale
        i = min(STEPS - 1, max(0, int(x)))
        partial = abs(delta) < abs(change) - 1e-9
        curve = future[OFF if partial else mode]
        value = delta * rate + curve[i] + (x - i) * (curve[i+1] - curve[i])
        if mode not in (OFF, continuing):
            value += START_COST
        if best is None or value < best[0] - 1e-10:
            best = value, mode, target, delta / change if change else 1.
    return best


def _valid_receipt(receipt, floor, minimum, now):
    if not isinstance(receipt, dict) or receipt.get('mode') not in (GRID, SUN):
        return False
    if not all(type(receipt.get(k)) in (int, float) and isfinite(receipt[k])
               for k in ('floor', 'start', 'end', 'rate', 'amount', 'peak')):
        return False
    if type(receipt.get('starts')) is not int or receipt['starts'] < 0:
        return False
    return (receipt['floor'] == floor and receipt['start'] < receipt['end'] > now.timestamp()
            and 0 < receipt['amount'] <= floor - minimum + 1e-8)


def _matches(receipt, row, mode, rate):
    return (receipt['start'] <= row[0] and row[1] <= receipt['end']
            and mode == receipt['mode'] and rate <= receipt['rate'] + 1e-10)


def _starts(rows, steps, previous):
    """Count actual starts, including the stop at the end of a partial slot."""
    count = 0
    for row, (mode, delta) in zip(rows, steps):
        if mode not in (OFF, previous):
            count += 1
        full = any(m == mode and abs(d - delta) <= 1e-9 for m, d, _ in row[3])
        previous = mode if full else OFF
    return count


def _pair_reserve(rows, steps, stock, floor, minimum, continuing, receipt, reserve, refill_starts):
    """Extend the current household peak, leaving the baseline inventory intact after refill.

    Steps are (mode, signed DC kWh). Only spare charge capacity counts. Never
    cross another discharge or make a second claim on an outstanding refill.
    """
    # Before a measured shortfall, replan the refill but keep the start
    # costs of the ongoing HOME pair, even while still above reserve.
    prior_starts = 0
    if receipt and stock >= floor:
        if continuing == HOME:
            prior_starts = receipt['starts']
        receipt = None
    if stock <= minimum or stock < floor - 1e-8 and (not receipt or floor-stock > receipt['amount'] + 1e-8):
        return floor
    peak = rows[0][2]
    energy = stock
    homes = []
    for i, (_, _, price, options) in enumerate(rows):
        mode, delta = steps[i]
        draw = next((-d for m, d, _ in options if m == HOME), 0.)
        if price != peak or not draw or mode not in (HOME, OFF):
            break
        energy += delta
        if energy <= floor + 1e-8 and draw + delta > 1e-8:
            homes.append((i, draw, -delta))
        elif mode == OFF:
            break
    if not homes:
        return floor
    # Find consecutive spare intervals with the same source and unit cost.
    blocks = []
    for i in range(homes[-1][0] + 1, len(rows)):
        mode, delta = steps[i]
        if mode == HOME:
            break
        for source, change, rate in rows[i][3]:
            if source not in (GRID, SUN):
                continue
            if receipt and not _matches(receipt, rows[i], source, rate):
                continue
            if not blocks or blocks[-1][:2] != (source, rate) or blocks[-1][2][-1][0] != i-1:
                blocks.append((source, rate, []))
            # Already full slots join the two spare ends of the same block.
            blocks[-1][2].append((i, max(0., change - delta)))
    if not blocks:
        return floor
    baseline_starts = _starts(rows, steps, continuing)
    if receipt:
        peak = min(peak, receipt['peak'])
    best = None
    for source, rate, slots in blocks:
        first = slots[0][0]
        cutoff = rows[first][0] - STOP_GUARD
        available = []
        for i, draw, used in homes:
            start, end = rows[i][:2]
            spare = draw * min(1., (cutoff-start)/(end-start)) - used
            if spare > 1e-8:
                available.append((i, spare))
        amount = min(energy - minimum, sum(d for _, d in available), sum(d for _, d in slots))
        if amount <= 1e-8:
            continue
        candidate = steps.copy()
        for mode, direction, parts in ((HOME, -1, available), (source, 1, slots)):
            left = amount
            for i, spare in parts:
                if spare <= 1e-9:
                    continue
                used = min(left, spare)
                candidate[i] = mode, steps[i][1] + direction * used
                left -= used
                if left < 1e-9:
                    break
        starts = max(prior_starts, _starts(rows, candidate, continuing) - baseline_starts)
        gain = amount * (peak * ETA - rate) - starts * START_COST
        if receipt:
            # The baseline already contains the measured refill. Recheck the
            # whole growing pair, counting overlapping starts only once.
            starts = max(receipt['starts'], starts + refill_starts)
            total = floor - stock + amount
            if total * (peak * ETA - rate) < starts * START_COST - 1e-10:
                continue
        if gain >= -1e-10 and (best is None or gain > best[0]):
            best = gain, amount, candidate, slots, source, rate, starts
    if best is None:
        return floor
    _, amount, candidate, slots, source, rate, starts = best
    steps[:] = candidate
    limit = max(minimum, energy - amount)
    reserve.update(floor=floor, amount=floor-limit, mode=source, rate=rate, peak=peak, starts=starts,
                   start=receipt['start'] if receipt else rows[slots[0][0]][0],
                   end=receipt['end'] if receipt else rows[slots[-1][0]][1])
    return limit


def dispatch(slots, now, stock, capacity, floor, charge, discharge, margin, *,
             continuing=OFF, reference=None, sample_at=None, soc_step=None, dc_limits=None,
             exposure=(0., 0.), last_direction=(OFF, 0.), minimum=None, receipt=None, reserve=None):
    """Minimize incremental energy cost plus acquisition margin and switch cost.

    Terminal energy retains replacement value at the cheapest known tariff.
    Grid purchases just to inflate closing inventory therefore cannot win.
    The grid is only used for valuation, never for physical command budgets.
    """
    if (not all(v is not None and isfinite(v) for v in (stock, capacity, floor, charge, discharge, margin))
            or not 0 <= stock <= capacity or not 0 <= floor <= capacity
            or min(capacity, charge) <= 0 or isinstance(discharge, bool) or discharge < 0):
        return [], 'invalid_battery_inputs'
    # Economic rates are forecasts, not guaranteed maximum battery-side power.
    fill_kw, draw_kw = charge, discharge / ETA
    if dc_limits is not None:
        if (not isinstance(dc_limits, tuple) or len(dc_limits) != 2 or not all(
                type(v) in (float, int) and isfinite(v) and v > 0 for v in dc_limits)):
            return [], 'invalid_battery_inputs'
        fill_kw, draw_kw = max(fill_kw, dc_limits[0]), max(draw_kw, dc_limits[1])
    rows = list(_intervals(slots, now, charge, discharge, max(0., margin)))
    if not rows:
        return [], 'missing_price_or_demand'
    cheapest = min(row[2] for row in rows)
    if reference is not None and isfinite(reference):
        cheapest = min(reference, cheapest)
    replacement = max(0., cheapest) / ETA
    levels = [capacity * i / STEPS for i in range(STEPS + 1)]
    terminal = [-energy * replacement for energy in levels]
    modes = OFF, HOME, SUN, GRID
    future = dict.fromkeys(modes, terminal)
    tables = []
    for _, _, _, options in reversed(rows):
        tables.append(future)
        costs = [_choice(e, capacity, floor, options, future, OFF)[0] for e in levels]
        previous = dict.fromkeys(modes, costs)
        for mode, *_ in options:
            previous[mode] = [_choice(e, capacity, floor, options, future, mode)[0] for e in levels]
        future = previous

    def iso(ts):
        return datetime.fromtimestamp(ts, tz=now.tzinfo).isoformat()

    measured = stock
    age = None if sample_at is None else now.timestamp() - sample_at.timestamp()
    stale = age is None or not 0 <= age < 1800
    # Stale readings may propose an outstanding purchase for the standby
    # guard, never a new reserve discharge or an executable release here.
    flexible = (reserve is not None and dc_limits is not None
                and minimum is not None and 0 <= minimum < floor)
    if not flexible or not _valid_receipt(receipt, floor, minimum, now):
        receipt = None
    due = max(0., min(receipt['amount'], floor - stock)) if receipt else 0.

    def plan_steps(due):
        stock = measured
        steps = []
        previous_mode = continuing
        refill_starts = 0
        savings = 0.
        for row, future in zip(rows, reversed(tables)):
            options = row[3]
            initial = stock
            _, mode, stock, fraction = _choice(stock, capacity, floor, options, future, previous_mode)
            if due > 1e-8:
                for source, change, rate in options:
                    if source in (SUN, GRID) and _matches(receipt, row, source, rate):
                        # Only the measured addition needs a purchase. Accumulate
                        # its value across slots, not a start per slot or refresh.
                        amount = min(due, change)
                        if stock - initial < amount - 1e-9:
                            if source not in (mode, previous_mode):
                                refill_starts += 1
                            savings += (amount - (stock-initial)) * (receipt['peak'] * ETA - rate)
                            mode = source
                            stock = initial + amount
                            fraction = amount / change
                        break
                due = max(0., due - (stock-initial))
            steps.append((mode, stock-initial))
            previous_mode = mode if fraction >= 1.-1e-9 else OFF
        return steps, due, refill_starts, savings

    steps, due, refill_starts, savings = plan_steps(due)
    if flexible and not stale and due <= 1e-8:
        floor = _pair_reserve(rows, steps, measured, floor, minimum, continuing, receipt, reserve,
                              refill_starts)
    # A growing peak can still fund the whole pair. Otherwise a standalone
    # refill must cover its starts on the actual shortfall, not the forecast.
    if refill_starts and not reserve and savings < max(receipt['starts'], refill_starts) * START_COST - 1e-10:
        steps, *_ = plan_steps(0.)
    commands = []
    for (start, end, price, options), (mode, delta) in zip(rows, steps):
        fraction = min(1., delta/next(d for m, d, _ in options if m == mode)) if mode != OFF else 1.

        stop = start + (end - start) * fraction
        if iso(start) != iso(stop):
            command = dict(start=iso(start), end=iso(stop), mode=mode, price=price)
            if mode in (SUN, GRID):
                command.update(charge_kwh=round(delta/ETA, 6),
                               usable_hours=round((stop-start)/3600, 6))
            commands.append(command)
        if iso(stop) != iso(end):
            commands.append(dict(start=iso(stop), end=iso(end), mode=OFF, price=price))
    # A report grants one bounded budget, even across a restart. Deduct
    # worst-case unobserved operation since the measurement, in both directions.
    if stale or dc_limits is None:
        # Forecast rates cannot bound depletion during a delayed stop. Preserve
        # the economic preview, but never authorize a command on those alone.
        for command in commands:
            command['execute_until'] = command['start']
        return commands, 'waiting_for_battery_soc' if stale else 'battery_preview_only'
    # Provisional one-point margin when the sensor omits its precision.
    uncertainty = capacity * abs(1.0 if soc_step is None else soc_step) / 100
    # Age and settled exposure cover the same elapsed time. The ledger can
    # exceed the age estimate after a reduction in the configured power bound.
    filled, drawn = exposure
    available = ((measured - floor - uncertainty) * 3600 / draw_kw
                 - max(age, drawn * 3600 / draw_kw) - STOP_GUARD)
    room = ((capacity - measured - uncertainty) * 3600 / fill_kw
            - max(age, filled * 3600 / fill_kw) - STOP_GUARD)
    # Allow one minute for refresh jitter; never outlive the source freshness limit.
    deadline = now.timestamp() + min(960, 1800 - age)
    # Apply the same energy and expiry limits regardless of prior operation.
    direction = OFF
    previous_end = None
    last, stopped = last_direction
    for command in commands:
        start = datetime.fromisoformat(command['start']).timestamp()
        end = datetime.fromisoformat(command['end']).timestamp()
        mode = command['mode']
        budget = available if mode == HOME else room
        # A reversal needs a new measurement and a stop interval. A forecast
        # across a price boundary must not switch direction autonomously.
        if direction != OFF and (direction == HOME) != (mode == HOME):
            budget = 0.
        if mode == OFF or deadline - start <= 1:
            budget = 0.
        # The budget already reserves the final stop tail. Between releases
        # count only the part of the preceding tail not covered by the next run.
        if previous_end is not None:
            budget -= min(STOP_GUARD, max(0., start - previous_end))
        elif last != OFF and (last == HOME) == (mode == HOME):
            # Settlement already includes any part of the old tail before now.
            budget -= max(0., min(start, stopped + STOP_GUARD) - now.timestamp())
        seconds = max(0., min(end - start, deadline - start, budget))
        command['execute_until'] = iso(start + seconds)
        if seconds > 0:
            direction = mode
            previous_end = start + seconds
            if mode == HOME:
                available = budget - seconds
            else:
                room = budget - seconds
    if 1800 - age <= 1 and not any(
        w['mode'] != OFF and w['execute_until'] != w['start'] for w in commands
    ):
        return commands, 'waiting_for_battery_soc'
    return commands, 'forecast_cost'
