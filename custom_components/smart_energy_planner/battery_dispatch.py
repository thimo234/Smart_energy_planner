"""Finite horizon battery dispatch. Revalidate outstanding reserve purchases on every pass."""
from datetime import datetime
from math import isfinite, sqrt

OFF, HOME, SUN, GRID = 'accu_uit', 'ontladen', 'laden_met_zonne_energie', 'laden_van_net'
EXPORT = 'ontladen_naar_net'
DRAW = (HOME, EXPORT)
ETA = sqrt(.90)  # 90% round trip, symmetric conversion losses
START_COST = .01  # euro per new command; avoid fragmenting equivalent sessions
# A separate grid session must earn this much; a lone top-up of a few minutes does not.
GRID_START_COST = .05
# Join neighbouring charge sessions up to this average price difference (euro/kWh).
JOIN_PRICE = .015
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
            value += GRID_START_COST if mode == GRID else START_COST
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


def _charge_sessions(rows, steps):
    """Uninterrupted charging as (first, last); a partial slot ends its session."""
    found = []
    joined = False
    for i, (mode, delta) in enumerate(steps):
        if mode not in (SUN, GRID):
            joined = False
            continue
        if joined:
            found[-1][1] = i
        else:
            found.append([i, i])
        joined = any(m == mode and delta >= d - 1e-9 for m, d, _ in rows[i][3])
    return found


def _join_charges(rows, steps, continuing, delay):
    """Make one session of neighbours when the moved energy costs at most JOIN_PRICE more.

    The total stays equal and nothing is discharged in between, so the
    inventory after the last session is unchanged. A running charge never waits.
    """
    def charge(i):
        return next(((m, d, rate) for m, d, rate in rows[i][3] if m in (SUN, GRID)), None)

    joined = True
    while joined:
        joined = False
        sessions = _charge_sessions(rows, steps)
        for (first, end), (begin, last) in zip(sessions, sessions[1:]):
            if any(steps[i][0] != OFF for i in range(end + 1, begin)):
                continue
            span = range(first, last + 1)
            total = sum(steps[i][1] for i in span)
            cost = sum(steps[i][1] * charge(i)[2] for i in span if steps[i][0] != OFF)
            fixed = not delay or first == 0 and continuing in (SUN, GRID)
            best = None
            for start in (first,) if fixed else range(first, begin + 1):
                left = total
                candidate = {i: (OFF, 0.) for i in span}
                extra = -cost
                for i in range(start, last + 1):
                    option = charge(i)
                    if option is None or left <= 1e-8:
                        break
                    mode, change, rate = option
                    used = min(left, change)
                    candidate[i] = mode, used
                    extra += used * rate
                    left -= used
                if left > 1e-8:
                    continue
                moved = sum(max(0., candidate[i][1] - steps[i][1]) for i in span)
                if extra <= moved * JOIN_PRICE / ETA + 1e-10 and (best is None or extra < best[0] - 1e-10):
                    best = extra, candidate
            if best:
                for i, step in best[1].items():
                    steps[i] = step
                joined = True
                break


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
    # The current peak may span different tariffs. Its end depends on the
    # cost of the particular refill, not on equality with the first price.
    prefix_price = receipt['peak'] if receipt else rows[0][2]
    energy = stock
    homes = []
    for i, (_, _, price, options) in enumerate(rows):
        mode, delta = steps[i]
        draw = next((-d for m, d, _ in options if m == HOME), 0.)
        if not draw or mode not in (HOME, OFF):
            break
        if not homes:
            prefix_price = min(prefix_price, price)
        energy += delta
        if energy <= floor + 1e-8 and draw + delta > 1e-8:
            homes.append((i, draw, -delta))
        elif mode == OFF:
            break
    if not homes:
        return floor
    # Find consecutive spare intervals with the same source and unit cost.
    blocks = []
    for i in range(homes[0][0] + 1, len(rows)):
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
    best = None
    for source, rate, slots in blocks:
        first = slots[0][0]
        cutoff = rows[first][0] - STOP_GUARD
        # rate already includes conversion losses and the required margin.
        left = min(energy - minimum, sum(d for _, d in slots))
        available = []
        for i, draw, used in homes:
            start, end, price, _ = rows[i]
            if left <= 1e-8 or start >= cutoff or min(prefix_price, price) * ETA < rate - 1e-10:
                break
            spare = min(left, draw * min(1., (cutoff-start)/(end-start)) - used)
            if spare <= 1e-8:
                break
            available.append((i, spare))
            left -= spare
        # A marginal tail can lower the receipt price enough to fail the
        # start-cost check. Retry shorter contiguous peaks only in that case.
        while available:
            candidate = steps.copy()
            peak = prefix_price
            amount = gain = 0.
            for i, spare in available:
                candidate[i] = HOME, steps[i][1] - spare
                peak = min(peak, rows[i][2])
                amount += spare
                gain += spare * (rows[i][2] * ETA - rate)
            left = amount
            for i, spare in slots:
                if spare <= 1e-9:
                    continue
                used = min(left, spare)
                candidate[i] = source, steps[i][1] + used
                left -= used
                if left < 1e-9:
                    break
            starts = max(prior_starts, _starts(rows, candidate, continuing) - baseline_starts)
            gain -= starts * START_COST
            if receipt:
                # The baseline already contains the measured refill. Recheck the
                # whole growing pair, counting overlapping starts only once.
                starts = max(receipt['starts'], starts + refill_starts)
            total = amount + max(0., floor - stock)
            if total * (peak * ETA - rate) < starts * START_COST - 1e-10:
                available.pop()
                continue
            if gain >= -1e-10 and (best is None or gain > best[0]):
                best = gain, amount, candidate, slots, source, rate, peak, starts
            break
    if best is None:
        return floor
    _, amount, candidate, slots, source, rate, peak, starts = best
    steps[:] = candidate
    limit = max(minimum, energy - amount)
    reserve.update(floor=floor, amount=floor-limit, mode=source, rate=rate, peak=peak, starts=starts,
                   start=receipt['start'] if receipt else rows[slots[0][0]][0],
                   end=receipt['end'] if receipt else rows[slots[-1][0]][1])
    return limit


def _preview_reserve(rows, steps, stock, floor, minimum, continuing):
    """Show the reserve release expected in the next discharge window.

    Preview only: the caller keeps its normal floor, so every command budget
    is unchanged. The release itself is decided when that window is running.
    """
    first = next((i for i, (mode, _) in enumerate(steps) if mode in DRAW), 0)
    if not first or steps[first][0] != HOME or any(mode == EXPORT for mode, _ in steps):
        return
    energy = stock + sum(delta for _, delta in steps[:first])
    later = steps[first:]
    expected = {}
    _pair_reserve(rows[first:], later, energy, floor, minimum, OFF, None, expected, 0)
    if expected:
        steps[first:] = later
        _join_charges(rows, steps, continuing, delay=False)


def _solar_sale(rows, steps, slots, tables, stock, capacity, floor, discharge, continuing,
                seconds_left, stock_buffer):
    """Try one export window before the next solar surplus. Replan on each report.

    Compare against serving the same household demand. The ordinary optimizer
    must refill the extra draw naturally from solar, reaching the same full
    battery before leaving the surplus block. Never rely on a grid purchase.
    """
    first = next((i for i in range(len(rows)) if slots[i]['net_kw'] > 0), None)
    if not first or rows[first][0] - rows[0][0] > 18 * 3600:
        return
    energy = stock
    solar_ready = rows[first][0]
    candidates = []
    for i, (start, end, _, _) in enumerate(rows[:first]):
        mode, delta = steps[i]
        # Do not displace home use or count energy bought before sunrise.
        needed = -slots[i]['net_kw'] * (end - start) / 3600 / ETA
        if mode not in (OFF, HOME) or abs(needed + delta) > 1e-8:
            return
        energy += delta
        if mode == HOME:
            solar_ready = max(solar_ready, end + STOP_GUARD)
        price = slots[i].get('export_price_floor')
        if (type(price) not in (int, float) or not isfinite(price) or price <= 0
                or slots[i].get('export_price') is None or not isfinite(slots[i]['export_price'])
                or price > slots[i]['export_price'] + 1e-9
                or end + STOP_GUARD > rows[first][0] or end - start > 960
                or (i == 0 and end - start > seconds_left)):
            continue
        draw = discharge * (end - start) / 3600 / ETA
        if draw > needed + 1e-8:
            candidates.append((i, draw, draw - needed, price))
    if not candidates:
        return
    # EXPORT already stops in time, but the following HOME may run until
    # sunrise. Clip only the sale trial, leaving the ordinary plan intact.
    sale_rows = rows.copy()
    pause = None
    block = []
    for i in range(first, len(rows)):
        if slots[i]['net_kw'] <= 0:
            break
        sun = next((o for o in rows[i][3] if o[0] == SUN), None)
        # A blended tariff does not price a partial solar refill reliably.
        if (not sun or not isfinite(slots[i]['export_price_floor'])
                or abs(slots[i]['export_price_floor'] - slots[i]['export_price']) > 1e-9):
            return
        start, end, price, _ = rows[i]
        if end <= solar_ready:
            sale_rows[i] = start, end, price, []
        elif start < solar_ready:
            pause = i, (start, solar_ready, price, [])
            usable = sun[1] * (end - solar_ready) / (end - start)
            sale_rows[i] = solar_ready, end, price, [(SUN, usable, sun[2])]
        block.append((i, sun[2]))
    if abs(energy + sum(steps[i][1] for i, _ in block) - capacity) > 1e-8:
        return
    base_starts = _starts(rows, steps, continuing)
    best_gain, best = 0., None
    for index, draw, extra, price in candidates:
        level = energy - extra
        # All pre-solar HOME demand must fit even at the lowest plausible stock.
        if level < floor + stock_buffer - 1e-8:
            continue
        trial = steps.copy()
        trial[index] = (EXPORT, -draw)
        previous = OFF
        cost = 0.
        added = []
        for i, rate in block:
            _, mode, target, fraction = _choice(level, capacity, floor, sale_rows[i][3],
                                                 tables[-1-i], previous)
            delta = target - level
            # The solar rate includes foregone export, losses and the user's
            # minimum margin. Never count the existing charge as replacement.
            change = delta - steps[i][1]
            cost += change * rate
            if change > 0:
                added.append((rate, change))
            trial[i] = mode, delta
            previous = mode if fraction >= 1.-1e-9 else OFF
            level = target
        if abs(level - capacity) > 1e-8:
            continue
        # A shifted baseline charge must not subsidize an unprofitable sale.
        # Also price just the extra energy at the most expensive added rates.
        remaining, marginal = extra, 0.
        for rate, amount in sorted(added, reverse=True):
            used = min(remaining, amount)
            marginal += used * rate
            remaining -= used
        gain = extra * ETA * price - max(cost, marginal)
        option = (EXPORT, -draw, price * ETA)
        sale_rows[index][3].append(option)
        starts = _starts(sale_rows, trial, continuing)
        sale_rows[index][3].pop()
        gain -= max(0, starts - base_starts) * START_COST
        if gain > best_gain + 1e-9:
            best_gain, best = gain, (index, option, trial)
    if best:
        index, option, trial = best
        rows[:] = sale_rows
        steps[:] = trial
        rows[index][3].append(option)
        if pause:
            i, idle = pause
            rows.insert(i, idle)
            steps.insert(i, (OFF, 0.))


def dispatch(slots, now, stock, capacity, floor, charge, discharge, margin, *,
             continuing=OFF, reference=None, sample_at=None, soc_step=None, dc_limits=None,
             exposure=(0., 0.), last_direction=(OFF, 0.), minimum=None, receipt=None, reserve=None,
             solar_export=False):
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
    if solar_export:
        slots = [s for s in slots if s['end'].timestamp() > now.timestamp()]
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
    # An outstanding reserve refill may move forward, never past its deadline.
    _join_charges(rows, steps, continuing, delay=not (receipt or reserve))
    uncertainty = capacity * abs(1.0 if soc_step is None else soc_step) / 100
    if (solar_export and not stale and dc_limits and not reserve and not receipt
            and discharge > 0 and measured > floor and isfinite(uncertainty)):
        unconfirmed = max(age, exposure[1] * 3600 / draw_kw)
        seconds_left = min(1800 - age, (measured - floor - uncertainty) * 3600 / draw_kw
                           - unconfirmed - STOP_GUARD)
        if seconds_left > 1:
            _solar_sale(rows, steps, slots, tables, measured, capacity, floor, discharge,
                        continuing, seconds_left, uncertainty + unconfirmed * draw_kw / 3600)
    # An idle battery reports no new level, so an old reading still gets a preview.
    if flexible and not receipt and not reserve and measured >= floor:
        _preview_reserve(rows, steps, measured, floor, minimum, continuing)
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
        budget = available if mode in DRAW else room
        # A reversal needs a new measurement and a stop interval. A forecast
        # across a price boundary must not switch direction autonomously.
        if direction != OFF and (direction in DRAW) != (mode in DRAW):
            budget = 0.
        # Export is never authorized ahead of time; a new report must confirm it.
        if direction == EXPORT or (mode == EXPORT and start != now.timestamp()):
            budget = 0.
        if mode == OFF or deadline - start <= 1:
            budget = 0.
        # The budget already reserves the final stop tail. Between releases
        # count only the part of the preceding tail not covered by the next run.
        if previous_end is not None:
            budget -= min(STOP_GUARD, max(0., start - previous_end))
        elif last != OFF and (last in DRAW) == (mode in DRAW):
            # Settlement already includes any part of the old tail before now.
            budget -= max(0., min(start, stopped + STOP_GUARD) - now.timestamp())
        seconds = max(0., min(end - start, deadline - start, budget))
        command['execute_until'] = iso(start + seconds)
        if seconds > 0:
            direction = mode
            previous_end = start + seconds
            if mode in DRAW:
                available = budget - seconds
            else:
                room = budget - seconds
    if 1800 - age <= 1 and not any(
        w['mode'] != OFF and w['execute_until'] != w['start'] for w in commands
    ):
        return commands, 'waiting_for_battery_soc'
    return commands, 'forecast_cost'
