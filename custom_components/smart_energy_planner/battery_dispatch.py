"""Finite horizon battery dispatch. No cycle memory, jobs or retained proposals."""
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


def dispatch(slots, now, stock, capacity, floor, charge, discharge, margin, *,
             continuing=OFF, reference=None, sample_at=None, soc_step=None, dc_limits=None,
             exposure=(0., 0.), last_direction=(OFF, 0.)):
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
    commands = []
    previous_mode = continuing
    for (start, end, price, options), future in zip(rows, reversed(tables)):
        initial = stock
        _, mode, stock, fraction = _choice(stock, capacity, floor, options, future, previous_mode)
        stop = start + (end - start) * fraction
        if iso(start) != iso(stop):
            command = dict(start=iso(start), end=iso(stop), mode=mode, price=price)
            if mode in (SUN, GRID):
                command.update(charge_kwh=round((stock-initial)/ETA, 6),
                               usable_hours=round((stop-start)/3600, 6))
            commands.append(command)
        previous_mode = mode
        if iso(stop) != iso(end):
            commands.append(dict(start=iso(stop), end=iso(end), mode=OFF, price=price))
            previous_mode = OFF
    # A report grants one bounded budget, even across a restart. Deduct
    # worst-case unobserved operation since the measurement, in both directions.
    age = None if sample_at is None else now.timestamp() - sample_at.timestamp()
    stale = age is None or not 0 <= age < 1800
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
