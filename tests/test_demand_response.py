"""Switching is learned from measured residual load, not inferred from tariffs."""
from datetime import timedelta
from types import SimpleNamespace
import unittest

from test_demand_forecast import fixtures, build_demand_forecast
from custom_components.smart_energy_planner.demand_response import (
    past_days, planned_days, adjust, select_sensors,
)


def mask(start, length=4):
    return [int(start <= q < start+length) for q in range(96)]


def sample():
    now, history, prices, devices = fixtures()
    switches = {'cheap': {}, 'expensive': {}}
    diff = 0
    for i, row in enumerate(history['house']):
        day = row.last_updated.date()
        row.state = str(float(row.state) + diff)
        cheap, peak = (2, 18) if i//24 % 2 else (6, 20)
        switches['cheap'][day] = mask(cheap*4)
        switches['expensive'][day] = mask(peak*4)
        diff += .16 * (int(i%24 == cheap) - int(i%24 == peak))
    switches['cheap'][now.date()] = mask(37)
    switches['expensive'][now.date()] = mask(60)
    return now, history, prices, devices, switches


def mixed_response():
    """Two replay days: a strong peak gain masks a worse cheap-only profile."""
    now = fixtures()[0]
    profile = {now+timedelta(minutes=15*i): .08 for i in range(96)}
    days = {}
    switches = {'cheap': {}, 'expensive': {}}
    for i in range(6):
        day = now.date()-timedelta(days=6-i)
        cheap, peak = (2, 18) if i%2 else (6, 20)
        switches['cheap'][day] = mask(cheap*4)
        switches['expensive'][day] = mask(peak*4)
        days[day] = [.3]*24
        days[day][peak] -= .25
        if i < 4:
            days[day][cheap] += .1
        else:
            # Both clock hours now have load, not just the cheap one.
            days[day][2] = days[day][6] = .37
    switches['cheap'][now.date()] = mask(37)
    switches['expensive'][now.date()] = mask(60)
    return now, profile, days, switches


class Response(unittest.TestCase):
    def test_short_program_requires_repeated_starts_near_target_and_not_elapsed(self):
        from custom_components.smart_energy_planner.demand_response import _program
        now = fixtures()[0]
        d = now.date()
        days, masks = {}, {}
        for i in range(1, 10):
            at = d-timedelta(days=i)
            h = 1 if i%2 else 3
            masks[at] = mask(4*h, 20)
            days[at] = [0.] * 24
            days[at][h] = 1.
        values = [.01]*48 + [0.]*48
        masks[d] = mask(76, 20)
        self.assertEqual(_program(values, d, days, masks), values)
        masks[d] = mask(5, 20)
        self.assertEqual(_program(values, d, days, masks, 6), values)
        moved = _program(values, d, days, masks, 5)
        self.assertGreater(moved[5], values[5])
        self.assertEqual(values[:5], moved[:5])
        self.assertAlmostEqual(sum(values), sum(moved))

    def test_program_at_2330_requires_a_known_off_quarter_before_midnight(self):
        today = fixtures()[0]
        now = today.replace(hour=23, minute=30)
        midnight = today+timedelta(days=1)
        days, masks = {}, {}
        for i in range(1, 15):
            d = today.date()-timedelta(days=i)
            h = 1 if i%2 else 2
            masks[d] = mask(4*h)
            days[d] = [0.]*24
            days[d][h] = 1.
        profile = {midnight+timedelta(minutes=15*q): .125 if 4 <= q < 12 else 0.
                   for q in range(96)}
        window = dict(start=today.replace(hour=23).isoformat(),
                      end=midnight.replace(hour=3).isoformat())
        masks.update(planned_days('cheap', window, now))
        for boundary in ('on', 'unknown', 'off'):
            with self.subTest(boundary=boundary):
                if boundary == 'unknown':
                    del masks[today.date()]
                elif boundary == 'off':
                    masks[today.date()] = [0]*96
                result, info = adjust(profile, days, {'cheap': masks}, {}, now, device=True)
                if boundary == 'off':
                    self.assertEqual(info.get('model'), 'cheap_start')
                    self.assertGreater(result[midnight], 0.)
                else:
                    self.assertNotEqual(info.get('model'), 'cheap_start')

    def test_program_training_requires_a_known_off_quarter_before_midnight(self):
        from custom_components.smart_energy_planner.demand_response import _program
        target = fixtures()[0].date()
        values = [0.]*48 + [.01]*48
        days, masks = {}, {target: mask(4)}
        for i, h in enumerate((1, 1, 0), 1):
            d = target-timedelta(days=i)
            masks[d] = mask(4*h, 12)
            days[d] = [0.]*24
            days[d][h] = 1.
        # Only a genuine midnight start supplies the third example and second start hour.
        previous = min(days)-timedelta(days=1)
        self.assertIs(_program(values, target, days, masks), values)
        masks[previous] = mask(92)
        self.assertIs(_program(values, target, days, masks), values)
        masks[previous] = [0]*96
        self.assertGreater(_program(values, target, days, masks)[4], values[4])

    def test_program_follows_quarter_start_only_after_paired_gain(self):
        now, history, prices, _, signals = sample()
        del signals['expensive']
        rows = history['dish']
        counter = 100.
        for i, row in enumerate(rows):
            row.state = str(counter)
            start = 2 if i//24 % 2 else 11
            signals['cheap'][row.last_updated.date()] = mask(start*4, 20)
            counter += {0: .7, 1: .3, 2: .4}.get(i%24-start, 0.)
        signals['cheap'][now.date()] = mask(37, 20)
        metrics = {}
        def predict(switches, timing='learned'):
            return build_demand_forecast({'new': rows}, [{'entity_id': 'new', 'timing': timing}],
                total_entity=None, now=now, prices=prices, diagnostics=metrics, switches=switches)[0]
        a, b = predict({}), predict(signals)
        self.assertGreater(b[37]['estimated_kwh'], .07)
        self.assertEqual(b[36], a[36])
        self.assertAlmostEqual(sum(x['estimated_kwh'] for x in a),
                               sum(x['estimated_kwh'] for x in b), places=4)
        info = metrics['new']['price_response']
        self.assertEqual(info['model'], 'cheap_start')
        self.assertGreaterEqual(info['replay']['all']['hours'], 48)
        for legacy in ('cheap', 'fixed'):
            self.assertEqual(a, predict({}, legacy))
            self.assertEqual(b, predict(signals, legacy))
            self.assertEqual(metrics['new']['price_response'], info)
        del signals['cheap'][now.date()]
        self.assertEqual(a, predict(signals))
        self.assertIn('cheap', metrics['new']['price_response']['matched_signals'])

    def test_new_learned_meter_without_house_gets_its_own_validated_shift(self):
        now, history, prices, _, signals = sample()
        # Unrecognised name; invert the known fixed appliance contributions.
        rows = history['house']
        weekly = 0.
        for i, row in enumerate(rows):
            row.state = str(float(row.state) - sum(float(history[k][i].state)
                                                   for k in ('dish', 'pump', 'cook')) + 400 + weekly)
            if row.last_updated.weekday() == now.weekday() and row.last_updated.hour == 12:
                weekly += 1.
        metrics = {}
        def predict(switches, **legacy):
            return build_demand_forecast({'new': rows}, [{'entity_id': 'new', **legacy}],
                total_entity=None, now=now+timedelta(hours=1), prices=prices,
                diagnostics=metrics, switches=switches)[0]
        a, b = predict({}), predict(signals)
        self.assertEqual(predict(signals, timing='fixed', start_time='04:00', weekdays=[]), b)
        self.assertGreater(b[48]['estimated_kwh'], b[96+48]['estimated_kwh'] + .15)
        self.assertGreater(b[37]['estimated_kwh'], a[37]['estimated_kwh'])
        self.assertLess(b[60]['estimated_kwh'], a[60]['estimated_kwh'])
        self.assertEqual(a[:4], b[:4])
        self.assertEqual(a[96:], b[96:])
        self.assertAlmostEqual(sum(x['estimated_kwh'] for x in a),
                               sum(x['estimated_kwh'] for x in b), places=4)
        info = metrics['new']['price_response']
        self.assertEqual(info['status'], 'active')
        for band in ('cheap', 'expensive', 'all'):
            row = info['replay'][band]
            self.assertLess(row['after_mae_kwh'], row['before_mae_kwh'])

    def test_one_validated_peak_hour_cannot_license_a_worse_cheap_shift(self):
        now, profile, days, switches = mixed_response()
        switches['expensive'][now.date()-timedelta(days=2)] = [0]*96
        result, info = adjust(profile, days, switches, {}, now)
        self.assertEqual(info['status'], 'no_replay_gain')
        self.assertEqual(result, profile)
        replay = info['replay']
        self.assertEqual(replay['expensive']['hours'], 1)
        self.assertEqual(replay['cheap']['hours'], 2)
        self.assertGreater(replay['all']['after_mae_kwh'], replay['all']['before_mae_kwh'])

    def test_unfitted_peak_hour_still_vetoes_a_cheap_shift(self):
        now, profile, days, switches = mixed_response()
        first, last = sorted(days)[-2:]
        # The cheap shift takes energy away from this recorded peak hour.
        switches['expensive'] = {first: mask(8), now.date(): mask(60)}
        days[last][2], days[last][6] = .4, .3
        result, info = adjust(profile, days, switches, {}, now)
        self.assertEqual(info['status'], 'no_replay_gain')
        self.assertEqual(result, profile)
        replay = info['replay']
        for kind in ('all', 'cheap'):
            self.assertLess(replay[kind]['after_mae_kwh'], replay[kind]['before_mae_kwh'])
        peak = replay['expensive']
        self.assertEqual(peak['hours'], 1)
        self.assertGreater(peak['after_mae_kwh'], peak['before_mae_kwh'])

    def test_recorded_hours_do_not_count_as_validated_before_fit(self):
        now, profile, days, switches = mixed_response()
        # Only the second replay day has four prior peak observations.
        del switches['expensive'][min(days)]
        result, info = adjust(profile, days, switches, {}, now)
        self.assertEqual(info['status'], 'no_replay_gain')
        self.assertEqual(result, profile)
        replay = info['replay']
        self.assertEqual(replay['expensive']['hours'], 2)
        self.assertGreater(replay['all']['after_mae_kwh'], replay['all']['before_mae_kwh'])

    def test_elapsed_peak_cannot_license_a_worse_cheap_shift(self):
        now, profile, days, switches = mixed_response()
        switches['expensive'][now.date()] = mask(0)
        result, info = adjust(profile, days, switches, {}, now+timedelta(hours=1))
        self.assertEqual(info['status'], 'no_replay_gain')
        self.assertEqual(result, profile)
        row = info['replay']['all']
        self.assertGreater(row['after_mae_kwh'], row['before_mae_kwh'])

    def test_each_day_requires_gain_for_its_own_windows(self):
        now, today, days, switches = mixed_response()
        tomorrow = {t+timedelta(days=1): v for t, v in today.items()}
        switches['cheap'][now.date()+timedelta(days=1)] = mask(37)
        result, info = adjust({**today, **tomorrow}, days, switches, {}, now)
        self.assertEqual(info['status'], 'active')
        self.assertGreater(result[now+timedelta(minutes=15*37)], .08)
        self.assertLess(result[now+timedelta(minutes=15*60)], .08)
        self.assertTrue(all(result[t] == v for t, v in tomorrow.items()))

    def test_only_future_residual_moves_and_replay_is_paired(self):
        now, history, prices, devices, switches = sample()
        def run(signals, metrics):
            return build_demand_forecast(history, devices, total_entity='house',
                now=now+timedelta(hours=1), prices=prices, diagnostics=metrics, switches=signals)[1]
        metrics = {}
        before, after = run({}, {}), run(switches, metrics)
        for device in ('dish', 'pump', 'cook'):
            self.assertEqual(before[device], after[device])
        a, b = ([x['estimated_kwh'] for x in comp['remaining_home']] for comp in (before, after))
        self.assertEqual(a[:4], b[:4])
        self.assertEqual(a[96:], b[96:])
        self.assertGreater(b[37], a[37])
        self.assertGreater(b[37], b[36])
        self.assertLess(b[60], a[60])
        self.assertAlmostEqual(sum(a), sum(b), places=4)
        self.assertGreaterEqual(min(b), 0)
        for group in ('cheap', 'expensive', 'all'):
            row = metrics['remaining_home']['price_response']['replay'][group]
            self.assertGreater(row['hours'], 0)
            self.assertLess(row['after_mae_kwh'], row['before_mae_kwh'])

    def test_isolated_spike_does_not_create_a_price_response(self):
        now = fixtures()[0]
        profile = {now+timedelta(minutes=15*i): .08 for i in range(96)}
        days = {now.date()-timedelta(days=i): [.3]*24 for i in range(1, 13)}
        days[now.date()-timedelta(days=1)][2] = 2.5
        masks = {d: mask(8 if i%2 == 0 else 24) for i, d in enumerate(days)}
        masks[now.date()] = mask(37)
        result, info = adjust(profile, days, {'cheap': masks}, {}, now)
        self.assertEqual(info['status'], 'insufficient_signal')
        self.assertEqual(result, profile)

    def test_no_evidence_no_change(self):
        now, _, _, _, signals = sample()
        profile = {now+timedelta(minutes=15*i): .08 for i in range(96)}
        days = {day: [.3]*24 for day in signals['cheap'] if day < now.date()}
        self.assertEqual(adjust(profile, days, signals, {}, now)[0], profile)
        days = dict(list(days.items())[:2])
        self.assertEqual(adjust(profile, days, signals, {}, now)[0], profile)

    def test_no_data_is_not_off_and_dst_is_skipped(self):
        now = fixtures()[0]
        start = now - timedelta(days=1)
        def state(at, value):
            return SimpleNamespace(last_updated=at, state=value, attributes={})
        rows = [state(start, 'off'), state(start+timedelta(minutes=75), 'on'),
                state(start+timedelta(minutes=135), 'off')]
        self.assertEqual(past_days(rows, now), {start.date(): mask(5)})
        self.assertEqual(past_days(rows[1:], now), {})
        self.assertEqual(past_days(rows+[state(start+timedelta(hours=3), 'unavailable')], now), {})
        self.assertNotIn((now+timedelta(days=7)).date(), past_days(rows, now+timedelta(days=8)))

    def test_live_selection_uses_actual_quarter_and_ignores_ambiguity(self):
        now = fixtures()[0]
        window = dict(start=(now+timedelta(minutes=75)).isoformat(),
                      end=(now+timedelta(minutes=135)).isoformat())
        attrs = dict(window, planner_kind='price_window', price_window_type='cheapest')
        sensor = SimpleNamespace(entity_id='binary_sensor.test', attributes=attrs, state='off')
        self.assertEqual(select_sensors([sensor]), {'cheap': sensor})
        self.assertEqual(select_sensors([sensor, sensor]), {})
        self.assertEqual(planned_days('cheap', attrs, now), {now.date(): mask(5)})
        self.assertEqual(planned_days('expensive', {'planned_price_peak_windows': []}, now), {})
        self.assertEqual(planned_days('expensive', {'planned_price_peak_windows': [window]}, now),
                         {now.date(): mask(5)})
