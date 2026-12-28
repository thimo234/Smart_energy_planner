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


def flat(now, days=1, value=.08):
    return {now+timedelta(minutes=15*i): value for i in range(96*days)}


def device(now, delay, length=1, count=14, base=.1, amount=1.2):
    """A load that starts `delay` hours after a cheap window that moves daily."""
    days, cheap = {}, {}
    for i in range(1, count+1):
        d = now.date()-timedelta(days=i)
        start = (1, 13, 4, 19)[i % 4]
        cheap[d] = mask(4*start, 20)
        days[d] = [base]*24
        for h in range(length):
            hour = start+delay+h
            if hour < 24:
                days[d][hour] += amount/length
    return days, cheap


def hour(result, now, h):
    return sum(result[now+timedelta(hours=h, minutes=15*q)] for q in range(4))


class Response(unittest.TestCase):
    def test_load_follows_the_window_start_with_its_own_delay(self):
        now = fixtures()[0]
        for delay in (0, 2):
            with self.subTest(delay=delay):
                days, cheap = device(now, delay)
                cheap[now.date()] = mask(4*9, 20)  # an hour never seen before
                result, info = adjust(flat(now), days, {'cheap': cheap}, now)
                self.assertEqual(info['status'], 'active')
                at = 9+delay
                self.assertGreater(hour(result, now, at), 5*hour(result, now, at-1))
                self.assertGreater(hour(result, now, at), 5*hour(result, now, at+1))
                self.assertEqual(max(range(6), key=info['after_cheap_start_kwh'].__getitem__), delay)
                self.assertAlmostEqual(sum(result.values()), sum(flat(now).values()))

    def test_quarter_start_is_followed(self):
        now = fixtures()[0]
        days, cheap = device(now, 0)
        cheap[now.date()] = mask(37, 20)
        result = adjust(flat(now), days, {'cheap': cheap}, now)[0]
        values = [result[now+timedelta(minutes=15*q)] for q in range(96)]
        self.assertGreater(values[37], 5*values[36])
        self.assertGreater(values[40], 5*values[41])

    def test_window_that_opened_yesterday_evening_continues_after_midnight(self):
        now = fixtures()[0]
        days, cheap = device(now, 2)
        yesterday = now.date()-timedelta(days=1)
        cheap[yesterday] = mask(4*23)
        cheap[now.date()] = mask(0, 16)
        result = adjust(flat(now), days, {'cheap': cheap}, now)[0]
        # Two hours after 23:00 is 01:00, not two hours after midnight.
        self.assertGreater(hour(result, now, 1), 3*hour(result, now, 2))

    def test_lower_use_in_the_peak_window(self):
        now = fixtures()[0]
        days, peaks = {}, {}
        for i in range(1, 15):
            d = now.date()-timedelta(days=i)
            start = 17 if i % 2 else 7
            peaks[d] = mask(4*start, 12)
            days[d] = [.2 if start <= h < start+3 else 1. for h in range(24)]
        peaks[now.date()] = mask(48, 12)
        result, info = adjust(flat(now, value=.2), days, {'expensive': peaks}, now)
        self.assertLess(info['share_left_in_expensive_window'], .35)
        self.assertLess(hour(result, now, 13), .35*hour(result, now, 11))

    def test_heating_switched_off_in_every_peak_window_leaves_almost_nothing(self):
        now = fixtures()[0]
        days, peaks = {}, {}
        for i in range(1, 9):  # as many days as the Recorder can offer at first
            d = now.date()-timedelta(days=i)
            start = 15+i % 3
            peaks[d] = mask(4*start, 20)
            days[d] = [0. if start <= h < start+5 else .3 if h < 8 else .8 for h in range(24)]
        peaks[now.date()] = mask(4*10, 20)  # hours that were never switched off before
        result, info = adjust(flat(now, value=.12), days, {'expensive': peaks}, now)
        self.assertLess(info['share_left_in_expensive_window'], .1)
        for h in range(10, 15):
            self.assertLess(hour(result, now, h), .1*hour(result, now, 9))

    def test_elapsed_quarters_and_unpublished_days_stay(self):
        midnight = fixtures()[0]
        now = midnight+timedelta(hours=11)
        days, cheap = device(midnight, 0)
        cheap[now.date()] = mask(4*9, 20)
        profile = flat(midnight, 2)
        result, info = adjust(profile, days, {'cheap': cheap}, now)
        self.assertEqual(info['days'], [now.date().isoformat()])
        for t, value in profile.items():
            if t < now or t.date() > now.date():
                self.assertEqual(result[t], value)
        # The load already ran: it is not moved into the remaining hours.
        self.assertLess(sum(v for t, v in result.items() if now <= t and t.date() == now.date()), .8*13*.32)

    def test_intraday_factor_is_kept_without_counting_twice(self):
        midnight = fixtures()[0]
        now = midnight+timedelta(hours=6)
        days, cheap = device(midnight, 0)
        cheap[now.date()] = mask(4*9, 20)
        profile = flat(midnight)
        scaled = {t: v*(1.2 if t >= now else 1.) for t, v in profile.items()}
        plain = adjust(profile, days, {'cheap': cheap}, now)[0]
        busy = adjust(scaled, days, {'cheap': cheap}, now, intraday=1.2)[0]
        for t in profile:
            self.assertAlmostEqual(busy[t], plain[t]*(1.2 if t >= now else 1.))

    def test_one_missing_signal_does_not_disable_the_other(self):
        now = fixtures()[0]
        days, cheap = device(now, 0)
        peaks = {d: mask(70, 8) for d in days}
        cheap[now.date()] = mask(4*9, 20)
        result, info = adjust(flat(now), days, {'cheap': cheap, 'expensive': peaks}, now)
        self.assertEqual(info['status'], 'active')
        self.assertGreater(hour(result, now, 9), 3*hour(result, now, 8))

    def test_no_evidence_no_change(self):
        now = fixtures()[0]
        profile = flat(now)
        days, cheap = device(now, 0, count=6)
        cheap[now.date()] = mask(37, 20)
        self.assertEqual(adjust(profile, days, {'cheap': cheap}, now)[0], profile)
        self.assertEqual(adjust(profile, days, {}, now)[0], profile)
        # A steady load has no price response.
        days, cheap = device(now, 0, amount=0.)
        cheap[now.date()] = mask(37, 20)
        for t, value in adjust(profile, days, {'cheap': cheap}, now)[0].items():
            self.assertAlmostEqual(value, profile[t])
        # A meter without energy stays at zero.
        zero = {d: [0.]*24 for d in days}
        self.assertEqual(adjust(flat(now, value=0.), zero, {'cheap': cheap}, now)[0], flat(now, value=0.))

    def test_build_applies_it_per_meter_and_keeps_the_household_sum(self):
        now, history, prices, devices, switches = sample()
        metrics = {}
        total, parts, _ = build_demand_forecast(history, devices, total_entity='house', now=now,
            prices=prices, diagnostics=metrics, switches=switches)
        for i, row in enumerate(total):
            self.assertAlmostEqual(row['estimated_kwh'], sum(p[i]['estimated_kwh'] for p in parts.values()), places=4)
        rest = [row['estimated_kwh'] for row in parts['remaining_home']]
        self.assertGreater(rest[37], rest[36])
        self.assertLess(rest[60], rest[59])
        self.assertEqual(metrics['remaining_home']['price_response']['status'], 'active')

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
