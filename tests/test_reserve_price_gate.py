"""Tariff coverage, recorder recovery and local calendar boundaries."""
import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from test_support import install_package_stub

install_package_stub()
from custom_components.smart_energy_planner.price_helpers import (
    complete_daily_import_price, historical_import_price,
)


class TariffHistoryTest(unittest.TestCase):
    now = datetime(2026, 12, 4, 16, tzinfo=ZoneInfo("Europe/Amsterdam"))

    @staticmethod
    def tariffs(day, prices, minutes=15):
        start = day.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(UTC)
        step = timedelta(minutes=minutes)
        return {'raw_today': [dict(start=(start + i*step).isoformat(),
                                   end=(start + (i+1)*step).isoformat(), value=price)
                              for i, price in enumerate(prices)]}

    def test_timestamped_tariffs_require_exact_coverage(self):
        raw = self.tariffs(self.now, [.75]*96)['raw_today']
        self.assertAlmostEqual(complete_daily_import_price({'raw_today': raw}, self.now), .75)
        self.assertIsNone(complete_daily_import_price({'raw_today': raw[:30] + raw[31:]}, self.now))
        self.assertIsNone(complete_daily_import_price({'raw_today': raw + raw[:1]}, self.now))

    def test_daily_tariff_overflow_fails_closed(self):
        for prices in ([10**400] + [.75]*95, [1e308]*96, [1e305]*96):
            with self.subTest(price=prices[0]):
                self.assertIsNone(complete_daily_import_price(self.tariffs(self.now, prices), self.now))

    def test_calendar_week_excludes_today_and_rejects_missing_or_stale_days(self):
        states = [SimpleNamespace(last_updated=day, attributes=self.tariffs(day, [.40 + .01*i]*96))
                  for i in range(8) for day in [self.now-timedelta(days=i)]]
        self.assertAlmostEqual(historical_import_price(states, self.now), .44)
        self.assertIsNone(historical_import_price(states[:-1], self.now))
        missing = states[-1].last_updated
        for stale in ({'today': [.35]*96}, self.tariffs(missing-timedelta(days=1), [.35]*96)):
            self.assertIsNone(historical_import_price(
                [*states[:-1], SimpleNamespace(last_updated=missing, attributes=stale)], self.now))

    def test_recorder_can_supply_a_full_week_without_raw_attributes(self):
        from custom_components.smart_energy_planner.price_helpers import (
            quarter_hour_state_matches_tariff,
        )

        start = (self.now.replace(hour=0) - timedelta(days=7)).astimezone(UTC)
        step = timedelta(minutes=15)
        timestamps = [start + i * step for i in range(7 * 96)]
        samples = [SimpleNamespace(last_updated=t + timedelta(seconds=1),
                                   state='0.45', attributes={}) for t in timestamps]
        # A subsequent update shortly after the boundary supersedes a transient one.
        first = SimpleNamespace(last_updated=start + timedelta(seconds=3),
                                state='0.50', attributes={})
        late = SimpleNamespace(last_updated=start + timedelta(seconds=11),
                               state='0.99', attributes={})
        self.assertAlmostEqual(historical_import_price([late, first, *samples], self.now,
                                                       from_quarter_states=True),
                               .45 + .05 / len(samples))
        self.assertIsNone(historical_import_price(samples, self.now))
        self.assertIsNone(historical_import_price(samples[1:], self.now, from_quarter_states=True))
        self.assertIsNone(historical_import_price(samples[:-1] + [SimpleNamespace(
            last_updated=timestamps[-1], state='unavailable', attributes={})], self.now,
            from_quarter_states=True))
        for value in (10**400, '1e308'):
            with self.subTest(fallback_value=value):
                overflow = [SimpleNamespace(last_updated=s.last_updated, state=value, attributes={})
                            for s in samples]
                self.assertIsNone(historical_import_price(overflow, self.now, from_quarter_states=True))
        attributes = self.tariffs(self.now, [.75]*96)
        self.assertTrue(quarter_hour_state_matches_tariff(attributes, self.now, '0.75'))
        self.assertFalse(quarter_hour_state_matches_tariff(attributes, self.now, '75'))
        self.assertFalse(quarter_hour_state_matches_tariff(attributes, self.now, 'unavailable'))
        self.assertFalse(quarter_hour_state_matches_tariff(attributes, self.now, 10**400))
        self.assertFalse(quarter_hour_state_matches_tariff(
            self.tariffs(self.now, [.75]*24, 60), self.now, '0.75'))

    def test_repeated_fall_back_hour_is_weighted_by_elapsed_time(self):
        now = datetime(2026, 10, 25, 16, tzinfo=self.now.tzinfo)
        prices = [1.]*25
        prices[3] = 2.
        self.assertAlmostEqual(complete_daily_import_price(self.tariffs(now, prices, 60), now), 26/25)
        self.assertIsNone(complete_daily_import_price(self.tariffs(now, prices[:24], 60), now))

    def test_recorder_query_includes_exact_oldest_midnight(self):
        from test_battery_energy_accounting import coordinator
        from custom_components.smart_energy_planner import coordinator as module

        c = coordinator()
        c.hass = object()
        end = self.now.replace(hour=0).astimezone(UTC)
        start = end - timedelta(days=7)
        samples = [SimpleNamespace(last_updated=start + i * timedelta(minutes=15),
                                   state='0.45', attributes={}) for i in range(-1, 7 * 96)]

        def recorder_history(hass, lower, upper, entities, **kwargs):
            self.assertFalse(kwargs['include_start_time_state'])
            return {entities[0]: [s for s in samples if lower < s.last_updated < upper]}

        async def execute(load):
            return load()

        with patch.object(module, 'get_recorder_instance', return_value=SimpleNamespace(
                async_add_executor_job=execute)), patch.object(
                    module.history, 'get_significant_states', side_effect=recorder_history, create=True):
            value = asyncio.run(c._async_reserve_week_price('sensor.price', self.now,
                                                            from_quarter_states=True))
        self.assertAlmostEqual(value, .45)
