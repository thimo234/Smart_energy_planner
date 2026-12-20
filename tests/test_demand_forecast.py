"""Independent device learning, schedules, accounting and external contracts."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import unittest
from unittest.mock import patch

from test_support import install_package_stub
install_package_stub()
from custom_components.smart_energy_planner.demand_forecast import (
    build_demand_forecast, component_forecast, meter_hours, read_forecast, statistics_hours,
)
from custom_components.smart_energy_planner.price_models import PlannerWindow


def fixtures():
    now = datetime(2026, 10, 18, tzinfo=ZoneInfo('Europe/Amsterdam'))
    day = now-timedelta(days=14)
    profiles = {'dish': {11: 1, 12: .3}, 'pump': {13: 2, 14: 1, 15: .5},
                'cook': {17: 1.2, 18: .6}}
    histories = {name: [] for name in [*profiles, 'house']}
    counters = dict.fromkeys(histories, 100.)
    for i in range(14*24+1):
        at = day+timedelta(hours=i)
        for name in histories:
            histories[name].append(SimpleNamespace(state=str(counters[name]), last_updated=at,
                attributes={'unit_of_measurement': 'kWh', 'state_class': 'total'}))
        values = {name: profile.get(at.hour, 0) for name, profile in profiles.items()}
        values['house'] = sum(values.values())+.3
        for name, value in values.items():
            counters[name] += value
    prices = [PlannerWindow(now+timedelta(hours=i), now+timedelta(hours=i+1),
                            .1 if 11 <= i%24 < 16 else .4) for i in range(72)]
    devices = [dict(entity_id='dish', timing='cheap', offset_hours=0),
               dict(entity_id='pump', timing='cheap', offset_hours=2),
               dict(entity_id='cook', timing='fixed', start_time='17:30:00')]
    return now, histories, prices, devices


class DemandForecastTest(unittest.TestCase):
    def test_hourly_statistics_restore_idle_appliance_history_without_double_counting(self):
        now, histories, prices, devices = fixtures()
        statistics = {}
        for entity, states in histories.items():
            hours = meter_hours(states, now=now)
            counter=0
            rows=[dict(start=(min(hours)-timedelta(hours=1)).timestamp(),sum=counter)]
            for at,value in sorted(hours.items()):
                counter+=value
                rows.append(dict(start=at.timestamp(),sum=counter))
            statistics[entity]=rows
        sparse={e:[rows[0],rows[-1]] for e,rows in histories.items()}
        with self.assertRaisesRegex(ValueError,'insufficient_history'):
            build_demand_forecast(sparse,devices,total_entity='house',now=now,prices=prices)
        expected=build_demand_forecast(histories,devices,total_entity='house',now=now,prices=prices)
        for raw in (sparse,histories):
            actual=build_demand_forecast(raw,devices,total_entity='house',now=now,prices=prices,hourly_statistics=statistics)
            self.assertEqual(actual,expected)

    def test_statistics_gaps_corrections_and_unfinished_hours_are_not_zero(self):
        now, _, _, _=fixtures()
        start=now-timedelta(hours=8)
        rows=[dict(start=(start+timedelta(hours=h)).timestamp(),sum=v)
              for h,v in [(0,10),(1,10),(2,11),(4,15),(5,14),(6,None),(7,20),(8,21)]]
        result=statistics_hours(rows,now=now)
        self.assertEqual(result,{start+timedelta(hours=1):0,start+timedelta(hours=2):1})

    def test_sum_residual_and_scheduled_peaks(self):
        now, histories, prices, devices = fixtures()
        forecast, components, notes = build_demand_forecast(histories, devices,
            total_entity='house', now=now, prices=prices)
        self.assertEqual(len(forecast), 288)
        self.assertAlmostEqual(sum(w['estimated_kwh'] for w in forecast[:96]), 13.8, places=5)
        self.assertAlmostEqual(sum(w['estimated_kwh'] for w in components['remaining_home'][:96]), 7.2, places=5)
        for entity, hour, minute in [('dish',11,0), ('pump',13,0), ('cook',17,30)]:
            first = next(w for w in components[entity] if w['estimated_kwh'] > 0)
            start = datetime.fromisoformat(first['start'])
            self.assertEqual((start.hour,start.minute), (hour,minute))
        for i, row in enumerate(forecast):
            self.assertAlmostEqual(row['estimated_kwh'], sum(v[i]['estimated_kwh'] for v in components.values()), places=5)

    def test_partial_price_response_preserves_clock_base_and_daily_energy(self):
        now, histories, prices, _ = fixtures()
        hours = meter_hours(histories['pump'], now=now)
        # Continuous heating with a daytime peak; cheap hours move to late night.
        hours = {t: v + .4 + (.3 if t.hour == 7 else 0) for t, v in hours.items()}
        prices = [PlannerWindow(now+timedelta(hours=i), now+timedelta(hours=i+1),
                  .1 if i % 24 >= 21 else .4) for i in range(72)]
        clock, _ = component_forecast(hours, {}, now=now, prices=prices)
        mixed, notes = component_forecast(hours, dict(timing='cheap', offset_hours=2.25,
            shiftable_fraction=.25), now=now, prices=prices)
        self.assertNotEqual(clock, mixed)
        for at, value in clock.items():
            self.assertGreaterEqual(mixed[at] + 1e-12, .75*value)
        for day in range(3):
            ticks = [t for t in clock if t.astimezone(now.tzinfo).date() == (now+timedelta(days=day)).date()]
            self.assertAlmostEqual(sum(mixed[t] for t in ticks), sum(clock[t] for t in ticks))
        self.assertTrue(any('configured_price_response' in note for note in notes))

    def test_partial_price_response_zero_missing_prices_and_legacy_defaults(self):
        now, histories, prices, _ = fixtures()
        hours = meter_hours(histories['pump'], now=now)
        clock, _ = component_forecast(hours, {}, now=now, prices=prices)
        for fraction in (0, .35):
            actual, _ = component_forecast(hours, dict(timing='cheap', shiftable_fraction=fraction),
                                           now=now, prices=[])
            self.assertEqual(actual, clock)
        zero, _ = component_forecast(hours, dict(timing='cheap', shiftable_fraction=0), now=now, prices=prices)
        self.assertEqual(zero, clock)
        legacy, _ = component_forecast(hours, dict(timing='cheap', offset_hours=2), now=now, prices=prices)
        full, _ = component_forecast(hours, dict(timing='cheap', offset_hours=2, shiftable_fraction=1), now=now, prices=prices)
        self.assertEqual(legacy, full)

    def test_partial_price_response_dst_uses_unmodified_clock_fallback(self):
        from zoneinfo import ZoneInfo
        zone = ZoneInfo('Europe/Amsterdam')
        now = datetime(2026, 10, 25, tzinfo=zone)
        _, histories, _, _ = fixtures()
        hours = meter_hours(histories['pump'], now=datetime(2026, 10, 18, tzinfo=timezone.utc))
        # Shift the fixture's completed history to directly precede the DST day.
        hours = {t+timedelta(days=7): v+.2 for t, v in hours.items()}
        utc = now.astimezone(timezone.utc)
        prices = [PlannerWindow(utc+timedelta(hours=i), utc+timedelta(hours=i+1),
                               .1 if i % 24 >= 20 else .4) for i in range(75)]
        clock, _ = component_forecast(hours, {}, now=now, prices=prices)
        mixed, notes = component_forecast(hours, dict(timing='cheap', shiftable_fraction=.3),
                                         now=now, prices=prices)
        self.assertTrue(any('mixed_schedule_dst_clock_fallback' in note for note in notes))
        for at in clock:
            if at.astimezone(zone).date() == now.date():
                self.assertEqual(mixed[at], clock[at])

    def test_invalid_partial_price_response_is_rejected(self):
        now, histories, prices, _ = fixtures()
        hours = meter_hours(histories['pump'], now=now)
        for value in (-.1, 1.1, float('nan'), float('inf'), None, 'invalid'):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'invalid_shiftable_fraction'):
                component_forecast(hours, dict(timing='cheap', shiftable_fraction=value), now=now, prices=prices)

    def test_duplicate_or_overlapping_sources_rejected(self):
        now, histories, prices, devices = fixtures()
        for bad in (devices+[devices[0]], devices+[dict(entity_id='house')]):
            with self.assertRaisesRegex(ValueError, 'duplicate'):
                build_demand_forecast(histories, bad, total_entity='house', now=now, prices=prices)
        histories['house'] = histories['dish']
        forecast, components, warnings = build_demand_forecast(histories, devices, total_entity='house', now=now, prices=prices)
        self.assertEqual(set(components),{'house'})
        self.assertAlmostEqual(sum(w['estimated_kwh'] for w in forecast[:96]),1.3)
        self.assertIn('household_total_only',warnings['energy_accounting'][0])

    def test_adaptive_history_tracks_changes_but_keeps_weekly_routines(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for case in ('lower', 'higher', 'weekly'):
            with self.subTest(case=case):
                def demand(i):
                    if case == 'weekly':
                        return 2 if i % 7 == 0 else 0
                    return 2 if (i > 7) == (case == 'lower') else 1

                hours = {now-timedelta(days=i)+timedelta(hours=h): demand(i) if h == 16 else 0
                         for i in range(1, 29) for h in range(24)}
                profile, _ = component_forecast(hours, {}, now=now, prices=[])
                today = sum(v for at, v in profile.items() if at.date() == now.date())
                expected = (7*demand(1) + demand(7) + 3*demand(14))/11
                self.assertAlmostEqual(today, 2 if case == 'weekly' else expected)
                self.assertAlmostEqual(sum(profile.values()), 2 if case == 'weekly' else 3*expected)
                # Even a complete target day must not leak into tomorrow's history.
                hours.update({now+timedelta(hours=h): 100 for h in range(24)})
                self.assertEqual(component_forecast(hours, {}, now=now, prices=[])[0], profile)

    def test_completed_hours_survive_rejected_history_but_not_bad_readings_today(self):
        now = datetime(2026, 12, 20, 12, tzinfo=ZoneInfo('Europe/Amsterdam'))
        hour = timedelta(hours=1)
        times = [(now - i*hour).astimezone(timezone.utc) for i in range(1, 18*24+13)]
        for case, completed in [('clean', 12), ('old', 12), ('missing', 11), ('today', 0)]:
            with self.subTest(case=case):
                device = dict.fromkeys(times, .1)
                total = {t: .6 if t in times[:12] else 1.1 for t in times}
                if case != 'clean':
                    device[times[60]] = 1.5
                if case == 'missing':
                    del device[times[0]]
                if case == 'today':
                    device[times[0]] = 1.5
                diagnostics = {}
                with patch('custom_components.smart_energy_planner.demand_forecast.meter_hours',
                           side_effect=lambda states, now: states):
                    rows, _, warnings = build_demand_forecast(
                        {'house': total, 'device': device}, [{'entity_id': 'device'}],
                        total_entity='house', now=now, prices=[], diagnostics=diagnostics)
                if case != 'clean':
                    self.assertIn('inconsistent days excluded', warnings['energy_accounting'][0])
                metrics = diagnostics['remaining_home']
                self.assertEqual(metrics.get('intraday_completed_hours', 0), completed)
                self.assertEqual(metrics['intraday_factor'], .8 if completed else 1.)
                self.assertAlmostEqual(sum(r['estimated_kwh'] for r in rows[:48]), 13.2)
                self.assertAlmostEqual(sum(r['estimated_kwh'] for r in rows[48:96]),
                                       10.8 if completed else 13.2)
                self.assertAlmostEqual(sum(r['estimated_kwh'] for r in rows[96:192]), 26.4)

    def test_one_inconsistent_day_does_not_disable_forecast(self):
        now, histories, prices, devices=fixtures()
        expected=build_demand_forecast(histories,devices,total_entity='house',now=now,prices=prices)[0]
        # A historical meter jump makes that day inconsistent, not every day.
        for state in histories['dish'][25:]:
            state.state=str(float(state.state)+10)
        forecast, components, warnings=build_demand_forecast(histories,devices,total_entity='house',now=now,prices=prices)
        self.assertEqual(forecast,expected)
        self.assertIn('remaining_home',components)
        self.assertIn('inconsistent days excluded',warnings['energy_accounting'][0])

    def test_inconsistent_devices_do_not_allow_unknown_total_to_become_zero(self):
        now,histories,prices,devices=fixtures()
        histories['house']=histories['dish'][:25]
        with self.assertRaisesRegex(ValueError,'insufficient_history'):
            build_demand_forecast(histories,devices,total_entity='house',now=now,prices=prices)

    def test_unknown_history_does_not_mean_zero(self):
        now, histories, prices, devices = fixtures()
        histories['pump'] = []
        with self.assertRaisesRegex(ValueError, 'insufficient'):
            build_demand_forecast(histories, devices, total_entity='house', now=now, prices=prices)

    def test_missing_future_prices_use_explicit_historical_fallback(self):
        now, histories, prices, devices = fixtures()
        forecast, _, notes = build_demand_forecast(histories, devices, total_entity='house', now=now, prices=[])
        self.assertTrue(notes['pump'])
        self.assertEqual(len(forecast), 288)
        self.assertAlmostEqual(sum(w['estimated_kwh'] for w in forecast[:96]), 13.8, places=5)

    def test_recalculation_does_not_move_started_cheap_block(self):
        now, histories, prices, devices = fixtures()
        a, _, _ = build_demand_forecast(histories, devices, total_entity='house', now=now, prices=prices)
        b, _, _ = build_demand_forecast(histories, devices, total_entity='house', now=now+timedelta(hours=12), prices=prices)
        self.assertEqual(a,b)

    def test_contract_rejects_stale_gap_overlap_negative_and_nan(self):
        now, histories, prices, devices = fixtures()
        forecast, _, _ = build_demand_forecast(histories, devices, total_entity='house', now=now, prices=prices)
        attrs = dict(forecast_version=1, unit_of_measurement='kWh',
                     forecast_generated_at=now.isoformat(), estimated_hourly_home_demand=forecast)
        state = SimpleNamespace(state='13.8', attributes=attrs)
        self.assertEqual(read_forecast(state, now=now, horizon_end=now+timedelta(days=2)), forecast)
        for rows in (forecast[1:], forecast+[forecast[0]],
                     [{**forecast[0], 'estimated_kwh': -1}]+forecast[1:],
                     [{**forecast[0], 'estimated_kwh': float('nan')}]+forecast[1:]):
            state.attributes = {**attrs, 'estimated_hourly_home_demand': rows}
            with self.assertRaises(ValueError):
                read_forecast(state, now=now, horizon_end=now+timedelta(days=2))
        state.attributes = attrs
        with self.assertRaisesRegex(ValueError, 'stale'):
            read_forecast(state, now=now+timedelta(hours=3), horizon_end=now+timedelta(days=2))

        state.attributes = {**attrs, 'estimated_hourly_home_demand': [],
                            'demand_forecast_intervals': forecast}
        self.assertEqual(read_forecast(state, now=now, horizon_end=now+timedelta(days=2)), forecast)
        state.attributes = {**attrs, 'demand_forecast_intervals': []}
        with self.assertRaisesRegex(ValueError, 'incomplete_forecast'):
            read_forecast(state, now=now, horizon_end=now+timedelta(days=2))

    def test_signed_corrections_and_unit_conversion(self):
        now = datetime(2026,10,18,tzinfo=timezone.utc)
        states = [SimpleNamespace(state=v, last_updated=now+timedelta(minutes=m),
                  attributes=dict(unit_of_measurement='Wh', state_class='total'))
                  for m,v in [(0,'1000'),(15,'1300'),(30,'9000'),(30,'1200'),(60,'1500')]]
        hours = meter_hours(states, now=now+timedelta(hours=1))
        self.assertAlmostEqual(hours[now], .5)
        states[2].state = 'unavailable'
        states[3].state = 'unavailable'
        self.assertFalse(meter_hours(states, now=now+timedelta(hours=1)))

    def test_dst_horizon_has_no_gap_or_duplicate_interval(self):
        now, histories, prices, devices = fixtures()
        # Replay the same history a week later, across the 25-hour autumn day.
        later = now+timedelta(days=7)
        forecast, _, _ = build_demand_forecast(histories, [], total_entity='house', now=later, prices=[])
        self.assertEqual(len(forecast), 292)
        for a,b in zip(forecast,forecast[1:]):
            self.assertEqual(datetime.fromisoformat(a['end']),datetime.fromisoformat(b['start']))
        state=SimpleNamespace(state='13.8',attributes=dict(forecast_version=1,unit_of_measurement='kWh',
            forecast_generated_at=later.isoformat(),estimated_hourly_home_demand=forecast))
        self.assertTrue(read_forecast(state,now=later,horizon_end=later+timedelta(days=2)))

    def test_reset_counter_does_not_drop_post_reset_usage(self):
        now=datetime(2026,10,18,tzinfo=timezone.utc)
        states=[SimpleNamespace(state=v,last_updated=now+timedelta(hours=i),
                attributes=dict(unit_of_measurement='kWh',state_class='total_increasing'))
                for i,v in enumerate(['10','10.5','0.2'])]
        hours=meter_hours(states,now=now+timedelta(hours=2))
        self.assertAlmostEqual(sum(hours.values()),.7)


if __name__ == '__main__':
    unittest.main()
