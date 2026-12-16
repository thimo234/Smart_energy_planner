"""Preserve morning demand and allow daytime grid fills independently of PV."""
from datetime import datetime, timedelta
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from test_battery_energy_accounting import replay_full_plan, energy_trace, coordinator


class MorningValueTest(unittest.TestCase):
    def replay(self, at='2026-11-02T04:00:00+01:00', energy=3.6, solar='actual', instance=None, profit=.1,
               strict_profitable=False):
        original = Path.read_text
        data = json.loads(original(Path(__file__).parent/'fixtures/battery_2026_11_02.json'))
        if solar != 'actual':
            for w in data['estimated_hourly_solar_forecast']:
                w['estimated_kwh'] = 0.
                if solar == 'tiny' and w['start'].startswith('2026-11-02T12:00'):
                    a,b = map(datetime.fromisoformat,(w['start'],w['end']))
                    for d in data['estimated_hourly_home_demand']:
                        c,e = map(datetime.fromisoformat,(d['start'],d['end']))
                        hours = max(0.,(min(b,e)-max(a,c)).total_seconds()/3600)
                        w['estimated_kwh'] += d['estimated_kwh']*hours/((e-c).total_seconds()/3600)
                    w['estimated_kwh'] += .001
        if strict_profitable:
            # Explicit synthetic positive control: every later household outlet
            # covers the dearest new lot plus EUR .10, not just its average.
            for w in data['upcoming_energy_price_windows']:
                if 10 <= datetime.fromisoformat(w['start']).hour < 14:
                    w['price'] = .10
            for w in data['upcoming_export_price_windows']:
                w['price'] = -.02  # This control tests household value only.
        with patch.object(Path,'read_text',lambda p,*a,**k:json.dumps(data)
                if p.name=='battery_2026_11_02.json' else original(p,*a,**k)):
            return replay_full_plan('2026_11_02',at,soc=energy*10,discharging=True,
                reserve=60,max_charge=2.5,profit=profit,isolated_cycles=True,
                snapshot_exports=True,instance=instance,external_demand=data['estimated_hourly_home_demand'])

    def test_morning_value_survives_with_sun_without_sun_and_tiny_surplus(self):
        for solar in ('actual','zero','tiny'):
            with self.subTest(solar=solar):
                now, slots, result = self.replay(solar=solar, strict_profitable=True)
                windows = result.planned_battery_mode_windows + result.estimated_battery_mode_windows
                self.assertTrue(result.planned_grid_charge_windows)
                charges = [w for w in windows if w['mode'].startswith('laden_')]
                start=min(datetime.fromisoformat(w['start']) for w in charges)
                end=max(datetime.fromisoformat(w['end']) for w in charges)
                self.assertGreaterEqual(start, now)
                self.assertLess(end, now+timedelta(days=2))
                self.assertFalse(any(w['mode']=='ontladen_naar_net' for w in windows))
                # A promised grid fill cannot unlock measured stock below
                # reserve. Only the next, estimated cycle can use the full
                # range after reaching 100% in the published commands.
                from partial_solar_assertions import assert_executable_plan
                published = result.planned_battery_mode_windows
                checked = assert_executable_plan(self, slots, published, initial=3.6,
                    reserve=6., max_charge=2.5, margin=.1)
                self.assertTrue(checked['saw_full'])
                self.assertAlmostEqual(checked['bought'], 6.4)
                self.assertAlmostEqual(checked['sold'], 4.)
                self.assertAlmostEqual(checked['energy'], 6.)
                current = energy_trace(now, slots, published, initial=3.6, max_charge=2.5)
                self.assertAlmostEqual(min(e for _, e, _ in current), 3.6, delta=.005)
                trace=energy_trace(now,slots,windows,initial=3.6,max_charge=2.5)
                self.assertAlmostEqual(min(e for _,e,_ in trace), 3.6 if solar == 'actual' else 2., delta=.005)
                self.assertLessEqual(max(e for _,e,_ in trace),10.005)
                self.assertGreater(max(e for _,e,_ in trace),6.)
                self.assertGreaterEqual(trace[-1][1],6.-.005)  # Unfinished refill retains energy.
                if solar=='zero':self.assertFalse(result.planned_solar_charge_windows)
                # Partial cycles can discharge between fills: a post-last-fill
                # average silently drops those real profitable sales. Track lots
                # chronologically, including retained reserve at acquisition cost.
                from test_battery_partial_cycle_economics import imported_margin
                ledger = imported_margin(slots, windows, initial_usable=1.6, reserve_usable=0.)
                self.assertGreater(ledger['sold'], 0.)
                self.assertGreaterEqual(ledger['margin'], .1, ledger)

    def test_captured_weighted_only_refill_is_rejected_without_spending_morning_stock(self):
        from partial_solar_assertions import assert_executable_plan

        for solar, final in (('actual', 6.), ('zero', 3.6), ('tiny', 3.664)):
            with self.subTest(solar=solar):
                # The full refill only passes a weighted average. A shorter
                # purchase covers the reserve deficit and 0.757 kWh of demand
                # that clears the margin even against the most expensive lot.
                c = coordinator()
                c._charge_session_started = False
                c._discharge_session_started = True
                now, slots, result = self.replay(solar=solar, instance=c)
                start = now.replace(hour=13, minute=30)
                end = start + timedelta(hours=3.157 / 2.5)
                self.assertEqual(c._bounded_grid_window, (start, end))
                self.assertEqual(len(result.planned_grid_charge_windows), 1)
                windows = result.planned_battery_mode_windows
                checked = assert_executable_plan(self, slots, windows, initial=3.6,
                    reserve=6., max_charge=2.5, margin=.1, bounded_grid_window=(start, end))
                self.assertFalse(checked['saw_full'])
                self.assertAlmostEqual(checked['bought'], 3.157)
                self.assertAlmostEqual(checked['sold'], .757)
                self.assertAlmostEqual(checked['energy'], 6.)
                self.assertFalse(any(w['mode'].startswith('ontladen')
                    and datetime.fromisoformat(w['start']) < end for w in windows))

                # Isolate the original full-refill alternative: removing just
                # the bounded offers must not admit a weighted-only purchase.
                with patch.object(type(c), '_partial_overnight_grid_refills', return_value=[]):
                    now, slots, result = self.replay(solar=solar)
                windows = result.planned_battery_mode_windows + result.estimated_battery_mode_windows
                self.assertFalse(result.planned_grid_charge_windows)
                self.assertFalse(any(w['mode'] == 'laden_van_net' for w in windows))
                checked = assert_executable_plan(self, slots, windows, initial=3.6,
                    reserve=6., max_charge=2.5, margin=.1, allow_estimated=True)
                if solar == 'actual':
                    self.assertGreater(checked['sold'], 0.)
                    self.assertFalse(checked['saw_full'])
                else:
                    self.assertEqual(checked['sold'], 0.)
                trace = energy_trace(now, slots, windows, initial=3.6, max_charge=2.5)
                self.assertAlmostEqual(min(e for _, e, _ in trace), 3.6, delta=.005)
                self.assertAlmostEqual(trace[-1][1], final, delta=.005)
                self.assertLessEqual(max(e for _, e, _ in trace), 10.005)

    def test_no_sun_does_not_bypass_profit(self):
        _,_,r=self.replay(solar='zero',profit=.5)
        self.assertFalse(r.planned_grid_charge_windows)
        self.assertTrue(r.battery_no_charge_reserve_active)

    def test_feedback_and_restart_preserve_morning_energy_and_complete_grid_fill(self):
        c=coordinator();c._charge_session_started=False;c._discharge_session_started=True
        now=datetime.fromisoformat('2026-11-02T04:00:00+01:00');energy=3.6
        for index in range(44):
            _,slots,r=self.replay(now.isoformat(),energy,solar='zero',instance=c,strict_profitable=True)
            if index==12:
                c.hass=SimpleNamespace(data={});c.config_entry.entry_id='morning-value'
                c._store_battery_cycle_state_snapshot(now)
                restored=coordinator();restored.hass,restored.config_entry=c.hass,c.config_entry
                with patch.object(c._restore_recent_battery_cycle_state.__globals__['dt_util'],'now',return_value=now):
                    restored._restore_recent_battery_cycle_state()
                c=restored;del c.hass
                _,slots,again=self.replay(now.isoformat(),energy,solar='zero',instance=c,strict_profitable=True)
                self.assertEqual(r.planned_battery_mode_windows,again.planned_battery_mode_windows)
            until=now+timedelta(minutes=15)
            commands=[{**w,'end':min(datetime.fromisoformat(w['end']),until).isoformat()}
                for w in r.planned_battery_mode_windows if datetime.fromisoformat(w['start'])<until]
            t=energy_trace(now,slots,commands,initial=energy,max_charge=2.5)
            self.assertTrue(t);self.assertGreaterEqual(min(e for _,e,_ in t),1.995);self.assertLessEqual(max(e for _,e,_ in t),10.005)
            energy=t[-1][1]
            if now.hour<7:self.assertGreaterEqual(energy,3.6-.005)  # Full-target refill may begin overnight.
            now=until
        self.assertGreater(energy,6.)
        self.assertLessEqual(energy,10.005)
