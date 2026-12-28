"""Several weather models, gradual refresh and learning per variable."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_support import install_package_stub
install_package_stub()
from custom_components.smart_energy_planner import local_solar as pv
from custom_components.smart_energy_planner import solar_source

START = datetime(2026, 5, 1, tzinfo=timezone.utc)
ROOF = dict(panels=10, wp=400, tilt=35, orientation=180)
PLACE = (52., 5.)


def response(gti, field='minutely_15', step=900, start=START, n=4):
    """gti: value per model; None makes that model unavailable."""
    data = {'time': [int(start.timestamp()) + (i+1)*step for i in range(n)]}
    for name, value in gti.items():
        for key, v in zip(pv.WEATHER, (value, 10, 40, value)):
            data[f'{key}_{name}'] = [None if value is None else v]*n
    return {field: data}


def models(*values):
    return dict(zip(pv.MODELS, values))


class CombineTest(unittest.TestCase):
    def raw(self, *values):
        rows = pv.combine([(ROOF, response(models(*values)))], PLACE)
        return next(iter(rows.values()))[0] if rows else None

    def test_one_outlying_model_does_not_move_the_forecast(self):
        self.assertAlmostEqual(self.raw(300, 310, 320, 330, 340), self.raw(300, 310, 320, 330, 1000))

    def test_missing_models_are_skipped_until_too_few_remain(self):
        self.assertAlmostEqual(self.raw(300, None, 320, None, 340), self.raw(320, 320, 320))
        self.assertIsNone(self.raw(300, None, 320))

    def test_roofs_add_up_per_model(self):
        one = response(models(300, 310, 320))
        single = pv.combine([(ROOF, one)], PLACE)
        double = pv.combine([(ROOF, one), (ROOF, one)], PLACE)
        for t in single:
            self.assertAlmostEqual(double[t][0], 2*single[t][0])


class SettleTest(unittest.TestCase):
    def test_moves_gradually_and_keeps_elapsed_quarters(self):
        now = START + timedelta(minutes=20)
        t = int(START.timestamp())
        old = {t: (1., 50, .5), t+900: (1., 50, None)}
        new = {t: (3., 80, .9), t+900: (3., 80, .9), t+1800: (3., 80, .9)}
        result = pv.settle(old, new, now)
        self.assertEqual(result[t], (1., 50, .5))
        self.assertAlmostEqual(result[t+900][0], 1 + 2*pv.REFRESH_SHARE)
        self.assertEqual(result[t+900][2], .9)
        self.assertEqual(result[t+1800], new[t+1800])
        for _ in range(12):
            result = pv.settle(result, new, now)
        self.assertAlmostEqual(result[t+900][0], 3., places=1)


class SunTest(unittest.TestCase):
    def test_position_at_solar_noon_and_night(self):
        noon = datetime(2026, 6, 21, 11, 42, tzinfo=timezone.utc).timestamp()
        elevation, azimuth = pv.sun(noon, *PLACE)
        self.assertAlmostEqual(elevation, 90-52+23.44, delta=.2)
        self.assertAlmostEqual(azimuth, 180, delta=1)
        self.assertLess(pv.sun(noon - 6*3600, *PLACE)[1], 100)
        self.assertLess(pv.sun(noon + 12*3600, *PLACE)[0], 0)

    def test_clarity_is_one_under_clear_sky_and_bounded(self):
        self.assertAlmostEqual(pv.clarity(1098*.5*2.718281828**(-.057/.5), 30), 1, places=2)
        self.assertEqual(pv.clarity(0, 30), 0)
        self.assertEqual(pv.clarity(1000, -5), 1.2)


class LearningTest(unittest.TestCase):
    def train(self, actual, days=60):
        rows = []
        for hour in range(days*24):
            t = int(START.timestamp()) - (hour+1)*3600
            elevation, azimuth = pv.sun(t+1800, *PLACE)
            if elevation > 5:
                cloud = hour*37 % 101
                rows.append((t, cloud, 1-cloud/200, 2., 2*actual(azimuth, cloud)))
        return rows

    def factor(self, actual):
        return pv._factors(self.train(actual), START, PLACE)

    def test_shade_from_one_direction_is_learned_there_only(self):
        factor = self.factor(lambda azimuth, cloud: .6 if azimuth > 220 else 1.)
        def at(hour):
            return factor(int((START+timedelta(hours=hour)).timestamp()), 50, .75, 2.)
        self.assertAlmostEqual(at(9), 1., delta=.12)
        self.assertAlmostEqual(at(16), .6, delta=.12)

    def test_cloud_error_is_learned_at_that_cloud_cover(self):
        factor = self.factor(lambda azimuth, cloud: .7 if cloud > 70 else 1.)
        t = int((START+timedelta(hours=11)).timestamp())
        self.assertAlmostEqual(factor(t, 10, .95, 2.), 1., delta=.12)
        self.assertAlmostEqual(factor(t, 95, .525, 2.), .7, delta=.12)

    def test_little_evidence_barely_moves_and_details_name_every_variable(self):
        rows = self.train(lambda azimuth, cloud: .5)[:1]
        factor = pv._factors(rows, START, PLACE)
        t = int((START+timedelta(hours=11)).timestamp())
        self.assertGreater(factor(t, 50, .75, 2.), .75)
        self.assertEqual(set(factor.details(t, 50, .75, 2.)),
                         {'algemeen', *(name for name, _ in pv.VARIABLES)})

    def test_same_day_correction_fades_and_never_reaches_tomorrow(self):
        now = START + timedelta(hours=11)
        base = self.train(lambda azimuth, cloud: 1.)
        today = [(int((START+timedelta(hours=h)).timestamp()), 50, .75, 2., .8) for h in (9, 10)]
        plain, dull = (pv._factors(rows, now, PLACE) for rows in (base, base+today))
        def ratio(hour):
            t = int((START+timedelta(hours=hour)).timestamp())
            return dull(t, 50, .75, 2.) / plain(t, 50, .75, 2.)
        self.assertLess(ratio(11), .85)
        self.assertGreater(ratio(15), ratio(11)+.05)
        self.assertGreater(ratio(35), .9)

    def test_former_single_model_only_trains_without_archive(self):
        t = int(START.timestamp())
        log = {'hour': {str(t): [2., 25, 2., None], str(t+3600): [2., 25, 2., None, .5]},
               'actual': {str(t): 1., str(t+3600): 1.}}
        now = START + timedelta(hours=3)
        self.assertEqual(len(pv._scores(log, now)[2]), 2)
        log['archive'] = {str(t-3600): [2., 25, .5, 1.], str(t+3600): [2., 25, .5, 1.9]}
        # The live row wins over an archive row for the same hour.
        self.assertEqual([(row[0]-t, row[4]) for row in pv._scores(log, now)[2]], [(3600, 1.), (-3600, 1.)])


class ArchiveTest(unittest.IsolatedAsyncioTestCase):
    def source(self, **config):
        async def job(call):
            return call()
        hass = SimpleNamespace(config=SimpleNamespace(latitude=52., longitude=5., time_zone='UTC'),
                               states=SimpleNamespace(get=lambda key: None), async_add_executor_job=job)
        source = solar_source.SolarSource(hass, dict(pv_roofs=[ROOF], **config))
        source.store = AsyncMock()
        return source

    async def test_learns_once_from_history_and_saves(self):
        source = self.source(solar_energy_sensor='sensor.pv')
        t = int(START.timestamp()) - 40*3600
        begin = datetime.fromtimestamp(t, timezone.utc)
        source._responses = AsyncMock(return_value=[
            (ROOF, response(models(300, 310, 320), 'hourly', 3600, begin, 4))])
        # The second hour has no meter data, the third an impossible step.
        produced = {t: .8, t+7200: 99., t+10800: .5}
        with patch.object(solar_source, 'async_hourly_production', AsyncMock(return_value=produced)):
            self.assertTrue(await source.learn_archive(START))
            self.assertFalse(await source.learn_archive(START + timedelta(days=1)))
        self.assertEqual(set(source.log['archive']), {str(t), str(t+10800)})
        self.assertEqual(source.log['archive'][str(t)][3], .8)
        source.store.async_save.assert_awaited_once()

    async def test_new_installation_predicts_with_archive_but_no_scored_hours(self):
        source = self.source(solar_energy_sensor='sensor.pv')
        source.fetch = AsyncMock(return_value=pv.combine(
            [(ROOF, response(models(300, 310, 320), start=START, n=96*4))], PLACE))
        await source.update(START)
        begin = START - timedelta(hours=40)
        t = int(begin.timestamp())
        source._responses = AsyncMock(return_value=[
            (ROOF, response(models(300, 310, 320), 'hourly', 3600, begin, 4))])
        with patch.object(solar_source, 'async_hourly_production', AsyncMock(return_value={t: .8})):
            self.assertTrue(await source.learn_archive(START))
        self.assertEqual((source.result['samples'], source.result['mae'], source.result['reliability']), (1, None, 0))
        self.assertLess(source.result['factor'], 1.)

    async def test_failure_keeps_the_forecast_and_retries_next_day(self):
        source = self.source(solar_energy_sensor='sensor.pv')
        source.result = result = object()
        source._responses = AsyncMock(side_effect=TimeoutError)
        read = AsyncMock(return_value={int(START.timestamp()): 1.})
        with patch.object(solar_source, 'async_hourly_production', read):
            with self.assertLogs(solar_source._LOGGER, 'WARNING'):
                self.assertFalse(await source.learn_archive(START))
            self.assertFalse(await source.learn_archive(START + timedelta(hours=1)))
            self.assertEqual(read.await_count, 1)
            with self.assertLogs(solar_source._LOGGER, 'WARNING'):
                await source.learn_archive(START + timedelta(days=1))
            self.assertEqual(read.await_count, 2)
        self.assertIs(source.result, result)
        self.assertNotIn('archive', source.log)

    async def test_day_meter_is_not_learned_from_statistics(self):
        source = self.source(solar_daily_energy_sensor='sensor.day')
        source._responses = AsyncMock()
        self.assertFalse(await source.learn_archive(START))
        source._responses.assert_not_awaited()


    async def test_past_temperatures_refresh_daily_and_survive_failure(self):
        source = self.source(solar_energy_sensor='sensor.pv')
        t = int(START.timestamp())
        source._request = AsyncMock(return_value={'hourly': {
            'time': [t-7200, t-3600, t, t+3600], 'temperature_2m': [4., None, 6., 7.]}})
        two = START - timedelta(hours=2)
        # Missing values and the current or future hours are never history.
        self.assertEqual(await source.past_temperatures(START + timedelta(minutes=20)), {two: 4.})
        self.assertEqual(await source.past_temperatures(START + timedelta(hours=1)), {two: 4., START: 6.})
        self.assertEqual(source._request.await_count, 1)
        source._request.side_effect = TimeoutError
        with self.assertLogs(solar_source._LOGGER, 'WARNING'):
            kept = await source.past_temperatures(START + timedelta(hours=25))
        self.assertEqual(kept[START], 6.)
        await source.past_temperatures(START + timedelta(hours=25, minutes=15))
        self.assertEqual(source._request.await_count, 2)


if __name__ == '__main__':
    unittest.main()
