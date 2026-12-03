"""Run: python -m unittest discover -s tests -p test_redis_lifecycle.py"""
import json
from pathlib import Path
import runpy
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        redis = types.ModuleType('redis')
        redis.RedisError = type('RedisError', (Exception,), {})
        redis.ConnectionError = type('ConnectionError', (redis.RedisError,), {})
        with patch.dict(sys.modules, redis=redis, psutil=types.ModuleType('psutil')):
            self.ns = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                        'lytools_HPC/redis_service.py'))
        self.g = self.ns['_start_watcher'].__globals__
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / 'redis.json'
        self.g['config_path'] = lambda: self.path

    def test_detached_watcher(self):
        info = {'expires_at': 220}
        with patch('subprocess.Popen') as launch:
            self.ns['_start_watcher'](info)
        saved = json.loads(self.path.read_text())
        self.assertNotIn('expires_at', saved)
        self.assertEqual(launch.call_args.args[0][-2:], ['--watch', saved['lifecycle_token']])
        self.assertTrue(launch.call_args.kwargs['start_new_session'])

    def test_manual_stop_saves(self):
        self.path.write_text('{}')
        client = Mock()
        self.g['connect'] = lambda info: client
        self.assertTrue(self.ns['stop_redis']())
        client.shutdown.assert_called_once_with(save=True)
        client.close.assert_called_once()
        self.assertFalse(self.path.exists())
        self.assertFalse(self.ns['stop_redis']())

    def test_idle_shutdown_after_activity_and_busy_queue(self):
        self.path.write_text(json.dumps({'lifecycle_token': 'a'}))
        shutdown = Mock(return_value=True)
        client = Mock()
        self.g.update(
            _shutdown=shutdown,
            connect=Mock(return_value=client),
            _slurm_is_idle=Mock(side_effect=[True, True, False, True, True, True, True]),
        )
        client.info.side_effect = [
            {'cmdstat_info': {'calls': index}, 'cmdstat_get': {'calls': reads}}
            for index, reads in enumerate([0, 1, 1, 1, 1, 1])
        ]
        with patch('time.monotonic', side_effect=[0, 3600, 3700, 7299, 7300]), \
                patch('time.sleep') as sleep:
            self.ns['_watch_lifetime']('a')
        self.assertEqual(sleep.call_count, 5)
        shutdown.assert_called_once()
        client.close.assert_called_once()

    def test_superseded_watcher_cannot_stop_service(self):
        self.path.write_text(json.dumps({'lifecycle_token': 'new', 'expires_at': 0}))
        shutdown = Mock()
        self.g['_shutdown'] = shutdown
        self.ns['_watch_lifetime']('old')
        shutdown.assert_not_called()

    def test_invalid_timeout(self):
        for value in (0, -1, float('inf'), float('nan'), True):
            with self.assertRaises(ValueError):
                self.ns['ensure_redis'](value)


if __name__ == '__main__':
    unittest.main()
