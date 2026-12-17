import io
import os
import tempfile
import unittest
from contextlib import nullcontext, redirect_stderr
from pathlib import Path
from threading import Barrier, Lock
from unittest.mock import Mock, patch

import doris_lab


class DorisRecoveryTest(unittest.TestCase):
    def backend(self, *snapshots):
        cursor = Mock()
        cursor.description = [(key,) for key in ('AvailCapacity', 'SystemDecommissioned', 'Alive', 'TotalCapacity')]
        cursor.fetchall.side_effect = snapshots
        return cursor

    def test_backend_waits_for_disk_and_live_node(self):
        cursor = self.backend([], [('1.000 B', 'false', 'true', '0.000 ')],
                              [('5.000 GB', 'true', 'true', '8.000 GB')],
                              [('1.000 GB', 'false', 'false', '8.000 GB')],
                              [('12.500 GB', 'false', 'true', '15.000 GB')])
        with patch.object(doris_lab.time, 'sleep') as sleep:
            self.assertEqual(doris_lab.wait_for_storage(cursor), 5)
        self.assertEqual(sleep.call_count, 4)
        self.assertEqual(cursor.execute.call_count, 5)
        cursor.execute.assert_called_with('SHOW BACKENDS')

    def test_storage_timeout_or_query_error_prevents_progress(self):
        cursor = self.backend([('0.000 B', False, True, '10 GB')])
        with self.assertRaisesRegex(TimeoutError, '0.000 B'):
            doris_lab.wait_for_storage(cursor, timeout=0)
        cursor.execute.side_effect = RuntimeError('permission denied')
        with self.assertRaisesRegex(RuntimeError, 'permission denied'):
            doris_lab.wait_for_storage(cursor)
        self.assertEqual(cursor.execute.call_count, 2)

    def test_capacity_sentinel_is_not_storage(self):
        for available in ('1.000 B', '1.000 '):
            with self.assertRaises(TimeoutError):
                doris_lab.wait_for_storage(self.backend([(available, False, True, '10 GB')]), timeout=0)

    def test_cleanup_error_does_not_hide_original(self):
        with patch.object(doris_lab, 'docker', side_effect=['container', OSError('cleanup')]), \
                patch.object(doris_lab, 'ready_ports', return_value=(1, 2, 'image')), \
                redirect_stderr(io.StringIO()), patch.dict(os.environ, {'GITHUB_STEP_SUMMARY': ''}):
            with self.assertRaisesRegex(ValueError, 'schema'):
                with doris_lab.container():
                    raise ValueError('schema')

    def test_failed_worker_preserves_original_exception(self):
        arrivals = Barrier(2, timeout=2)
        lock = Lock()
        started = []

        def connect():
            with lock:
                index = len(started)
                started.append(index)
            arrivals.wait()
            if index == 1:
                raise ConnectionError('second connection failed')
            return nullcontext(self)

        with patch.object(doris_lab, 'Barrier', return_value=Barrier(2, timeout=0.3)), \
                patch.object(doris_lab, 'check_queries', return_value=[1.0] * 4):
            with self.assertRaisesRegex(ConnectionError, 'second connection failed'):
                doris_lab.concurrent_queries(connect, {}, doris_lab.DETAIL, 2)

    def cursor(self):
        return nullcontext(None)

    def test_success_still_measures_twenty_queries_per_worker(self):
        with patch.object(doris_lab, 'check_queries', return_value=[1.0, 2.0, 3.0, 4.0]) as query:
            result = doris_lab.concurrent_queries(lambda: nullcontext(self), {}, doris_lab.BITMAP, 4)
        self.assertEqual(result, dict(clients=4, queries=80, median_ms=2.5, p95_ms=4.0))
        self.assertEqual(query.call_count, 24)

    def test_stage_reports_failure_without_raw_payload_or_false_success(self):
        with tempfile.TemporaryDirectory() as folder, redirect_stderr(io.StringIO()):
            summary = Path(folder) / 'summary.md'
            with patch.dict(os.environ, {'GITHUB_STEP_SUMMARY': str(summary)}):
                with self.assertRaisesRegex(ValueError, 'private payload'):
                    with doris_lab.stage('stream_load'):
                        raise ValueError('private payload')
            text = summary.read_text()
            self.assertIn('stream_load', text)
            self.assertIn('ValueError', text)
            self.assertNotIn('private payload', text)

    def test_summary_write_failure_does_not_mask_error(self):
        with tempfile.TemporaryDirectory() as folder, redirect_stderr(io.StringIO()):
            with patch.dict(os.environ, {'GITHUB_STEP_SUMMARY': folder}):
                with self.assertRaisesRegex(RuntimeError, 'initial failure'):
                    with doris_lab.stage('detail'):
                        raise RuntimeError('initial failure')
