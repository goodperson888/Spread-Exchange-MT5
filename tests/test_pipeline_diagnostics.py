import json
import threading
import time
import unittest
from unittest.mock import patch

from pipeline_diagnostics import PhaseTrace, ObservedRLock, lock_scope


class PipelineDiagnosticsTests(unittest.TestCase):
    def test_receive_wait_processing_callback_and_live_stall_are_distinct(self):
        clock=[10.];trace=PhaseTrace()
        with patch('pipeline_diagnostics.time.perf_counter',side_effect=lambda:clock[0]):
            trace.enter('receive');clock[0]+=3
            trace.enter('decode');clock[0]+=.001
            trace.enter('book');clock[0]+=.002
            trace.enter('callback');clock[0]+=.5
            live=trace.snapshot()
            self.assertEqual(live['phase'],'callback');self.assertEqual(live['phase_age_ms'],500)
            trace.enter('receive');result=trace.snapshot()
        self.assertEqual(result['timings']['receive']['max_ms'],3000)
        self.assertEqual(result['timings']['book']['max_ms'],2)
        self.assertEqual(result['timings']['callback']['max_ms'],500)
        self.assertEqual([r['phase'] for r in result['events']],['receive','callback'])

    def test_trace_is_bounded_and_unknown_labels_cannot_export_secrets(self):
        trace=PhaseTrace()
        for _ in range(1000):trace.gap(3000)
        trace.enter('PRIVATE account or URL')
        row=trace.snapshot();self.assertEqual(len(row['events']),64)
        self.assertEqual(row['phase'],'idle');self.assertNotIn('PRIVATE',json.dumps(row,allow_nan=False))

    def test_lock_reentrancy_nonblocking_and_exception_release_preserve_semantics(self):
        lock=ObservedRLock()
        with self.assertRaises(ValueError):
            with lock_scope(lock,'connect'):
                with lock_scope(lock,'snapshot'):
                    self.assertEqual(lock.snapshot()['holder']['depth'],2)
                    self.assertEqual(lock.snapshot()['holder']['outer_operation'],'connect')
                    raise ValueError('PRIVATE')
        self.assertNotIn('holder',lock.snapshot())
        self.assertTrue(lock.acquire(False));lock.release()
        with self.assertRaises(RuntimeError):lock.release()
        self.assertNotIn('PRIVATE',json.dumps(lock.snapshot()))

    def test_contended_lock_reports_owner_waiter_and_completed_wait_without_acquiring_trade_lock(self):
        lock=ObservedRLock();entered=threading.Event();release=threading.Event();done=threading.Event()
        def holder():
            with lock_scope(lock,'reconcile'):entered.set();release.wait(2)
        def waiter():
            with lock_scope(lock,'strategy'):pass
            done.set()
        a=threading.Thread(target=holder);b=threading.Thread(target=waiter)
        a.start();self.assertTrue(entered.wait(1));b.start()
        try:
            deadline=time.monotonic()+1
            while not lock.snapshot()['waiters'] and time.monotonic()<deadline:threading.Event().wait(.001)
            row=lock.snapshot()
            self.assertEqual(row['holder']['operation'],'reconcile')
            self.assertEqual(row['waiters'][0]['operation'],'strategy')
            self.assertEqual(row['waiters'][0]['owner_at_start'],'reconcile')
            self.assertFalse(lock.acquire(False));self.assertFalse(lock.acquire(timeout=.001))
            threading.Event().wait(.11)
            self.assertFalse(done.is_set())
        finally:release.set();a.join(2);b.join(2)
        self.assertTrue(done.is_set())
        result=lock.snapshot();events=result['events']
        self.assertTrue(any(r['kind']=='hold' and r['operation']=='reconcile' for r in events))
        self.assertTrue(any(r['kind']=='wait' and r['operation']=='strategy' and r['owner_at_start']=='reconcile' for r in events))
        self.assertNotIn('holder',result);self.assertEqual(result['waiters'],[])

    def test_lock_event_history_is_bounded_and_labels_are_fixed(self):
        lock=ObservedRLock();clock=[1.]
        with patch('pipeline_diagnostics.time.perf_counter',side_effect=lambda:clock[0]):
            for _ in range(200):
                with lock_scope(lock,'PRIVATE URL'):clock[0]+=.5
        row=lock.snapshot()
        self.assertEqual(row['slow_holds'],200);self.assertEqual(len(row['events']),96)
        self.assertEqual(row['max_hold_ms'],500);self.assertNotIn('PRIVATE',json.dumps(row))
