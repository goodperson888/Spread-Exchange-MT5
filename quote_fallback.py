"""One in-flight read per source; a slow fallback never owns quote intake."""
import threading
import time
from collections import deque
from channel_evidence import failure_evidence, safe_failure


class BackgroundRead:
    def __init__(self, load, wake, name, retry_seconds=1, *, source='quote_intake'):
        self.load, self.wake, self.name = load, wake, name
        self.retry_seconds = retry_seconds
        self.lock = threading.Lock()
        self.requested = threading.Event()
        self.stopped = threading.Event()
        self.thread = None
        self.busy = False
        self.value = self.error = None
        self.completed = None
        self.started_counter = None
        self.request_ms = None
        self.requests = self.failures = 0
        self.source=source
        self.started_ms=self.completed_ms=None
        self.worker_started_ms=self.worker_queue_ms=None
        self.history=deque(maxlen=32)

    def read(self, interval, *, allowed=True):
        """Return a completed observation, scheduling at most one new read."""
        with self.lock:
            delay = max(interval, self.retry_seconds) if self.error else interval
            if (allowed and not self.stopped.is_set() and not self.busy and
                    (self.completed is None or time.monotonic()-self.completed >= delay)):
                self.busy = True
                self.started_counter = time.monotonic()
                self.started_ms=int(time.time()*1000)
                self.worker_started_ms=self.worker_queue_ms=None
                self.requests += 1
                if self.thread is None:
                    self.thread = threading.Thread(target=self._loop, name=self.name, daemon=True)
                    try:self.thread.start()
                    except Exception:
                        self.thread=None;self.busy=False
                        raise
                self.requested.set()
            return self.value, self.error

    def status(self, interval):
        """Memory-only evidence; never schedules a read or exposes exceptions."""
        with self.lock:
            now=time.monotonic()
            delay=max(interval,self.retry_seconds) if self.error else interval
            result=dict(in_flight=self.busy,requests=self.requests,failures=self.failures,
                        error_code='READ_FAILED' if self.error else 'NONE',
                        retry_ms=round(max(0,delay-(now-self.completed))*1000) if self.completed is not None else 0)
            if self.busy and self.started_counter is not None:
                result['elapsed_ms']=round(max(0,now-self.started_counter)*1000)
            if self.request_ms is not None:result['request_ms']=self.request_ms
            if self.started_ms is not None:result['started_ms']=self.started_ms
            if self.completed_ms is not None:result['completed_ms']=self.completed_ms
            if self.worker_started_ms is not None:result['worker_started_ms']=self.worker_started_ms
            if self.worker_queue_ms is not None:result['worker_queue_ms']=self.worker_queue_ms
            if self.error:
                result['failure']=failure_evidence(self.error,self.source)
                cause=safe_failure(getattr(self.error,'request_failure',None))
                if cause:result['cause']=cause
            return result

    def history_snapshot(self):
        with self.lock:return [dict(row) for row in self.history]

    def _loop(self):
        while True:
            self.requested.wait()
            self.requested.clear()
            if self.stopped.is_set(): return
            value = error = None
            with self.lock:
                self.worker_started_ms=int(time.time()*1000)
                self.worker_queue_ms=round(max(0,time.monotonic()-self.started_counter)*1000,3)
            try: value = self.load()
            except Exception as exc: error = exc
            with self.lock:
                if self.stopped.is_set(): return
                self.value, self.error = value, error
                self.completed = time.monotonic()
                self.completed_ms=int(time.time()*1000)
                self.request_ms=round(max(0,self.completed-self.started_counter)*1000)
                if error:self.failures+=1
                row=dict(started_ms=self.started_ms,worker_started_ms=self.worker_started_ms,
                         completed_ms=self.completed_ms,worker_queue_ms=self.worker_queue_ms,
                         request_ms=self.request_ms,error_code='READ_FAILED' if error else 'NONE')
                if error:
                    row['failure']=failure_evidence(error,self.source)
                    cause=safe_failure(getattr(error,'request_failure',None))
                    if cause:row['cause']=cause
                self.history.append(row)
                self.busy = False
            self.wake.set()

    def close(self):
        # An existing platform read finishes under its original timeout. Never
        # join it or publish its result into a replacement connection.
        self.stopped.set()
        self.requested.set()
