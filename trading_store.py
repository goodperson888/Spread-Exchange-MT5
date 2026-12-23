"""Durable order intents and state. Never store credentials in the journal."""
import json
import shutil
import sqlite3
import threading
import time
from pathlib import Path


def storage_error_message(exc):
    if (getattr(exc, 'sqlite_errorcode', None) == getattr(sqlite3, 'SQLITE_FULL', 13) or
            'database or disk is full' in str(exc).lower()):
        return ('交易数据写入失败：数据所在磁盘空间不足或数据库容量受限。新开仓无法安全启动；'
                '请释放该磁盘空间，或退出程序后迁移整个数据目录。不要删除数据库及 -wal 文件。')
    return str(exc)


def storage_snapshot(path):
    """On-demand diagnostics only; never called by the execution hot path."""
    path=Path(path)
    result={}
    try:
        usage=shutil.disk_usage(path.parent)
        result.update(disk_total_bytes=usage.total,disk_free_bytes=usage.free)
    except OSError:
        result['disk_usage_unavailable']=True
    for label,suffix in (('database_bytes',''),('wal_bytes','-wal'),('shm_bytes','-shm')):
        try: result[label]=Path(str(path)+suffix).stat().st_size
        except FileNotFoundError: result[label]=0
        except OSError: result[label.replace('_bytes','_unavailable')]=True
    return result


def same_chart_market(left, right):
    """A changed terminal path does not change this account's quote history."""
    if left == right: return True
    a,b=str(left).split('|'),str(right).split('|')
    if len(a)==len(b)==12 and a[0]==b[0]=='lighter':
        # Lighter prefixes the standard exchange key with venue/account/API slot.
        # Ignore only the executable path, never either account or the server.
        return a[:7]+a[8:]==b[:7]+b[8:]
    if len(a)==len(b)==10 and a[0]==b[0]=='mt5_mt5':
        return a[:3]+a[4:]==b[:3]+b[4:]
    return len(a)==len(b)==9 and a[:4]+a[5:]==b[:4]+b[5:]


class Store:
    CLEANUP_BATCH = 512
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.lock = threading.RLock()
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, time INTEGER, kind TEXT, data TEXT);
            CREATE TABLE IF NOT EXISTS quotes (time INTEGER PRIMARY KEY, symbol TEXT, data TEXT);
            CREATE TABLE IF NOT EXISTS pair_quotes (
                time INTEGER, symbol TEXT, data TEXT, PRIMARY KEY(time, symbol)
            );
            CREATE TABLE IF NOT EXISTS quote_minutes (
                time INTEGER, symbol TEXT, data TEXT, PRIMARY KEY(time, symbol)
            );
            CREATE INDEX IF NOT EXISTS quote_symbol_time ON quotes(symbol, time);
            CREATE INDEX IF NOT EXISTS pair_quote_symbol_time ON pair_quotes(symbol, time);
        ''')
        self.last_cleanup = 0

    def load(self):
        with self.lock:
            row = self.db.execute('SELECT value FROM state WHERE id=1').fetchone()
            return json.loads(row[0]) if row else None

    def commit(self, state, kind, data=None):
        with self.lock, self.db:
            self.db.execute('INSERT OR REPLACE INTO state VALUES (1,?)', (json.dumps(state, allow_nan=False),))
            self.db.execute('INSERT INTO events(time,kind,data) VALUES (?,?,?)',
                            (int(time.time()*1000), kind, json.dumps(data or {}, allow_nan=False)))

    def commit_many(self, state, events):
        """One durable transaction for related intents and their audit events."""
        with self.lock, self.db:
            self.db.execute('INSERT OR REPLACE INTO state VALUES (1,?)', (json.dumps(state, allow_nan=False),))
            self.db.executemany('INSERT INTO events(time,kind,data) VALUES (?,?,?)',
                [(int(time.time()*1000),kind,json.dumps(data or {},allow_nan=False)) for kind,data in events])

    def sample(self, quote, *, cleanup=True):
        # Process-local clocks cannot be interpreted after a restart. Copy
        # only for history; the strategy retains its original timing markers.
        quote={key:value for key,value in quote.items()
               if key not in ('_published_monotonic','_published_perf_counter')}
        for leg in ('binance','mt5'):
            value=quote.get(leg)
            if isinstance(value,dict) and '_push_received_perf_counter' in value:
                quote[leg]={key:item for key,item in value.items() if key!='_push_received_perf_counter'}
        encoded=json.dumps(quote,allow_nan=False)
        with self.lock, self.db:
            # The timestamp is the sample identity. A duplicate timestamp must
            # not mutate an already-rendered historical point.
            table = 'pair_quotes' if str(quote['key']).startswith('mt5_edge|') else 'quotes'
            self.db.execute(f'INSERT OR IGNORE INTO {table} VALUES (?,?,?)',
                            (quote['time_ms'], quote['key'], encoded))
            bucket = quote['time_ms'] - quote['time_ms'] % 60000
            # Archive points are immutable. High-frequency rows remain in
            # `quotes` for the recent window; never rewrite a prior minute.
            self.db.execute('INSERT OR IGNORE INTO quote_minutes VALUES (?,?,?)',
                            (bucket, quote['key'], encoded))
            now = int(time.time()*1000)
            if cleanup and now - self.last_cleanup >= 60000:
                # A reconnect after several idle days can leave millions of old
                # samples. Bound each transaction so history retention cannot
                # turn the first quote into one enormous deletion/WAL write.
                pending = False
                for history, age in (('quotes',86400000), ('pair_quotes',86400000),
                                     ('quote_minutes',30*86400000)):
                    deleted = self.db.execute(f'''DELETE FROM {history} WHERE rowid IN (
                        SELECT rowid FROM {history} WHERE time < ? ORDER BY time LIMIT ?
                    )''', (now-age,self.CLEANUP_BATCH)).rowcount
                    pending = pending or deleted == self.CLEANUP_BATCH
                # Catch up in small transactions, at most once per second.
                self.last_cleanup = now - 59000 if pending else now

    def _bucketed(self, db, table, keys, start, end, limit):
        if end <= start or limit <= 0:
            return []
        keys=list(dict.fromkeys(str(x) for x in (keys if isinstance(keys, (list, tuple, set)) else [keys]) if x))
        if not keys:
            return []
        bucket=max(1,(end-start+limit-1)//limit)
        marks=','.join('?' for _ in keys)
        return db.execute(f'''
            SELECT data FROM {table}
            WHERE symbol IN ({marks}) AND time>=? AND time<? AND time IN (
                SELECT MAX(time) FROM {table}
                WHERE symbol IN ({marks}) AND time>=? AND time<?
                GROUP BY CAST((time-?)/? AS INTEGER)
            ) ORDER BY time
        ''',(*keys,start,end,*keys,start,end,start,bucket)).fetchall()

    def _history_keys(self, db, key):
        """Never let another broker/account crowd this chart out of its buckets."""
        key=str(key or '')
        if not key:
            return []
        if key.startswith(('mt5_edge|','index:','manual:')):
            return [key]
        parts=key.split('|')
        if len(parts)<3 or not parts[2]:
            return [key]
        if len(parts)==12 and parts[0]=='lighter':symbol=parts[5]
        elif len(parts)==10 and parts[0]=='mt5_mt5':symbol=parts[6]
        else:symbol=parts[2]
        pattern=f'%|{symbol}|%'
        rows=db.execute('''
            SELECT DISTINCT symbol FROM quote_minutes WHERE symbol=? OR symbol LIKE ?
            UNION
            SELECT DISTINCT symbol FROM quotes WHERE symbol=? OR symbol LIKE ?
        ''',(key,pattern,key,pattern)).fetchall()
        return list(dict.fromkeys([key]+[str(row[0]) for row in rows if same_chart_market(key,str(row[0]))]))

    def samples(self, key, since=0, limit=20000, until=None):
        with self.lock:
            return self._samples(self.db,key,since,limit,until)

    def read_samples(self, key, since=0, limit=20000, until=None):
        # A chart reload must not take the order-intent writer's lock.
        db=sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True,timeout=1)
        try:
            db.execute('BEGIN')
            return self._samples(db,key,since,limit,until)
        finally:
            db.close()

    def _samples(self, db, key, since, limit, until):
        now=int(time.time()*1000); end=min(now+1,int(until)+1) if until is not None else now+1
        cutoff=now-86400000; limit=min(20000,max(100,int(limit)))
        if since>=end: return []
        keys=self._history_keys(db,key)
        old_end=min(end,cutoff); new_start=max(since,cutoff)
        old_duration=max(0,old_end-since); new_duration=max(0,end-new_start)
        total=max(1,old_duration+new_duration)
        old_limit=int(limit*old_duration/total) if old_duration else 0
        def display_samples(table,start,stop,budget,minimum_interval):
            interval=max(minimum_interval,(stop-start+max(1,budget)-1)//max(1,budget))
            for row in self._bucketed(db,table,keys,start,stop,budget):
                sample=json.loads(row[0])
                # Display sampling cadence, not quote age or an execution
                # timestamp. Sparse archives must not look like disconnections
                # merely because recent ticks have a much shorter interval.
                sample['sample_interval_ms']=interval
                yield sample
        samples=list(display_samples('quote_minutes',since-since%60000,old_end,old_limit,60000))
        table='pair_quotes' if str(key).startswith('mt5_edge|') else 'quotes'
        samples+=list(display_samples(table,new_start,end,limit-old_limit,1))
        return sorted((row for row in samples if since<=row.get('time_ms',0)<end),key=lambda row:row.get('time_ms',0))

    def events(self, limit=100):
        with self.lock:
            return [dict(id=r[0], time=r[1], kind=r[2], data=json.loads(r[3])) for r in self.db.execute(
                'SELECT id,time,kind,data FROM events ORDER BY id DESC LIMIT ?', (limit,))]

    def close(self):
        with self.lock:
            self.db.close()
