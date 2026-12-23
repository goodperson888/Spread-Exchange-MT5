import copy
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import _test_runtime
from server import TradingRuntime
from market_push import QuoteEvents
from trading_config import pair_key
from trading_store import Store
from test_trading_engine import config


class ChartHistoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.store=Store(Path(self.tmp.name)/'test.sqlite3');self.addCleanup(self.store.close)
        self.c=config();self.key=pair_key(self.c);self.at=int(time.time()*1000)-10000

    def sample(self, key, at, entry=1):
        self.store.sample(dict(key=key,time_ms=at,entry=entry,exit=entry+.1,valid=True))

    def test_wait_status_and_short_coalesced_wait_survive_read_only_history_reload(self):
        gap=dict(key=self.key,time_ms=self.at+10,kind='quote_wait',valid=False,
                 quote_health=dict(stage='waiting_exchange',issues=['A_STALE'],refresh_in_flight=True))
        self.sample(self.key,self.at)
        self.store.sample(gap)
        self.store.sample(dict(key=self.key,time_ms=self.at+100,entry=2,exit=2.1,valid=True,
                               gap_before=dict(gap,time_ms=self.at+90)))
        rows=self.store.read_samples(self.key,self.at-1)
        self.assertEqual(len(rows),3)
        self.assertEqual(rows[1]['kind'],'quote_wait');self.assertNotIn('entry',rows[1])
        self.assertEqual(rows[2]['gap_before']['time_ms'],self.at+90)
        self.assertEqual(rows[2]['entry'],2)

    def test_large_expired_history_is_deleted_in_bounded_batches(self):
        old=self.at-40*86400000
        count=self.store.CLEANUP_BATCH+10
        with self.store.db:
            for table in ('quotes','pair_quotes','quote_minutes'):
                self.store.db.executemany(f'INSERT INTO {table} VALUES (?,?,?)',
                    [(old+i,self.key,'{}') for i in range(count)])
        self.store.sample(dict(key=self.key,time_ms=self.at,entry=1,exit=2),cleanup=False)
        for table in ('quotes','pair_quotes','quote_minutes'):
            self.assertEqual(self.store.db.execute(f'SELECT count(*) FROM {table} WHERE time<?',(old+count,)).fetchone()[0],count)
        self.sample(self.key,self.at+1)
        for table in ('quotes','pair_quotes','quote_minutes'):
            self.assertEqual(self.store.db.execute(f'SELECT count(*) FROM {table} WHERE time<?',(old+count,)).fetchone()[0],10)
        self.assertLess(int(time.time()*1000)-self.store.last_cleanup,60000)
        self.assertGreater(int(time.time()*1000)-self.store.last_cleanup,58000)
        self.store.last_cleanup=0
        self.sample(self.key,self.at+2)
        for table in ('quotes','pair_quotes','quote_minutes'):
            self.assertEqual(self.store.db.execute(f'SELECT count(*) FROM {table} WHERE time<?',(old+count,)).fetchone()[0],0)
        self.assertTrue(self.store.read_samples(self.key,self.at-1))

    def test_terminal_path_change_recovers_history_but_other_accounts_never_mix(self):
        variant=copy.deepcopy(self.c);variant['mt5']['terminal_path']='C:/test/terminal64.exe'
        foreign=copy.deepcopy(self.c);foreign['mt5']['account']='OTHER'
        self.sample(pair_key(variant),self.at,2)
        self.sample(self.key,self.at+1,3)
        self.sample(pair_key(foreign),self.at+2,9)
        rows=self.store.read_samples(self.key,self.at-1)
        self.assertEqual([x['entry'] for x in rows],[2,3])

    def test_lighter_history_ignores_only_terminal_path(self):
        from test_exchange_venues import lighter_config
        c=lighter_config();c['symbol']=c['pair']['short_symbol']='PAXG'
        c['mt5'].update(adapter='native',symbol='XAUUSD',terminal_path='D:/new.exe')
        key=pair_key(c);c['mt5']['terminal_path']='C:/old.exe'
        self.sample(pair_key(c),self.at,2)
        for i,(section,field,value) in enumerate([('lighter','account_index',456),('lighter','api_key_index',7),
                                                ('mt5','account','OTHER'),('mt5','server','OTHER')]):
            other=copy.deepcopy(c);other[section][field]=value
            self.sample(pair_key(other),self.at+i+1,9)
        self.assertEqual([x['entry'] for x in self.store.read_samples(key,self.at-1)],[2])

    def test_foreign_account_in_same_bucket_cannot_displace_current_market(self):
        foreign=copy.deepcopy(self.c);foreign['mt5']['server']='OTHER'
        self.sample(self.key,self.at,2)
        self.sample(pair_key(foreign),self.at+1,9)
        rows=self.store.read_samples(self.key,self.at-86400000,limit=100)
        self.assertEqual([x['entry'] for x in rows],[2])

    def test_historical_read_has_bounded_end_and_does_not_include_recent_points(self):
        old=self.at-2*86400000
        self.sample(self.key,old,2);self.sample(self.key,self.at,3)
        rows=self.store.read_samples(self.key,old-1000,until=old+1000)
        self.assertEqual([x['entry'] for x in rows],[2])

    def test_chart_read_uses_committed_wal_snapshot_without_writer_lock(self):
        self.sample(self.key,self.at,2)
        with self.store.lock:
            self.store.db.execute('BEGIN IMMEDIATE')
            self.store.db.execute('DELETE FROM quotes')
            rows=[];errors=[]
            def read():
                try: rows.extend(self.store.read_samples(self.key,self.at-1))
                except Exception as exc: errors.append(exc)
            thread=threading.Thread(target=read);thread.start();thread.join(2)
            self.store.db.rollback()
            self.assertFalse(thread.is_alive());self.assertFalse(errors)
            self.assertEqual([x['entry'] for x in rows],[2])

    def test_week_and_month_windows_read_archives_after_raw_quotes_expire(self):
        day=86400000
        for days,value in ((29,29),(6,6),(2,2),(0,1)):
            self.store.last_cleanup=0
            self.sample(self.key,self.at-days*day,value)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM quotes').fetchone()[0],1)
        for days,expected in ((1,[1]),(7,[6,2,1]),(30,[29,6,2,1])):
            with self.subTest(days=days):
                rows=self.store.read_samples(self.key,self.at-days*day)
                self.assertEqual([x['entry'] for x in rows],expected)
                self.assertTrue(all(x['sample_interval_ms']>=60000 for x in rows if x['entry']>1))
                self.assertTrue(all(x['sample_interval_ms']>=1 for x in rows))

    def test_chart_detail_prefers_uncoalesced_tail_without_replaying_progress_or_other_pairs(self):
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.config=self.c
        r.store=self.store;r.quote_events=QuoteEvents()
        self.sample(self.key,self.at,1);self.sample(self.key,self.at+100,99)
        for dt,extra in [(100,dict(entry=2,exit=3)),(101,dict(entry=17,exit=18)),
                         (102,dict(kind='execution_progress')),(103,dict(key='other',entry=42,exit=43)),
                         (104,dict(kind='quote_wait',valid=False)),(105,dict(entry=3,exit=4))]:
            r.quote_events.publish(dict({'time_ms':self.at+dt,'key':self.key,'binance':{'bid':23}},**extra))
        result=r.chart_detail(self.at,self.at+104)
        self.assertEqual(result['key'],self.key)
        rows=result['samples']
        self.assertEqual([x.get('entry') for x in rows],[1,2,17,None])
        self.assertEqual(rows[-1]['kind'],'quote_wait')
        self.assertFalse(any('binance' in x for x in rows))
        with patch.object(self.store,'read_samples',side_effect=AssertionError('unexpected disk read')):
            self.assertEqual([x['entry'] for x in r.chart_detail(self.at+100,self.at+101)['samples']],[2,17])

    def test_runtime_does_not_hold_execution_lock_during_chart_database_read(self):
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.config=self.c
        entered=threading.Event();release=threading.Event();r.store=Mock()
        def read(*args):entered.set();release.wait(2);return []
        r.store.read_samples.side_effect=read
        worker=threading.Thread(target=lambda:r.chart(self.at));worker.start()
        try:
            self.assertTrue(entered.wait(1))
            acquired=r.lock.acquire(blocking=False)
            if acquired:r.lock.release()
            self.assertTrue(acquired)
        finally:release.set();worker.join(1)
        r.store.samples.assert_not_called()


if __name__=='__main__':unittest.main()
