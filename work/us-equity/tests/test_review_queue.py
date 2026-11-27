from contextlib import closing
from datetime import timedelta
import importlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

import test_model_runner


class ReviewQueueTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec('paperbot_us.review_queue'))
        self.m=importlib.import_module('paperbot_us.review_queue')
        self.fixture=test_model_runner.ModelRunnerTests();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.fixture.run_once();self.root=self.fixture.root;self.archive=self.root/'model.sqlite'
        self.now=self.fixture.now

    def append_reviews(self,count=3):
        original=next(r for r in self.fixture.records() if r['kind']=='model_review')
        reviews=[]
        latest=self.now.timestamp()
        sequence=0
        with closing(sqlite3.connect(self.archive)) as database:
            row=database.execute('SELECT seq,payload FROM observations ORDER BY seq DESC LIMIT 1').fetchone()
            if row is not None:
                sequence=row[0]
                latest=json.loads(row[1])['generated_at']
        for n in range(count):
            latest+=1
            sequence+=1
            row={**original,'identity':f'{n+1:064x}','generated_at':latest}
            reviews.append({**self.fixture.m.ObservationArchive(self.archive).append(row),'seq':sequence})
        return reviews

    def append_review_with_nonreview_between(self):
        first=self.append_reviews(1)[0]
        latest=first['generated_at']
        self.fixture.m.ObservationArchive(self.archive).append(
            dict(kind='test_nonreview',identity='9'*64,generated_at=latest+1))
        second=self.append_reviews(1)[0]
        return first,second

    def test_verified_queue_is_ordered_bounded_and_hides_prompt_contents(self):
        self.append_reviews(3)
        batch=self.m.pending_model_reviews(self.archive,after_sequence=0,limit=2)
        self.assertEqual(len(batch.reviews),2)
        self.assertLess(batch.reviews[0].sequence,batch.reviews[1].sequence)
        self.assertEqual(batch.reviews[0].action,'hold')
        self.assertIn(batch.reviews[0].symbol,('AAPL','MSFT','SPY'))
        dumped=json.dumps(dict(sequence=batch.reviews[0].sequence,identity=batch.reviews[0].identity))
        self.assertNotIn('趋势偏强',dumped)
        self.assertNotIn('messages',dumped)
        self.assertGreaterEqual(batch.head.sequence,batch.reviews[-1].sequence)
        self.assertEqual(self.m.pending_model_reviews(
            self.archive,after_sequence=batch.head.sequence,limit=8).reviews,())
        for limit in (0,33,True,1.5):
            with self.assertRaises(self.m.ReviewQueueError):
                self.m.pending_model_reviews(self.archive,after_sequence=0,limit=limit)

    def test_queued_identity_still_requires_the_full_existing_replay(self):
        batch=self.m.pending_model_reviews(self.archive,after_sequence=0,limit=8)
        reference=batch.reviews[0]
        bridge=test_replay_bridge(self)
        proof=bridge.review(self.archive,reference.identity,source_archive=self.root/'decisions.sqlite').read()
        self.assertEqual(proof['model']['sequence'],reference.sequence)
        self.assertEqual(proof['quant']['record']['symbol'],reference.symbol)

    def test_chain_corruption_truncation_and_cursor_ahead_fail_closed(self):
        self.append_reviews(2)
        head=self.m.model_review_head(self.archive)
        with closing(sqlite3.connect(self.archive)) as database:
            database.execute("UPDATE observations SET digest='broken' WHERE seq=1");database.commit()
        with self.assertRaises(self.m.ReviewQueueError):
            self.m.pending_model_reviews(self.archive,after_sequence=0)
        with self.assertRaises(self.m.ReviewQueueError):
            self.m.model_review_head(self.archive)
        self.assertGreater(head.sequence,0)
        with self.assertRaises(self.m.ReviewQueueError):
            self.m.pending_model_reviews(self.archive,after_sequence=100001)

    def test_cursor_initializes_at_head_and_never_replays_existing_history(self):
        head=self.m.model_review_head(self.archive)
        cursor=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        first=cursor.initialize(head)
        self.assertEqual(first.cursor_sequence,head.sequence)
        self.assertEqual(self.m.pending_model_reviews(self.archive,after_sequence=first.cursor_sequence).reviews,())
        self.assertEqual(cursor.initialize(head),first)

    def test_cursor_advance_is_monotonic_and_compare_and_swap_safe(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        self.append_reviews(2)
        head=self.m.model_review_head(self.archive)
        recent=self.m.pending_model_reviews(self.archive,after_sequence=cursor.cursor_sequence,limit=8).reviews
        with self.assertRaises(self.m.ReviewQueueError):
            store.advance(expected_cursor=cursor.cursor_sequence-1,review=recent[0],head=head,
                next_pending_sequence=recent[1].sequence)
        advanced=store.advance(expected_cursor=cursor.cursor_sequence,review=recent[0],head=head,
            next_pending_sequence=recent[1].sequence)
        self.assertEqual(advanced.cursor_sequence,recent[0].sequence)
        with self.assertRaises(self.m.ReviewQueueError):
            store.advance(expected_cursor=cursor.cursor_sequence,review=recent[1],head=head,
                next_pending_sequence=None)

    def test_out_of_order_consumption_never_skips_an_earlier_review(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        self.append_reviews(3)
        pending=self.m.pending_model_reviews(self.archive,after_sequence=cursor.cursor_sequence).reviews
        self.assertEqual(len(pending),3)
        # Consume the third review first, as a held-position sell would be.
        batch=self.m.pending_model_reviews(self.archive,after_sequence=cursor.cursor_sequence)
        store.advance(expected_cursor=cursor.cursor_sequence,review=pending[2],head=batch.head,
            next_pending_sequence=pending[0].sequence)
        state=store.state()
        self.assertEqual(state.cursor_sequence,cursor.cursor_sequence)
        self.assertIn((pending[2].sequence,pending[2].identity),state.consumed_reviews)
        still_pending=self.m.pending_model_reviews_after_cursor(
            self.archive,cursor=store,limit=8).reviews
        self.assertEqual([item.identity for item in still_pending],
            [pending[0].identity,pending[1].identity])

    def test_consumed_prefix_advances_and_completed_history_is_pruned(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        self.append_reviews(3)
        batch=self.m.pending_model_reviews(self.archive,after_sequence=cursor.cursor_sequence)
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,
            review=batch.reviews[0],head=batch.head,next_pending_sequence=batch.reviews[1].sequence)
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,
            review=batch.reviews[1],head=batch.head,next_pending_sequence=batch.reviews[2].sequence)
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,
            review=batch.reviews[2],head=batch.head,next_pending_sequence=None)
        self.assertEqual(cursor.cursor_sequence,batch.head.sequence)
        self.assertEqual(cursor.consumed_reviews,())

    def test_nonreview_rows_between_reviews_do_not_block_prefix_convergence(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        first,second=self.append_review_with_nonreview_between()
        self.assertGreater(second['seq'],first['seq']+1)
        batch=self.m.pending_model_reviews_after_cursor(self.archive,cursor=store,limit=8)
        self.assertEqual([item.sequence for item in batch.reviews],[first['seq'],second['seq']])
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,review=batch.reviews[0],
            head=batch.head,next_pending_sequence=batch.reviews[1].sequence)
        self.assertEqual(cursor.cursor_sequence,second['seq']-1)
        batch=self.m.pending_model_reviews_after_cursor(self.archive,cursor=store,limit=8)
        self.assertEqual([item.sequence for item in batch.reviews],[second['seq']])
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,review=batch.reviews[0],
            head=batch.head,next_pending_sequence=None)
        self.assertEqual(cursor.cursor_sequence,batch.head.sequence)
        self.assertEqual(cursor.consumed_reviews,())

    def test_later_held_exit_then_earlier_buy_converges_without_skipping(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        first=self.append_reviews(1)[0]
        latest=first['generated_at']
        self.fixture.m.ObservationArchive(self.archive).append(
            dict(kind='test_nonreview',identity='8'*64,generated_at=latest+1))
        second=self.append_reviews(1)[0]
        batch=self.m.pending_model_reviews_after_cursor(self.archive,cursor=store,limit=8)
        self.assertEqual(len(batch.reviews),2)
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,review=batch.reviews[1],
            head=batch.head,next_pending_sequence=batch.reviews[0].sequence)
        self.assertEqual(cursor.cursor_sequence,initial.sequence)
        self.assertEqual([item[0] for item in cursor.consumed_reviews],[second['seq']])
        batch=self.m.pending_model_reviews_after_cursor(self.archive,cursor=store,limit=8)
        self.assertEqual([item.sequence for item in batch.reviews],[first['seq']])
        cursor=store.advance(expected_cursor=cursor.cursor_sequence,review=batch.reviews[0],
            head=batch.head,next_pending_sequence=None)
        self.assertEqual(cursor.cursor_sequence,batch.head.sequence)
        self.assertEqual(cursor.consumed_reviews,())

    def test_head_growth_is_accepted_and_consumed_review_cannot_repeat(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        self.append_reviews(1)
        first=self.m.pending_model_reviews(self.archive,after_sequence=cursor.cursor_sequence)
        advanced=store.advance(expected_cursor=cursor.cursor_sequence,review=first.reviews[0],head=first.head,
            next_pending_sequence=None)
        self.assertGreater(advanced.observed_head.sequence,initial.sequence)
        with self.assertRaises(self.m.ReviewQueueError):
            store.advance(expected_cursor=advanced.cursor_sequence,review=first.reviews[0],head=first.head,
                next_pending_sequence=None)

    def test_existing_six_column_cursor_is_read_and_upgraded_only_when_advanced(self):
        initial=self.m.model_review_head(self.archive)
        path=self.root/'legacy-cursor.sqlite'
        updated=1.0
        body=dict(version=1,cursor_sequence=initial.sequence,head_sequence=initial.sequence,
            head_digest=initial.digest,updated_at=updated)
        digest=self.m._digest(body)
        with closing(sqlite3.connect(path)) as database:
            database.execute('CREATE TABLE state(version INTEGER,cursor_sequence INTEGER,'
                'head_sequence INTEGER,head_digest TEXT,updated_at REAL,digest TEXT)')
            database.execute('INSERT INTO state VALUES(?,?,?,?,?,?)',(1,initial.sequence,initial.sequence,
                initial.digest,updated,digest))
            database.commit()
        store=self.m.ReviewCursorStore(path)
        state=store.state()
        self.assertEqual(state.cursor_sequence,initial.sequence)
        self.assertEqual(state.consumed_reviews,())
        self.append_reviews(1)
        batch=self.m.pending_model_reviews(self.archive,after_sequence=state.cursor_sequence)
        advanced=store.advance(expected_cursor=state.cursor_sequence,review=batch.reviews[0],head=batch.head,
            next_pending_sequence=None)
        self.assertEqual(advanced.cursor_sequence,batch.reviews[0].sequence)
        with closing(sqlite3.connect(path)) as database:
            columns=tuple(row[1] for row in database.execute('PRAGMA table_info(state)'))
        self.assertEqual(columns,('version','cursor_sequence','head_sequence','head_digest','updated_at',
            'digest','consumed_reviews'))

    def test_tampered_legacy_cursor_is_not_migrated(self):
        initial=self.m.model_review_head(self.archive)
        path=self.root/'legacy-tampered.sqlite'
        updated=1.0
        body=dict(version=1,cursor_sequence=initial.sequence,head_sequence=initial.sequence,
            head_digest=initial.digest,updated_at=updated)
        with closing(sqlite3.connect(path)) as database:
            database.execute('CREATE TABLE state(version INTEGER,cursor_sequence INTEGER,'
                'head_sequence INTEGER,head_digest TEXT,updated_at REAL,digest TEXT)')
            database.execute('INSERT INTO state VALUES(?,?,?,?,?,?)',(1,initial.sequence,initial.sequence,
                initial.digest,updated,'f'*64))
            database.commit()
        store=self.m.ReviewCursorStore(path)
        with self.assertRaises(self.m.ReviewQueueError):
            store.state()
        with closing(sqlite3.connect(path)) as database:
            columns=tuple(row[1] for row in database.execute('PRAGMA table_info(state)'))
        self.assertEqual(columns,('version','cursor_sequence','head_sequence','head_digest','updated_at',
            'digest'))

    def test_legacy_cursor_migration_rolls_back_when_cas_fails(self):
        initial=self.m.model_review_head(self.archive)
        path=self.root/'legacy-rollback.sqlite'
        updated=1.0
        body=dict(version=1,cursor_sequence=initial.sequence,head_sequence=initial.sequence,
            head_digest=initial.digest,updated_at=updated)
        with closing(sqlite3.connect(path)) as database:
            database.execute('CREATE TABLE state(version INTEGER,cursor_sequence INTEGER,'
                'head_sequence INTEGER,head_digest TEXT,updated_at REAL,digest TEXT)')
            database.execute('INSERT INTO state VALUES(?,?,?,?,?,?)',(1,initial.sequence,initial.sequence,
                initial.digest,updated,self.m._digest(body)))
            database.commit()
        store=self.m.ReviewCursorStore(path)
        self.append_reviews(1)
        batch=self.m.pending_model_reviews(self.archive,after_sequence=initial.sequence)
        with self.assertRaises(self.m.ReviewQueueError):
            store.advance(expected_cursor=initial.sequence-1,review=batch.reviews[0],head=batch.head,
                next_pending_sequence=None)
        with closing(sqlite3.connect(path)) as database:
            columns=tuple(row[1] for row in database.execute('PRAGMA table_info(state)'))
        self.assertEqual(columns,('version','cursor_sequence','head_sequence','head_digest','updated_at',
            'digest'))
        self.assertEqual(store.state().cursor_sequence,initial.sequence)

    def test_cursor_detects_head_regression_prefix_change_and_row_tampering(self):
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        cursor=store.initialize(initial)
        lower=self.m.ArchivePosition(max(0,initial.sequence-1),'0'*64)
        with self.assertRaises(self.m.ReviewQueueError):
            store.read(current_head=lower)
        changed=self.m.ArchivePosition(initial.sequence,'f'*64)
        with self.assertRaises(self.m.ReviewQueueError):
            store.read(current_head=changed)
        with closing(sqlite3.connect(store.path)) as database:
            database.execute("UPDATE state SET digest='broken'");database.commit()
        with self.assertRaises(self.m.ReviewQueueError):
            store.read(current_head=initial)
        self.assertEqual(cursor.cursor_sequence,initial.sequence)

    def test_cursor_detects_a_consistently_rehashed_archive_truncation(self):
        self.append_reviews(2)
        initial=self.m.model_review_head(self.archive)
        store=self.m.ReviewCursorStore(self.root/'cursor.sqlite')
        store.initialize(initial)
        with closing(sqlite3.connect(self.archive)) as database:
            sequence,digest=database.execute(
                'SELECT seq,digest FROM observations WHERE seq<? ORDER BY seq DESC LIMIT 1',
                (initial.sequence,)).fetchone()
            database.execute('DELETE FROM observations WHERE seq>?',(sequence,))
            database.execute('UPDATE metadata SET head_seq=?,head_digest=?',(sequence,digest))
            database.commit()
        truncated=self.m.model_review_head(self.archive)
        self.assertEqual(truncated.sequence,sequence)
        with self.assertRaises(self.m.ReviewQueueError):
            store.read(current_head=truncated)


def test_replay_bridge(test):
    module=importlib.import_module('paperbot_us.replay_bridge')
    root=test.root/'release';package=root/'paperbot_us';package.mkdir(parents=True)
    import hashlib
    core=('__init__','alpaca','data','scanner','audit','runner','risk','monitor',
          'quant','research','backtest','shadow','llm','model_runner','position_watch',
          'replay_bridge')
    files={}
    for name in core:
        raw=(Path(module.__file__).parent/(name+'.py')).read_bytes()
        (package/(name+'.py')).write_bytes(raw)
        files['paperbot_us/'+name+'.py']=hashlib.sha256(raw).hexdigest()
    release=module.PinnedRelease(root,files=files,package_sha256='a'*64)
    import os
    return module.ReplayBridge(release,timezone_root=os.environ.get('PYTHONTZPATH') or None)


if __name__=='__main__':unittest.main()
