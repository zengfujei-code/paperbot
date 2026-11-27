"""Durable cursor over the append-only model-review archive.

This module discovers routing metadata only. The caller must still pass every
selected identity through ReplayBridge.review before the evidence can be used.
"""

from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from .monitor import ObservationArchive
from .replay_bridge import identity, strict_json


MAX_BATCH=32
_ZERO='0'*64
_MODEL_FIELDS={
    'kind','identity','attempt_identity','generated_at','code_sha256',
    'prompt_version','source_identity','source_sha256','historical','request',
    'receipt','request_started_at','input_current_at_review','observing_started_at',
}
_RECEIPT_FIELDS={
    'action','reason','model','fingerprint','prompt_tokens',
    'completion_tokens','total_tokens',
}


class ReviewQueueError(RuntimeError):
    pass


def _canonical(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)


def _digest(value):
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def _regular_file(path):
    path=Path(path).absolute()
    info=path.lstat()
    if (path.is_symlink() or not stat.S_ISREG(info.st_mode) or info.st_nlink!=1
            or path.resolve()!=path):
        raise ValueError('canonical single-link file required')
    return path


def _rollback_archive(path):
    """Open a canonical SQLite archive without creating WAL-side files."""
    path=_regular_file(path)
    with path.open('rb') as source:
        header=source.read(20)
    if header[:16]!=b'SQLite format 3\0' or header[18:20]!=b'\x01\x01':
        raise ValueError('rollback journal required')
    return path


def _position(sequence,digest):
    if type(sequence) is not int or not 0<=sequence<=100000:
        raise ValueError('archive position sequence')
    if not isinstance(digest,str) or not re.fullmatch('[0-9a-f]{64}',digest):
        raise ValueError('archive position digest')
    return sequence,digest


@dataclass(frozen=True)
class ArchivePosition:
    sequence: int
    digest: str

    def __post_init__(self):
        _position(self.sequence,self.digest)

    def witness(self):
        return dict(sequence=self.sequence,digest=self.digest)


@dataclass(frozen=True)
class ReviewReference:
    sequence: int
    identity: str
    action: str
    symbol: str
    generated_at: float
    bar_ends_at: float
    entry_candidate: bool
    exit_candidate: bool
    input_current_at_review: bool

    def __post_init__(self):
        _position(self.sequence,'0'*64)
        identity(self.identity)
        if self.action not in ('buy','sell','hold'):
            raise ValueError('review action')
        if not isinstance(self.symbol,str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',self.symbol):
            raise ValueError('review symbol')
        for name in ('generated_at','bar_ends_at'):
            value=getattr(self,name)
            if type(value) not in (int,float) or not math.isfinite(value) or value<=0:
                raise ValueError('review timestamp')
        for name in ('entry_candidate','exit_candidate','input_current_at_review'):
            if type(getattr(self,name)) is not bool:
                raise ValueError('review flag')


@dataclass(frozen=True)
class ReviewBatch:
    after_sequence: int
    head: ArchivePosition
    reviews: tuple
    next_sequence: int | None = None

    def __post_init__(self):
        _position(self.after_sequence,'0'*64)
        if type(self.head) is not ArchivePosition or type(self.reviews) is not tuple:
            raise ValueError('review batch contract')
        if not 0<=len(self.reviews)<=MAX_BATCH:
            raise ValueError('review batch budget')
        previous=self.after_sequence
        for review in self.reviews:
            if type(review) is not ReviewReference or review.sequence<=previous or review.sequence>self.head.sequence:
                raise ValueError('review batch order')
            previous=review.sequence
        if (self.next_sequence is not None
                and (type(self.next_sequence) is not int
                    or not previous<self.next_sequence<=self.head.sequence)):
            raise ValueError('review batch next sequence')


def _review_reference(sequence,raw,head_sequence):
    if type(sequence) is not int or not 1<=sequence<=head_sequence:
        raise ValueError('review sequence')
    record=strict_json(raw)
    if type(record) is not dict or set(record)!=_MODEL_FIELDS or record.get('kind')!='model_review':
        raise ValueError('model review schema')
    review_id=identity(record['identity'])
    generated=record['generated_at']
    if type(generated) not in (int,float) or not math.isfinite(generated) or generated<=0:
        raise ValueError('review generation time')
    if record['historical'] is not False or type(record['input_current_at_review']) is not bool:
        raise ValueError('current review required')
    request=record['request']
    if type(request) is not dict or type(request.get('messages')) is not list or len(request['messages'])!=2:
        raise ValueError('review request contract')
    user=request['messages'][1]
    if type(user) is not dict or set(user)!={'role','content'} or user['role']!='user' or not isinstance(user['content'],str):
        raise ValueError('review request message')
    if len(user['content'])>16384:
        raise ValueError('review request budget')
    source=strict_json(user['content'])
    if type(source) is not dict:
        raise ValueError('review source object')
    receipt=record['receipt']
    if type(receipt) is not dict or set(receipt)!=_RECEIPT_FIELDS:
        raise ValueError('review receipt contract')
    return ReviewReference(sequence=sequence,identity=review_id,action=receipt['action'],
        symbol=source.get('symbol'),generated_at=generated,bar_ends_at=source.get('bar_ends_at'),
        entry_candidate=source.get('entry_candidate'),exit_candidate=source.get('exit_candidate'),
        input_current_at_review=record['input_current_at_review'])


def model_review_head(path):
    """Verify the complete archive and return its exact current head."""
    try:
        archive_path=_rollback_archive(path)
        with closing(sqlite3.connect(archive_path.as_uri()+'?mode=ro',uri=True,
                timeout=10,isolation_level=None)) as database:
            database.execute('PRAGMA query_only=ON')
            database.execute('BEGIN')
            database.execute('SELECT name FROM sqlite_master LIMIT 1').fetchone()
            if database.execute('PRAGMA journal_mode').fetchone()[0]!='delete':
                raise ValueError('rollback journal required')
            _,sequence,digest=ObservationArchive(archive_path)._verify_chain(database)
            database.rollback()
        return ArchivePosition(sequence,digest)
    except Exception:
        raise ReviewQueueError('model_review_archive_unavailable') from None


def pending_model_reviews(path,*,after_sequence,limit=8):
    """Return metadata for verified-chain reviews after a durable cursor.

    The returned payload contains no prompt, reason, credential, or account
    fields. Call ReplayBridge.review with each identity before use.
    """
    if type(after_sequence) is not int or not 0<=after_sequence<=100000:
        raise ReviewQueueError('invalid_review_cursor')
    if type(limit) is not int or not 1<=limit<=MAX_BATCH:
        raise ReviewQueueError('invalid_review_batch_limit')
    try:
        archive_path=_rollback_archive(path)
        with closing(sqlite3.connect(archive_path.as_uri()+'?mode=ro',uri=True,
                timeout=10,isolation_level=None)) as database:
            database.execute('PRAGMA query_only=ON')
            database.execute('BEGIN')
            database.execute('SELECT name FROM sqlite_master LIMIT 1').fetchone()
            if database.execute('PRAGMA journal_mode').fetchone()[0]!='delete':
                raise ValueError('rollback journal required')
            _,head_sequence,head_digest=ObservationArchive(archive_path)._verify_chain(database)
            if after_sequence>head_sequence:
                raise ValueError('review cursor ahead of archive')
            rows=database.execute(
                "SELECT seq,payload FROM observations WHERE seq>? ORDER BY seq",
                (after_sequence,),
            )
            reviews=[]
            next_sequence=None
            for sequence,raw in rows:
                record=strict_json(raw)
                if record.get('kind')!='model_review':
                    continue
                reference=_review_reference(sequence,raw,head_sequence)
                if len(reviews)<limit:
                    reviews.append(reference)
                else:
                    next_sequence=reference.sequence
                    break
            reviews=tuple(reviews)
            database.rollback()
        return ReviewBatch(after_sequence,ArchivePosition(head_sequence,head_digest),reviews,next_sequence)
    except ReviewQueueError:
        raise
    except Exception:
        raise ReviewQueueError('model_review_queue_unavailable') from None


def pending_model_reviews_after_cursor(path,*,cursor,limit=8):
    """Return the earliest archived reviews not consumed by a durable cursor."""
    if type(cursor) is not ReviewCursorStore:
        raise ReviewQueueError('review_cursor_store_required')
    if type(limit) is not int or not 1<=limit<=MAX_BATCH:
        raise ReviewQueueError('invalid_review_batch_limit')
    try:
        archive_path=_rollback_archive(path)
        with closing(sqlite3.connect(archive_path.as_uri()+'?mode=ro',uri=True,
                timeout=10,isolation_level=None)) as database:
            database.execute('PRAGMA query_only=ON')
            database.execute('BEGIN')
            database.execute('SELECT name FROM sqlite_master LIMIT 1').fetchone()
            if database.execute('PRAGMA journal_mode').fetchone()[0]!='delete':
                raise ValueError('rollback journal required')
            _,head_sequence,head_digest=ObservationArchive(archive_path)._verify_chain(database)
            state=cursor.read(current_head=ArchivePosition(head_sequence,head_digest))
            rows=database.execute('SELECT seq,payload,digest FROM observations ORDER BY seq').fetchall()
            database.rollback()
        reviews=[]
        next_sequence=None
        for sequence,payload,digest in rows:
            if sequence<=state.cursor_sequence:
                continue
            record=strict_json(payload)
            if record.get('kind')!='model_review':
                continue
            reference=_review_reference(sequence,payload,head_sequence)
            if not state.is_consumed(reference):
                if len(reviews)<limit:
                    reviews.append(reference)
                else:
                    next_sequence=reference.sequence
                    break
        return ReviewBatch(state.cursor_sequence,
            ArchivePosition(head_sequence,head_digest),tuple(reviews),next_sequence)
    except ReviewQueueError:
        raise
    except Exception:
        raise ReviewQueueError('model_review_queue_unavailable') from None


def latest_model_review_identity(path):
    """Return the newest review identity under the same full-chain verification."""
    try:
        archive_path=_rollback_archive(path)
        with closing(sqlite3.connect(archive_path.as_uri()+'?mode=ro',uri=True,
                timeout=10,isolation_level=None)) as database:
            database.execute('PRAGMA query_only=ON')
            database.execute('BEGIN')
            database.execute('SELECT name FROM sqlite_master LIMIT 1').fetchone()
            if database.execute('PRAGMA journal_mode').fetchone()[0]!='delete':
                raise ValueError('rollback journal required')
            _,head_sequence,head_digest=ObservationArchive(archive_path)._verify_chain(database)
            row=database.execute(
                "SELECT seq,payload FROM observations WHERE "
                "instr(payload,? )>0 ORDER BY seq DESC LIMIT 1",
                ('"kind":"model_review"',),
            ).fetchone()
            if row is None:
                raise ValueError('model review unavailable')
            reference=_review_reference(row[0],row[1],head_sequence)
            database.rollback()
        return reference.identity,ArchivePosition(head_sequence,head_digest)
    except Exception:
        raise ReviewQueueError('model_review_archive_unavailable') from None


@dataclass(frozen=True)
class ReviewCursor:
    cursor_sequence: int
    observed_head: ArchivePosition
    updated_at: float

    def __post_init__(self):
        _position(self.cursor_sequence,'0'*64)
        if type(self.observed_head) is not ArchivePosition or self.cursor_sequence>self.observed_head.sequence:
            raise ValueError('review cursor contract')
        if type(self.updated_at) not in (int,float) or not math.isfinite(self.updated_at):
            raise ValueError('review cursor time')

    def verify_head(self,current):
        ReviewCursorStore._head_change(self.observed_head,current)


@dataclass(frozen=True)
class ReviewCursorState:
    cursor_sequence: int
    observed_head: ArchivePosition
    updated_at: float
    consumed_reviews: tuple

    def __post_init__(self):
        cursor=ReviewCursor(self.cursor_sequence,self.observed_head,self.updated_at)
        if (type(self.consumed_reviews) is not tuple
                or len(self.consumed_reviews)>MAX_BATCH):
            raise ValueError('review cursor consumed contract')
        previous=0;identities=set()
        for item in self.consumed_reviews:
            if type(item) is not tuple or len(item)!=2:
                raise ValueError('review cursor consumed item')
            sequence,review_id=item
            if (type(sequence) is not int or not 0<sequence<=cursor.observed_head.sequence
                    or sequence<=previous):
                raise ValueError('review cursor consumed order')
            identity(review_id)
            if review_id in identities:
                raise ValueError('review cursor duplicate consumed')
            previous=sequence;identities.add(review_id)

    def verify_head(self,current):
        self._cursor.verify_head(current)

    @property
    def _cursor(self):
        return ReviewCursor(self.cursor_sequence,self.observed_head,self.updated_at)

    def is_consumed(self,review):
        if type(review) is not ReviewReference:
            raise ValueError('review reference required')
        return (review.sequence,review.identity) in self.consumed_reviews

    @property
    def next_sequence(self):
        if self.consumed_reviews:
            return self.consumed_reviews[0][0]
        return self.cursor_sequence+1

    def advanced(self,review,head,*,next_pending_sequence):
        """Return the exact state after consuming one review from this snapshot."""
        if type(review) is not ReviewReference or type(head) is not ArchivePosition:
            raise ValueError('review cursor advance contract')
        self.verify_head(head)
        if self.is_consumed(review):
            raise ValueError('review already consumed')
        if not 0<review.sequence<=head.sequence:
            raise ValueError('review cursor advance order')
        consumed=list(self.consumed_reviews)
        consumed.append((review.sequence,review.identity))
        consumed.sort()
        if len(consumed)>MAX_BATCH:
            raise ValueError('review cursor consumed budget')
        if next_pending_sequence is None:
            cursor_sequence=head.sequence
        else:
            if (type(next_pending_sequence) is not int
                    or not self.cursor_sequence<next_pending_sequence<=head.sequence):
                raise ValueError('next review cursor contract')
            cursor_sequence=next_pending_sequence-1
        consumed=tuple(item for item in consumed if item[0]>cursor_sequence)
        return ReviewCursorState(cursor_sequence,head,time.time(),consumed)


class ReviewCursorStore:
    """Small private SQLite cursor with a self-checked monotonic state row."""

    def __init__(self,path):
        self.path=Path(path).absolute()

    @staticmethod
    def _columns(database):
        return tuple(row[1] for row in database.execute('PRAGMA table_info(state)').fetchall())

    def _schema(self,database):
        columns=self._columns(database)
        legacy=columns==('version','cursor_sequence','head_sequence','head_digest','updated_at','digest')
        current=columns==('version','cursor_sequence','head_sequence','head_digest','updated_at','digest',
            'consumed_reviews')
        if not legacy and not current:
            raise ValueError('review cursor schema columns')
        if legacy:
            rows=database.execute('SELECT version,cursor_sequence,head_sequence,head_digest,updated_at,digest '
                'FROM state').fetchall()
        else:
            rows=database.execute('SELECT version,cursor_sequence,head_sequence,head_digest,updated_at,digest,'
                'consumed_reviews FROM state').fetchall()
        if len(rows)!=1:
            raise ValueError('review cursor schema')
        version,cursor_sequence,head_sequence,head_digest,updated_at,stored_digest,*tail=rows[0]
        raw_consumed=None if legacy else tail[0]
        try:
            consumed=[] if legacy else strict_json(raw_consumed)
            if type(consumed) is not list:
                raise ValueError('review cursor consumed list')
            if any(type(item) is not list or len(item)!=2 for item in consumed):
                raise ValueError('review cursor consumed item')
            consumed=tuple((item[0],item[1]) for item in consumed)
        except Exception:
            raise ValueError('review cursor consumed schema') from None
        body=dict(version=version,cursor_sequence=cursor_sequence,head_sequence=head_sequence,
                  head_digest=head_digest,updated_at=updated_at,
                  consumed_reviews=[list(item) for item in consumed])
        legacy_body=dict(version=version,cursor_sequence=cursor_sequence,head_sequence=head_sequence,
            head_digest=head_digest,updated_at=updated_at)
        expected=_digest(legacy_body) if legacy else _digest(body)
        if (version!=1 or stored_digest!=expected or type(updated_at) not in (int,float)
                or not math.isfinite(updated_at)):
            raise ValueError('review cursor integrity')
        return ReviewCursorState(cursor_sequence,ArchivePosition(head_sequence,head_digest),updated_at,consumed)

    @staticmethod
    def _head_change(observed,current):
        """Require the live head to equal or extend the last observed prefix."""
        if type(current) is not ArchivePosition or type(observed) is not ArchivePosition:
            raise ValueError('archive position required')
        if current.sequence<observed.sequence:
            raise ValueError('model archive regressed')
        if current.sequence==observed.sequence and current.digest!=observed.digest:
            raise ValueError('model archive prefix changed')

    def initialize(self,head):
        try:
            if type(head) is not ArchivePosition:
                raise ValueError('archive head required')
            if self.path.exists() or self.path.is_symlink():
                current=self.read(current_head=head)
                return current
            if self.path.parent.is_symlink() or not self.path.parent.is_dir():
                raise ValueError('private cursor directory required')
            fd=os.open(self.path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,'O_NOFOLLOW',0),0o600)
            os.close(fd)
            with closing(sqlite3.connect(self.path,timeout=10,isolation_level=None)) as database:
                database.execute('PRAGMA synchronous=FULL')
                database.execute('CREATE TABLE state(version INTEGER,cursor_sequence INTEGER,'
                    'head_sequence INTEGER,head_digest TEXT,updated_at REAL,digest TEXT,consumed_reviews TEXT)')
                updated=time.time()
                body=dict(version=1,cursor_sequence=head.sequence,head_sequence=head.sequence,
                          head_digest=head.digest,updated_at=updated,consumed_reviews=[])
                database.execute('INSERT INTO state VALUES(?,?,?,?,?,?,?)',(1,head.sequence,head.sequence,
                    head.digest,updated,_digest(body),_canonical(body['consumed_reviews'])))
                database.commit()
            if os.name!='nt':
                os.chmod(self.path,0o600)
            return self.read(current_head=head)
        except Exception:
            raise ReviewQueueError('model_review_cursor_unavailable') from None

    def read(self,*,current_head=None):
        try:
            path=_regular_file(self.path)
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=5)) as database:
                current=self._schema(database)
            if current_head is not None:self._head_change(current.observed_head,current_head)
            return current
        except Exception:
            raise ReviewQueueError('model_review_cursor_unavailable') from None

    def state(self):
        try:
            path=_regular_file(self.path)
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=5)) as database:
                return self._schema(database)
        except Exception:
            raise ReviewQueueError('model_review_cursor_unavailable') from None

    def has_consumed(self,review):
        try:
            return self.state().is_consumed(review)
        except Exception:
            raise ReviewQueueError('model_review_cursor_unavailable') from None

    def advance(self,*,expected_cursor,review,head,next_pending_sequence):
        try:
            if (type(expected_cursor) is not int or type(review) is not ReviewReference
                    or type(head) is not ArchivePosition):
                raise ValueError('review cursor advance contract')
            path=_regular_file(self.path)
            with closing(sqlite3.connect(path,timeout=10,isolation_level=None)) as database:
                database.execute('PRAGMA synchronous=FULL')
                database.execute('BEGIN IMMEDIATE')
                current=self._schema(database)
                if self._columns(database)==('version','cursor_sequence','head_sequence','head_digest',
                        'updated_at','digest'):
                    database.execute("ALTER TABLE state ADD COLUMN consumed_reviews TEXT NOT NULL DEFAULT '[]'")
                if current.cursor_sequence!=expected_cursor:
                    raise ValueError('review cursor compare-and-swap failed')
                self._head_change(current.observed_head,head)
                consumed=list(current.consumed_reviews)
                if current.is_consumed(review):
                    raise ValueError('review already consumed')
                if not review.sequence<=head.sequence:
                    raise ValueError('review cursor advance order')
                if review.sequence<=current.cursor_sequence:
                    raise ValueError('review cursor already passed')
                consumed.append((review.sequence,review.identity))
                consumed.sort()
                if len(consumed)>MAX_BATCH:
                    raise ValueError('review cursor consumed budget')
                if next_pending_sequence is None:
                    cursor_sequence=head.sequence
                else:
                    if (type(next_pending_sequence) is not int
                            or not current.cursor_sequence<next_pending_sequence<=head.sequence):
                        raise ValueError('next review cursor contract')
                    cursor_sequence=next_pending_sequence-1
                consumed=[item for item in consumed if item[0]>cursor_sequence]
                updated=time.time()
                body=dict(version=1,cursor_sequence=cursor_sequence,head_sequence=head.sequence,
                          head_digest=head.digest,updated_at=updated,
                          consumed_reviews=[list(item) for item in consumed])
                database.execute('UPDATE state SET cursor_sequence=?,head_sequence=?,head_digest=?,updated_at=?,'
                    'digest=?,consumed_reviews=?',(cursor_sequence,head.sequence,head.digest,updated,
                    _digest(body),_canonical(body['consumed_reviews'])))
                database.commit()
            return self.read(current_head=head)
        except Exception:
            raise ReviewQueueError('model_review_cursor_unavailable') from None
