"""有界历史分页、取消及可序列化扫描进度。"""

import math
import threading
import time
from dataclasses import dataclass, replace
from typing import Tuple

from . import _protocol as proto
from ._history_time import normalize_endpoint, exclusive_end
from .exceptions import QueryCancelledError, QueryError, QueryTimeoutError, DisconnectedError
from .models import Kline

PAGE_ROWS = 5000


@dataclass(frozen=True)
class KlineCheckpoint:
    """已返回完整页的扫描进度；不是数据覆盖或快照一致性证明。"""

    symbol: str
    period: str
    adjust: str
    start_ms: int
    end_exclusive_ms: int
    next_start_ms: int
    rows_returned: int = 0
    pages_returned: int = 0
    completed: bool = False


@dataclass(frozen=True)
class KlinePage:
    """一页数据及其进度；末尾空页表示本次扫描结束。"""

    rows: Tuple[Kline, ...]
    checkpoint: KlineCheckpoint


def _timeout(value, name, *, maximum=None):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f'{name} must be a number')
    if not math.isfinite(value) or value <= 0 or (maximum is not None and value > maximum):
        raise ValueError(f'{name} must be finite, positive' +
                         (f' and <= {maximum}' if maximum is not None else ''))
    return float(value)


class KlineDownload:
    """单品种同步迭代器；不预取、汇总、缓存或自动重试。"""

    def __init__(self, client, symbol, period, start, end, *, adjust='none',
                 page_timeout=30.0, total_timeout=None, resume=None, prepare=None):
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError('symbol must be a non-empty string')
        if period not in proto.PERIOD_MAP:
            raise ValueError(f'Unsupported period: {period}')
        adjust = str(adjust).lower()
        if adjust not in {'none', 'forward', 'backward'}:
            raise ValueError(f'Unsupported adjust value: {adjust}')
        if start is None or end is None or start == '' or end == '':
            raise ValueError('start and end must be explicit')
        start_ms = normalize_endpoint(start, symbol=symbol, is_end=False)
        end_ms = normalize_endpoint(end, symbol=symbol, is_end=True)
        # Zero is the existing wire sentinel for an unspecified endpoint.
        if start_ms == 0 or end_ms == 0 or start_ms > end_ms:
            raise ValueError('start and end must be explicit, nonzero and start <= end')
        checkpoint = KlineCheckpoint(symbol, period, adjust, start_ms,
                                     exclusive_end(end_ms), start_ms)
        if resume is not None:
            self._validate_resume(resume, checkpoint)
            checkpoint = resume
        self._client = client
        self._checkpoint = checkpoint
        self._page_timeout = _timeout(page_timeout, 'page_timeout', maximum=30.0)
        self._total_timeout = (None if total_timeout is None else
                               _timeout(total_timeout, 'total_timeout'))
        self._total_deadline = None
        self._started = False
        self._finished = checkpoint.completed
        self._cancel_event = threading.Event()
        self._next_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._channel = None
        self._connection = None
        self._generation = None
        self._capability_generation = None
        self._lifecycle_generation = None
        self._scope = None
        self._prepare = prepare

    @staticmethod
    def _validate_resume(resume, expected):
        if not isinstance(resume, KlineCheckpoint):
            raise TypeError('resume must be a KlineCheckpoint')
        for name in ('symbol', 'period', 'adjust', 'start_ms', 'end_exclusive_ms'):
            if getattr(resume, name) != getattr(expected, name):
                raise ValueError(f'resume does not match {name}')
        for name in ('start_ms', 'end_exclusive_ms', 'next_start_ms',
                     'rows_returned', 'pages_returned'):
            if type(getattr(resume, name)) is not int:
                raise ValueError(f'resume {name} must be an integer')
        if (type(resume.completed) is not bool
                or not expected.start_ms <= resume.next_start_ms <= expected.end_exclusive_ms
                or min(resume.rows_returned, resume.pages_returned) < 0
                or resume.rows_returned > resume.pages_returned * PAGE_ROWS
                or (not resume.completed and resume.next_start_ms == expected.end_exclusive_ms)
                or (not resume.completed and resume.pages_returned and not resume.rows_returned)
                or (resume.rows_returned and resume.next_start_ms <= expected.start_ms)
                or (not resume.pages_returned and (resume.rows_returned
                    or resume.next_start_ms != expected.start_ms))):
            raise ValueError('Invalid resume progress')

    @property
    def checkpoint(self) -> KlineCheckpoint:
        with self._state_lock:
            return self._checkpoint

    def cancel(self):
        """停止本迭代器；不关闭共享连接。打开通道期间按页预算合作取消。"""
        with self._state_lock:
            self._cancel_event.set()

    close = cancel

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def __iter__(self):
        return self

    def _check_budget(self, deadline):
        if self._cancel_event.is_set():
            raise QueryCancelledError('History download cancelled')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise QueryTimeoutError('History download deadline exceeded')
        return remaining

    def _bind_connection(self):
        client = self._client
        channel = self._channel
        self._connection = client._conn if channel is None else channel.conn
        self._generation = self._connection.generation if self._connection is not None else None
        capability = client._history_capability if channel is None else channel.capability
        self._capability_generation = capability.snapshot().generation
        self._lifecycle_generation = client._history_lifecycle_generation
        self._scope = client._history_channel_scope

    def _check_connection(self):
        client, channel, conn = self._client, self._channel, self._connection
        capability = client._history_capability if channel is None else channel.capability
        if (client._closed or conn is None or not conn.connected
                or conn.generation != self._generation
                or client._history_lifecycle_generation != self._lifecycle_generation
                or client._history_channel_scope != self._scope
                or capability.snapshot().generation != self._capability_generation
                or (channel is None and client._conn is not conn)
                or (channel is not None and (client._history_channel is not channel or not channel.ready))):
            raise DisconnectedError('History connection changed during download; resume explicitly')

    def __next__(self) -> KlinePage:
        if not self._next_lock.acquire(blocking=False):
            raise RuntimeError('Concurrent next() on the same history download is not supported')
        try:
            if self._finished:
                raise StopIteration
            now = time.monotonic()
            if not self._started:
                if self._total_timeout is not None:
                    self._total_deadline = now + self._total_timeout
                self._started = True
            deadline = now + self._page_timeout
            if self._total_deadline is not None:
                deadline = min(deadline, self._total_deadline)
            self._check_budget(deadline)
            if self._connection is None:
                if self._prepare is not None:
                    self._prepare(deadline, self._cancel_event)
                self._check_budget(deadline)
                self._channel = self._client._get_history_channel(deadline)
                self._check_budget(deadline)
                self._bind_connection()
                # ACK keeps the generation; reset/replacement must not be silently adopted.
                capability = (self._client._history_capability if self._channel is None
                              else self._channel.capability)
                while capability.default_enabled:
                    if capability.wait_until_settled(min(0.05, self._check_budget(deadline))):
                        break
            self._check_connection()
            checkpoint = self._checkpoint
            rows = self._client._perform_history_query(
                checkpoint.symbol, checkpoint.period, checkpoint.next_start_ms,
                checkpoint.end_exclusive_ms, PAGE_ROWS, self._check_budget(deadline),
                adjust=checkpoint.adjust, channel=self._channel,
                bounded_page=True, cancel_event=self._cancel_event)
            self._check_budget(deadline)
            self._check_connection()
            if len(rows) > PAGE_ROWS:
                raise QueryError('History page exceeds 5000 rows')
            previous = checkpoint.next_start_ms - 1
            for row in rows:
                timestamp = row.timestamp
                if type(timestamp) is not int or not checkpoint.next_start_ms <= timestamp < checkpoint.end_exclusive_ms:
                    raise QueryError('History page returned rows outside the requested range')
                if timestamp <= previous:
                    raise QueryError('History page returned non-increasing timestamps')
                previous = timestamp
            next_start = previous + 1 if rows else checkpoint.next_start_ms
            updated = replace(checkpoint, next_start_ms=next_start,
                              rows_returned=checkpoint.rows_returned + len(rows),
                              pages_returned=checkpoint.pages_returned + 1,
                              completed=not rows or next_start == checkpoint.end_exclusive_ms)
            page = KlinePage(tuple(rows), updated)
            with self._state_lock:
                self._check_budget(deadline)
                self._checkpoint = updated
                self._finished = updated.completed
                return page
        except StopIteration:
            raise
        except BaseException:
            self._finished = True
            raise
        finally:
            self._next_lock.release()
