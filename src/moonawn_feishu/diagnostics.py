"""Small, bounded operational observations; never prompts, IDs or credentials."""
from __future__ import annotations

import asyncio
from collections import deque
from contextlib import contextmanager
import json
import logging
import math
import os
from pathlib import Path
import threading
import time

from . import __version__
from .trace import STAGES, TraceBook, current_trace

logger = logging.getLogger(__name__)


def observe(observer, stage, seconds):
    """Diagnostics must never alter a successful operation or its exception."""
    if observer is not None:
        try:
            observer(stage, seconds)
        except Exception:
            pass


@contextmanager
def measure(observer, stage):
    started = time.perf_counter()
    try:
        yield
    finally:
        observe(observer, stage, time.perf_counter() - started)


class Diagnostics:
    def __init__(self, path: Path, facts, *, interval=5.0, clock=time.monotonic):
        self.path, self.facts, self.interval, self.clock = path, facts, interval, clock
        self.samples = {}
        self.counts, self.maxima = {}, {}
        self._lock = threading.Lock()
        self.traces = TraceBook(clock=clock)
        self.consumers = 0
        self.max_loop_lag_ms = 0
        self.task = None
        self._writer = None
        self.skipped_writes = 0
        self.idle_writes_skipped = 0
        self._dirty = True
        self.loop_stalls = deque(maxlen=16)
        self.stop = asyncio.Event()

    def record(self, stage, seconds):
        if stage not in STAGES:
            raise ValueError('unknown diagnostic stage')
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError('invalid diagnostic duration')
        ms = round(seconds * 1000, 3)
        with self._lock:
            self.samples.setdefault(stage, deque(maxlen=128)).append(ms)
            self.counts[stage] = self.counts.get(stage, 0) + 1
            self.maxima[stage] = max(self.maxima.get(stage, 0), ms)
            if stage != 'health_write':
                self._dirty = True
        trace = current_trace()
        if trace is not None and stage != 'health_write':
            trace.record(stage, seconds)
        if stage in {'stop_dispatch', 'stop_observed', 'final_delivery'}:
            logger.info('Streaming stage=%s elapsed_ms=%d', stage, ms)

    def snapshot(self, running=True):
        with self._lock:
            timings = {k: list(v) for k, v in self.samples.items()}
            counts, maxima = dict(self.counts), dict(self.maxima)
        return {'schema': 1, 'plugin_version': __version__, 'updated_at': time.time(),
                'running': running, 'consumers_observed': self.consumers,
                'max_loop_lag_ms': self.max_loop_lag_ms,
                'timings_ms': timings, 'stage_counts': counts, 'stage_max_ms': maxima,
                'runs': self.traces.snapshot(), 'health_writes_skipped': self.skipped_writes,
                'loop_stalls': list(self.loop_stalls),
                **self.facts()}

    def write(self, running=True):
        try:
            self._write_snapshot(self.snapshot(running))
        except (OSError, ValueError, TypeError):
            logger.warning('Streaming diagnostic snapshot unavailable')

    def _write_snapshot(self, data):
        try:
            with measure(self.record, 'health_write'):
                temporary = self.path.with_suffix('.tmp')
                with temporary.open('w', encoding='utf-8') as stream:
                    os.chmod(temporary, 0o600)
                    json.dump(data, stream, ensure_ascii=False)
                    stream.write('\n')
                temporary.replace(self.path)
        except (OSError, ValueError, TypeError):
            # Observability must not interrupt delivery or reveal exception data.
            logger.warning('Streaming diagnostic snapshot unavailable')

    async def _write_async(self, running=True):
        # Capture runtime facts on the event loop; only filesystem I/O moves
        # to a worker. A slow shared mount must not stall stream/stop handling.
        try:
            data = self.snapshot(running)
        except (OSError, ValueError, TypeError):
            logger.warning('Streaming diagnostic snapshot unavailable')
            return
        await asyncio.to_thread(self._write_snapshot, data)

    async def _run(self):
        while not self.stop.is_set():
            if self._writer is None or self._writer.done():
                if self._writer is not None:
                    await self._writer
                if self._dirty:
                    self._dirty = False
                    self._writer = asyncio.create_task(self._write_async())
                else:
                    self.idle_writes_skipped += 1
            else:
                self.skipped_writes += 1
            before = self.clock()
            cpu_before = time.process_time()
            try:
                await asyncio.wait_for(self.stop.wait(), self.interval)
            except asyncio.TimeoutError:
                lag = max(0, round((self.clock() - before - self.interval) * 1000))
                self.max_loop_lag_ms = max(self.max_loop_lag_ms, lag)
                if lag >= 500:
                    self.loop_stalls.append({'lag_ms': lag,
                                            'process_cpu_ms': round((time.process_time() - cpu_before) * 1000, 3)})
                    logger.warning('Streaming event_loop_lag_ms=%d', lag)

    def start(self):
        if self.task is None:
            self.task = asyncio.create_task(self._run())

    async def close(self):
        self.stop.set()
        if self.task:
            await self.task
        if self._writer:
            await self._writer
        await self._write_async(running=False)


def runtime_facts(adapter):
    """Report effective registered factory and observed runtime, not configuration text."""
    from gateway.platform_registry import platform_registry
    entry = platform_registry.get('feishu')
    factory = getattr(entry, 'adapter_factory', None)
    runner = getattr(getattr(adapter, '_message_handler', None), '__self__', None)
    streaming = getattr(getattr(runner, 'config', None), 'streaming', None)
    enabled = getattr(streaming, 'enabled', None)
    runtime = adapter._moonawn
    phases = list(runtime.engine.phases.values())
    def _is_settled_kept(p):
        return (bool(p.terminal) and p.delivery == 'attention' and p.seal == 'closed'
                and p.diagnostic.startswith('unverifiable_card_kept:'))
    return {'adapter_active': type(adapter).__name__ == 'MoonawnFeishuAdapter',
            'factory_matches': factory is type(adapter),
            'streaming_global': enabled if isinstance(enabled, bool) else None,
            'active_phases': sum(not p.terminal for p in phases),
            'pending_delivery': sum(bool(p.terminal) and p.delivery not in {'confirmed', 'withdrawn'}
                                    and not _is_settled_kept(p) for p in phases),
            'pending_seal': sum(bool(p.terminal) and p.delivery == 'confirmed' and p.seal != 'closed'
                                for p in phases),
            'kept_unverified': sum(_is_settled_kept(p) and not p.archived for p in phases)}
