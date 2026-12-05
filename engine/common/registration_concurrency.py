"""Resource based registration limits. No network probes or identity sharing."""
from __future__ import annotations

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from contextvars import ContextVar
import math
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Callable

DISPATCH_CONTROLLER = ContextVar("registration_dispatch_controller", default=None)
_RESOURCE_LOCK = threading.Lock()
_RESOURCE_CACHE: tuple[float, dict] = (0, {})
_CPU_PREVIOUS: tuple[float, float, float, float] | None = None
MIB = 1024 ** 2


def _read(path: Path) -> str:
    try:
        return path.read_text().strip()
    except OSError:
        return ""


def sample_resources() -> dict[str, Any]:
    """Read Linux host/cgroup budgets without blocking for a CPU interval."""
    global _RESOURCE_CACHE, _CPU_PREVIOUS
    now = time.monotonic()
    with _RESOURCE_LOCK:
        if _RESOURCE_CACHE[1] and now - _RESOURCE_CACHE[0] < 3:
            return dict(_RESOURCE_CACHE[1])
        logical = os.cpu_count() or 1
        try:
            cores = float(len(os.sched_getaffinity(0)))
        except (AttributeError, OSError):
            cores = float(logical)
        memory = {}
        for line in _read(Path('/proc/meminfo')).splitlines():
            key, _, value = line.partition(':')
            if value.strip():
                memory[key] = int(value.split()[0]) * 1024
        total = memory.get('MemTotal', 0)
        available = memory.get('MemAvailable', 0)
        cgroup = Path('/sys/fs/cgroup')
        unified = next((line.split(':', 2)[2] for line in _read(Path('/proc/self/cgroup')).splitlines() if line.startswith('0::')), '')
        current = cgroup / unified.lstrip('/')
        if not current.is_dir():
            current = cgroup
        while current == cgroup or cgroup in current.parents:
            quota = _read(current/'cpu.max').split()
            if len(quota) == 2 and quota[0] != 'max':
                try:
                    cores = min(cores, int(quota[0]) / int(quota[1]))
                except (ValueError, ZeroDivisionError):
                    pass
            ceiling = _read(current/'memory.max')
            usage = _read(current/'memory.current')
            if ceiling.isdigit() and usage.isdigit():
                cap, used = int(ceiling), int(usage)
                if total:
                    total = min(total, cap)
                    available = min(available, max(0, cap-used))
                else:
                    total, available = cap, max(0, cap-used)
            if current == cgroup:
                break
            current = current.parent
        cores = max(0.1, cores)
        busy = None
        ticks = _read(Path('/proc/stat')).splitlines()
        if ticks:
            values = [float(x) for x in ticks[0].split()[1:9]]
            cpu_total = sum(values)
            cpu_idle = values[3] + (values[4] if len(values) > 4 else 0)
            process_cpu = time.process_time()
            if _CPU_PREVIOUS:
                before, old_total, old_idle, old_process = _CPU_PREVIOUS
                delta = cpu_total-old_total
                host_busy = 100 * max(0, 1-(cpu_idle-old_idle)/delta) if delta > 0 else 0
                process_busy = 100 * max(0, process_cpu-old_process) / max(.01, now-before) / cores
                busy = min(100, max(host_busy, process_busy))
            _CPU_PREVIOUS = (now, cpu_total, cpu_idle, process_cpu)
        if busy is None:
            try:
                busy = min(100, 100 * os.getloadavg()[0] / max(1, logical))
            except (AttributeError, OSError):
                pass
        fd_limit, fd_used = 0, 0
        try:
            import resource
            fd_limit = int(resource.getrlimit(resource.RLIMIT_NOFILE)[0])
            with os.scandir('/proc/self/fd') as entries:
                fd_used = sum(1 for _ in entries)
        except (ImportError, OSError, ValueError):
            pass
        result = {'effective_cpus': round(cores, 2), 'memory_total_bytes': total,
                  'memory_available_bytes': available, 'cpu_busy_percent': None if busy is None else round(busy, 1),
                  'fd_limit': fd_limit, 'fd_used': fd_used, 'memory_known': bool(total)}
        _RESOURCE_CACHE = (now, result)
        return dict(result)


def build_concurrency_plan(*, engine: str, total: int, resources: dict, proxy_routes: int | None,
                           sdk_workers: int = 4, background_workers: int = 0) -> dict[str, Any]:
    total = max(0, int(total))
    cores = max(.1, float(resources.get('effective_cpus') or 1))
    protocol = engine == 'protocol'
    per_task = (96 if protocol else 650 if engine == 'browser' else 500) * MIB
    sdk_workers = max(1, min(8, int(sdk_workers or 4)))
    memory_total = max(0, int(resources.get('memory_total_bytes') or 0))
    available = max(0, int(resources.get('memory_available_bytes') or 0))
    reserve = max(512*MIB, int(memory_total*.15))
    shared = sdk_workers*64*MIB if protocol else 128*MIB
    cpu_ceiling = max(1, int(cores*(3 if protocol else 1)))
    sdk_ceiling = sdk_workers*6 if protocol else 16
    memory_ceiling = max(1, (memory_total-reserve-shared)//per_task) if memory_total else 2
    ceiling = max(1, min(max(1, total), cpu_ceiling, sdk_ceiling, memory_ceiling, 64 if protocol else 16))
    memory_slots = max(0, (available-reserve-shared)//per_task) if memory_total else 2
    fd_limit = int(resources.get('fd_limit') or 0)
    fd_slots = max(0, (fd_limit-int(resources.get('fd_used') or 0)-128)//(12 if protocol else 48)) if fd_limit > 0 else ceiling
    route_slots = max(0, proxy_routes) if proxy_routes is not None else 2
    safe = max(0, min(total, ceiling, memory_slots, fd_slots, route_slots))
    reasons = []
    busy = resources.get('cpu_busy_percent')
    if busy is not None and busy >= 95:
        safe = 0
        reasons.append('CPU 接近满载，暂缓派发')
    elif busy is not None and busy >= 80:
        safe = min(safe, max(1, int(cores*.5)))
        reasons.append('CPU 较忙，降低并发')
    if memory_total and available <= reserve+shared:
        reasons.append('可用内存不足，等待资源释放')
    if not memory_total:
        reasons.append('内存读数不可用，保守启动')
    if fd_slots == 0:
        reasons.append('文件描述符余量不足，暂缓派发')
    if proxy_routes is None:
        reasons.append('直连共用出口，智能并发最多 2')
    elif proxy_routes <= 1:
        reasons.append('当前仅一条代理线路，每条线路独占执行')
    else:
        reasons.append(f'{proxy_routes} 条配置线路，重复配置已去重；不额外探测出口')
    if background_workers:
        safe = min(safe, max(1, ceiling-max(1, background_workers//2)))
        reasons.append('为其他后台任务预留资源')
    initial = min(safe, max(1, int(cores*(2 if protocol else .5))), sdk_workers*4 if protocol else ceiling)
    reasons.append('协议计算资源受独立工作池约束' if protocol else '按浏览器内存开销保守分配')
    return {'mode': 'auto', 'current': initial, 'safe_limit': safe, 'ceiling': ceiling,
            'engine': engine, 'reasons': reasons, 'resources': dict(resources), 'proxy_routes': proxy_routes,
            'sdk_workers': sdk_workers, 'estimated_task_memory_mib': per_task//MIB,
            'reserved_memory_mib': (reserve+shared)//MIB, 'background_workers': background_workers}


def failure_kind(error: Any) -> str:
    text = str(error or '').lower()
    if re.search(r'http[_\s:]?429\b|rate_limit|too many requests|限频', text):
        return 'rate_limit'
    if 'invalid_auth_step' in text or 'invalid authorization step' in text:
        return 'authorization_step'
    if any(term in text for term in ('sentinel_sdk_vm_capacity_timeout', 'sentinel_persistent_worker_timeout', 'sentinel_sdk_vm_timeout')):
        return 'local_compute'
    if re.search(r'curl:\s*\((?:5|6|7|28|35|56|97)\)|socks5 connection|proxyerror|connection reset|connection refused|timed out', text):
        return 'transport'
    if re.search(r'http[_\s:]?(?:408|425|500|502|503|504)\b', text):
        return 'upstream'
    return 'account_or_flow'


class AdaptiveRegistrationController:
    """Bounded, gradual growth; pressure/error backoff only changes future work."""
    def __init__(self, planner: Callable[[], dict], *, on_change=None, stop_check=None, pause_check=None, clock=time.monotonic):
        self.planner, self.on_change = planner, on_change
        self.stop_check, self.pause_check = stop_check or (lambda: False), pause_check or (lambda: False)
        self.clock = clock
        self.lock = threading.RLock()
        self.plan = planner()
        self.ceiling = self.plan['ceiling']
        self.target = self.plan['current']
        self.active = 0
        self.wave_limit = self.ceiling
        self.wave_label = ''
        self.proxy_capacity = None
        self.cooldown_until = 0.0
        self.last_sample = self.last_change = clock()
        self.reason = ('；'.join(self.plan.get('reasons') or ['资源或线路余量不足，暂缓派发'])
                       if self.target == 0 else '根据服务器和线路资源确定初始并发')
        self.events = deque(maxlen=100)
        self.observed = set()
        self.closed = False
        self.phase = 'main'
        self.publish()

    def _limit(self):
        routes = self.ceiling if self.proxy_capacity is None else self.proxy_capacity
        return max(0, min(self.target, self.plan['safe_limit'], self.ceiling, self.wave_limit, routes))

    def snapshot(self):
        with self.lock:
            return {**self.plan, 'current': self._limit(), 'ceiling': self.ceiling, 'active': self.active,
                    'reason': self.reason, 'wave_reason': self.wave_label, 'phase': self.phase,
                    'cooldown_seconds': max(0, math.ceil(self.cooldown_until-self.clock())),
                    'observations': dict((kind, sum(event[1] == kind for event in self.events)) for kind in ('success','transport','upstream','local_compute','rate_limit','authorization_step','account_or_flow'))}

    def publish(self):
        if self.on_change:
            try:
                self.on_change(self.snapshot())
            except Exception:
                pass

    def set_wave(self, size, alias_pair=False):
        with self.lock:
            self.wave_limit = max(1, int(size))
            self.wave_label = '同主邮箱别名按既有波次执行，每波最多 2 个' if alias_pair else ''
        self.publish()

    def set_proxy_capacity(self, value):
        with self.lock:
            self.proxy_capacity = None if value is None else max(0, int(value))

    def begin_tail_retry(self):
        with self.lock:
            self.phase, self.wave_limit, self.wave_label = 'tail_retry', 1, '收尾重试按原邮箱逐个执行'
        self.publish()

    def observe(self, identity, status, error=''):
        if status not in {'success','failed'}:
            return
        now = self.clock()
        kind = 'success' if status == 'success' else failure_kind(error)
        with self.lock:
            if identity in self.observed:
                return
            self.observed.add(identity)
            self.events.append((now, kind))
            if kind == 'rate_limit':
                retry = re.search(r'retry[_ -]?after[=:\s]+(\d+)', str(error or ''), re.I)
                self.cooldown_until = max(self.cooldown_until, now+max(30, int(retry[1]) if retry else 30))
                self.target = max(1, self.target//2)
                self.reason, self.last_change = '服务返回限流，降低并发并等待冷却', now
        self.publish()

    def tick(self, force=False):
        now = self.clock()
        with self.lock:
            if self.closed or (not force and now-self.last_sample < 5):
                return
            self.last_sample = now
        plan = self.planner()
        with self.lock:
            self.plan = plan
            recent = [kind for at,kind in self.events if now-at <= 90]
            unstable = sum(kind in {'transport','upstream','local_compute'} for kind in recent)
            if self.target > plan['safe_limit']:
                self.target = plan['safe_limit']
                self.reason, self.last_change = '资源或线路可用量下降，减少新任务派发', now
            elif unstable >= 3 and unstable/max(1,len(recent)) >= .4 and now-self.last_change >= 15:
                self.target = max(1, self.target//2)
                self.reason, self.last_change = '近期连接或本地计算错误较多，降低并发观察', now
            elif self.target == 0 and plan['safe_limit'] > 0 and now >= self.cooldown_until:
                self.target = min(plan['current'], self.ceiling)
                self.reason, self.last_change = '资源已恢复，保守恢复派发', now
            elif (now-self.last_change >= 45 and now >= self.cooldown_until and recent.count('success') >= 4
                  and sum(kind != 'success' for kind in recent)/max(1,len(recent)) < .1
                  and (plan['resources'].get('cpu_busy_percent') or 0) < 65):
                new = min(plan['safe_limit'], self.ceiling, self.target+max(1,self.target//8))
                if new > self.target:
                    self.target, self.reason, self.last_change = new, '近期任务稳定且资源有余量，逐步增加并发', now
        self.publish()

    @asynccontextmanager
    async def slot(self, stop_check=None):
        from register.sessions import JobCancelled
        acquired = False
        try:
            while not acquired:
                if self.closed or self.stop_check() or (stop_check and stop_check()):
                    raise JobCancelled('stopped while waiting for intelligent dispatch')
                self.tick()
                with self.lock:
                    if not self.pause_check() and self.clock() >= self.cooldown_until and self.active < self._limit():
                        self.active += 1
                        acquired = True
                if not acquired:
                    await asyncio.sleep(.2)
            self.publish()
            yield
        finally:
            if acquired:
                with self.lock:
                    self.active -= 1
                self.publish()

    def close(self):
        with self.lock:
            self.closed = True
            self.phase = 'finished'
            self.reason = '本轮已结束，保留最后一次并发记录'
        self.publish()


class DynamicRegistrationController:
    """User-controlled job-wide gate whose limit can change while tasks run.

    The engine may execute several small ``run_register`` calls for one panel
    job (notably CDK rolling refill).  ``set_wave`` therefore records metadata
    only and must never narrow this shared gate to the size of one sub-batch.
    Lowering the requested limit affects future admissions; already admitted
    work keeps its slot until it finishes.
    """

    def __init__(self, requested: int, *, maximum: int = 100, stop_check=None, pause_check=None):
        self.maximum = max(1, int(maximum or 1))
        self.stop_check = stop_check or (lambda: False)
        self.pause_check = pause_check or (lambda: False)
        self.lock = threading.RLock()
        self.requested = max(1, min(self.maximum, int(requested or 1)))
        self.active = 0
        self.closed = False
        self.wave_size = 0
        self.wave_alias_pair = False
        self.proxy_capacity = None

    def set_requested(self, value: int) -> int:
        with self.lock:
            if self.closed:
                return self.requested
            self.requested = max(1, min(self.maximum, int(value or 1)))
            return self.requested

    def get_requested(self) -> int:
        with self.lock:
            return self.requested

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "requested": self.requested,
                "active": self.active,
                "maximum": self.maximum,
                "closed": self.closed,
                "proxy_capacity": self.proxy_capacity,
            }

    def set_wave(self, size, alias_pair=False):
        # A wave belongs to one engine call, while this controller belongs to
        # the whole panel job.  Do not let run_register(total=1) cap the job.
        with self.lock:
            self.wave_size = max(0, int(size or 0))
            self.wave_alias_pair = bool(alias_pair)

    def set_proxy_capacity(self, value):
        # ProxyConcurrencyLimiter already enforces one task per route.  Keep
        # this value for diagnostics without making the last sub-batch win a
        # global limit race.
        with self.lock:
            self.proxy_capacity = None if value is None else max(0, int(value))

    @asynccontextmanager
    async def slot(self, stop_check=None):
        from register.sessions import JobCancelled

        acquired = False
        try:
            while not acquired:
                if self.closed or self.stop_check() or (stop_check and stop_check()):
                    raise JobCancelled("stopped while waiting for dynamic dispatch")
                with self.lock:
                    if not self.pause_check() and self.active < self.requested:
                        self.active += 1
                        acquired = True
                if not acquired:
                    await asyncio.sleep(0.1)
            yield
        finally:
            if acquired:
                with self.lock:
                    self.active = max(0, self.active - 1)

    def close(self):
        with self.lock:
            self.closed = True
