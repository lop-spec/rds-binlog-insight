from __future__ import annotations

import gzip
import hashlib
from .durable_file import sync_parent
import json
import logging
import os
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable

from .metadata import MetadataStore

LOGGER = logging.getLogger(__name__)


class QueryCancelled(RuntimeError):
    code = "QUERY_CANCELLED"


class QueryBusy(RuntimeError):
    code = 'QUERY_BUSY'


class QueryDeadlineExceeded(RuntimeError):
    code = 'QUERY_DEADLINE_EXCEEDED'


class QueryControl:
    def __init__(self, task_id: str, metadata: MetadataStore, *, deadline: float | None = None):
        self.task_id = task_id
        self.metadata = metadata
        self._cancelled = threading.Event()
        self._lock = threading.Lock()
        self._completed_parts = 0
        self._scanned_bytes = 0
        self._last_flush = 0.0
        self.deadline = deadline

    def cancel(self) -> None:
        self._cancelled.set()

    def check_cancelled(self) -> None:
        if self._cancelled.is_set():
            raise QueryCancelled("查询已取消")
        if self.deadline is not None and time.monotonic() >= self.deadline:
            raise QueryDeadlineExceeded('索引查询总耗时超过55秒（含排队），未返回不完整结果')

    def set_plan(
        self,
        *,
        total_parts: int,
        candidate_parts: int,
        indexed_parts: int,
        unknown_parts: int,
        estimated_bytes: int,
    ) -> None:
        self.check_cancelled()
        self.metadata.update_query_task(
            self.task_id,
            total_parts=max(int(total_parts), 0),
            candidate_parts=max(int(candidate_parts), 0),
            indexed_parts=max(int(indexed_parts), 0),
            unknown_parts=max(int(unknown_parts), 0),
            estimated_bytes=max(int(estimated_bytes), 0),
            message="查询计划已生成，正在读取候选分区",
        )

    def advance(
        self,
        *,
        current_file: str = "",
        scanned_bytes: int = 0,
        force: bool = False,
    ) -> None:
        with self._lock:
            self._completed_parts += 1
            self._scanned_bytes += max(int(scanned_bytes), 0)
            now = time.monotonic()
            if not force and self._last_flush and now - self._last_flush < 0.25:
                return
            self._last_flush = now
            completed_parts = self._completed_parts
            total_scanned = self._scanned_bytes
        self.metadata.update_query_task(
            self.task_id,
            completed_parts=completed_parts,
            scanned_bytes=total_scanned,
            current_file=str(current_file),
            message="正在读取候选分区",
        )
        self.check_cancelled()

    def begin_batch(self, number: int, total: int) -> None:
        self.check_cancelled()
        self.metadata.update_query_task(
            self.task_id, message=f"正在查询第 {number} / {total} 批 Binlog",
            current_file=f"Binlog 批次 {number}/{total}",
        )

    def flush(self) -> None:
        with self._lock:
            completed_parts = self._completed_parts
            total_scanned = self._scanned_bytes
        self.metadata.update_query_task(
            self.task_id,
            completed_parts=completed_parts,
            scanned_bytes=total_scanned,
        )


class QueryBatchControl:
    """A child scan cannot reset the parent task's physical-file progress."""
    def __init__(self, parent=None):
        from .raw_binlog import QUERY_SECONDS
        self.parent = parent
        self.until = time.monotonic() + QUERY_SECONDS

    def check_cancelled(self):
        if self.parent is not None:
            self.parent.check_cancelled()
        if time.monotonic() >= self.until:
            from .binlog_lite import RawBinlogError
            raise RawBinlogError('单批 Binlog 查询超时，未返回不完整结果', 'QUERY_DEADLINE_EXCEEDED')

    def set_plan(self, **kwargs):
        self.check_cancelled()

    def advance(self, **kwargs):
        self.check_cancelled()


def _bounded_workers(value: int | None = None) -> int:
    if value is None:
        try:
            value = int(os.environ.get("RDS_BINLOG_QUERY_TASK_WORKERS", "2"))
        except ValueError:
            value = 2
    return min(max(int(value), 1), 4)


class QueryTaskManager:
    def __init__(
        self,
        metadata: MetadataStore,
        storage: Any,
        *,
        settings_loader: Callable[[], Any],
        archive_loader: Callable[[Any], Any],
        max_workers: int | None = None,
        result_dir: Path | None = None,
    ):
        self.metadata = metadata
        self.storage = storage
        self.settings_loader = settings_loader
        self.archive_loader = archive_loader
        self.max_workers = _bounded_workers(max_workers)
        self.result_dir = result_dir or metadata.path.parent / "query-results"
        self.result_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._closing = False
        self._controls: dict[str, QueryControl] = {}
        self._futures: dict[str, Future[None]] = {}
        self.metadata.reconcile_interrupted_query_tasks()
        self._prune_history()
        self._executor = ThreadPoolExecutor(
            max_workers=self.max_workers,
            thread_name_prefix="query-task",
        )

    def submit(self, query: dict[str, Any]) -> str:
        from .binlog_rows import QUERY_DEADLINE_SECONDS, serving_enabled
        # Table-row queries carry their own ClickHouse deadline; keep the task
        # bound just above it and below the two-minute interactive budget.
        indexed_budget = QUERY_DEADLINE_SECONDS + 18 if serving_enabled() else 55
        deadline = time.monotonic()+(indexed_budget if query.get('indexed_only') else 120)
        with self._lock:
            if self._closing:
                raise RuntimeError("查询任务管理器正在停止")
            if len(self._controls) >= self.max_workers:
                raise QueryBusy('查询执行槽已满，请稍后重试；索引查询不会排队等待原档扫描')
            task_id = self.metadata.create_query_task(dict(query))
            control = QueryControl(task_id, self.metadata, deadline=deadline)
            self._controls[task_id] = control
            try:
                future = self._executor.submit(self._run, task_id, dict(query), control)
            except Exception:
                self._controls.pop(task_id, None)
                self.metadata.finish_query_task(task_id, 'failed', '执行器未接收任务', error_code='SUBMIT_FAILED')
                raise
            self._futures[task_id] = future
            future.add_done_callback(lambda f: self._release(task_id, f))
        return task_id

    def _release(self, task_id, future):
        with self._lock:
            self._controls.pop(task_id, None)
            self._futures.pop(task_id, None)
        if future.cancelled():
            self.metadata.finish_query_task(task_id, 'cancelled', '开始前已取消', error_code=QueryCancelled.code)

    def _prune_history(self) -> None:
        for path in self.result_dir.glob('*.json.gz'):
            try:
                if time.time()-path.stat().st_mtime>86400:path.unlink()
            except OSError:
                LOGGER.warning('Expired query result removal failed')
        for name in self.metadata.prune_query_tasks(keep=100):
            if not name or Path(name).name != name:
                continue
            try:
                (self.result_dir / name).unlink(missing_ok=True)
            except OSError:
                pass

    def _run(
        self,
        task_id: str,
        query: dict[str, Any],
        control: QueryControl,
    ) -> None:
        try:
            if not self.metadata.start_query_task(task_id):
                return
            control.check_cancelled()
            settings = self.settings_loader()
            # Indexed-only requests are local reads; unavailable OSS credentials
            # must neither block them nor trigger a silent scan fallback.
            archive = None if query.get('indexed_only') else self.archive_loader(settings)
            result = self.storage.query_events_tiered(
                query,
                settings,
                archive,
                control=control,
            )
            control.check_cancelled()
            control.flush()
            result_path, result_bytes = self._write_result(task_id, result)
            try:
                control.check_cancelled()
            except (QueryCancelled, QueryDeadlineExceeded):
                try:
                    (self.result_dir / result_path).unlink(missing_ok=True)
                except OSError:
                    LOGGER.exception('Failed to remove unpublished result for task %s', task_id)
                raise
            self.metadata.finish_query_task(
                task_id,
                "succeeded",
                "查询完成；存在未覆盖区间" if result.get('coverage_gap_count') else "查询执行完成；覆盖范围见结果",
                result_path=result_path,
                result_bytes=result_bytes,
            )
        except QueryCancelled:
            control.flush()
            self.metadata.finish_query_task(
                task_id,
                "cancelled",
                "查询已取消",
                error_code=QueryCancelled.code,
            )
        except Exception as exc:
            LOGGER.exception('Query task failed id=%s', task_id)
            control.flush()
            self.metadata.finish_query_task(
                task_id,
                "failed",
                str(exc) or "查询失败",
                error_code=str(getattr(exc, "code", "QUERY_FAILED")),
            )
        finally:
            try:self._prune_history()
            except Exception:LOGGER.exception('Query history cleanup failed; task slot still releases')

    def cancel(self, task_id: str) -> dict[str, Any]:
        task = self.metadata.request_query_task_cancel(str(task_id))
        if task is None:
            raise KeyError(task_id)
        with self._lock:
            control = self._controls.get(task_id)
            future = self._futures.get(task_id)
        if control is not None:
            control.cancel()
        if future is not None:
            future.cancel()
        return task

    def get(self, task_id: str) -> dict[str, Any] | None:
        task = self.metadata.query_task(str(task_id), include_result=True)
        if task is None:
            return None
        result_path = str(task.pop("_result_path", "") or "")
        path = self.result_dir / result_path
        valid_name = bool(result_path and Path(result_path).name==result_path and result_path.startswith(str(task_id)+'.'))
        try:expired = valid_name and time.time()-path.stat().st_mtime>86400
        except OSError:expired = False
        task["result"] = self._read_result(result_path) if valid_name else None
        task['result_state'] = 'available' if task['result'] is not None else 'expired' if expired else 'unreadable' if result_path else 'not_created'
        task['scope'] = 'shared_task; not a private execution audit'
        return task

    def list(self, limit: int = 50) -> list[dict[str, Any]]:
        return self.metadata.query_tasks(limit=limit, include_result=False)

    def _write_result(
        self,
        task_id: str,
        result: dict[str, Any],
    ) -> tuple[str, int]:
        temporary = self.result_dir / f".{task_id}.{os.getpid()}.tmp"
        try:
            with temporary.open('wb') as handle:
                with gzip.GzipFile(filename='', fileobj=handle, mode='wb', compresslevel=6, mtime=0) as stream:
                    encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True, separators=(',',':'), default=str)
                    for chunk in encoder.iterencode(result):stream.write(chunk.encode('utf-8'))
                handle.flush();os.fsync(handle.fileno())
            with temporary.open('rb') as handle:digest = hashlib.file_digest(handle,'sha256').hexdigest()
            name = f"{task_id}.{digest}.json.gz"
            size = temporary.stat().st_size
            destination = self.result_dir/name
            os.replace(temporary,destination);sync_parent(destination)
            return name,size
        finally:
            temporary.unlink(missing_ok=True)

    def _read_result(self, name: str) -> dict[str, Any] | None:
        if not name or Path(name).name != name:
            return None
        path = self.result_dir / name
        try:
            if time.time()-path.stat().st_mtime > 86400:
                path.unlink(missing_ok=True)
                return None
            raw = path.read_bytes()
            parts = name.split('.')
            if len(parts)==4 and (len(parts[1])!=64 or hashlib.sha256(raw).hexdigest()!=parts[1]):return None
            return json.loads(gzip.decompress(raw).decode("utf-8"))
        except (OSError, ValueError, json.JSONDecodeError):
            return None

    def shutdown(self) -> None:
        with self._lock:
            if self._closing:
                return
            self._closing = True
            task_ids = list(self._controls)
        for task_id in task_ids:
            self.cancel(task_id)
        self._executor.shutdown(wait=True, cancel_futures=True)
