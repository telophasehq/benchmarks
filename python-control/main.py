#!/usr/bin/env python3
from prometheus_client import start_http_server, Gauge
import os
import io
import time
import socket
import logging
import threading
import queue
import orjson
from dataclasses import dataclass, asdict
from typing import Any, Dict, List, Optional, Tuple


def jloads(b: bytes) -> Any: return orjson.loads(b)
def jdumps(o: Any) -> bytes: return orjson.dumps(o) + b"\n"


@dataclass
class WorkerStats:
    guest_bytes: int = 0
    sink_bytes: int = 0
    sink_bytes_uc: int = 0
    sink_objects: int = 0


_consumer_bytes_total = 0
_consumer_objects_total = 0
_consumer_lock = threading.Lock()


G_CONSUMER_BYTES = Gauge("tangent_consumer_bytes_total",
                         "Bytes consumed (raw input)")
G_CONSUMER_OBJS = Gauge("tangent_consumer_objects_total",
                        "Objects consumed (raw input)")
G_GUEST_BYTES = Gauge("tangent_guest_bytes_total", "Bytes fed to WASM guest")
G_SINK_BYTES = Gauge("tangent_sink_bytes_total", "Bytes uploaded to sink")
G_SINK_BYTES_UC = Gauge("tangent_sink_bytes_uncompressed_total",
                        "Bytes (uncompressed) uploaded to sink")
G_SINK_OBJS = Gauge("tangent_sink_objects_total", "Objects sent to sink")
INFLIGHT = Gauge("tangent_inflight", "Batches enqueued but not yet persisted")


WORKERS = max(os.cpu_count() or 1, 1)
SOCK_PATH = os.environ.get("SOCK", "/tmp/sidecar.sock")
ACCEPT_BACKLOG = 128
READ_CHUNK = 1 << 16        # 64 KiB chunked reader
BUF_LIMIT_RESET = 4 << 20   # 4 MiB "counting buffer" reset threshold
WORKER_QUEUE_MULT = 4096
PROM_BIND = os.environ.get("PROMETHEUS_BIND", "0.0.0.0:9184")
_WORKER_STATS = [WorkerStats() for _ in range(WORKERS)]


def _sum(attr: str) -> float:
    return float(sum(getattr(ws, attr) for ws in _WORKER_STATS))


G_CONSUMER_BYTES.set_function(lambda: float(_consumer_bytes_total))
G_CONSUMER_OBJS.set_function(lambda: float(_consumer_objects_total))
G_GUEST_BYTES.set_function(lambda: _sum("guest_bytes"))
G_SINK_BYTES.set_function(lambda: _sum("sink_bytes"))
G_SINK_BYTES_UC.set_function(lambda: _sum("sink_bytes_uc"))
G_SINK_OBJS.set_function(lambda: _sum("sink_objects"))
INFLIGHT.set_function(lambda: float(_GLOBAL_JOBQ.qsize()))


@dataclass
class ExampleOutput:
    message: str = ""
    level: str = ""
    seen: int = 0
    duration: float = 0.0
    service: str = ""
    tags: List[str] = None


_MISSING = object()


def _find_at_path(doc: Any, path: str) -> Any:
    parts = path.split(".")
    cur: Any = doc
    for i, p in enumerate(parts):
        if not isinstance(cur, dict):
            break
        if p not in cur:
            cur = _MISSING
            break
        cur = cur[p]
        if i == len(parts) - 1:
            return cur
    if isinstance(doc, dict) and path in doc:
        return doc[path]
    return _MISSING


def get_str(doc: Dict[str, Any], path: str) -> Optional[str]:
    v = _find_at_path(doc, path)
    if v is _MISSING:
        return None
    if isinstance(v, str):
        return v
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", "replace")
    return str(v) if v is not None else None


def get_float(doc: Dict[str, Any], path: str) -> Optional[float]:
    v = _find_at_path(doc, path)
    if v is _MISSING:
        return None
    if isinstance(v, (float, int)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v)
        except ValueError:
            return None
    return None


def get_int(doc: Dict[str, Any], path: str) -> Optional[int]:
    v = _find_at_path(doc, path)
    if v is _MISSING:
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    if isinstance(v, str):
        try:
            return int(v)
        except ValueError:
            return None
    return None


def get_str_list(doc: Dict[str, Any], path: str) -> Optional[List[str]]:
    v = _find_at_path(doc, path)
    if v is _MISSING:
        return None
    if isinstance(v, list):
        out: List[str] = []
        for it in v:
            if isinstance(it, str):
                out.append(it)
        return out
    return None


class CountingBuffer:
    __slots__ = ("_buf",)

    def __init__(self):
        self._buf = io.BytesIO()

    def write_and_count(self, b: bytes) -> None:
        self._buf.write(b)
        if self._buf.tell() >= BUF_LIMIT_RESET:
            self._buf.seek(0)
            self._buf.truncate(0)

    def write(self, b: bytes) -> None:
        self.write_and_count(b)

    def reset(self) -> None:
        self._buf.seek(0)
        self._buf.truncate(0)


Job = bytes


def worker_loop(jq: "queue.Queue[Optional[Job]]", wid: int) -> None:
    cb = CountingBuffer()

    guest_bytes = sink_bytes = sink_bytes_uc = sink_objects = 0
    FLUSH_N = 16_384
    FLUSH_MS = 25
    n_since = 0
    t_last = time.perf_counter()

    while True:
        job = jq.get()
        if job is None:
            jq.task_done()
            # final flush
            ws = _WORKER_STATS[wid]
            ws.guest_bytes += guest_bytes
            ws.sink_bytes += sink_bytes
            ws.sink_bytes_uc += sink_bytes_uc
            ws.sink_objects += sink_objects
            return

        try:
            if not job:
                continue

            guest_bytes += len(job)
            try:
                doc = jloads(job)
                if not isinstance(doc, dict):
                    raise ValueError("not an object")
            except Exception:
                continue

            out = ExampleOutput(
                message=get_str(doc, "msg") or "",
                level=get_str(doc, "msg.level") or "",
                seen=get_int(doc, "seen") or 0,
                duration=get_float(doc, "duration") or 0.0,
                service=get_str(doc, "source.name") or "",
                tags=get_str_list(doc, "tags") or [],
            )
            payload = jdumps(asdict(out))

            cb.write(payload)
            plen = len(payload)
            sink_bytes += plen
            sink_bytes_uc += plen
            sink_objects += 1

        finally:
            n_since += 1
            now = time.perf_counter()
            if n_since >= FLUSH_N or (now - t_last) * 1000.0 >= FLUSH_MS:
                ws = _WORKER_STATS[wid]
                ws.guest_bytes += guest_bytes
                ws.sink_bytes += sink_bytes
                ws.sink_bytes_uc += sink_bytes_uc
                ws.sink_objects += sink_objects
                guest_bytes = sink_bytes = sink_bytes_uc = sink_objects = 0
                n_since = 0
                t_last = now
            jq.task_done()


def reporter():
    while True:
        time.sleep(1.0)
        try:
            INFLIGHT.set(_GLOBAL_JOBQ.qsize())
        except Exception:
            pass


def handle_conn(conn: socket.socket):
    try:
        conn.settimeout(10.0)
        buf = bytearray()
        c_bytes = 0
        c_objs = 0
        FLUSH_N = 8192

        def _flush():
            global _consumer_bytes_total, _consumer_objects_total
            nonlocal c_bytes, c_objs
            if c_bytes or c_objs:
                with _consumer_lock:
                    _consumer_bytes_total += c_bytes
                    _consumer_objects_total += c_objs
                c_bytes = 0
                c_objs = 0

        while True:
            try:
                data = conn.recv(READ_CHUNK)
            except socket.timeout:
                continue
            if not data:
                _flush()
                return
            buf += data

            nl = buf.find(b"\n")
            while nl != -1:
                line = bytes(buf[:nl])
                del buf[:nl+1]
                line = line.strip()
                if line:
                    c_bytes += len(line)
                    c_objs += 1

                    try:
                        _GLOBAL_JOBQ.put_nowait(line)
                    except queue.Full:
                        _GLOBAL_JOBQ.put(line)

                    if c_objs >= FLUSH_N:
                        _flush()
                nl = buf.find(b"\n")
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _parse_host_port(hp: str) -> Tuple[str, int]:
    if ":" not in hp:
        return "0.0.0.0", int(hp)
    host, port = hp.rsplit(":", 1)
    return host or "0.0.0.0", int(port)


def serve():
    host, port = _parse_host_port(PROM_BIND)
    start_http_server(port, addr=host)
    logging.info("Prometheus exporter on http://%s:%d/metrics", host, port)

    try:
        os.unlink(SOCK_PATH)
    except FileNotFoundError:
        pass
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(SOCK_PATH)
    s.listen(ACCEPT_BACKLOG)
    try:
        os.chmod(SOCK_PATH, 0o666)
    except Exception:
        pass

    logging.info(
        "python-control (orjson/stdjson + queue) listening on %s with %d \
            workers",
        SOCK_PATH, WORKERS
    )
    while True:
        try:
            conn, _ = s.accept()
        except InterruptedError:
            continue
        except OSError as e:
            logging.error("accept error: %s", e)
            break
        threading.Thread(target=handle_conn, args=(conn,), daemon=True).start()


_GLOBAL_JOBQ: "queue.Queue[Optional[Job]]" = queue.Queue(
    WORKERS * WORKER_QUEUE_MULT)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    workers: List[threading.Thread] = []
    for i in range(WORKERS):
        t = threading.Thread(target=worker_loop, args=(
            _GLOBAL_JOBQ, i), daemon=True)
        t.start()
        workers.append(t)

    threading.Thread(target=reporter, daemon=True).start()

    try:
        serve()
    except KeyboardInterrupt:
        pass
    finally:
        for _ in workers:
            _GLOBAL_JOBQ.put(None)
        _GLOBAL_JOBQ.join()


if __name__ == "__main__":
    main()
