#!/usr/bin/env python3
from prometheus_client import start_http_server, Gauge
import os
import io
import time
import socket
import threading
import multiprocessing as mp
import orjson
import logging
from dataclasses import dataclass
from typing import Any, List, Tuple

# ---------- fast JSON helpers ----------


def jloads(b: bytes) -> Any: return orjson.loads(b)


def jdumps(o: Any) -> bytes: return \
    orjson.dumps(o, option=orjson.OPT_APPEND_NEWLINE)

# ---------- metrics structs ----------


@dataclass
class WorkerStats:
    guest_bytes: int = 0
    sink_bytes: int = 0
    sink_bytes_uc: int = 0
    sink_objects: int = 0


# ---------- global (parent) counters ----------
_consumer_bytes_total = 0
_consumer_objects_total = 0
_consumer_lock = threading.Lock()

_inflight = 0
_inflight_lock = threading.Lock()

# ---------- prometheus gauges ----------
G_CONSUMER_BYTES = Gauge("tangent_consumer_bytes_total",
                         "Bytes consumed (raw input)")
G_CONSUMER_OBJS = Gauge("tangent_consumer_objects_total",
                        "Objects consumed (raw input)")
G_GUEST_BYTES = Gauge("tangent_guest_bytes_total",
                      "Bytes fed to WASM guest")
G_SINK_BYTES = Gauge("tangent_sink_bytes_total",      "Bytes uploaded to sink")
G_SINK_BYTES_UC = Gauge("tangent_sink_bytes_uncompressed_total",
                        "Bytes (uncompressed) uploaded to sink")
G_SINK_OBJS = Gauge("tangent_sink_objects_total",    "Objects sent to sink")
INFLIGHT = Gauge("tangent_inflight",
                 "Batches/items enqueued but not yet persisted")

# ---------- config ----------
if hasattr(os, "sched_getaffinity"):
    WORKERS = int(os.environ.get("WORKERS", len(os.sched_getaffinity(0)) or 1))
else:
    WORKERS = int(os.environ.get("WORKERS", os.cpu_count() or 1))

SOCK_PATH = os.environ.get("SOCK", "/tmp/sidecar.sock")
ACCEPT_BACKLOG = 128
READ_CHUNK = 1 << 20  # 1 MiB
BUF_LIMIT_RESET = 4 << 20
PROM_BIND = os.environ.get("PROMETHEUS_BIND", "0.0.0.0:9184")

# batching knobs (tune at runtime via env)
BATCH_N = int(os.environ.get("BATCH_N", "1024"))
# flush batch at most every N ms
BATCH_MS = float(os.environ.get("BATCH_MS", "2.0"))

# ---------- per-worker stats live in parent ----------
_WORKER_STATS = [WorkerStats() for _ in range(WORKERS)]


def _sum(attr: str) -> float:
    return float(sum(getattr(ws, attr) for ws in _WORKER_STATS))


G_CONSUMER_BYTES.set_function(lambda: float(_consumer_bytes_total))
G_CONSUMER_OBJS.set_function(lambda: float(_consumer_objects_total))
G_GUEST_BYTES.set_function(lambda: _sum("guest_bytes"))
G_SINK_BYTES.set_function(lambda: _sum("sink_bytes"))
G_SINK_BYTES_UC.set_function(lambda: _sum("sink_bytes_uc"))
G_SINK_OBJS.set_function(lambda: _sum("sink_objects"))
INFLIGHT.set_function(lambda: float(_inflight))

# ---------- tiny JSON accessors ----------
_MISSING = object()


def _find_at_path(doc: Any, path: str) -> Any:
    parts = path.split(".")
    cur: Any = doc
    for i, p in enumerate(parts):
        if not isinstance(cur, dict):
            break
        if p not in cur:
            return _MISSING
        cur = cur[p]
        if i == len(parts) - 1:
            return cur
    if isinstance(doc, dict) and path in doc:
        return doc[path]
    return _MISSING


def _as_str(v: Any) -> str:
    if isinstance(v, str):
        return v
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", "replace")
    raise Exception("unknown type")


def _as_int(v: Any) -> int:
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    if isinstance(v, str):
        return int(v)
    raise Exception("unknown type")


def _as_float(v: Any) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        return float(v)

    raise Exception("unknown type")


def _as_strlist(v: Any) -> List[str]:
    if isinstance(v, list):
        return [t for t in v if isinstance(t, str)]
    raise Exception("unknown type")

# ---------- light buffer (kept per process) ----------


class CountingBuffer:
    __slots__ = ("_buf",)
    def __init__(self): self._buf = io.BytesIO()

    def write(self, b: bytes) -> None:
        self._buf.write(b)
        if self._buf.tell() >= BUF_LIMIT_RESET:
            self._buf.seek(0)
            self._buf.truncate(0)


def worker_process(
    job_q: "mp.SimpleQueue",
    stats_q: "mp.SimpleQueue",
    wid: int,
):
    cb = CountingBuffer()
    dumps = orjson.dumps
    loads = orjson.loads
    OPT_NL = orjson.OPT_APPEND_NEWLINE

    guest_bytes = sink_bytes = sink_bytes_uc = sink_objects = 0
    FLUSH_N = 8192
    n_since = 0
    last_flush = time.perf_counter()

    while True:
        batch = job_q.get()
        if batch is None:
            # final flush report
            if (guest_bytes | sink_bytes | sink_bytes_uc | sink_objects):
                stats_q.put((wid, guest_bytes, sink_bytes,
                            sink_bytes_uc, sink_objects, 0))
            return

        done_items = 0
        for line in batch:
            guest_bytes += len(line)
            doc = loads(line)

            msg = _as_str(_find_at_path(doc, "msg"))
            lvl = _as_str(_find_at_path(doc, "msg.level"))
            seen = _as_int(_find_at_path(doc, "seen"))
            dur = _as_float(_find_at_path(doc, "duration"))
            svc = _as_str(_find_at_path(doc, "source.name"))
            tags = _as_strlist(_find_at_path(doc, "tags"))

            payload = dumps({"message": msg, "level": lvl, "seen": seen,
                             "duration": dur, "service": svc, "tags": tags},
                            option=OPT_NL)
            cb.write(payload)
            plen = len(payload)
            sink_bytes += plen
            sink_bytes_uc += plen
            sink_objects += 1
            done_items += 1
            n_since += 1

            # periodic local -> parent flush to reduce IPC
            now = time.perf_counter()
            if n_since >= FLUSH_N or (now - last_flush) >= 0.025:  # ~25ms
                stats_q.put((wid, guest_bytes, sink_bytes,
                            sink_bytes_uc, sink_objects, done_items))
                guest_bytes = sink_bytes = sink_bytes_uc = sink_objects = 0
                n_since = 0
                done_items = 0
                last_flush = now

        # end-of-batch flush if anything left
        if (guest_bytes | sink_bytes | sink_bytes_uc | sink_objects):
            stats_q.put((wid, guest_bytes, sink_bytes,
                        sink_bytes_uc, sink_objects, done_items))
            guest_bytes = sink_bytes = sink_bytes_uc = sink_objects = 0

# ---------- parent-side: stats aggregator ----------


def stats_aggregator(stats_q: "mp.SimpleQueue"):
    global _inflight
    while True:
        msg = stats_q.get()
        if msg is None:
            return
        wid, gb, sb, sbu, so, done = msg
        ws = _WORKER_STATS[wid]
        ws.guest_bytes += gb
        ws.sink_bytes += sb
        ws.sink_bytes_uc += sbu
        ws.sink_objects += so
        if done:
            with _inflight_lock:
                _inflight -= done
                if _inflight < 0:
                    _inflight = 0  # safety

# ---------- connection handler (parent) ----------


def handle_conn(conn: socket.socket, job_q: "mp.SimpleQueue"):
    try:
        conn.settimeout(10.0)
        try:
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
        except Exception:
            pass

        buf = bytearray()
        batch: List[bytes] = []
        c_bytes = 0
        c_objs = 0
        METRICS_FLUSH_N = 32768

        last_put = time.perf_counter()

        def _flush_metrics():
            nonlocal c_bytes, c_objs
            if c_bytes or c_objs:
                with _consumer_lock:
                    global _consumer_bytes_total, _consumer_objects_total
                    _consumer_bytes_total += c_bytes
                    _consumer_objects_total += c_objs
                c_bytes = 0
                c_objs = 0

        def _flush_batch(now=None):
            nonlocal batch, last_put
            if batch:
                job_q.put(batch)
                with _inflight_lock:
                    global _inflight
                    _inflight += len(batch)
                batch = []
                last_put = now if now is not None else time.perf_counter()

        while True:
            try:
                chunk = conn.recv(READ_CHUNK)
            except socket.timeout:
                # time-based flush even if no new data
                now = time.perf_counter()
                if batch and (now - last_put) * 1000.0 >= BATCH_MS:
                    _flush_batch(now)
                continue

            if not chunk:
                _flush_batch()
                _flush_metrics()
                return

            buf.extend(chunk)

            start = 0
            now = time.perf_counter()
            while True:
                try:
                    nl = buf.index(0x0A, start)
                except ValueError:
                    if start:
                        del buf[:start]
                    break

                line = buf[start:nl]
                if line and line[-1] == 0x0D:
                    line = line[:-1]
                start = nl + 1

                if line:
                    b = bytes(line)
                    batch.append(b)
                    length = len(b)
                    c_bytes += length
                    c_objs += 1

                    if len(batch) >= BATCH_N or \
                            (now - last_put) * 1000.0 >= BATCH_MS:
                        _flush_batch(now)

                    if c_objs >= METRICS_FLUSH_N:
                        _flush_metrics()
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


def serve(job_q: "mp.SimpleQueue"):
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
        "python-control (multiprocessing) listening on %s with %d workers",
        SOCK_PATH, WORKERS)

    while True:
        try:
            conn, _ = s.accept()
        except InterruptedError:
            continue
        except OSError as e:
            logging.error("accept error: %s", e)
            break
        threading.Thread(target=handle_conn, args=(
            conn, job_q), daemon=True).start()

# ---------- main ----------


def main():
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")

    job_q = mp.SimpleQueue()
    stats_q = mp.SimpleQueue()

    agg_t = threading.Thread(target=stats_aggregator,
                             args=(stats_q,), daemon=True)
    agg_t.start()

    procs: List[mp.Process] = []
    for i in range(WORKERS):
        p = mp.Process(target=worker_process, args=(
            job_q, stats_q, i), daemon=True)
        p.start()
        procs.append(p)

    try:
        serve(job_q)
    except KeyboardInterrupt:
        pass
    finally:
        for _ in procs:
            job_q.put(None)
        stats_q.put(None)

        for p in procs:
            p.join(timeout=1.0)


if __name__ == "__main__":
    main()
