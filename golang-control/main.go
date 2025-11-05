package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/encoding/json"
)

type ExampleOutput struct {
	Msg      string   `json:"message"`
	Level    string   `json:"level"`
	Seen     int64    `json:"seen"`
	Duration float64  `json:"duration"`
	Service  string   `json:"service"`
	Tags     []string `json:"tags"`
}

type job struct {
	batch [][]byte
}

var (
	bytePool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 16<<10)
			return &b
		},
	}

	maxWorkerBuf = 4 << 20
	bufPool      = sync.Pool{
		New: func() any { return bytes.NewBuffer(make([]byte, 0, 64<<10)) },
	}

	jobCh chan *job

	bytesReadTotal                uint64
	recordsReadTotal              uint64
	guestBytesTotalU64            uint64
	sinkBytesTotalU64             uint64
	sinkBytesUncompressedTotalU64 uint64
	sinkObjectsTotalU64           uint64
)

func init() {
	prometheus.MustRegister(
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "tangent_guest_bytes_total",
				Help: "Bytes fed to WASM guest",
			},
			func() float64 { return float64(atomic.LoadUint64(&guestBytesTotalU64)) },
		),
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "tangent_sink_bytes_total",
				Help: "Bytes uploaded to sink",
			},
			func() float64 { return float64(atomic.LoadUint64(&sinkBytesTotalU64)) },
		),
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "tangent_sink_bytes_uncompressed_total",
				Help: "Bytes (uncompressed) uploaded to sink",
			},
			func() float64 { return float64(atomic.LoadUint64(&sinkBytesUncompressedTotalU64)) },
		),
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "tangent_sink_objects_total",
				Help: "Objects sent to sink",
			},
			func() float64 { return float64(atomic.LoadUint64(&sinkObjectsTotalU64)) },
		),
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "tangent_consumer_bytes_total",
				Help: "Bytes consumed (raw input)",
			},
			func() float64 { return float64(atomic.LoadUint64(&bytesReadTotal)) },
		),
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "tangent_consumer_objects_total",
				Help: "Objects consumed (raw input)",
			},
			func() float64 { return float64(atomic.LoadUint64(&recordsReadTotal)) },
		),
	)
}

type countingBuffer struct {
	buf     *bytes.Buffer
	written uint64
}

func (w *countingBuffer) Write(p []byte) (int, error) {
	n, _ := w.buf.Write(p)
	w.written += uint64(n)
	if w.buf.Len() >= maxWorkerBuf {
		w.buf.Reset()
	}
	return n, nil
}

func main() {
	workers := runtime.GOMAXPROCS(0)
	jobCh = make(chan *job, workers*4096)

	promBind := os.Getenv("PROMETHEUS_BIND")
	if promBind == "" {
		promBind = "0.0.0.0:9184"
	}
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		log.Printf("Prometheus exporter listening on http://%s/metrics", promBind)
		if err := http.ListenAndServe(promBind, mux); err != nil {
			log.Fatalf("metrics server error: %v", err)
		}
	}()

	startWorkers(workers)
	go reportThroughput()

	sock := os.Getenv("SOCK")
	if sock == "" {
		sock = "/tmp/sidecar.sock"
	}
	_ = os.Remove(sock)

	l, err := net.Listen("unix", sock)
	if err != nil {
		log.Fatalf("listen error: %v", err)
	}
	log.Printf("golang-control (segment/json + pool) listening on %s with %d workers", sock, workers)

	for {
		conn, err := l.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				log.Printf("accept temporary error: %v", err)
				continue
			}
			log.Printf("accept error: %v", err)
			return
		}
		go handleConn(conn)
	}
}

func handleConn(conn net.Conn) {
	defer conn.Close()

	// Optional: increase rcvbuf on accepted UDS conn
	setRcvbuf(conn, 8<<20)

	reader := bufio.NewReaderSize(conn, 1<<20)

	const (
		batchN       = 2048
		batchMs      = 2 * time.Millisecond
		metricsEvery = 32_768
	)

	batch := make([][]byte, 0, batchN)
	var lastPut = time.Now()

	var localBytes uint64
	var localRecs uint64
	var metricsSince uint64

	flushBatch := func(now time.Time) {
		if len(batch) == 0 {
			return
		}
		j := &job{batch: batch}
		// allocate a fresh slice header for the next batch (reuse backing for speed)
		batch = make([][]byte, 0, batchN)
		jobCh <- j
		lastPut = now
	}

	flushMetrics := func() {
		if localBytes != 0 {
			atomic.AddUint64(&bytesReadTotal, localBytes)
			localBytes = 0
		}
		if localRecs != 0 {
			atomic.AddUint64(&recordsReadTotal, localRecs)
			localRecs = 0
		}
		metricsSince = 0
	}

	for {
		line, err := reader.ReadSlice('\n')
		if len(line) > 0 {
			n := len(line)
			if line[n-1] == '\n' {
				n--
			}
			if n > 0 && line[n-1] == '\r' {
				n--
			}
			if n > 0 {
				b := make([]byte, n)
				copy(b, line[:n])
				batch = append(batch, b)

				localBytes += uint64(n)
				localRecs++
				metricsSince++

				now := time.Now()
				if len(batch) >= batchN || now.Sub(lastPut) >= batchMs {
					flushBatch(now)
				}
				if metricsSince >= metricsEvery {
					flushMetrics()
				}
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				flushBatch(time.Now())
				flushMetrics()
				return
			}
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if time.Since(lastPut) >= batchMs {
					flushBatch(time.Now())
				}
				continue
			}
			flushBatch(time.Now())
			flushMetrics()
			return
		}
	}
}

func startWorkers(n int) {
	for i := 0; i < n; i++ {
		go func(id int) {
			b := bufPool.Get().(*bytes.Buffer)
			b.Reset()
			defer bufPool.Put(b)

			cb := &countingBuffer{buf: b}
			enc := json.NewEncoder(cb)

			var localGuestBytes uint64
			var localSinkBytes uint64
			var localSinkBytesUC uint64
			var localSinkObjects uint64

			const flushEvery = 16_384
			const flushInterval = 25 * time.Millisecond
			var since uint64
			lastFlush := time.Now()

			var m map[string]any

			for j := range jobCh {
				for _, rec := range j.batch {
					localGuestBytes += uint64(len(rec))

					m = nil
					if err := json.Unmarshal(rec, &m); err == nil && m != nil {
						var out ExampleOutput
						if s, ok := getStringAtPath(m, "msg"); ok {
							out.Msg = s
						}
						if s, ok := getStringAtPath(m, "msg.level"); ok {
							out.Level = s
						}
						if v, ok := getInt64AtPath(m, "seen"); ok {
							out.Seen = v
						}
						if v, ok := getFloat64AtPath(m, "duration"); ok {
							out.Duration = v
						}
						if s, ok := getStringAtPath(m, "source.name"); ok {
							out.Service = s
						}
						if sl, ok := getStringSliceAtPath(m, "tags"); ok {
							out.Tags = sl
						}

						before := cb.written
						_ = enc.Encode(out) // writes newline-terminated JSON
						if delta := cb.written - before; delta > 0 {
							localSinkBytes += delta
							localSinkBytesUC += delta
							localSinkObjects++
						}
					}

					since++
					if since >= flushEvery || time.Since(lastFlush) >= flushInterval {
						if localGuestBytes != 0 {
							atomic.AddUint64(&guestBytesTotalU64, localGuestBytes)
							localGuestBytes = 0
						}
						if localSinkBytes != 0 {
							atomic.AddUint64(&sinkBytesTotalU64, localSinkBytes)
							localSinkBytes = 0
						}
						if localSinkBytesUC != 0 {
							atomic.AddUint64(&sinkBytesUncompressedTotalU64, localSinkBytesUC)
							localSinkBytesUC = 0
						}
						if localSinkObjects != 0 {
							atomic.AddUint64(&sinkObjectsTotalU64, localSinkObjects)
							localSinkObjects = 0
						}
						since = 0
						lastFlush = time.Now()
					}
				}
			}
		}(i)
	}
}

func setRcvbuf(conn net.Conn, bytes int) {
	type syscallConn interface {
		SyscallConn() (syscall.RawConn, error)
	}
	if sc, ok := conn.(syscallConn); ok {
		if rc, err := sc.SyscallConn(); err == nil {
			_ = rc.Control(func(fd uintptr) {
				_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, bytes)
			})
		}
	}
}

func getStringAtPath(m map[string]any, path string) (string, bool) {
	if v, ok := findAtPath(m, path); ok {
		switch t := v.(type) {
		case string:
			return t, true
		case []byte:
			return string(t), true
		}
	}
	return "", false
}

func getFloat64AtPath(m map[string]any, path string) (float64, bool) {
	if v, ok := findAtPath(m, path); ok {
		switch t := v.(type) {
		case float64:
			return t, true
		case float32:
			return float64(t), true
		case int64:
			return float64(t), true
		case int:
			return float64(t), true
		case json.Number:
			f, err := t.Float64()
			return f, err == nil
		case string:
			f, err := strconv.ParseFloat(t, 64)
			return f, err == nil
		}
	}
	return 0, false
}

func getInt64AtPath(m map[string]any, path string) (int64, bool) {
	if v, ok := findAtPath(m, path); ok {
		switch t := v.(type) {
		case int64:
			return t, true
		case int:
			return int64(t), true
		case float64:
			return int64(t), true
		case json.Number:
			i, err := t.Int64()
			return i, err == nil
		case string:
			if i, err := strconv.ParseInt(t, 10, 64); err == nil {
				return i, true
			}
		}
	}
	return 0, false
}

func getStringSliceAtPath(m map[string]any, path string) ([]string, bool) {
	if v, ok := findAtPath(m, path); ok {
		switch t := v.(type) {
		case []string:
			return t, true
		case []any:
			out := make([]string, 0, len(t))
			for _, it := range t {
				if s, ok := it.(string); ok {
					out = append(out, s)
				}
			}
			return out, true
		}
	}
	return nil, false
}

func findAtPath(m map[string]any, path string) (any, bool) {
	parts := strings.Split(path, ".")
	var cur any = m
	for i, p := range parts {
		nextMap, ok := cur.(map[string]any)
		if !ok {
			break
		}
		v, exists := nextMap[p]
		if !exists {
			cur = nil
			break
		}
		cur = v
		if i == len(parts)-1 {
			return cur, true
		}
	}
	if v, ok := m[path]; ok {
		return v, true
	}
	return nil, false
}

func reportThroughput() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var prevBytes uint64
	var prevRecords uint64
	start := time.Now()

	for range ticker.C {
		b := atomic.LoadUint64(&bytesReadTotal)
		r := atomic.LoadUint64(&recordsReadTotal)
		deltaB := b - prevBytes
		deltaR := r - prevRecords
		prevBytes = b
		prevRecords = r

		mbPerSec := float64(deltaB) / 1_000_000.0
		totalMB := float64(b) / 1_000_000.0
		uptime := time.Since(start).Truncate(time.Second)

		log.Printf("workers=%d ingest_mb_per_s=%.3f records_per_s=%d total_mb=%.3f uptime=%s",
			runtime.GOMAXPROCS(0), mbPerSec, deltaR, totalMB, uptime)
	}
}
