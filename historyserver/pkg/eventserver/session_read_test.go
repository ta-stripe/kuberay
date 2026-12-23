package eventserver

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// fileReader is test-only: no production filesystem backend is needed for fixtures.
type fileReader struct {
	storage.StorageReader
	root       string
	delayFirst bool
}

func (r fileReader) GetContent(_ string, file string) io.Reader {
	body, err := os.Open(filepath.Join(r.root, file))
	if err != nil {
		return nil
	}
	return body
}

func (r fileReader) ListFiles(_ string, dir string) []string {
	entries, _ := os.ReadDir(filepath.Join(r.root, dir))
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			name += "/"
		}
		names = append(names, name)
	}
	return names
}

func (r fileReader) OpenContent(ctx context.Context, prefix, file string) (io.ReadCloser, error) {
	if r.delayFirst && strings.Contains(file, "-00.jsonl") {
		select {
		case <-time.After(25 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	body := r.GetContent(prefix, file)
	if body == nil {
		return nil, os.ErrNotExist
	}
	return body.(io.ReadCloser), nil
}

func (r fileReader) ListFilesContext(ctx context.Context, prefix, dir string) ([]string, error) {
	return r.ListFiles(prefix, dir), ctx.Err()
}

var syntheticInfo = utils.ClusterInfo{Name: "example", Namespace: "default", SessionName: "session"}

func writeFixture(tb testing.TB, root, name string, data []byte) {
	tb.Helper()
	name = filepath.Join(root, name)
	require.NoError(tb, os.MkdirAll(filepath.Dir(name), 0o750))
	require.NoError(tb, os.WriteFile(name, data, 0o600))
}

func canonicalTasks(snap *SessionSnapshot) {
	slices.SortFunc(snap.Tasks, func(a, b types.Task) int {
		if n := strings.Compare(a.TaskID, b.TaskID); n != 0 {
			return n
		}
		return a.TaskAttempt - b.TaskAttempt
	})
}

// legacySession retains the original full-file/map-decode path for comparison.
func legacySession(ctx context.Context, r fileReader, info utils.ClusterInfo) (*SessionSnapshot, error) {
	h := NewEventHandler(r)
	h.LoadWorkers = 1
	files, err := h.listEventFiles(ctx, info)
	if err != nil {
		return nil, err
	}
	key := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
	for _, file := range files {
		body := r.GetContent("", file)
		if body == nil {
			return nil, os.ErrNotExist
		}
		source := body
		if strings.HasSuffix(file, ".gz") {
			gz, err := gzip.NewReader(body)
			if err != nil {
				return nil, err
			}
			source = gz
		}
		raw, err := io.ReadAll(source)
		_ = body.(io.Closer).Close()
		if err != nil {
			return nil, err
		}
		events, err := DecodeEventFileBytes(file, raw)
		if err != nil {
			return nil, err
		}
		for _, event := range events {
			if event != nil {
				if err := h.storeEvent(key, event); err != nil {
					return nil, err
				}
			}
		}
	}
	return h.BuildSnapshot(info), nil
}

func TestParallelReplayMatchesSerial(t *testing.T) {
	root := t.TempDir()
	// File 0 is delayed; later files replace metadata for the same attempt.
	// Lifecycle timestamps deliberately arrive out of order and include duplicates.
	first := `{"eventType":"TASK_DEFINITION_EVENT","taskDefinitionEvent":{"taskId":"dGFzaw==","taskAttempt":2,"jobId":"am9i","taskName":"first","serializedRuntimeEnv":"repeated"}}
{"eventType":"TASK_LIFECYCLE_EVENT","taskLifecycleEvent":{"taskId":"dGFzaw==","taskAttempt":2,"jobId":"am9i","nodeId":"bm9kZQ==","stateTransitions":[{"state":"FINISHED","timestamp":"2026-01-01T00:00:02Z"}]}}
`
	second := `[{"eventType":"TASK_LIFECYCLE_EVENT","taskLifecycleEvent":{"taskId":"dGFzaw==","taskAttempt":2,"stateTransitions":[{"state":"RUNNING","timestamp":"2026-01-01T00:00:01Z"},{"state":"FINISHED","timestamp":"2026-01-01T00:00:02Z"}]}},{"eventType":"TASK_DEFINITION_EVENT","taskDefinitionEvent":{"taskId":"dGFzaw==","taskAttempt":2,"jobId":"am9i","taskName":"last","serializedRuntimeEnv":"repeated"}},{"eventType":"TASK_DEFINITION_EVENT","taskDefinitionEvent":{"taskId":"dGFzaw==","taskAttempt":0,"jobId":"am9i","taskName":"attempt zero","serializedRuntimeEnv":"repeated"}}]`
	var repeated bytes.Buffer
	repeated.WriteString(first)
	for i := range 500 {
		_, err := fmt.Fprintf(&repeated, `{"eventType":"TASK_DEFINITION_EVENT","taskDefinitionEvent":{"taskId":"b3JkZXI=","jobId":"am9i","taskName":"%04d"}}`+"\n", i)
		require.NoError(t, err)
	}
	writeFixture(t, root, "session/node/job_events/job/events-2026-01-01-00.jsonl", repeated.Bytes())
	writeFixture(t, root, "session/node/node_events/events-2026-01-01-00.jsonl", []byte(`{"eventType":"ACTOR_DEFINITION_EVENT","actorDefinitionEvent":{"actorId":"YWN0b3I=","jobId":"am9i","className":"Example"}}
{"eventType":"ACTOR_LIFECYCLE_EVENT","actorLifecycleEvent":{"actorId":"YWN0b3I=","stateTransitions":[{"state":"ALIVE","timestamp":"2026-01-01T00:00:01Z","nodeId":"bm9kZQ==","workerId":"d29ya2Vy"}]}}
{"eventType":"DRIVER_JOB_DEFINITION_EVENT","driverJobDefinitionEvent":{"jobId":"am9i","driverNodeId":"bm9kZQ=="}}
{"eventType":"DRIVER_JOB_LIFECYCLE_EVENT","driverJobLifecycleEvent":{"jobId":"am9i","stateTransitions":[{"state":"CREATED","timestamp":"2026-01-01T00:00:01Z"}]}}
{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"bm9kZQ=="}}
{"eventType":"NODE_LIFECYCLE_EVENT","nodeLifecycleEvent":{"nodeId":"bm9kZQ==","stateTransitions":[{"state":"ALIVE","timestamp":"2026-01-01T00:00:01Z"}]}}
`))
	var zipped bytes.Buffer
	gz := gzip.NewWriter(&zipped)
	_, err := gz.Write([]byte(second))
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	writeFixture(t, root, "session/node/job_events/job/events-2026-01-01-01.gz", zipped.Bytes())
	r := fileReader{root: root, delayFirst: true}
	want, err := legacySession(t.Context(), r, syntheticInfo)
	require.NoError(t, err)
	canonicalTasks(want)
	for _, workers := range []int{1, 6} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			h := NewEventHandler(r)
			h.LoadWorkers = workers
			h.ParseWorkers = 2
			require.NoError(t, h.ProcessSingleSession(t.Context(), syntheticInfo))
			got := h.TakeSnapshot(syntheticInfo)
			canonicalTasks(got)
			assert.Equal(t, want, got)
			assert.Empty(t, h.ClusterTaskMap.ClusterTaskMap)
		})
	}
}

type blockedReader struct {
	storage.StorageReader
	opened atomic.Int32
	closed atomic.Int32
}
type blockingBody struct {
	reader *blockedReader
	done   chan struct{}
	once   sync.Once
}

func (b *blockingBody) Read([]byte) (int, error) { <-b.done; return 0, io.ErrClosedPipe }
func (b *blockingBody) Close() error {
	b.once.Do(func() { b.reader.closed.Add(1); close(b.done) })
	return nil
}

func (r *blockedReader) OpenContent(context.Context, string, string) (io.ReadCloser, error) {
	r.opened.Add(1)
	return &blockingBody{reader: r, done: make(chan struct{})}, nil
}

func (*blockedReader) ListFilesContext(context.Context, string, string) ([]string, error) {
	return nil, nil
}

func TestParallelReadCancellation(t *testing.T) {
	r := &blockedReader{}
	h := NewEventHandler(r)
	h.LoadWorkers = 4
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	files := make([]string, 20)
	for i := range files {
		files[i] = fmt.Sprintf("%d.jsonl", i)
	}
	err := h.processEventFiles(ctx, "", "example", files)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, int32(4), r.opened.Load())
	assert.Equal(t, r.opened.Load(), r.closed.Load())
}

func syntheticSession(b *testing.B, files, tasks int) (fileReader, int64, int) {
	b.Helper()
	root := b.TempDir()
	runtimeEnv := `{"env_vars":{"EXAMPLE":"` + strings.Repeat("x", 995) + `"}}`
	var size int64
	for file := range files {
		var data bytes.Buffer
		encoder := json.NewEncoder(&data)
		for task := range tasks {
			id := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "task-%08d", file*tasks+task))

			definition := map[string]any{"eventType": types.TASK_DEFINITION_EVENT, "taskDefinitionEvent": map[string]any{
				"taskId": id, "taskAttempt": 0, "jobId": "am9i", "taskName": "MapBatches", "serializedRuntimeEnv": runtimeEnv,
				"taskFunc": map[string]any{"pythonFunctionDescriptor": map[string]string{"moduleName": "example", "functionName": "map_batch"}},
			}}
			lifecycle := map[string]any{"eventType": types.TASK_LIFECYCLE_EVENT, "taskLifecycleEvent": map[string]any{
				"taskId": id, "taskAttempt": 0, "jobId": "am9i", "nodeId": "bm9kZQ==",
				"stateTransitions": []types.TaskStateTransition{{State: types.RUNNING, Timestamp: time.Unix(1, 0).UTC()}, {State: types.FINISHED, Timestamp: time.Unix(2, 0).UTC()}},
			}}

			require.NoError(b, encoder.Encode(definition))
			require.NoError(b, encoder.Encode(lifecycle))
		}
		size += int64(data.Len())
		writeFixture(b, root, fmt.Sprintf("session/node/job_events/job/events-2026-01-01-00-%04d.jsonl", file), data.Bytes())
	}
	return fileReader{root: root}, size, files * tasks * 2
}

// BenchmarkSessionLoad includes filesystem reads, merges, snapshot construction,
// and snapshot encoding. Run with -benchtime=1x -count=3 -benchmem.
func BenchmarkSessionLoad(b *testing.B) {
	previous := runtime.GOMAXPROCS(3)
	defer runtime.GOMAXPROCS(previous)
	r, size, events := syntheticSession(b, 32, 2048)
	for _, mode := range []string{"legacy", "parallel"} {
		b.Run(mode, func(b *testing.B) {
			b.SetBytes(size)
			b.ReportAllocs()
			runtime.GC()
			var peak atomic.Uint64
			stop := make(chan struct{})
			sampled := make(chan struct{})
			go func() {
				defer close(sampled)
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-stop:
						return
					case <-ticker.C:
						var m runtime.MemStats
						runtime.ReadMemStats(&m)
						recordPeak(&peak, m.HeapAlloc)
					}
				}
			}()
			b.ResetTimer()
			for range b.N {
				var snap *SessionSnapshot
				var err error
				if mode == "legacy" {
					snap, err = legacySession(b.Context(), r, syntheticInfo)
				} else {
					h := NewEventHandler(r)
					h.LoadWorkers = 6
					h.ParseWorkers = 3
					err = h.ProcessSingleSession(b.Context(), syntheticInfo)
					if err == nil {
						snap = h.TakeSnapshot(syntheticInfo)
					}
				}
				require.NoError(b, err)
				var encoded []byte
				if mode == "legacy" {
					encoded, err = json.Marshal(snap)
				} else {
					encoded, err = EncodeSnapshot(snap)
				}
				require.NoError(b, err)
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				recordPeak(&peak, m.HeapAlloc)
				runtime.KeepAlive(encoded)
			}
			b.StopTimer()
			close(stop)
			<-sampled
			b.ReportMetric(float64(peak.Load())/(1024*1024), "peak-heap-MiB")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*events), "ns/event")
			b.ReportMetric(float64(size)*float64(b.N)/(1024*1024)/b.Elapsed().Seconds(), "MiB/s")
		})
	}
}

func recordPeak(peak *atomic.Uint64, value uint64) {
	for {
		old := peak.Load()
		if value <= old || peak.CompareAndSwap(old, value) {
			return
		}
	}
}
