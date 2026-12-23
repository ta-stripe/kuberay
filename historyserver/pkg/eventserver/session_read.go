package eventserver

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"time"

	jsoniter "github.com/json-iterator/go"
	"github.com/sirupsen/logrus"

	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/clusterlogs"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// DefaultLoadWorkers returns the default I/O concurrency for a session load.
func DefaultLoadWorkers() int { return 2 * runtime.GOMAXPROCS(0) }

func (h *EventHandler) workers() int {
	if h.LoadWorkers > 0 {
		return h.LoadWorkers
	}
	return DefaultLoadWorkers()
}

// parallelLists keeps the backend's listing order while overlapping independent requests.
func parallelLists(ctx context.Context, dirs []string, workers int, list func(string) []string) []string {
	results := make([][]string, len(dirs))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(workers, len(dirs)) {
		wg.Go(func() {
			for i := range jobs {
				if ctx.Err() == nil {
					results[i] = list(dirs[i])
				}
			}
		})
	}
	for i := range dirs {
		select {
		case jobs <- i:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	var files []string
	for _, result := range results {
		files = append(files, result...)
	}
	return files
}

func (h *EventHandler) listEventFiles(ctx context.Context, info utils.ClusterInfo) ([]string, error) {
	prefix := h.getClusterLogPathPrefix(info)
	nodes := clusterlogs.ListSessionNodeDirs(h.reader, prefix, info.SessionName)
	jobDirs := parallelLists(ctx, nodes, h.workers(), func(node string) []string {
		dir := clusterlogs.RelJobEventsDir(info.SessionName, node, "") + "/"
		var dirs []string
		for _, entry := range h.reader.ListFiles(prefix, dir) {
			if strings.HasSuffix(entry, "/") {
				dirs = append(dirs, dir+entry)
			}
		}
		return dirs
	})
	jobFiles := parallelLists(ctx, jobDirs, h.workers(), func(dir string) []string {
		var files []string
		for _, name := range h.reader.ListFiles(prefix, dir) {
			if isValidEventFile(name) {
				files = append(files, dir+name)
			}
		}
		return files
	})
	nodeFiles := parallelLists(ctx, nodes, h.workers(), func(node string) []string {
		dir := clusterlogs.RelNodeEventsDir(info.SessionName, node) + "/"
		var files []string
		for _, name := range h.reader.ListFiles(prefix, dir) {
			if isValidEventFile(name) {
				files = append(files, dir+name)
			}
		}
		return files
	})
	if reader, ok := h.reader.(*storage.BoundReader); ok {
		if err := reader.Err(); err != nil {
			return nil, err
		}
	}
	return append(jobFiles, nodeFiles...), ctx.Err()
}

type eventBatch struct {
	events []decodedEvent
	raw    []json.RawMessage
	err    error
	end    bool
	read   bool
}

// processEventFiles uses one bounded channel per active file. Workers wait for
// merge acknowledgement before opening their next file, bounding read-ahead to
// the worker count. The consumer replays the original file/event order, because
// several existing merges intentionally use last-arriving metadata.
func (h *EventHandler) processEventFiles(ctx context.Context, prefix, key string, files []string) error {
	ctx, cancel := context.WithCancel(ctx)
	workers := min(h.workers(), len(files))
	parsers := h.ParseWorkers
	if parsers <= 0 {
		parsers = runtime.GOMAXPROCS(0)
	}

	streams := make([]chan eventBatch, len(files))
	acks := make([]chan struct{}, len(files))
	for i := range files {
		streams[i] = make(chan eventBatch, 1)
		acks[i] = make(chan struct{})
	}
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	h.interned = make(map[string]string)
	for worker := range workers {
		wg.Go(func() {
			for i := worker; i < len(files); i += workers {
				send := func(batch eventBatch) bool {
					select {
					case streams[i] <- batch:
						return true
					case <-ctx.Done():
						return false
					}
				}
				read, err := h.readEventFile(ctx, prefix, files[i], send)
				if !send(eventBatch{end: true, read: read, err: err}) {
					return
				}
				select {
				case <-acks[i]:
				case <-ctx.Done():
					return
				}
			}
		})
	}

	type parseJob struct {
		raw    []json.RawMessage
		result chan eventBatch
	}
	jobs := make(chan parseJob, parsers)
	ordered := make(chan chan eventBatch, parsers)
	for range parsers {
		wg.Go(func() {
			for job := range jobs {
				if ctx.Err() != nil {
					return
				}
				started := time.Now()
				batch := eventBatch{events: make([]decodedEvent, 0, len(job.raw))}
				for _, raw := range job.raw {
					var event *decodedEvent
					if err := jsoniter.ConfigCompatibleWithStandardLibrary.Unmarshal(raw, &event); err != nil {
						logrus.Warnf("Skipping malformed event: %v", err)
						continue
					}
					if event != nil {
						batch.events = append(batch.events, *event)
					}
				}
				h.load.Phase("decode_process", started)
				job.result <- batch
			}
		})
	}
	// Feed parse workers in source order, keeping only a bounded window of batches.
	wg.Go(func() {
		defer close(jobs)
		defer close(ordered)
		for i := range files {
			for {
				var batch eventBatch
				select {
				case batch = <-streams[i]:
				case <-ctx.Done():
					return
				}
				result := make(chan eventBatch, 1)
				if batch.end {
					result <- batch
				} else {
					select {
					case jobs <- parseJob{raw: batch.raw, result: result}:
					case <-ctx.Done():
						return
					}
				}
				select {
				case ordered <- result:
				case <-ctx.Done():
					return
				}
				if batch.end {
					close(acks[i])
					break
				}
			}
		}
	})
	read := 0
	for result := range ordered {
		var batch eventBatch
		select {
		case batch = <-result:
		case <-ctx.Done():
			return ctx.Err()
		}
		if batch.end {
			if batch.read {
				read++
			}
			if batch.err != nil {
				logrus.Errorf("Failed to read event file: %v", batch.err)
			}
			continue
		}
		started := time.Now()
		for _, event := range batch.events {
			if err := h.storeDecodedEvent(key, event); err != nil {
				logrus.Errorf("Failed to store event: %v", err)
			}
		}
		h.load.Phase("decode_process", started)
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if len(files) > 0 && read == 0 {
		return fmt.Errorf("read 0 of %d event files for %s: likely transient storage outage", len(files), key)
	}
	return ctx.Err()
}

type readState struct {
	io.Reader
	err error
}

func (r *readState) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

func (h *EventHandler) readEventFile(ctx context.Context, prefix, file string, send func(eventBatch) bool) (bool, error) {
	body, err := storage.OpenContent(ctx, h.reader, prefix, file)
	if err != nil {
		return false, err
	}
	defer func() { _ = body.Close() }()
	var source io.Reader = body
	if strings.HasSuffix(file, ".gz") {
		zipped, err := gzip.NewReader(body)
		if err != nil {
			return false, err
		}
		defer func() { _ = zipped.Close() }()
		source = zipped
	}
	state := &readState{Reader: source}
	br := bufio.NewReaderSize(state, 256*1024)
	var first byte
	for {
		first, err = br.ReadByte()
		if errors.Is(err, io.EOF) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !bytes.ContainsRune([]byte(" \t\r\n"), rune(first)) {
			break
		}
	}
	if err := br.UnreadByte(); err != nil {
		return false, err
	}
	batch := make([]json.RawMessage, 0, 128)
	batchBytes := 0
	appendEvent := func(raw json.RawMessage) error {
		batch = append(batch, raw)
		batchBytes += len(raw)
		if len(batch) == cap(batch) || batchBytes >= 1024*1024 {
			if !send(eventBatch{raw: batch}) {
				return ctx.Err()
			}
			batch = make([]json.RawMessage, 0, 128)
			batchBytes = 0
		}
		return nil
	}

	var parseErr error
	if first == '[' {
		decoder := json.NewDecoder(br)
		if _, err = decoder.Token(); err != nil {
			return state.err == nil, err
		}
		for decoder.More() {
			var event json.RawMessage
			err = decoder.Decode(&event)
			if err != nil {
				parseErr = err
				break
			}
			if err = appendEvent(event); err != nil {
				return false, err
			}
		}
		if parseErr == nil {
			_, parseErr = decoder.Token()
		}
		if parseErr == nil {
			var extra json.RawMessage
			if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
				if err == nil {
					parseErr = fmt.Errorf("unexpected trailing JSON")
				} else {
					parseErr = fmt.Errorf("unexpected trailing JSON: %w", err)
				}
			}
		}
	} else {
		scanner := bufio.NewScanner(br)
		scanner.Buffer(make([]byte, 64*1024), maxJSONLLineBytes)
		for scanner.Scan() {
			line := bytes.TrimSpace(scanner.Bytes())
			if len(line) == 0 {
				continue
			}
			event := json.RawMessage(bytes.Clone(line))
			if err := appendEvent(event); err != nil {
				return false, err
			}
		}
		parseErr = scanner.Err()
	}
	if len(batch) > 0 && !send(eventBatch{raw: batch}) {
		return false, ctx.Err()
	}
	return state.err == nil, parseErr
}
