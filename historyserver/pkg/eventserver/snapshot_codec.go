package eventserver

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
)

// EncodeSnapshot streams JSON into a compressed cache entry. Encoding each task
// independently avoids encoding/json's full-snapshot scratch buffer and copy.
func EncodeSnapshot(snap *SessionSnapshot) ([]byte, error) {
	return EncodeSnapshotContext(context.Background(), snap)
}

// EncodeSnapshotContext stops encoding when the background operation is canceled.
func EncodeSnapshotContext(ctx context.Context, snap *SessionSnapshot) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var output bytes.Buffer
	zipped, err := gzip.NewWriterLevel(&output, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if err := writeSnapshot(snapshotContextWriter{ctx: ctx, Writer: zipped}, snap); err != nil {
		_ = zipped.Close()
		return nil, err
	}
	if err := zipped.Close(); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

type snapshotContextWriter struct {
	io.Writer
	ctx context.Context
}

func (w snapshotContextWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.Writer.Write(data)
}

func writeSnapshot(w io.Writer, snap *SessionSnapshot) error {
	encoder := json.NewEncoder(w)
	if _, err := io.WriteString(w, `{"sessionKey":`); err != nil {
		return err
	}
	if err := encoder.Encode(snap.SessionKey); err != nil {
		return err
	}
	if _, err := io.WriteString(w, `,"tasks":`); err != nil {
		return err
	}
	if snap.Tasks == nil {
		if _, err := io.WriteString(w, "null"); err != nil {
			return err
		}
	} else {
		if _, err := io.WriteString(w, "["); err != nil {
			return err
		}
		for i := range snap.Tasks {
			if i > 0 {
				if _, err := io.WriteString(w, ","); err != nil {
					return err
				}
			}
			if err := encoder.Encode(&snap.Tasks[i]); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(w, "]"); err != nil {
			return err
		}
	}

	if _, err := io.WriteString(w, `,"actors":`); err != nil {
		return err
	}
	if err := writeMap(w, snap.Actors); err != nil {
		return err
	}
	if _, err := io.WriteString(w, `,"jobs":`); err != nil {
		return err
	}
	if err := writeMap(w, snap.Jobs); err != nil {
		return err
	}
	if _, err := io.WriteString(w, `,"nodes":`); err != nil {
		return err
	}
	if err := writeMap(w, snap.Nodes); err != nil {
		return err
	}
	if _, err := io.WriteString(w, `,"logEventsByJobId":`); err != nil {
		return err
	}
	if err := writeMap(w, snap.LogEventsByJobID); err != nil {
		return err
	}
	_, err := io.WriteString(w, "}")
	return err
}

func writeMap[T any](w io.Writer, values map[string]T) error {
	if values == nil {
		_, err := io.WriteString(w, "null")
		return err
	}
	if _, err := io.WriteString(w, "{"); err != nil {
		return err
	}
	encoder := json.NewEncoder(w)
	for i, key := range slices.Sorted(maps.Keys(values)) {
		if i > 0 {
			if _, err := io.WriteString(w, ","); err != nil {
				return err
			}
		}
		if err := encoder.Encode(key); err != nil {
			return err
		}
		if _, err := io.WriteString(w, ":"); err != nil {
			return err
		}
		if err := encoder.Encode(values[key]); err != nil {
			return err
		}
	}
	_, err := io.WriteString(w, "}")
	return err
}

// DecodeSnapshot interns repeated strings while decoding tasks, rather than
// temporarily allocating all repeated runtime environments for a cached session.
func DecodeSnapshot(encoded []byte) (*SessionSnapshot, error) {
	return DecodeSnapshotContext(context.Background(), encoded)
}

// DecodeSnapshotContext decodes a persisted snapshot with the session's budget.
func DecodeSnapshotContext(ctx context.Context, encoded []byte) (*SessionSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	zipped, err := gzip.NewReader(bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	defer func() { _ = zipped.Close() }()
	decoder := json.NewDecoder(zipped)
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if token != json.Delim('{') {
		return nil, fmt.Errorf("snapshot must be an object")
	}
	snap := new(SessionSnapshot)
	interner := &EventHandler{interned: make(map[string]string)}
	for decoder.More() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		switch token {
		case "sessionKey":
			err = decoder.Decode(&snap.SessionKey)
		case "tasks":
			token, err = decoder.Token()
			if err != nil {
				return nil, err
			}
			if token == nil {
				continue
			}
			if token != json.Delim('[') {
				return nil, fmt.Errorf("snapshot tasks must be an array")
			}
			snap.Tasks = []types.Task{}
			for decoder.More() {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				var task types.Task
				if err := decoder.Decode(&task); err != nil {
					return nil, err
				}
				interner.internTask(&task)
				snap.Tasks = append(snap.Tasks, task)
			}
			_, err = decoder.Token()
		case "actors":
			err = decoder.Decode(&snap.Actors)
		case "jobs":
			err = decoder.Decode(&snap.Jobs)
		case "nodes":
			err = decoder.Decode(&snap.Nodes)
		case "logEventsByJobId":
			err = decoder.Decode(&snap.LogEventsByJobID)
		default:
			var discard json.RawMessage
			err = decoder.Decode(&discard)
		}
		if err != nil {
			return nil, err
		}
	}
	if _, err := decoder.Token(); err != nil {
		return nil, err
	}
	// Consume EOF to validate the gzip trailer and reject trailing JSON.
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("snapshot has trailing data")
		}
		return nil, fmt.Errorf("snapshot trailing data: %w", err)
	}
	return snap, nil
}
