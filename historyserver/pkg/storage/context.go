package storage

import (
	"context"
	"fmt"
	"io"
	"sync"
)

// ContextReader is an optional streaming extension to StorageReader.
// Callers own the returned body and must close it.
type ContextReader interface {
	OpenContent(context.Context, string, string) (io.ReadCloser, error)
	ListFilesContext(context.Context, string, string) ([]string, error)
}

// OpenContent uses cancellable streaming when the backend supports it.
func OpenContent(ctx context.Context, r StorageReader, prefix, file string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var body io.ReadCloser
	if reader, ok := r.(ContextReader); ok {
		var err error
		body, err = reader.OpenContent(ctx, prefix, file)
		if err != nil {
			return nil, err
		}
	} else {
		content := r.GetContent(prefix, file)
		if content == nil {
			return nil, fmt.Errorf("open %s: no content", file)
		}
		var ok bool
		body, ok = content.(io.ReadCloser)
		if !ok {
			body = io.NopCloser(content)
		}
	}
	stream := &contextBody{ReadCloser: body, ctx: ctx}
	stream.stop = context.AfterFunc(ctx, func() { _ = stream.closeBody() })
	return stream, nil
}

type contextBody struct {
	io.ReadCloser
	ctx  context.Context
	once sync.Once
	stop func() bool
	err  error
}

func (r *contextBody) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReadCloser.Read(p)
}

func (r *contextBody) closeBody() error {
	r.once.Do(func() { r.err = r.ReadCloser.Close() })
	return r.err
}
func (r *contextBody) Close() error { r.stop(); return r.closeBody() }

// ListFilesContext preserves the legacy backend API as a fallback.
func ListFilesContext(ctx context.Context, r StorageReader, prefix, dir string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reader, ok := r.(ContextReader); ok {
		return reader.ListFilesContext(ctx, prefix, dir)
	}
	files := r.ListFiles(prefix, dir)
	return files, ctx.Err()
}

// BoundReader adapts legacy consumers to a load's context and remembers listing
// errors, which the original StorageReader contract cannot return.
type BoundReader struct {
	StorageReader
	ctx context.Context
	mu  sync.Mutex
	err error
}

func BindContext(ctx context.Context, r StorageReader) *BoundReader {
	return &BoundReader{StorageReader: r, ctx: ctx}
}

func (r *BoundReader) ListFiles(prefix, dir string) []string {
	files, err := ListFilesContext(r.ctx, r.StorageReader, prefix, dir)
	if err != nil {
		r.mu.Lock()
		if r.err == nil {
			r.err = err
		}
		r.mu.Unlock()
	}
	return files
}

func (r *BoundReader) GetContent(prefix, file string) io.Reader {
	body, err := OpenContent(r.ctx, r.StorageReader, prefix, file)
	if err != nil {
		return nil
	}
	return body
}
func (r *BoundReader) Err() error { r.mu.Lock(); defer r.mu.Unlock(); return r.err }
