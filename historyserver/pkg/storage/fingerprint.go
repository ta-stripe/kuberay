package storage

import "context"

// SourceFingerprinter identifies a session's complete source listing, including
// content versions. Implementations must return an error for incomplete listings.
type SourceFingerprinter interface {
	SessionFingerprint(ctx context.Context, prefix, session string) (string, error)
}
