package protocol

import (
	"bytes"
	"compress/gzip"
	"io"
	"sync"
)

// GzipThresholdBytes is the minimum payload size compressed before storing in Redis.
// Both Go and Ruby detect gzipped payloads via the standard 2-byte magic header (0x1f, 0x8b),
// avoiding Base64 expansion and wrapper JSON allocations.
const GzipThresholdBytes = 256

var gzipWriterPool = sync.Pool{
	New: func() interface{} {
		w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return w
	},
}

// EncodeForRedis compresses b with gzip if len(b) >= GzipThresholdBytes and compression shrinks it.
func EncodeForRedis(b []byte) []byte {
	if len(b) < GzipThresholdBytes || IsGzipped(b) {
		return b
	}
	var buf bytes.Buffer
	buf.Grow(len(b) / 2)
	gw := gzipWriterPool.Get().(*gzip.Writer)
	gw.Reset(&buf)
	_, err := gw.Write(b)
	closeErr := gw.Close()
	gzipWriterPool.Put(gw)
	if err != nil || closeErr != nil || buf.Len() >= len(b) {
		return b
	}
	return buf.Bytes()
}

// IsGzipped reports whether b begins with the RFC 1952 gzip magic bytes (0x1f, 0x8b).
func IsGzipped(b []byte) bool {
	return len(b) >= 2 && b[0] == 0x1f && b[1] == 0x8b
}

// MaybeGunzip transparently decompresses gzipped Redis payloads or returns b unchanged.
func MaybeGunzip(b []byte) ([]byte, error) {
	if !IsGzipped(b) {
		return b, nil
	}
	gr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	return io.ReadAll(gr)
}
