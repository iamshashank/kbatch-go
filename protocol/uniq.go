package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strconv"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/scripts"
)

const uniqSaltV1 = "\x00uniq_salt_v1"

var (
	acquireUniqScript = redis.NewScript(scripts.Source("acquire_uniq"))
	releaseUniqScript = redis.NewScript(scripts.Source("release_uniq"))
)

// UniqOwnerToken derives a signed 64-bit base-10 integer string from jobID (byte-identical to
// Ruby's KBatch::Uniq.owner_token). Redis encodes signed int64 values inline via OBJ_ENCODING_INT
// inside robj with zero separate sds string allocation, cutting per-lock value overhead by ~48B.
func UniqOwnerToken(jobID string) string {
	return strconv.FormatInt(int64(xxhash.Sum64String(jobID)), 10)
}

// FormatUniqAckArg builds the backward-compatible uniq argument passed to ack_batch.lua:
// 24-byte binary key + ("E:" when while_executing) + compact owner token.
func FormatUniqAckArg(hexFP, jobID, uniqMode string) string {
	key, ok := UniqRedisKeyFromHex(hexFP)
	if !ok {
		return ""
	}
	if jobID == "" {
		return key
	}
	tok := UniqOwnerToken(jobID)
	if uniqMode == UniqModeWhileExecuting {
		return key + "E:" + tok
	}
	return key + tok
}

// UniqDigest computes the cross-runtime 128-bit dual-XXHash64 fingerprint for (jobType, args).
// Returns (raw16ByteBinarySuffix, hex32String).
//
// Byte-identical to Ruby's KBatch::Uniq.digest:
//  1. Recursively sorts all map keys lexicographically.
//  2. Encodes compact JSON with HTML escaping disabled (so '<', '>', '&' match Oj :compat).
//  3. Hashes jobType + "\x00" + canonicalJSON with two independent XXHash64 passes.
func UniqDigest(jobType string, args map[string]interface{}) ([]byte, string) {
	canon := CanonicalJSON(args)
	mat := make([]byte, 0, len(jobType)+1+len(canon)+len(uniqSaltV1))
	mat = append(mat, jobType...)
	mat = append(mat, 0)
	mat = append(mat, canon...)

	h1 := xxhash.Sum64(mat)
	mat = append(mat, uniqSaltV1...)
	h2 := xxhash.Sum64(mat)

	var raw [16]byte
	binary.LittleEndian.PutUint64(raw[0:8], h1)
	binary.LittleEndian.PutUint64(raw[8:16], h2)
	return raw[:], hex.EncodeToString(raw[:])
}

// UniqRedisKeyFromRaw builds the 24-byte Redis key ("kb:uniq:" + 16 raw bytes).
func UniqRedisKeyFromRaw(raw16 []byte) string {
	b := make([]byte, 0, len(KeyUniqPrefix)+len(raw16))
	b = append(b, KeyUniqPrefix...)
	b = append(b, raw16...)
	return string(b)
}

// UniqRedisKeyFromHex decodes a 32-char hex ufp from the wire envelope back into the binary Redis key.
func UniqRedisKeyFromHex(hexFP string) (string, bool) {
	if len(hexFP) != 32 {
		return "", false
	}
	raw, err := hex.DecodeString(hexFP)
	if err != nil || len(raw) != 16 {
		return "", false
	}
	return UniqRedisKeyFromRaw(raw), true
}

// CanonicalJSON produces deterministic compact UTF-8 JSON with sorted object keys and no HTML escaping.
func CanonicalJSON(v interface{}) []byte {
	if v == nil {
		return []byte("{}")
	}
	norm := normalizeValue(v)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(norm); err != nil {
		return []byte("{}")
	}
	out := buf.Bytes()
	if len(out) > 0 && out[len(out)-1] == '\n' {
		out = out[:len(out)-1]
	}
	return out
}

type orderedKV struct {
	k string
	v interface{}
}

type orderedMap []orderedKV

func (m orderedMap) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for i, kv := range m {
		if i > 0 {
			buf.WriteByte(',')
		}
		var kb bytes.Buffer
		ke := json.NewEncoder(&kb)
		ke.SetEscapeHTML(false)
		_ = ke.Encode(kv.k)
		kBytes := kb.Bytes()
		if len(kBytes) > 0 && kBytes[len(kBytes)-1] == '\n' {
			kBytes = kBytes[:len(kBytes)-1]
		}
		buf.Write(kBytes)
		buf.WriteByte(':')

		var vb bytes.Buffer
		ve := json.NewEncoder(&vb)
		ve.SetEscapeHTML(false)
		if err := ve.Encode(kv.v); err != nil {
			return nil, err
		}
		vBytes := vb.Bytes()
		if len(vBytes) > 0 && vBytes[len(vBytes)-1] == '\n' {
			vBytes = vBytes[:len(vBytes)-1]
		}
		buf.Write(vBytes)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func normalizeValue(v interface{}) interface{} {
	switch val := v.(type) {
	case map[string]interface{}:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		om := make(orderedMap, 0, len(keys))
		for _, k := range keys {
			om = append(om, orderedKV{k: k, v: normalizeValue(val[k])})
		}
		return om
	case []interface{}:
		arr := make([]interface{}, len(val))
		for i, elem := range val {
			arr[i] = normalizeValue(elem)
		}
		return arr
	default:
		return val
	}
}

// UniqLocker claims and releases cross-runtime uniqueness locks in Redis.
type UniqLocker struct {
	rdb        redis.UniversalClient
	defaultTTL time.Duration
	onFailOpen func(jobType, jobID string, err error)
}

func NewUniqLocker(rdb redis.UniversalClient, defaultTTL time.Duration, onFailOpen func(string, string, error)) *UniqLocker {
	if defaultTTL <= 0 {
		defaultTTL = 24 * time.Hour
	}
	return &UniqLocker{rdb: rdb, defaultTTL: defaultTTL, onFailOpen: onFailOpen}
}

type UniqClaimItem struct {
	JobType string
	Args    map[string]interface{}
	JobID   string
	TTL     time.Duration
}

type UniqClaimResult struct {
	Acquired bool
	HexFP    string
}

// ClaimMany pipelines uniqueness claims in chunks of 500, preserving intra-batch first-wins order.
// Fails open (with instrumentation callback) if Redis is unreachable so producers stay available.
func (l *UniqLocker) ClaimMany(ctx context.Context, items []UniqClaimItem) []UniqClaimResult {
	res := make([]UniqClaimResult, len(items))
	if len(items) == 0 {
		return res
	}
	keys := make([]string, len(items))
	seenInBatch := make(map[string]struct{}, len(items))
	localDup := make([]bool, len(items))

	for i, it := range items {
		raw, hexFP := UniqDigest(it.JobType, it.Args)
		res[i].HexFP = hexFP
		k := UniqRedisKeyFromRaw(raw)
		keys[i] = k
		if _, exists := seenInBatch[k]; exists {
			localDup[i] = true
		} else {
			seenInBatch[k] = struct{}{}
		}
	}

	if l == nil || l.rdb == nil {
		for i := range res {
			res[i].Acquired = !localDup[i]
		}
		return res
	}

	const chunkSize = 500
	for start := 0; start < len(items); start += chunkSize {
		end := start + chunkSize
		if end > len(items) {
			end = len(items)
		}
		pipe := l.rdb.Pipeline()
		cmds := make([]*redis.BoolCmd, end-start)
		for i := start; i < end; i++ {
			if localDup[i] {
				continue
			}
			ttl := items[i].TTL
			if ttl <= 0 {
				ttl = l.defaultTTL
			}
			cmds[i-start] = pipe.SetNX(ctx, keys[i], UniqOwnerToken(items[i].JobID), ttl)
		}
		_, err := pipe.Exec(ctx)
		for i := start; i < end; i++ {
			if localDup[i] {
				res[i].Acquired = false
				continue
			}
			cmd := cmds[i-start]
			ok, cmdErr := cmd.Result()
			if cmdErr != nil || (err != nil && cmdErr != nil) {
				if l.onFailOpen != nil {
					l.onFailOpen(items[i].JobType, items[i].JobID, cmdErr)
				}
				res[i].Acquired = true
				continue
			}
			res[i].Acquired = ok
		}
	}
	return res
}

// AcquireExec claims or re-enters a while_executing uniqueness lock for jobID (re-entrant if the
// same jobID was reclaimed after a lease timeout). Fails open on Redis error so workers stay live.
func (l *UniqLocker) AcquireExec(ctx context.Context, jobType, hexFP, jobID string, ttl time.Duration) bool {
	if l == nil || l.rdb == nil {
		return true
	}
	key, ok := UniqRedisKeyFromHex(hexFP)
	if !ok || jobID == "" {
		return true
	}
	if ttl <= 0 {
		ttl = l.defaultTTL
	}
	sec := int64(ttl.Seconds())
	if sec < 1 {
		sec = 1
	}
	n, err := acquireUniqScript.Run(ctx, l.rdb, []string{key}, UniqOwnerToken(jobID), sec, jobID).Int64()
	if err != nil {
		if l.onFailOpen != nil {
			l.onFailOpen(jobType, jobID, err)
		}
		return true
	}
	return n == 1
}

// ReleaseMany releases uniqueness locks only if still owned by the matching jobID (ABA-safe).
func (l *UniqLocker) ReleaseMany(ctx context.Context, pairs [][2]string) {
	if l == nil || l.rdb == nil || len(pairs) == 0 {
		return
	}
	pipe := l.rdb.Pipeline()
	queued := 0
	for _, p := range pairs {
		hexFP, jobID := p[0], p[1]
		key, ok := UniqRedisKeyFromHex(hexFP)
		if !ok || jobID == "" {
			continue
		}
		releaseUniqScript.Run(ctx, pipe, []string{key}, UniqOwnerToken(jobID), jobID)
		queued++
	}
	if queued > 0 {
		_, _ = pipe.Exec(ctx)
	}
}
