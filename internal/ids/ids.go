// Package ids generates unique, roughly time-ordered identifiers without
// touching crypto/rand on the hot path: a random per-process prefix plus an
// atomic counter.
package ids

import (
	"crypto/rand"
	"encoding/base32"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Gen produces IDs of the form "<tag>-<prefix><counter>".
type Gen struct {
	prefix string
	n      atomic.Uint64
}

var enc = base32.NewEncoding("0123456789abcdefghjkmnpqrstvwxyz").WithPadding(base32.NoPadding)

// New returns a generator. tag is a short human hint such as "ord" or "fil".
func New(tag string) *Gen {
	var b [5]byte
	_, _ = rand.Read(b[:])
	ts := strconv.FormatInt(time.Now().Unix()%46656, 36) // rotates every ~13h
	return &Gen{prefix: tag + "-" + strings.ToLower(enc.EncodeToString(b[:])) + ts}
}

// Next returns a new ID.
func (g *Gen) Next() string {
	n := g.n.Add(1)
	buf := make([]byte, 0, len(g.prefix)+14)
	buf = append(buf, g.prefix...)
	buf = append(buf, '.')
	buf = strconv.AppendUint(buf, n, 36)
	return string(buf)
}
