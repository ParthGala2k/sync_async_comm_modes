// Package ids provides short, human-readable unique IDs.
//
// We deliberately avoid external UUID libraries here so that the common module
// has zero dependencies. The IDs are not globally unique at UUID scale, but
// they are unique enough for a lab with hundreds of concurrent requests.
package ids

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// NewOrderID returns an ID like "ORD-a3f2b1c0".
// The ORD- prefix makes logs immediately scannable.
func NewOrderID() string {
	return fmt.Sprintf("ORD-%s", shortHex(4))
}

// NewEventID returns an ID like "EVT-7d9e12ab".
// Used as the idempotency key on async events (Parts B and C).
// Rule: one EventID per event emission. If you re-publish the same logical
// event (e.g. retry after a crash), you MUST use the same EventID so
// consumers can deduplicate.
func NewEventID() string {
	return fmt.Sprintf("EVT-%s", shortHex(4))
}

// shortHex returns n random bytes encoded as a lowercase hex string.
// 4 bytes → 8 hex chars → 4 billion possible values.
func shortHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand failure is catastrophic (OS-level entropy issue).
		// panic is appropriate — this should never happen in practice.
		panic("ids: crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(b)
}
