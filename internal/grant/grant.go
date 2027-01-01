// Package grant is what cleanroomd gives one build machine for one action: the right to read
// that action's input files from the cache on its worker, and to write its outputs.
package grant

import (
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"

	"cleanroom/internal/cas"
)

// Header carries the grant's token from the machine to the cache.
const Header = "Cleanroom-Grant"

// Grant is sent to the cache as JSON.
type Grant struct {
	Token   string    `json:"token"`
	Machine string    `json:"machine"`
	Action  string    `json:"action"`
	Reads   []string  `json:"reads"` // "hash/size" of every file the action may read
	Expires time.Time `json:"expires"`

	reads map[string]bool
}

// Index builds the set the cache checks reads against.
func (g *Grant) Index() {
	g.reads = make(map[string]bool, len(g.Reads))
	for _, k := range g.Reads {
		g.reads[k] = true
	}
}

// MayRead says whether the action reads the blob.
func (g *Grant) MayRead(d *repb.Digest) bool {
	return g.reads[cas.Key(d)]
}

// NewToken is 32 random bytes in hex.
func NewToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// Book keeps the grants cleanroomd has given and not yet taken back.
type Book struct {
	mu     sync.Mutex
	grants map[string]*Grant
}

// NewBook is an empty book.
func NewBook() *Book { return &Book{grants: map[string]*Grant{}} }

// Give records a grant for a machine and answers it.
func (b *Book) Give(machine, action string, reads []string, ttl time.Duration) *Grant {
	g := &Grant{Token: NewToken(), Machine: machine, Action: action, Reads: reads, Expires: time.Now().Add(ttl)}
	b.mu.Lock()
	b.grants[g.Token] = g
	b.mu.Unlock()
	return g
}

// Find answers the grant with this token while it lasts.
func (b *Book) Find(token string) *Grant {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := b.grants[token]
	if g == nil || time.Now().After(g.Expires) {
		delete(b.grants, token)
		return nil
	}
	return g
}

// TakeBack ends a grant.
func (b *Book) TakeBack(token string) {
	b.mu.Lock()
	delete(b.grants, token)
	b.mu.Unlock()
}
