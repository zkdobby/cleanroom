// Package feed passes what cleanroomd does to whoever watches: the dashboard and the log.
package feed

import (
	"encoding/json"
	"log"
	"sync"
	"time"
)

// Event is one thing that happened.
type Event struct {
	At      time.Time         `json:"at"`
	Kind    string            `json:"kind"` // "template", "fork", "run", "done", "discard", "cached", "error"
	Machine string            `json:"machine,omitempty"`
	Action  string            `json:"action,omitempty"`
	Image   string            `json:"image,omitempty"`
	Millis  float64           `json:"ms,omitempty"`
	Text    string            `json:"text,omitempty"`
	Fields  map[string]string `json:"fields,omitempty"`
}

// Feed keeps the last events and hands new ones to subscribers.
type Feed struct {
	mu    sync.Mutex
	last  []Event
	keep  int
	subs  map[chan Event]bool
	Quiet bool
}

// New keeps the last `keep` events.
func New(keep int) *Feed { return &Feed{keep: keep, subs: map[chan Event]bool{}} }

// Say records an event.
func (f *Feed) Say(e Event) {
	if e.At.IsZero() {
		e.At = time.Now()
	}
	if !f.Quiet {
		b, _ := json.Marshal(e)
		log.Printf("%s", b)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.last = append(f.last, e)
	if len(f.last) > f.keep {
		f.last = f.last[len(f.last)-f.keep:]
	}
	for ch := range f.subs {
		select {
		case ch <- e:
		default: // a watcher that falls behind misses events rather than slowing builds
		}
	}
}

// Watch answers the events kept so far and a channel of new ones. Call the returned function to
// stop watching.
func (f *Feed) Watch() ([]Event, <-chan Event, func()) {
	ch := make(chan Event, 1024)
	f.mu.Lock()
	past := append([]Event(nil), f.last...)
	f.subs[ch] = true
	f.mu.Unlock()
	return past, ch, func() {
		f.mu.Lock()
		delete(f.subs, ch)
		f.mu.Unlock()
	}
}
