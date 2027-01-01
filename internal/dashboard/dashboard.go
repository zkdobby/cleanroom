// Package dashboard serves a page that shows build machines as cleanroomd forks them, runs
// actions in them and removes them.
package dashboard

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"cleanroom/internal/feed"
)

//go:embed index.html
var page []byte

// Handler serves the page, the stats as JSON and the events as server-sent events.
func Handler(f *feed.Feed, stats func() any) http.Handler {
	started := fmt.Sprint(time.Now().UnixNano())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(stats())
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no streaming", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		past, ch, stop := f.Watch()
		defer stop()
		send := func(e feed.Event) {
			b, _ := json.Marshal(e)
			fmt.Fprintf(w, "data: %s\n\n", b)
		}
		// A page that was watching an earlier cleanroomd starts again from nothing.
		send(feed.Event{Kind: "hello", Text: started})
		if r.URL.Query().Get("past") != "0" {
			for _, e := range past {
				send(e)
			}
		}
		flusher.Flush()
		tick := time.NewTicker(15 * time.Second)
		defer tick.Stop()
		for {
			select {
			case e := <-ch:
				send(e)
				flusher.Flush()
			case <-tick.C:
				fmt.Fprint(w, ": keepalive\n\n")
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	})
	return mux
}
