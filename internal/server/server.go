// Package server is cleanroomd's remote execution API: the content-addressable store, the action
// cache, the byte stream and execution, where every action runs in its own virtax machine.
package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	bspb "google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc"

	"cleanroom/internal/cas"
	"cleanroom/internal/feed"
	"cleanroom/internal/grant"
	"cleanroom/internal/pool"
	"cleanroom/internal/vx"
)

// Config is what cleanroomd is told at start.
type Config struct {
	DefaultImage   string        // the image of actions that name none
	DefaultTimeout time.Duration // for actions that give no timeout
	CacheURL       string        // where machines reach the cleanroom-cache host service
	CacheKey       string        // what the cache host services show cleanroomd
	Attempts       int           // how often an action whose machine failed is run, in all
}

// Server serves the remote execution API.
type Server struct {
	repb.UnimplementedContentAddressableStorageServer
	repb.UnimplementedActionCacheServer
	repb.UnimplementedCapabilitiesServer
	repb.UnimplementedExecutionServer
	bspb.UnimplementedByteStreamServer

	cfg    Config
	store  *cas.Store
	pool   *pool.Pool
	vx     *vx.Client
	feed   *feed.Feed
	grants *grant.Book

	opsMu sync.Mutex
	ops   map[string]*operation

	ran, failed atomic.Int64
	runNanos    atomic.Int64
	forkNanos   atomic.Int64
	started     time.Time
}

// New makes a server.
func New(cfg Config, store *cas.Store, p *pool.Pool, c *vx.Client, f *feed.Feed) *Server {
	return &Server{cfg: cfg, store: store, pool: p, vx: c, feed: f, grants: grant.NewBook(), ops: map[string]*operation{}, started: time.Now()}
}

// Register adds every service to a gRPC server.
func (s *Server) Register(g *grpc.Server) {
	repb.RegisterContentAddressableStorageServer(g, s)
	repb.RegisterActionCacheServer(g, s)
	repb.RegisterCapabilitiesServer(g, s)
	repb.RegisterExecutionServer(g, s)
	bspb.RegisterByteStreamServer(g, s)
}

func (s *Server) count(ok bool, run, fork time.Duration) {
	s.ran.Add(1)
	if !ok {
		s.failed.Add(1)
	}
	s.runNanos.Add(int64(run))
	s.forkNanos.Add(int64(fork))
}

func feedEvent(kind, machine, action, text string) feed.Event {
	return feed.Event{Kind: kind, Machine: machine, Action: action, Text: text}
}

// CacheHandler is what the cleanroom-cache host services call: blobs, and the grants they check
// machines against. Every call carries the shared key.
func (s *Server) CacheHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/grants/{token}", func(w http.ResponseWriter, r *http.Request) {
		g := s.grants.Find(r.PathValue("token"))
		if g == nil {
			http.Error(w, "no such grant", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(g)
	})
	mux.HandleFunc("GET /v1/cas/{hash}/{size}", func(w http.ResponseWriter, r *http.Request) {
		d, err := cas.ParseKey(r.PathValue("hash") + "/" + r.PathValue("size"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f, err := s.store.OpenBlob(d)
		if errors.Is(err, cas.ErrMissing) {
			http.Error(w, "not in the store", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer f.Close()
		w.Header().Set("Content-Length", fmt.Sprint(d.SizeBytes))
		io.Copy(w, f)
	})
	mux.HandleFunc("POST /v1/cas/batch", func(w http.ResponseWriter, r *http.Request) {
		digests, err := cas.ReadBatchRequest(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var total int64
		for _, d := range digests {
			if !s.store.Has(d) {
				http.Error(w, cas.Key(d)+" is not in the store", http.StatusNotFound)
				return
			}
			total += d.SizeBytes
		}
		w.Header().Set("Content-Length", fmt.Sprint(total))
		s.store.WriteBatchAnswer(w, digests)
	})
	mux.HandleFunc("PUT /v1/cas/{hash}/{size}", func(w http.ResponseWriter, r *http.Request) {
		d, err := cas.ParseKey(r.PathValue("hash") + "/" + r.PathValue("size"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.store.PutFrom(d, io.LimitReader(r.Body, d.SizeBytes+1)); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		got := r.Header.Get("Authorization")
		if len(got) <= len(prefix) || subtle.ConstantTimeCompare([]byte(got[len(prefix):]), []byte(s.cfg.CacheKey)) != 1 {
			http.Error(w, "the cache key is wrong", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// Stats is cleanroomd at one moment.
type Stats struct {
	Up         string     `json:"up"`
	Ran        int64      `json:"actions_run"`
	Failed     int64      `json:"actions_failed"`
	MeanRunMs  float64    `json:"mean_action_ms"`
	MeanForkMs float64    `json:"mean_fork_ms"`
	Written    int64      `json:"store_bytes_written"`
	Pool       pool.Stats `json:"pool"`
}

// Stats answers the server's counts.
func (s *Server) Stats() Stats {
	st := Stats{Up: time.Since(s.started).Round(time.Second).String(), Ran: s.ran.Load(), Failed: s.failed.Load(), Pool: s.pool.Stats()}
	if st.Ran > 0 {
		st.MeanRunMs = float64(s.runNanos.Load()) / float64(st.Ran) / 1e6
		st.MeanForkMs = float64(s.forkNanos.Load()) / float64(st.Ran) / 1e6
	}
	st.Written, _ = s.store.Counts()
	return st
}
