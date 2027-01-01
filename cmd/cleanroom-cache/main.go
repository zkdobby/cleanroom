// cleanroom-cache is a virtax host service: one copy runs on every worker, and every build machine
// reaches the copy on its own worker at one address. It keeps the blobs build machines read and
// write on the worker's disk, fetches what it lacks from cleanroomd, and passes outputs on to it.
//
// The cache knows who calls from the worker: it asks WhoIs which machine has the address a
// connection comes from. A machine reads a blob only with a grant cleanroomd gave for that
// machine, and only a blob of its own action.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"cleanroom/internal/cas"
	"cleanroom/internal/grant"
	clusterpb "cleanroom/internal/vxpb/virtax/cluster"
)

type config struct {
	// cleanroomd's address for the cache, such as "http://10.0.2.15:8981".
	Upstream string `json:"upstream"`
	// The port to listen on at the service's address.
	Port int `json:"port"`
}

type caller struct{ machine, name string }

type callerKey struct{}

type cache struct {
	cfg    config
	key    string
	store  *cas.Store
	worker clusterpb.HostedClient
	http   *http.Client

	mu     sync.Mutex
	grants map[string]*grant.Grant // by token
}

func main() {
	log.SetFlags(log.Lmicroseconds)
	listen := flag.String("listen", "", "the address machines reach the service at (the worker adds it)")
	configPath := flag.String("config", "", "the service's config, as JSON (the worker adds it)")
	workerSocket := flag.String("worker", "", "the worker's socket (the worker adds it)")
	flag.Parse()

	cfg := config{Port: 80}
	if *configPath != "" {
		raw, err := os.ReadFile(*configPath)
		if err != nil {
			log.Fatal(err)
		}
		if s := strings.TrimSpace(string(raw)); s != "" && s != "null" {
			if err := json.Unmarshal(raw, &cfg); err != nil {
				log.Fatalf("the config is not the cache's: %v", err)
			}
		}
	}
	if cfg.Upstream == "" {
		log.Fatal("the config names no upstream")
	}
	key := os.Getenv("CLEANROOM_KEY")
	if key == "" {
		log.Fatal("CLEANROOM_KEY is not set: give it from a secret in cluster.toml")
	}
	data := os.Getenv("VIRTAX_DATA")
	if data == "" {
		data = "./data"
	}
	store, err := cas.Open(filepath.Join(data, "cas"))
	if err != nil {
		log.Fatal(err)
	}
	conn, err := grpc.NewClient("unix://"+*workerSocket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	c := &cache{
		cfg:    cfg,
		key:    key,
		store:  store,
		worker: clusterpb.NewHostedClient(conn),
		http:   &http.Client{Timeout: 5 * time.Minute, Transport: &http.Transport{MaxIdleConnsPerHost: 128}},
		grants: map[string]*grant.Grant{},
	}
	go c.forget()

	addr := net.JoinHostPort(*listen, fmt.Sprint(cfg.Port))
	srv := &http.Server{
		Addr:    addr,
		Handler: c.routes(),
		// The machine behind a connection cannot change while the connection is open, so the
		// worker is asked once per connection.
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return context.WithValue(ctx, callerKey{}, c.whoIs(conn.RemoteAddr()))
		},
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("cleanroom-cache on %s for worker %s, upstream %s", addr, os.Getenv("VIRTAX_NODE"), cfg.Upstream)
	log.Fatal(srv.ListenAndServe())
}

func (c *cache) whoIs(addr net.Addr) *caller {
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	placed, err := c.worker.WhoIs(ctx, &clusterpb.WhoIsRequest{Address: host})
	if err != nil {
		log.Printf("%s is no machine on this worker: %v", host, err)
		return nil
	}
	return &caller{machine: placed.Id, name: placed.Name}
}

func (c *cache) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		written, read := c.store.Counts()
		fmt.Fprintf(w, "ok worker=%s written=%d read=%d\n", os.Getenv("VIRTAX_NODE"), written, read)
	})
	mux.HandleFunc("GET /cas/{hash}/{size}", c.get)
	mux.HandleFunc("PUT /cas/{hash}/{size}", c.put)
	mux.HandleFunc("POST /cas/batch", c.batch)
	return mux
}

func digestOf(r *http.Request) (*repb.Digest, error) {
	return cas.ParseKey(r.PathValue("hash") + "/" + r.PathValue("size"))
}

// authorize finds the caller's grant and checks it is the caller's.
func (c *cache) authorize(r *http.Request) (*grant.Grant, *caller, int, error) {
	// The machine behind the connection, as the worker's WhoIs named it.
	who, _ := r.Context().Value(callerKey{}).(*caller)
	if who == nil {
		err := errors.New("the caller is no machine on this worker")
		return nil, nil, http.StatusForbidden, err
	}
	token := r.Header.Get(grant.Header)
	if token == "" {
		return nil, who, http.StatusUnauthorized, errors.New("no grant")
	}
	// cleanroomd knows every grant it gave: one machine, one action's files.
	g, err := c.grant(r.Context(), token)
	if err != nil {
		return nil, who, http.StatusForbidden, err
	}
	if g.Machine != who.machine {
		err := fmt.Errorf("the grant is for %s, and %s calls", g.Machine, who.machine)
		return nil, who, http.StatusForbidden, err
	}
	return g, who, 0, nil
}

func (c *cache) grant(ctx context.Context, token string) (*grant.Grant, error) {
	c.mu.Lock()
	g := c.grants[token]
	c.mu.Unlock()
	if g != nil && time.Now().Before(g.Expires) {
		return g, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.Upstream+"/v1/grants/"+token, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("cleanroomd does not know the grant: %s %s", resp.Status, bytes.TrimSpace(body))
	}
	g = &grant.Grant{}
	if err := json.NewDecoder(resp.Body).Decode(g); err != nil {
		return nil, err
	}
	g.Index()
	c.mu.Lock()
	c.grants[token] = g
	c.mu.Unlock()
	return g, nil
}

func (c *cache) forget() {
	for range time.Tick(time.Minute) {
		now := time.Now()
		c.mu.Lock()
		for t, g := range c.grants {
			if now.After(g.Expires) {
				delete(c.grants, t)
			}
		}
		c.mu.Unlock()
	}
}

func (c *cache) get(w http.ResponseWriter, r *http.Request) {
	d, err := digestOf(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	g, who, code, err := c.authorize(r)
	if err != nil {
		http.Error(w, err.Error(), code)
		return
	}
	if !g.MayRead(d) {
		log.Printf("%s (%s) asked for %s, which its action does not read", who.machine, who.name, cas.Key(d))
		http.Error(w, "the action does not read this blob", http.StatusForbidden)
		return
	}
	if !c.store.Has(d) {
		if err := c.fetch(r.Context(), d); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
	}
	f, err := c.store.OpenBlob(d)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprint(d.SizeBytes))
	io.Copy(w, f)
}

// fetch takes a blob from cleanroomd into the worker's store.
func (c *cache) fetch(ctx context.Context, d *repb.Digest) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.Upstream+"/v1/cas/"+cas.Key(d), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("cleanroomd answered %s for %s", resp.Status, cas.Key(d))
	}
	return c.store.PutFrom(d, resp.Body)
}

// batch answers many blobs of the caller's action in one answer. What the worker lacks it takes
// from cleanroomd in one batch first.
func (c *cache) batch(w http.ResponseWriter, r *http.Request) {
	g, who, code, err := c.authorize(r)
	if err != nil {
		http.Error(w, err.Error(), code)
		return
	}
	digests, err := cas.ReadBatchRequest(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var lack []*repb.Digest
	var total int64
	for _, d := range digests {
		if !g.MayRead(d) {
			log.Printf("%s (%s) asked for %s, which its action does not read", who.machine, who.name, cas.Key(d))
			http.Error(w, "the action does not read "+cas.Key(d), http.StatusForbidden)
			return
		}
		total += d.SizeBytes
		if !c.store.Has(d) {
			lack = append(lack, d)
		}
	}
	if len(lack) > 0 {
		if err := c.fetchBatch(r.Context(), lack); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprint(total))
	if err := c.store.WriteBatchAnswer(w, digests); err != nil {
		log.Printf("a batch for %s ended early: %v", who.machine, err)
	}
}

// fetchBatch takes many blobs from cleanroomd into the worker's store in one request.
func (c *cache) fetchBatch(ctx context.Context, digests []*repb.Digest) error {
	var body bytes.Buffer
	if err := cas.WriteBatchRequest(&body, digests); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Upstream+"/v1/cas/batch", &body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("cleanroomd answered %s for a batch of %d", resp.Status, len(digests))
	}
	blobs, err := cas.ReadBatchAnswer(resp.Body, digests)
	if err != nil {
		return err
	}
	for i, d := range digests {
		if err := c.store.Put(d, blobs[i]); err != nil {
			return err
		}
	}
	return nil
}

func (c *cache) put(w http.ResponseWriter, r *http.Request) {
	d, err := digestOf(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if _, _, code, err := c.authorize(r); err != nil {
		http.Error(w, err.Error(), code)
		return
	}
	if d.SizeBytes > 1<<30 {
		http.Error(w, "a blob of more than 1 GiB", http.StatusRequestEntityTooLarge)
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, d.SizeBytes+1))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := c.store.Put(d, data); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPut, c.cfg.Upstream+"/v1/cas/"+cas.Key(d), bytes.NewReader(data))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		http.Error(w, "cleanroomd answered "+resp.Status, http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusCreated)
}
