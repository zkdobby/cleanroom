// cleanroomd is a remote execution server for Bazel and every other client of the remote
// execution API. It runs each action in a fresh virtax machine started from a warm point of the
// action's toolchain image, and removes the machine when the action is done.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"cleanroom/internal/cas"
	"cleanroom/internal/dashboard"
	"cleanroom/internal/feed"
	"cleanroom/internal/pool"
	"cleanroom/internal/server"
	"cleanroom/internal/vx"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	var (
		listen       = flag.String("listen", ":8980", "where Bazel reaches the remote execution API (gRPC)")
		cacheListen  = flag.String("cache-listen", ":8981", "where the cleanroom-cache host services reach cleanroomd (HTTP)")
		dashListen   = flag.String("dashboard", "127.0.0.1:8982", "where the dashboard is served (HTTP); empty for none")
		data         = flag.String("data", "cleanroom-data", "the directory of the store")
		api          = flag.String("api", env("VIRTAX_API", ""), "the virtax control API, as vx takes it (VIRTAX_API)")
		apiKeyFile   = flag.String("api-key-file", "", "a file holding the API key (else VIRTAX_API_KEY)")
		caFile       = flag.String("ca", "", "the authority of the cluster's certificate, for an https API")
		image        = flag.String("image", "", "the image of actions that name no container-image")
		network      = flag.String("network", "cleanroom", "the virtax network build machines join, with no egress")
		cpus         = flag.Uint("cpus", 1, "processors of each build machine")
		memory       = flag.String("memory", "2GiB", "memory of each build machine")
		mostCPUs     = flag.Uint("most-cpus", 4, "processors a build machine may grow to, for actions that ask for more")
		mostMemory   = flag.String("most-memory", "8GiB", "memory a build machine may grow to, for actions that ask for more or run out")
		warm         = flag.Int("warm", 4, "build machines kept started and idle for each image")
		max          = flag.Int("max", 16, "build machines at most, idle and running")
		warmCommand  = flag.String("warm-command", "", "a shell command the template runs before its point is captured")
		keepCommand  = flag.String("keepalive", "", "the command that keeps a template machine up (default: the runner's idle mode)")
		cacheURL     = flag.String("cache-url", "http://169.254.77.1", "where build machines reach the cleanroom-cache host service")
		cacheKeyFile = flag.String("cache-key-file", "", "a file holding the key the cache host services show (else CLEANROOM_KEY)")
		pin          = flag.Bool("pin", true, "pin each template point to every worker")
		timeout      = flag.Duration("timeout", 15*time.Minute, "the timeout of actions that give none")
		parallel     = flag.Int("fetch-parallel", 32, "files each runner fetches at once")
		workDir      = flag.String("work", "/tmp/cleanroom", "where runners lay out input roots inside build machines (/tmp is memory in an oci machine)")
		prepare      = flag.Bool("prepare", true, "make the default image's template at start")
		bench        = flag.Int("bench", 0, "instead of serving: start this many machines from the image and as many from its point, compile one file in each and print the times")
		attempts     = flag.Int("attempts", 3, "how often an action whose machine failed under it is run, in all")
	)
	flag.Parse()

	key := os.Getenv("VIRTAX_API_KEY")
	if *apiKeyFile != "" {
		key = readTrimmed(*apiKeyFile)
	}
	cacheKey := os.Getenv("CLEANROOM_KEY")
	if *cacheKeyFile != "" {
		cacheKey = readTrimmed(*cacheKeyFile)
	}
	if *api == "" || key == "" {
		log.Fatal("give the control API with --api or VIRTAX_API, and its key with --api-key-file or VIRTAX_API_KEY")
	}
	if cacheKey == "" {
		log.Fatal("give the cache key with --cache-key-file or CLEANROOM_KEY: the same secret the cleanroom-cache host service is given")
	}
	mem, err := server.ParseBytes(*memory)
	if err != nil {
		log.Fatal(err)
	}
	mostMem, err := server.ParseBytes(*mostMemory)
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := vx.Dial(*api, key, *caFile)
	if err != nil {
		log.Fatal(err)
	}
	store, err := cas.Open(*data)
	if err != nil {
		log.Fatal(err)
	}
	f := feed.New(2000)
	var warmCmd, keepCmd []string
	if *warmCommand != "" {
		warmCmd = []string{"/bin/sh", "-c", *warmCommand}
	}
	if *keepCommand != "" {
		keepCmd = strings.Fields(*keepCommand)
	}
	p, err := pool.New(ctx, client, pool.Config{
		Network:      *network,
		CPUs:         uint32(*cpus),
		Memory:       mem,
		MostCPUs:     uint32(*mostCPUs),
		MostMemory:   mostMem,
		Warm:         *warm,
		Max:          *max,
		Keepalive:    keepCmd,
		WarmCommand:  warmCmd,
		Pin:          *pin,
		RunnerConfig: fmt.Sprintf(`{"work":%q,"parallel":%d}`, *workDir, *parallel),
	}, f)
	if err != nil {
		log.Fatal(err)
	}
	if *bench > 0 {
		if *image == "" {
			log.Fatal("--bench needs --image")
		}
		f.Quiet = true
		runBench(ctx, p, pool.Spec{Image: *image}, *bench)
		return
	}
	if n, err := p.Sweep(ctx); err != nil {
		log.Printf("removing build machines left from before: %v", err)
	} else if n > 0 {
		log.Printf("removed %d build machines left from before", n)
	}

	srv := server.New(server.Config{DefaultImage: *image, DefaultTimeout: *timeout, CacheURL: *cacheURL, CacheKey: cacheKey, Attempts: *attempts}, store, p, client, f)
	g := grpc.NewServer(
		grpc.MaxRecvMsgSize(16<<20),
		grpc.MaxSendMsgSize(16<<20),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	srv.Register(g)

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		log.Printf("remote execution API on %s", *listen)
		if err := g.Serve(lis); err != nil {
			log.Fatal(err)
		}
	}()
	cacheSrv := &http.Server{Addr: *cacheListen, Handler: srv.CacheHandler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("cache upstream on %s", *cacheListen)
		if err := cacheSrv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	if *dashListen != "" {
		dash := &http.Server{Addr: *dashListen, Handler: dashboard.Handler(f, func() any { return srv.Stats() }), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			log.Printf("dashboard on http://%s", *dashListen)
			if err := dash.ListenAndServe(); err != http.ErrServerClosed {
				log.Fatal(err)
			}
		}()
	}
	if *prepare && *image != "" {
		go func() {
			if _, err := p.Prepare(ctx, pool.Spec{Image: *image}); err != nil {
				log.Printf("preparing %s: %v", *image, err)
			}
		}()
	}

	<-ctx.Done()
	log.Print("stopping: removing idle build machines")
	g.GracefulStop()
	cacheSrv.Close()
	p.Drain()
}

// The command each benchmark machine runs: the first C++ compile in a new machine.
var benchCommand = []string{"/bin/sh", "-c", `printf '#include <iostream>\n#include <map>\n#include <string>\n#include <vector>\nint main() { std::map<std::string, std::vector<int>> m; m["a"].push_back(1); std::cout << m.size() << "\\n"; }\n' > /tmp/bench.cc && g++ -O2 -c /tmp/bench.cc -o /tmp/bench.o`}

func runBench(ctx context.Context, p *pool.Pool, spec pool.Spec, n int) {
	if _, err := p.Prepare(ctx, spec); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%-6s %-26s %12s %16s %10s\n", "start", "machine", "ready (ms)", "first g++ (ms)", "total (ms)")
	var sums [2][3]float64
	for i := 0; i < n; i++ {
		for k, kind := range []string{"image", "point"} {
			var t *pool.Trial
			var err error
			if kind == "image" {
				t, err = p.ColdTrial(ctx, spec, benchCommand)
			} else {
				t, err = p.WarmTrial(ctx, spec, benchCommand)
			}
			if err != nil {
				log.Fatalf("%s trial: %v", kind, err)
			}
			if t.Exit != 0 {
				log.Fatalf("%s trial: the compile ended with %d", kind, t.Exit)
			}
			r, c := float64(t.Ready.Microseconds())/1000, float64(t.Command.Microseconds())/1000
			sums[k][0] += r
			sums[k][1] += c
			sums[k][2] += r + c
			fmt.Printf("%-6s %-26s %12.1f %16.1f %10.1f\n", kind, t.Machine, r, c, r+c)
			time.Sleep(time.Second) // let the removal finish before the next machine starts
		}
	}
	fmt.Println()
	for k, kind := range []string{"image", "point"} {
		fmt.Printf("mean from %-5s %12.1f %16.1f %10.1f\n", kind, sums[k][0]/float64(n), sums[k][1]/float64(n), sums[k][2]/float64(n))
	}
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func readTrimmed(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}
