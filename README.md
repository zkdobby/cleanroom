<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:0F766E,100:2563EB&height=200&section=header&text=cleanroom&fontSize=60&fontColor=ffffff&animation=fadeIn&desc=Every%20build%20action%20in%20a%20fresh%20virtax%20machine&descAlignY=62&descSize=18" alt="cleanroom banner" width="100%"/>

<a href="https://cleanroom-virtax.vercel.app"><img src="https://img.shields.io/badge/Demo_site-Open-0F766E?style=for-the-badge&logo=vercel&logoColor=white" alt="Demo site"/></a>
<a href="https://youtu.be/zJerNxHADXY"><img src="https://img.shields.io/badge/Demo_video-Watch-2563EB?style=for-the-badge&logo=youtube&logoColor=white" alt="Demo video"/></a>
<a href="https://virtax.dev/hackathon/"><img src="https://img.shields.io/badge/virtax_holiday_hackathon-2026-F59E0B?style=for-the-badge" alt="virtax holiday hackathon"/></a>
<img src="https://img.shields.io/badge/License-Apache--2.0-555555?style=for-the-badge" alt="License"/>

<h3>$\color{#0F766E}{\textsf{Remote execution for Bazel on virtax: every action runs in a fresh machine started from a warm point.}}$</h3>

<img src="docs/dashboard.png" alt="The cleanroom dashboard during a build of abseil-cpp" width="85%"/>

</div>

The [demo video](https://youtu.be/zJerNxHADXY) (2 minutes 48 seconds) shows every part below running on a one-node virtax cluster. The [demo site](https://cleanroom-virtax.vercel.app) tells the same story one step at a time, with the real terminal output of each step.

## The problem

A remote build service runs the compile and test steps of a build (Bazel calls them actions) on other machines. Common servers such as Buildbarn, BuildBuddy, EngFlow and NativeLink run those actions in containers or in long-lived worker processes. Actions then share a kernel. A worker that ran one action also keeps its files, processes and caches for the next. That is a problem for anyone who builds code they do not trust, such as pull requests from strangers. It also lets one action leak into another.

A virtual machine per action fixes both, but a normal VM takes seconds to boot. Then the toolchain still has to be read from disk before the first compile.

## What cleanroom does

cleanroom is a server for the [Remote Execution API](https://github.com/bazelbuild/remote-apis), the protocol Bazel, Buck2, Pants, reclient and recc already speak. You point Bazel at it with one flag. cleanroom runs each action in a virtax machine of its own:

1. For each toolchain image, cleanroom boots one template machine and runs a warm-up compile in it, so the compiler, the assembler and the system headers are in its memory. It captures the machine as a **point** (a snapshot with memory) and pins the point to every worker.
2. Every action gets a new machine started from that point. The machine starts with the runner already listening and the toolchain already in its page cache.
3. The machine's network lets nothing out. It reaches one address: the cache on its own worker, which hands it the action's input files and takes its outputs.
4. The machine runs exactly one action. Then cleanroom removes it with its disk.

| | Feature | What it means for the user |
|:-:|---|---|
| <img src="https://img.shields.io/badge/1-0F766E?style=flat-square" alt="1"/> | **One machine per action** | No action sees the files, processes or kernel state of another. A build of untrusted code cannot reach the rest of the build. |
| <img src="https://img.shields.io/badge/2-2563EB?style=flat-square" alt="2"/> | **Started from a warm point** | A machine is ready in about half a second on an idle worker, with the compiler already in memory. |
| <img src="https://img.shields.io/badge/3-F59E0B?style=flat-square" alt="3"/> | **No way out** | Actions have no egress. They read only their own inputs, from a cache that checks who is asking. |
| <img src="https://img.shields.io/badge/4-0F766E?style=flat-square" alt="4"/> | **Grows when it runs out** | An action the kernel kills for lack of memory runs again in a machine from the same point, grown while it runs to twice the memory. |
| <img src="https://img.shields.io/badge/5-2563EB?style=flat-square" alt="5"/> | **Standard protocol** | Any client of the Remote Execution API works unchanged. Bazel, Buck2, Pants and reclient can all use the same server. |

## How it works

```mermaid
flowchart LR
    B([Bazel]):::user -->|Remote Execution API| D[cleanroomd]:::core
    D -->|fork from point, resize, call, remove| A[(virtax control API)]:::sponsor
    A --> W
    subgraph W[virtax worker]
        direction TB
        C[cleanroom-cache<br/>host service]:::core
        M1[build machine<br/>cleanroom-runner]:::machine
        M2[build machine<br/>cleanroom-runner]:::machine
        M1 -->|inputs and outputs| C
        M2 -->|inputs and outputs| C
    end
    C -->|WhoIs| W
    C -->|blobs, grants| D
    classDef user fill:#0F766E,stroke:#0F766E,color:#ffffff
    classDef core fill:#2563EB,stroke:#2563EB,color:#ffffff
    classDef sponsor fill:#F59E0B,stroke:#F59E0B,color:#111111
    classDef machine fill:#1F2937,stroke:#2563EB,color:#ffffff
```

cleanroom has three programs. All three are static Go binaries in this repository.

| Program | Where it runs | What it does |
|---|---|---|
| [`cleanroomd`](cmd/cleanroomd/main.go) | anywhere that reaches the virtax API | Serves the Remote Execution API to Bazel: the content-addressable store, the action cache, the byte stream and execution. Keeps one template point per toolchain image and a few machines started from it. Runs each action in a machine of its own. |
| [`cleanroom-runner`](cmd/cleanroom-runner/main.go) | inside every build machine, as a virtax **guest service** | Answers cleanroomd's calls through the control API. Lays out the input root, runs the command with exactly the action's environment, uploads the outputs and answers the action's result. Hears the `before-capture` and `after-start-from-point` hooks. |
| [`cleanroom-cache`](cmd/cleanroom-cache/main.go) | on every worker, as a virtax **host service** | Every build machine reaches it at `169.254.77.1` on its own worker. It asks the worker which machine a connection comes from (`WhoIs`), checks that machine's grant, serves the action's input files from the worker's disk and passes outputs on to cleanroomd. |

What happens for one action:

1. Bazel uploads the inputs it lacks and calls `Execute`. cleanroomd checks the action cache first.
2. cleanroomd reads the action, its command and its input tree. Files up to 16 KiB travel inside the call. For the rest it writes a **grant**: a random token bound to one machine id and to the list of digests that action reads.
3. It takes a machine started from the image's point and resizes it if the action asks for more processors or memory. Then it calls the runner's `Run` through `Inside/Call` on the control API.
4. The runner fetches the larger files from `cleanroom-cache` on its worker, a few hundred at a time in one request, with the grant. It lays out the input root in the machine's memory (`/tmp`), so no input touches a disk. The cache asks the worker `WhoIs` for the caller's address. It serves a blob only when the grant belongs to that machine and the action reads that blob.
5. The runner runs the command and sends the outputs to the cache, which writes them through to cleanroomd. cleanroomd keeps the result in the action cache and answers Bazel.
6. cleanroomd removes the machine and its disk. It starts another from the point to keep the pool full.

### The virtax parts it uses

| virtax feature | How cleanroom uses it | Code |
|---|---|---|
| Disk from an OCI image | One disk per toolchain image, the template's boot disk | [`internal/vx/vx.go`](internal/vx/vx.go) `DiskFromImage` |
| Point and pin | The warmed template is captured once and pinned to every worker | [`internal/pool/pool.go`](internal/pool/pool.go) `template` |
| Start from a point | Copy of the point's boot disk, then a machine from the point and the copy, for every action | [`internal/vx/vx.go`](internal/vx/vx.go) `Fork` |
| Live resize | A machine grows to the size an action asks for. After an out-of-memory kill it grows to twice its memory. The template is made with room to grow, which every machine from its point keeps | [`internal/pool/pool.go`](internal/pool/pool.go) `Fit`, [`internal/server/execute.go`](internal/server/execute.go) |
| Network with no egress | Every build machine joins one network with `out: nothing` | [`internal/vx/vx.go`](internal/vx/vx.go) `NoEgress` |
| Guest service, hooks and `Inside/Call` | The runner and the way cleanroomd talks to it | [`cmd/cleanroom-runner/main.go`](cmd/cleanroom-runner/main.go) |
| Host service, `WhoIs` and a secret | The cache next to the machines and the key it shares with cleanroomd | [`cmd/cleanroom-cache/main.go`](cmd/cleanroom-cache/main.go) |
| Labels and listing | Template points are found again after a restart. Machines left by a crash are removed at start | [`internal/pool/pool.go`](internal/pool/pool.go) `Sweep` |
| The control API from Go | Stubs generated from the protos of the npm package `virtax` 0.1.29 | [`scripts/gen-proto.sh`](scripts/gen-proto.sh) |

## Numbers

Measured on the lab this was built on: one virtax 0.1.29 server inside a QEMU VM with nested KVM (12 processors and 14 GiB of memory) on an Intel Core Ultra 9 185H laptop. Build machines have 1 processor. Bare-metal workers will be faster.

**A machine from the point against one booted from the image.** `cleanroomd --bench 5` starts five machines each way, one at a time. It runs the same first `g++ -O2` compile in each. Ready means the runner inside answers a call.

| Started from | Ready (mean) | First compile (mean) | Total (mean) |
|---|---|---|---|
| The image's disk, booted | 992 ms | 640 ms | 1,632 ms |
| The template point | 154 ms | 617 ms | 771 ms |

**A whole build.** `bazel build --config=cleanroom --noremote_accept_cached //absl/...` on [abseil-cpp](https://github.com/abseil/abseil-cpp), with 16 build machines of 1 GiB on the 12 processors: 1,300 actions ran remotely, each in its own machine. cleanroomd started 1,319 machines from one point and removed them all. Three compiles that the kernel killed for lack of memory ran again in machines grown to 2 GiB.

| Step (abseil-cpp, under full load) | p50 | p90 |
|---|---|---|
| Start a machine from the point, in all | 1,123 ms | 1,520 ms |
| of which: copy the boot disk and create the machine | 24 ms | 53 ms |
| of which: the runner answers once the machine runs | 58 ms | 126 ms |
| Lay out the action's inputs (83 files from the cache at p50) | 617 ms | 1,635 ms |
| Upload the outputs | 22 ms | 86 ms |
| Grow a running machine to 2 or 4 GiB (live resize) | 5 to 35 ms | |

On a quiet worker a machine from the point is ready in about 150 ms. Under load most of the start is the worker scheduling the new machine's processor next to 15 busy ones.

## Security model

- **One action, one machine.** A machine runs one action and is removed. Nothing an action writes, starts or leaves in memory reaches the next action.
- **No egress.** The build machines' net device has egress `nothing`. A genrule in [`examples/hello`](examples/hello/BUILD.bazel) tries to open `1.1.1.1:443` and writes that it is blocked.
- **The cache knows who calls.** The cache does not trust anything the machine says about itself. It asks the worker which machine owns the address of the connection, once per connection.
- **A grant is worth only its own inputs.** A grant names one machine and the digests of one action's inputs. A machine that steals another's token gets nothing, since `WhoIs` names the thief. A machine with its own token can read only files it was given already.
- **The cache and cleanroomd share a key from a virtax secret store.** The host service gets it as a variable from `cluster.toml`. cleanroomd refuses calls without it.

## Run it

You need a virtax cluster of 0.1.29 or later (one server is enough, see [Try Virtax on one server](https://docs.virtax.dev/setup/install/one-server)), an image registry the workers can reach, Go 1.27 or later, Docker and Bazel.

**1. Build the programs and the images.** Replace `registry.example.com/team` with your registry.

```bash
for c in cleanroomd cleanroom-runner cleanroom-cache; do
  CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o bin/$c ./cmd/$c
done
R=registry.example.com/team
docker build -f deploy/runner.Dockerfile -t $R/cleanroom-runner:1 . && docker push $R/cleanroom-runner:1
docker build -f deploy/cache.Dockerfile -t $R/cleanroom-cache:1 . && docker push $R/cleanroom-cache:1
docker build -f deploy/toolchain-ubuntu.Dockerfile -t $R/toolchain:ubuntu24.04 deploy && docker push $R/toolchain:ubuntu24.04
```

**2. Make the key the cache and cleanroomd share, as a virtax secret.**

```bash
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > cache.key
STORE=$(vx secret store create --name cleanroom --secret CLEANROOM_KEY=cache.key --json | jq -r .id)
```

**3. Add the two services to `cluster.toml` and apply it** with `virtax-install up cluster.toml`. `upstream` is where workers reach cleanroomd. [`deploy/cluster.services.toml`](deploy/cluster.services.toml) has the same lines.

```toml
[[cluster.host_services]]
name = "cleanroom-cache"
at = "169.254.77.1"
image = "registry.example.com/team/cleanroom-cache:1"
command = ["/cleanroom-cache"]
config = { upstream = "http://10.0.0.10:8981", port = 80 }
variables = { CLEANROOM_KEY = { store = "sto_...", name = "CLEANROOM_KEY" } }

[[cluster.guest_services]]
name = "cleanroom-runner"
image = "registry.example.com/team/cleanroom-runner:1"
command = ["/cleanroom-runner"]
hooks = ["before-capture", "after-start-from-point"]
keeps = "/tmp/cleanroom"
```

Build machines are small and many, so give the workers room to promise more memory than they have, with `overcommit` and `put_away` under `[cluster.worker]`, as [Overcommit and put-away](https://docs.virtax.dev/internals/placement-and-memory) explains.

**4. Start cleanroomd.**

```bash
export VIRTAX_API=10.0.0.10 VIRTAX_API_KEY=...   # as vx takes them
./bin/cleanroomd --cache-key-file cache.key \
  --image registry.example.com/team/toolchain:ubuntu24.04 \
  --memory 1GiB --most-memory 8GiB --warm 8 --max 16 \
  --warm-command 'echo "int main(){}" > /tmp/w.cc && g++ -O2 -c /tmp/w.cc -o /tmp/w.o'
```

The dashboard is at `http://127.0.0.1:8982`. `cleanroomd --bench 10` starts ten machines from the image and ten from the point, compiles one file in each and prints the times.

**5. Build with Bazel.** [`examples/hello/.bazelrc`](examples/hello/.bazelrc) has a `cleanroom` config:

```text
build:cleanroom --remote_executor=grpc://cleanroomd.example.com:8980
build:cleanroom --remote_default_exec_properties=container-image=docker://registry.example.com/team/toolchain:ubuntu24.04
build:cleanroom --jobs=64
build:cleanroom --incompatible_strict_action_env
```

```bash
cd examples/hello && bazel build --config=cleanroom //... && cat bazel-bin/where_*.txt bazel-bin/egress.txt
```

### Platform properties

| Property | Meaning |
|---|---|
| `container-image` | The toolchain image the action runs in. Each image gets a template of its own |
| `cleanroom-cpus` | Processors for the action, up to `--most-cpus` |
| `cleanroom-memory` | Memory for the action, such as `4GiB`, up to `--most-memory` |

Set them for the whole build with `--remote_default_exec_properties`. Set them for one target with `exec_properties`.

## Project structure

```text
cmd/cleanroomd/          the Remote Execution API server and the pool of build machines (and --bench)
cmd/cleanroom-runner/    the guest service inside every build machine
cmd/cleanroom-cache/     the host service on every worker
internal/server/         CAS, action cache, byte stream, capabilities and execution
internal/pool/           templates, points, forks, live resize and the benchmark
internal/action/         laying out an input root, running a command, gathering outputs
internal/vx/             the parts of the virtax control API cleanroom calls
internal/grant/          grants that bind a machine to one action's inputs
internal/dashboard/      the live page of machines and actions
proto/cleanroom/v1/      the runner's own operations
deploy/                  Dockerfiles for the two services and the toolchain, cluster.toml lines
examples/hello/          a Bazel workspace that shows isolation, egress, memory regrowth and grants
scripts/                 code generation, a summary of cleanroomd's log and the site generator
site/                    the demo site (built by scripts/build-site.py)
third_party/             the virtax API protos
```

## What comes next

- Eviction for the store and for each worker's cache.
- Templates that follow a moving image tag, made anew when its digest changes.
- Several cleanroomd processes sharing one store, for a cluster with many workers.

## Where it stops

- cleanroomd keeps its store on one disk and has no eviction yet. A long-lived server needs a size limit.
- The workers' cache keeps what it fetched until the host service is removed.
- One cleanroomd serves the build. It finds its templates again after a restart, but it is not replicated.
- Actions run as root inside their machine. The machine is the boundary.
- The lab this was built on is one virtax server inside a nested VM on a laptop, so the numbers above are slower than on bare metal.

## What was built during the hackathon

Everything in this repository was written between 31 December 2026 and 2 January 2027 for the virtax holiday hackathon: the three programs, the runner protocol, the dashboard, the example and the scripts. Third-party code, each under its own license:

- [`third_party/virtax-proto`](third_party/virtax-proto): the virtax API protos from the npm package `virtax` 0.1.29 (Apache-2.0). One method's answer type is written in full so that `protoc` compiles it.
- The Remote Execution API Go packages from [bazelbuild/remote-apis](https://github.com/bazelbuild/remote-apis) (Apache-2.0), gRPC and protobuf for Go.

## Built with

<p>
<img src="https://img.shields.io/badge/virtax-0.1.29-F59E0B?style=for-the-badge" alt="virtax"/>
<img src="https://img.shields.io/badge/Go-1.27-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go"/>
<img src="https://img.shields.io/badge/Bazel-8-43A047?style=for-the-badge&logo=bazel&logoColor=white" alt="Bazel"/>
<img src="https://img.shields.io/badge/gRPC-Remote_Execution_API-2563EB?style=for-the-badge" alt="gRPC"/>
</p>

## Acknowledgments

The virtax team for the platform, its documentation and the SDK protos. The Bazel and Remote Execution API projects for the protocol this speaks.

## License

Apache-2.0. See [LICENSE](LICENSE).
