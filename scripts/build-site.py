#!/usr/bin/env python3
"""Builds site/index.html, the cleanroom demo page, from the real terminal outputs of the demo
(scripts/site-terminal.json) and the code in this repository.

    python3 scripts/build-site.py        # then deploy site/ as a static site

Needs pygments for the code blocks.
"""
import html
import json
import re
from pathlib import Path

from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import GoLexer, TOMLLexer

ROOT = Path(__file__).resolve().parent.parent
SITE = ROOT / "site"
TERM = json.loads((ROOT / "scripts" / "site-terminal.json").read_text())
VIDEO = "zJerNxHADXY"
REPO = "https://github.com/zkdobby/cleanroom"
CONTEST = "https://virtax.dev/hackathon/"


def esc(s):
    return html.escape(s, quote=False)


def terminal(where, cmds, marks=(), title=None):
    """A terminal panel. cmds is a list of commands whose output comes from site-terminal.json.
    marks are substrings whose lines are highlighted."""
    rows = []
    for c in cmds:
        rows.append(f'<span class="tl"><span class="tp">$</span> <span class="tc">{esc(c)}</span></span>')
        for line in TERM[c]:
            cls = "tl"
            if any(m in line for m in marks):
                cls = "tl hl"
            rows.append(f'<span class="{cls}">{esc(line) or "&nbsp;"}</span>')
    head = f'<div class="bar"><i></i><i></i><i></i><span>{esc(title or where)}</span></div>'
    return f'<figure class="term">{head}<pre>' + "".join(rows) + "</pre></figure>"


def code(path, first, last, hl=(), lexer=None, label=None):
    lines = (ROOT / path).read_text().splitlines()[first - 1:last]
    text = "\n".join(lines).replace("\t", "    ")
    lx = lexer or GoLexer()
    out = highlight(text, lx, HtmlFormatter(nowrap=True)).rstrip("\n").split("\n")
    rows = []
    for i, l in enumerate(out):
        n = first + i
        cls = ' class="hl"' if n in hl else ""
        rows.append(f'<span{cls}><b>{n}</b>{l or " "}</span>')
    head = f'<div class="bar"><i></i><i></i><i></i><span>{esc(label or path)}</span></div>'
    return f'<figure class="term code">{head}<pre>' + "".join(rows) + "</pre></figure>"


def snippet(text, lexer, label):
    out = highlight(text.strip("\n"), lexer, HtmlFormatter(nowrap=True)).rstrip("\n")
    head = f'<div class="bar"><i></i><i></i><i></i><span>{esc(label)}</span></div>'
    return f'<figure class="term code plain">{head}<pre>{out}</pre></figure>'


def chapter(num, slug, title, body, aside=""):
    return f'''
<section class="chapter" id="{slug}">
  <header><span class="num">{num:02d}</span><h2>{title}</h2></header>
  <div class="cols">
    <div class="text">{body}</div>
    <div class="media">{aside}</div>
  </div>
</section>'''


CLUSTER_TOML = '''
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
'''

BAZELRC = '''
build:cleanroom --remote_executor=grpc://cleanroomd.example.com:8980
build:cleanroom --remote_default_exec_properties=container-image=docker://registry.example.com/team/toolchain:ubuntu24.04
build:cleanroom --jobs=64
build:cleanroom --incompatible_strict_action_env
'''


def page():
    ch = []
    ch.append(chapter(1, "problem", "The problem", '''
<p>A remote build server runs the steps of a build on other machines. Bazel calls each step an <em>action</em>: one compile, one link or one test.</p>
<p>Most servers run actions in containers or in long-lived worker processes. The actions then share one kernel. A worker also keeps the files and processes of one action when the next one starts.</p>
<p>That is fine for your own code. It is a risk for code you do not trust, such as a pull request from a stranger. A virtual machine for every action fixes it, but a normal VM takes seconds to boot before the first compile even begins.</p>''', '''
<div class="cards">
  <div class="card"><b>One kernel</b><span>Containers on a worker share the host's kernel and its bugs.</span></div>
  <div class="card"><b>Leftovers</b><span>A long-lived worker keeps files, caches and processes between actions.</span></div>
  <div class="card"><b>Slow VMs</b><span>A fresh VM per action costs a boot and a cold toolchain.</span></div>
</div>'''))

    ch.append(chapter(2, "how", "How it works", '''
<p>Bazel already speaks the <a href="https://github.com/bazelbuild/remote-apis">Remote Execution API</a>. cleanroom is a server for it, so Bazel needs no plugin: one flag points it at <code>cleanroomd</code>.</p>
<p><code>cleanroomd</code> drives virtax through its control API. Inside each build machine a small program, <code>cleanroom-runner</code>, runs the action. On each worker a cache, <code>cleanroom-cache</code>, hands the machine its input files and takes its outputs.</p>
<h3>The life of one action</h3>
<ol class="steps">
  <li>Bazel uploads the files it lacks and asks <code>cleanroomd</code> to execute an action.</li>
  <li><code>cleanroomd</code> writes a grant: a random token bound to one machine and to the files that action reads.</li>
  <li>It takes a machine started from the toolchain's point and calls the runner through the virtax control API.</li>
  <li>The runner fetches the inputs from the cache on its own worker, with the grant.</li>
  <li>It runs the command and sends the outputs back through the cache.</li>
  <li><code>cleanroomd</code> answers Bazel and removes the machine with its disk.</li>
</ol>''', '''
<div class="flow">
  <div class="node"><small>your laptop or CI</small><b>Bazel</b></div>
  <div class="arrow">Remote Execution API</div>
  <div class="node accent"><small>cmd/cleanroomd</small><b>cleanroomd</b></div>
  <div class="arrow">virtax control API</div>
  <div class="node"><small>virtax</small><b>points, machines, disks</b></div>
  <div class="arrow">one per action</div>
  <div class="pair">
    <div class="node accent"><small>guest service</small><b>cleanroom-runner</b><span>inside each machine</span></div>
    <div class="node accent"><small>host service</small><b>cleanroom-cache</b><span>on each worker</span></div>
  </div>
</div>'''))

    ch.append(chapter(3, "services", "Two virtax services", '''
<p>virtax lets an operator add programs to a cluster in <code>cluster.toml</code>. A <em>host service</em> runs once on every worker and every machine reaches it at one address. A <em>guest service</em> runs inside each machine that is given it.</p>
<p>cleanroom uses both. The cache is a host service at <code>169.254.77.1</code>, so a build machine always talks to the copy on its own worker. The runner is a guest service: <code>cleanroomd</code> calls it through the control API and the runner hears the moments before a capture and after a start from a point.</p>''',
        snippet(CLUSTER_TOML, TOMLLexer(), "cluster.toml")
        + terminal("virtax server", ["vx host-service list", "vx guest-service list"], marks=("cleanroom",))))

    ch.append(chapter(4, "template", "A warm template", '''
<p>A virtax <em>point</em> is a snapshot of a running machine: its memory, its processors and its disks at one instant. A machine started from a point carries on where the point was.</p>
<p>For each toolchain image, <code>cleanroomd</code> boots one template machine with the runner and runs a warm-up compile, so the compiler and the system headers sit in memory. Then it captures the machine as a point and pins the point to every worker.</p>
<p>From then on every build machine starts from that point. Here a fresh <code>cleanroomd</code> makes the point and starts eight machines from it, each ready in under half a second while the others start beside it.</p>''',
        terminal("virtax server", ["cleanroom-lab start"], marks=("point pnt_",))))

    ch.append(chapter(5, "fork", "Start from a point", '''
<p>Starting a build machine is two calls to the virtax control API.</p>
<p>First an instant copy of the point's boot disk. Disks in virtax are copy-on-write, so the copy takes no time and no space up front.</p>
<p>Then a machine made from the point and the copy. It starts with the point's memory, so the runner is already listening and the toolchain is already in the page cache. Its only device is a net on a network whose egress is set to nothing.</p>''',
        code("internal/vx/vx.go", 193, 207, hl=(194, 202, 203, 204))))

    ch.append(chapter(6, "bazel", "One flag in Bazel", '''
<p>The example workspace has a <code>cleanroom</code> config. Eight of its targets write the name of the machine they ran in. One tries to open a connection to <code>1.1.1.1:443</code>.</p>
<p>The eight files name eight different machines. The connection finds no route out, because the build machines' network lets nothing leave.</p>''',
        snippet(BAZELRC, TOMLLexer(), ".bazelrc")
        + terminal("laptop", ["bazel build --config=cleanroom --noremote_accept_cached //:hello //:where //:egress",
                              "cat bazel-bin/where_*.txt bazel-bin/egress.txt"],
                   marks=("12 remote", "no route out"))))

    ch.append(chapter(7, "build", "A real build", '''
<p>This is <a href="https://github.com/abseil/abseil-cpp">abseil-cpp</a> built from scratch through cleanroom, recorded from the dashboard of <code>cleanroomd</code>.</p>
<p>Each tile is a machine. <span class="key amber">Yellow</span> is starting from the point, <span class="key blue">blue</span> is warm and waiting, <span class="key green">green</span> is running an action and <span class="key grey">grey</span> has been removed. No machine runs two actions.</p>''', '''
<figure class="shot"><video src="assets/machines.mp4" poster="assets/machines.jpg" autoplay muted loop playsinline preload="metadata" aria-label="Build machines on the cleanroomd dashboard during an abseil-cpp build"></video>
<figcaption>The build machines panel during the abseil-cpp build.</figcaption></figure>'''))

    ch.append(chapter(8, "numbers", "Numbers", '''
<p>Measured on one virtax 0.1.29 server inside a VM with nested KVM on a laptop (Intel Core Ultra 9 185H, 12 processors and 14 GiB for the server). Bare-metal workers will be faster.</p>
<p><code>cleanroomd --bench 5</code> starts five machines each way, one at a time. It runs the same first <code>g++ -O2</code> compile in each. Ready means the runner inside answers a call.</p>
<p>In a full abseil-cpp run with 16 build machines, 1,300 actions ran in 1,319 machines from one point. Under that load the worker's scheduling takes most of a start. The virtax calls themselves stay fast.</p>''', '''
<div class="stats">
  <div class="stat"><b>154 ms</b><span>a machine from the warm point is ready</span></div>
  <div class="stat"><b>992 ms</b><span>a machine booted from the image is ready</span></div>
  <div class="stat"><b>24 ms</b><span>copy the boot disk and create the machine, median under load</span></div>
  <div class="stat"><b>1,319</b><span>machines started and removed for 1,300 actions</span></div>
</div>
''' + f'''<details><summary>The benchmark output</summary>{terminal("virtax server", ["cleanroom-lab bench 5"], marks=("mean from",))}</details>
<details><summary>The full abseil-cpp run</summary>{terminal("virtax server", ["cleanroom-lab summary run3-1gib-grow.log --until 2026-12-31T19:37:30"], marks=("machines forked", "copy disk"))}</details>'''))

    ch.append(chapter(9, "memory", "Out of memory", '''
<p>Some compiles need more memory than a small machine has. The <code>hungry</code> target holds 3 GiB in a 2 GiB machine, so the machine's kernel kills it.</p>
<p>The runner reports the kill. <code>cleanroomd</code> starts a new machine from the same point and grows it to 4 GiB with virtax's live resize while it runs. The template was made with room to grow. Every machine from its point keeps that room. The action then passes.</p>
<p>A command that runs its machine out of memory without a kill is caught too. The runner ends it when the machine keeps reading pages back from disk. Then it runs again in a larger machine.</p>''',
        terminal("laptop", ["bazel clean && bazel build --config=cleanroom --noremote_accept_cached //:hungry",
                            "cat bazel-bin/hungry.txt"], marks=("held",))
        + terminal("virtax server", ["N=2 cleanroom-lab events grow resize"], marks=("GROW", "RESIZE"))))

    ch.append(chapter(10, "grants", "Who is calling", '''
<p>A build machine reads its inputs from the cache on its worker. The cache trusts nothing the machine says about itself.</p>
<p>For every connection it asks the worker <code>WhoIs</code>: which machine owns the address the connection comes from. A grant names one machine and the files of one action. The cache serves a file only when the grant belongs to the calling machine and the action reads that file.</p>
<p>The <code>snoop</code> target asks the cache for a file with a grant it made up. It gets <code>403 Forbidden</code>.</p>''',
        code("cmd/cleanroom-cache/main.go", 153, 174, hl=(155, 169, 170))
        + terminal("laptop", ["bazel build --config=cleanroom --noremote_accept_cached //:snoop", "cat bazel-bin/snoop.txt"],
                   marks=("403",))))

    ch.append(chapter(11, "virtax", "What it uses of virtax", '''
<p>Every part of cleanroom is built on virtax's four primitives and its two extension points.</p>''', '''
<table class="uses">
  <tr><th>virtax</th><th>In cleanroom</th></tr>
  <tr><td>Disk from an OCI image</td><td>The template's boot disk, one per toolchain image</td></tr>
  <tr><td>Point and pin</td><td>The warmed template, captured once and pinned to every worker</td></tr>
  <tr><td>Start from a point</td><td>A copy of the boot disk and a new machine for every action</td></tr>
  <tr><td>Live resize</td><td>More processors or memory for an action that asks for them or runs out</td></tr>
  <tr><td>Network with no egress</td><td>Every build machine, on one network with egress <code>nothing</code></td></tr>
  <tr><td>Guest service and Inside/Call</td><td>The runner and the way <code>cleanroomd</code> talks to it</td></tr>
  <tr><td>Host service, WhoIs and a secret</td><td>The cache beside the machines and the key it shares with <code>cleanroomd</code></td></tr>
  <tr><td>Labels and listing</td><td>Templates found again after a restart, leftovers removed at start</td></tr>
</table>'''))

    ch.append(chapter(12, "run", "Run it", f'''
<p>You need a virtax cluster of 0.1.29 or later (one server is enough), a registry the workers can reach, Go, Docker and Bazel. The <a href="{REPO}#run-it">README</a> has every step.</p>
<ol class="steps">
  <li>Build the three static programs and push the runner, cache and toolchain images.</li>
  <li>Save the cache key as a virtax secret.</li>
  <li>Add the two services to <code>cluster.toml</code> and run <code>virtax-install up</code>.</li>
  <li>Start <code>cleanroomd</code>, then build with <code>bazel build --config=cleanroom</code>.</li>
</ol>
<p class="note">cleanroom keeps its store on one disk with no eviction yet. One <code>cleanroomd</code> serves a build. The README says where it stops.</p>''', f'''
<a class="repo" href="{REPO}"><span>github.com/zkdobby/cleanroom</span><b>Read the code</b></a>'''))

    return "\n".join(ch)


HEAD = f'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>cleanroom: every Bazel build action in its own virtax machine</title>
<meta name="description" content="cleanroom is a remote execution server for Bazel on virtax. Each build action runs in a fresh machine started from a warm point, with no way out of its network. The machine is removed when the action ends.">
<meta property="og:title" content="cleanroom: every Bazel build action in its own virtax machine">
<meta property="og:description" content="Remote execution for Bazel on virtax. One fresh machine per action, ready in about 150 ms from a warm point.">
<meta property="og:image" content="https://cleanroom-virtax.vercel.app/assets/og.jpg">
<meta property="og:url" content="https://cleanroom-virtax.vercel.app/">
<link rel="canonical" href="https://cleanroom-virtax.vercel.app/">
<meta property="og:type" content="website">
<meta name="twitter:card" content="summary_large_image">
<meta name="theme-color" content="#0a0c10">
<link rel="icon" href="assets/icon.svg" type="image/svg+xml">
<link rel="preload" href="assets/inter.woff2" as="font" type="font/woff2" crossorigin>
<link rel="stylesheet" href="assets/site.css">
</head>
<body>
<nav class="top">
  <a class="brand" href="#"><span class="dot"></span>cleanroom</a>
  <div class="links"><a href="#how">How it works</a><a href="#numbers">Numbers</a><a href="#run">Run it</a><a href="{REPO}">GitHub</a></div>
  <a class="btn small" href="#video">Watch</a>
</nav>
<main>
<section class="hero">
  <p class="eyebrow">virtax holiday hackathon · team Dobby</p>
  <h1>Every Bazel build action in its own virtax machine.</h1>
  <p class="lead">cleanroom is a remote execution server. Bazel sends it each compile, link and test. cleanroom runs it in a fresh virtax machine that starts from a warm point in about 150 ms, with no way out of its network. The machine is removed when the action ends.</p>
  <div class="cta"><a class="btn" href="#video">Watch the demo</a><a class="btn ghost" href="{REPO}">Read the code</a></div>
  <figure class="hero-media"><video src="assets/dashboard.mp4" poster="assets/dashboard.jpg" autoplay muted loop playsinline preload="metadata" aria-label="The cleanroomd dashboard during a build of abseil-cpp"></video>
  <figcaption>cleanroomd's dashboard during a build of abseil-cpp. Each tile is a machine.</figcaption></figure>
</section>
<section class="video" id="video">
  <header><span class="num">00</span><h2>The demo</h2></header>
  <p>Two minutes and 48 seconds. Every command in it ran for real on a one-node virtax cluster.</p>
  <div class="yt" data-id="{VIDEO}" role="button" tabindex="0" aria-label="Play the demo video">
    <img src="assets/og.jpg" alt="The cleanroom demo video" loading="lazy">
    <span class="play"></span>
  </div>
</section>
'''

TAIL = f'''
</main>
<footer>
  <p><b>cleanroom</b> is open source under Apache-2.0. Built for the <a href="{CONTEST}">virtax holiday hackathon</a> by team Dobby.</p>
  <p class="dim"><a href="{REPO}">Source</a> · <a href="https://youtu.be/{VIDEO}">Video</a> · <a href="https://virtax.dev">virtax</a></p>
</footer>
<script src="assets/site.js" defer></script>
</body>
</html>
'''


def main():
    body = HEAD + page() + TAIL
    # pygments marks every token; keep the markup small and readable
    body = re.sub(r'<span class="w">(\s*)</span>', r"\1", body)
    (SITE / "index.html").write_text(body)
    print(f"wrote {SITE / 'index.html'} ({len(body) // 1024} KB)")


if __name__ == "__main__":
    main()
