#!/usr/bin/env python3
"""Summarize a cleanroomd log: how long forks and actions took, from the JSON events it writes.

Usage: summarize.py cleanroomd.log [--since 2026-12-31T18:52:00] [--until 2026-12-31T19:40:00]
"""
import json
import sys


def pct(values, p):
    if not values:
        return float("nan")
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def main():
    path = sys.argv[1]
    since = sys.argv[sys.argv.index("--since") + 1] if "--since" in sys.argv else ""
    until = sys.argv[sys.argv.index("--until") + 1] if "--until" in sys.argv else "9999"
    forks, copy, running, answers = [], [], [], []
    actions, fetch, run, upload, wait, files = [], [], [], [], [], []
    failed = cached = discards = errors = 0
    first = last = None
    for line in open(path, errors="replace"):
        at = line.find("{")
        if at < 0:
            continue
        try:
            e = json.loads(line[at:])
        except ValueError:
            continue
        if e.get("at", "") < since or e.get("at", "") > until:
            continue
        kind, f = e.get("kind"), e.get("fields") or {}
        if kind in ("run", "done", "fork"):
            first = first or e["at"]
            last = e["at"]
        if kind == "fork":
            forks.append(e.get("ms", 0))
            if "copy_and_create_ms" in f:
                copy.append(float(f["copy_and_create_ms"]))
                running.append(float(f["to_running_ms"]))
                answers.append(float(f["runner_answers_ms"]))
        elif kind == "done":
            actions.append(e.get("ms", 0))
            fetch.append(float(f.get("fetch", 0)))
            run.append(float(f.get("run", 0)))
            upload.append(float(f.get("upload", 0)))
            wait.append(float(f.get("wait_ms", 0)))
            files.append(int(f.get("files", 0)))
            if f.get("exit") != "0":
                failed += 1
        elif kind == "cached":
            cached += 1
        elif kind == "discard":
            discards += 1
        elif kind == "error":
            errors += 1

    def row(name, values):
        print(f"  {name:<28} p50 {pct(values, 50):9.1f}   p90 {pct(values, 90):9.1f}   max {max(values) if values else float('nan'):9.1f}")

    print(f"from {first} to {last}")
    print(f"machines forked {len(forks)}, removed {discards}; actions run {len(actions)}, failed {failed}; cache hits {cached}; errors {errors}")
    print("milliseconds:")
    row("fork, in all", forks)
    if copy:
        row("  copy disk and create", copy)
        row("  until running", running)
        row("  until the runner answers", answers)
    row("action, call to answer", actions)
    row("  lay out inputs", fetch)
    row("  run the command", run)
    row("  upload outputs", upload)
    row("waiting for a machine", wait)
    if files:
        print(f"  files fetched from the cache per action: p50 {pct(files, 50)}, max {max(files)}")


if __name__ == "__main__":
    main()
