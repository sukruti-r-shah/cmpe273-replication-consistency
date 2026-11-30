"""End-to-end demo: starts both replicas, runs the three tests, saves evidence.

  Test 1  Replication          write stock=10 -> Secondary eventually matches
  Test 2  Stale read           pause replication, write stock=9 -> Secondary still says 10
  Test 3  Recovery/convergence resume replication -> Secondary catches up to 9

Usage:
  python3 demo.py

Output is printed and also written to evidence/demo_output.txt; replica server
logs go to evidence/primary.log and evidence/secondary.log.
"""

import os
import subprocess
import sys
import time
import urllib.error

import client

HERE = os.path.dirname(os.path.abspath(__file__))
EVIDENCE = os.path.join(HERE, "evidence")
LAG = "1.0"  # seconds of simulated network lag on each replication push

_out = None
_t0 = time.time()


def say(msg=""):
    line = f"[t+{time.time() - _t0:5.2f}s] {msg}" if msg else ""
    print(line, flush=True)
    _out.write(line + "\n")


def header(title):
    say()
    say("=" * 64)
    say(title)
    say("=" * 64)


def show(replica):
    r = client.read(replica)
    say(f"  client READ {replica:<9} -> stock={r['stock']}  (version={r['version']})")
    return r["stock"]


def wait_until_converged(target, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if show("secondary") == target:
            return True
        time.sleep(0.4)
    return False


def check(cond, msg):
    say(f"  [{'PASS' if cond else 'FAIL'}] {msg}")
    if not cond:
        raise SystemExit(1)


def start_servers():
    py = sys.executable
    sec_log = open(os.path.join(EVIDENCE, "secondary.log"), "w")
    pri_log = open(os.path.join(EVIDENCE, "primary.log"), "w")
    procs = [
        subprocess.Popen([py, "-u", os.path.join(HERE, "replica.py"), "--role", "secondary", "--port", "8002"],
                         stdout=sec_log, stderr=subprocess.STDOUT),
        subprocess.Popen([py, "-u", os.path.join(HERE, "replica.py"), "--role", "primary", "--port", "8001",
                          "--secondary", "http://127.0.0.1:8002", "--lag", LAG],
                         stdout=pri_log, stderr=subprocess.STDOUT),
    ]
    for name in ("secondary", "primary"):
        for _ in range(50):
            try:
                client._call(client.REPLICAS[name] + "/health")
                break
            except (urllib.error.URLError, OSError):
                time.sleep(0.1)
        else:
            raise RuntimeError(f"{name} did not start")
    return procs


def run():
    header("Setup: Primary :8001, Secondary :8002, replication lag = " + LAG + "s")
    show("primary")
    show("secondary")

    # ---------------------------------------------------------------- Test 1
    header("TEST 1: Replication (write stock=10 to Primary)")
    client.write(10)
    say("  client WRITE primary   -> stock=10")
    check(show("primary") == 10, "Primary has the new value immediately")
    say("  Secondary right after the write (replication still in flight):")
    show("secondary")
    say("  Polling Secondary until it receives the update...")
    check(wait_until_converged(10), "Secondary eventually received stock=10")
    p, s = show("primary"), show("secondary")
    check(p == s == 10, f"Both replicas agree: primary={p}, secondary={s}")

    # ---------------------------------------------------------------- Test 2
    header("TEST 2: Stale read (replication to Secondary paused)")
    client.pause_replication()
    say(f"  client PAUSE replication -> {client.replication_status()}")
    client.write(9)
    say("  client WRITE primary   -> stock=9")
    say(f"  replication status        -> {client.replication_status()}")
    stale_reads = []
    for i in range(3):
        p, s = show("primary"), show("secondary")
        stale_reads.append((p, s))
        time.sleep(1.0)
    check(all(p == 9 for p, _ in stale_reads), "Primary returns 9")
    check(all(s == 10 for _, s in stale_reads),
          "Secondary still returns 10 for 3+ seconds -> STALE READ")

    # ---------------------------------------------------------------- Test 3
    header("TEST 3: Recovery and convergence (replication resumed)")
    client.resume_replication()
    say(f"  client RESUME replication -> {client.replication_status()}")
    say("  Polling Secondary until it catches up...")
    check(wait_until_converged(9), "Secondary eventually updated to 9")
    say(f"  replication status        -> {client.replication_status()}")
    p, s = show("primary"), show("secondary")
    check(p == s == 9, f"Replicas converged: primary={p}, secondary={s}")

    header("ALL TESTS PASSED")


def main():
    global _out
    os.makedirs(EVIDENCE, exist_ok=True)
    _out = open(os.path.join(EVIDENCE, "demo_output.txt"), "w")
    procs = start_servers()
    try:
        run()
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()
        _out.close()


if __name__ == "__main__":
    main()
