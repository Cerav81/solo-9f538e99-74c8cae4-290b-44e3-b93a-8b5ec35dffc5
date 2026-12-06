"""Recovery / restart-continuation checks for the slot-migration demo.

This is the regression suite for the Web-restart bug: progress used to live
only in the Flask process memory, so restarting Web after the first sample
key was moved made /api/status report "idle" and the next migrate call tried
the first key again.  The app now re-derives progress read-only from Redis
(slot ownership reported by every node + the actual location of each sample
key) on every /api/status and before every mutating action.

Scenarios (against a running demo):
  A. migrate one key -> restart Web -> status must show migrating with the
     first key recovered on the target -> migrate moves the *remaining* key
     -> commit with nothing dropped -> restart Web again -> status must show
     committed and reads must go straight to the new owner.
  B. while a node is unreachable (CLIENT PAUSE on the spare node, then on the
     read-path target), /api/status reports "待核对" (pending), migrate and
     commit are refused, and the batch GET still returns per-key results
     within the requested timeout; after the node recovers, refresh verifies
     again and migration continues with the remaining key.
  C. optional hard outage: SHUTDOWN the spare master and start it again
     (needs REDIS_SERVER + CLUSTER_DEMO_ROOT, as used by tests/local_up.sh).

Run (local harness started by tests/local_up.sh):

    PYTHON=/tmp/demo-venv/bin/python \\
    REDIS_SERVER=/tmp/demo-env/bin/redis-server \\
    CLUSTER_DEMO_ROOT=/tmp/cluster-demo \\
    python3 tests/test_recovery.py [base_url]

Against Docker Compose from a host with the stack up on :8080:

    WEB_RESTART_CMD="docker compose restart web" python3 tests/test_recovery.py

Exit code is 0 when every check passes.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request

REPO = __file__.rsplit("/", 2)[0]
sys.path.insert(0, REPO)

from app.resp import NodeConnection  # noqa: E402

BASE = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("DEMO_BASE_URL", "http://127.0.0.1:8080")
ROOT = os.environ.get("CLUSTER_DEMO_ROOT", "/tmp/cluster-demo")
MISSING_KEY = "{account}:does-not-exist"

failures: list[str] = []
skips: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
    if not condition:
        failures.append(name)


def skip(name: str, reason: str) -> None:
    print(f"[SKIP] {name}  ({reason})")
    skips.append(name)


def api(path: str, body: dict | None = None, timeout: float = 30.0) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST" if body is not None else "GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def read(keys: list[str], timeout_ms: int = 1500) -> dict:
    return api("/api/read", {"keys": keys, "timeout_ms": timeout_ms})


def by_key(payload: dict) -> dict[str, dict]:
    return {r["key"]: r for r in payload["results"]}


def wait_health(deadline_s: float = 40.0) -> None:
    deadline = time.monotonic() + deadline_s
    last = "not tried"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(BASE + "/healthz", timeout=2) as resp:
                if resp.status == 200:
                    return
        except OSError as exc:
            last = str(exc)
        time.sleep(0.5)
    raise RuntimeError(f"web did not become healthy at {BASE}: {last}")


def restart_web() -> None:
    """Restart only the Web process/container, leaving Redis untouched."""
    cmd = os.environ.get("WEB_RESTART_CMD")
    if cmd:
        print(f"  restarting web via: {cmd}")
        subprocess.run(cmd, shell=True, cwd=REPO, check=True, timeout=90)
    else:
        py = os.environ.get("PYTHON") or sys.executable
        script = os.path.join(REPO, "tests", "start_web.sh")
        print(f"  restarting web via {script} (PYTHON={py})")
        env = os.environ.copy()
        env["PYTHON"] = py
        env["ROOT"] = ROOT
        subprocess.run(["bash", script], cwd=REPO, env=env, check=True, timeout=90)
    wait_health()
    # Give the first status reconcile a moment? The endpoint reconciles itself.
    print("  web healthy after restart")


def node_addr(status: dict, name: str) -> tuple[str, int]:
    host, port = status["nodes"][name].rsplit(":", 1)
    return host, int(port)


def redis_cmd(status: dict, node: str, *args, timeout: float = 3.0) -> object:
    host, port = node_addr(status, node)
    conn = NodeConnection(host, port, time.monotonic() + timeout)
    try:
        return conn.command(*args)
    finally:
        conn.close()


def pause_node(status: dict, node: str, ms: int) -> None:
    reply = redis_cmd(status, node, "CLIENT", "PAUSE", ms)
    assert reply == "OK", f"CLIENT PAUSE on {node} -> {reply!r}"


def unpause_node_best_effort(status: dict, node: str) -> None:
    try:
        redis_cmd(status, node, "CLIENT", "UNPAUSE", timeout=2.0)
    except Exception as exc:  # noqa: BLE001 - pause may have expired already
        print(f"  CLIENT UNPAUSE {node} best-effort: {exc}")


def wait_status(predicate, deadline_s: float = 30.0, interval: float = 0.7) -> dict:
    deadline = time.monotonic() + deadline_s
    last: dict = {}
    while time.monotonic() < deadline:
        last = api("/api/status")
        if predicate(last):
            return last
        time.sleep(interval)
    raise AssertionError(f"status condition not met within {deadline_s}s; last phase={last.get('phase')} "
                         f"verify={last.get('verification', {}).get('state')}")


def wait_port_closed(status: dict, node: str, deadline_s: float = 10.0) -> None:
    import socket

    host, port = node_addr(status, node)
    deadline = time.monotonic() + deadline_s
    while time.monotonic() < deadline:
        sock = socket.socket()
        sock.settimeout(0.5)
        try:
            sock.connect((host, port))
        except OSError:
            return
        else:
            sock.close()
            time.sleep(0.2)
    raise AssertionError(f"{node} port {port} still accepting connections")


def redis_major(server: str) -> int:
    try:
        out = subprocess.run([server, "--version"], capture_output=True, text=True,
                             timeout=5, check=False).stdout
        import re

        match = re.search(r"v=(\d+)\.", out)
        return int(match.group(1)) if match else 0
    except Exception:  # noqa: BLE001
        return 0


def restart_redis_node(status: dict, node: str) -> None:
    """Restart a local harness redis node with the same arguments local_up.sh uses."""
    server = os.environ.get("REDIS_SERVER") or shutil.which("redis-server")
    if not server:
        raise RuntimeError("REDIS_SERVER not set and redis-server not on PATH")
    _host, port = node_addr(status, node)
    node_dir = os.path.join(ROOT, f"node-{port}")
    os.makedirs(node_dir, exist_ok=True)
    args = [
        server, "--port", str(port),
        "--cluster-enabled", "yes",
        "--cluster-config-file", "nodes.conf",
        "--cluster-node-timeout", "5000",
    ]
    # Redis 8+ only; Redis 7 rejects the directive.
    if redis_major(server) >= 8:
        args += ["--cluster-bus-port-protected-mode", "no"]
    args += [
        "--protected-mode", "no",
        "--appendonly", "no",
        "--save", "",
        "--bind", "127.0.0.1",
        "--pidfile", os.path.join(node_dir, "redis.pid"),
        "--dir", node_dir,
        "--daemonize", "yes",
        "--logfile", os.path.join(node_dir, "redis.log"),
    ]
    print(f"  restarting {node} ({server} on port {port}, dir {node_dir}, redis major {redis_major(server)})")
    subprocess.run(args, check=True, timeout=15)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            reply = redis_cmd(status, node, "PING", timeout=2.0)
            if reply == "PONG":
                return
        except Exception:  # noqa: BLE001
            time.sleep(0.3)
    raise AssertionError(f"{node} did not answer PING after restart")


def main() -> int:
    print(f"base={BASE} repo={REPO} root={ROOT}")
    initial = api("/api/status")
    slot = initial["slot"]
    source = initial["source"]
    target = initial["target"]
    keys = initial["sample_keys"]
    k0, k1 = keys[0], keys[1]
    print(f"slot={slot} source={source} target={target} keys={keys}")

    # -- clean slate --------------------------------------------------------
    reset = api("/api/reset", {})
    check("reset ok", reset["ok"], reset.get("error", ""))
    check("baseline phase idle", reset["status"]["phase"] == "idle", reset["status"]["phase"])

    # ======================================================================
    # Phase A: move one key, restart ONLY web, resume the remaining key,
    # commit with both keys, restart web again, verify committed recovery.
    # ======================================================================
    print("\n== Phase A: Web restart mid-migration ==")
    m1 = api("/api/migrate-next", {})
    check("A1 migrate first key", m1["ok"] and m1.get("migrated") == k0, str(m1.get("error")))

    restart_web()

    st = api("/api/status")  # this GET runs the read-only reconciliation
    v = st["verification"]
    check("A3 after restart: phase recovered as migrating",
          st["phase"] == "migrating", f"phase={st['phase']}")
    check("A3 after restart: verification consistent",
          v.get("state") == "ok", json.dumps(v.get("blocking"), ensure_ascii=False))
    check("A3 after restart: copied recovered to the first key only",
          st["copied"] == [k0], str(st["copied"]))
    check("A3 after restart: k0 located on target",
          v["key_positions"][k0]["present_on"] == target,
          str(v["key_positions"][k0]))
    check("A3 after restart: k1 still on source",
          v["key_positions"][k1]["present_on"] == source,
          str(v["key_positions"][k1]))
    check("A3 after restart: all nodes still report source as owner",
          v.get("owner_name") == source
          and len(set(v["owner_reports"].values())) == 1,
          f"owner_name={v.get('owner_name')} reports={v['owner_reports']}")
    check("A3 after restart: migrate button gate enabled", st["can_migrate"] is True)
    check("A3 after restart: commit gate enabled (one key moved)", st["can_commit"] is True)

    m2 = api("/api/migrate-next", {})
    check("A4 resume migrates the REMAINING key (not k0 again)",
          m2["ok"] and m2.get("migrated") == k1,
          f"migrated={m2.get('migrated')} resumed={m2.get('resumed')} err={m2.get('error')}")
    check("A4 both keys now in copied set",
          m2["status"]["copied"] == sorted([k0, k1]), str(m2["status"]["copied"]))

    during = read([k0, k1, MISSING_KEY], 1500)
    rows = by_key(during)
    check("A5 batch after resume: 2 hits + 1 miss",
          during["summary"]["hit"] == 2 and during["summary"]["miss"] == 1,
          json.dumps(during["summary"]))
    check("A5 both sample keys served by target after both moved",
          rows[k0]["status"] == "hit" and rows[k0]["served_by"] == st["nodes"][target]
          and rows[k1]["status"] == "hit" and rows[k1]["served_by"] == st["nodes"][target],
          f"k0={rows[k0]['status']}/{rows[k0]['served_by']} k1={rows[k1]['status']}/{rows[k1]['served_by']}")

    commit = api("/api/commit-slot", {})
    check("A6 commit with both keys moved succeeds",
          commit["ok"] and commit.get("dropped") == [],
          f"ok={commit['ok']} dropped={commit.get('dropped')} err={commit.get('error')}")
    check("A6 phase committed", commit["status"]["phase"] == "committed",
          commit["status"]["phase"])

    restart_web()
    stc = api("/api/status")
    vc = stc["verification"]
    check("A8 after post-commit restart: phase shows committed",
          stc["phase"] == "committed", f"phase={stc['phase']}")
    check("A8 after post-commit restart: verification ok and owner is target",
          vc.get("state") == "ok" and vc.get("owner_name") == target
          and len(set(vc["owner_reports"].values())) == 1,
          f"state={vc.get('state')} owner={vc.get('owner_name')} reports={vc['owner_reports']}")
    check("A8 after post-commit restart: both keys recovered on target",
          stc["copied"] == sorted([k0, k1]), str(stc["copied"]))

    after = read([k0, k1, MISSING_KEY], 1500)
    rows = by_key(after)
    check("A9 post-commit restart reads: samples hit on target, missing miss",
          rows[k0]["status"] == "hit" and rows[k1]["status"] == "hit"
          and rows[MISSING_KEY]["status"] == "miss",
          json.dumps(after["summary"]))
    check("A9 fresh reader has committed topology: direct reads, 3 connections",
          all(r["hops"] == [] for r in after["results"])
          and after["summary"]["connections"] == 3
          and all(r["served_by"] == stc["nodes"][target] for r in after["results"] if r["status"] == "hit"),
          json.dumps([(r["key"], r["hops"], r["served_by"]) for r in after["results"]]))

    # ======================================================================
    # Phase B: unreachable node -> 待核对, mutations refused, batch reads keep
    # their deadline; recovery -> refresh -> continuation.
    # ======================================================================
    print("\n== Phase B: node unreachable / pending verification ==")
    api("/api/reset", {})
    m = api("/api/migrate-next", {})
    check("B0 reset + migrate k0 for outage phase", m["ok"] and m.get("migrated") == k0,
          str(m.get("error")))
    st = api("/api/status")

    print("  pausing spare node3 for 9s ...")
    pause_node(st, "node3", 9000)
    pending = wait_status(lambda s: s["phase"] == "verifying"
                          and s["verification"].get("state") == "pending",
                          deadline_s=8)
    check("B3 node3 paused: status shows 待核对/pending",
          pending["verification"]["reason"] == "node_unreachable"
          and "node3" in pending["verification"]["unreachable"],
          json.dumps(pending["verification"].get("blocking"), ensure_ascii=False))

    bm = api("/api/migrate-next", {})
    bc = api("/api/commit-slot", {})
    check("B4 migrate refused while pending",
          (not bm["ok"]) and bm.get("blocked") is True, str(bm.get("error")))
    check("B4 commit refused while pending",
          (not bc["ok"]) and bc.get("blocked") is True, str(bc.get("error")))

    t0 = time.monotonic()
    batch = read([k0, k1, MISSING_KEY], 1000)
    elapsed = (time.monotonic() - t0) * 1000
    check("B5 batch GET still returns every key while pending",
          batch.get("ok") is True and len(batch["results"]) == 3
          and all(r["status"] in ("hit", "miss", "timeout", "error") for r in batch["results"]),
          json.dumps(batch.get("summary")))
    check("B5 healthy data path: k1 stays hit on source",
          by_key(batch)[k1]["status"] == "hit"
          and by_key(batch)[k1]["served_by"] == st["nodes"][source],
          str(by_key(batch)[k1]))
    check("B5 batch respects the 1000ms budget (wall %.0fms)", elapsed < 3000,
          f"elapsed={elapsed:.0f}ms summary={batch['summary'].get('elapsed_ms')}ms")
    check("B5 read response carries the pending verification state",
          batch["status"]["verification"]["state"] == "pending")

    print("  waiting for node3 pause to expire and verification to recover ...")
    recovered = wait_status(lambda s: s["verification"].get("state") == "ok"
                            and s["phase"] == "migrating", deadline_s=20)
    check("B6 after node3 recovery: verification ok, progress still k0 moved",
          recovered["copied"] == [k0], str(recovered["copied"]))

    print("  pausing READ-PATH target node2 for 9s ...")
    pause_node(recovered, target, 9000)
    pending2 = wait_status(lambda s: s["verification"].get("state") == "pending"
                            and target in s["verification"].get("unreachable", []),
                            deadline_s=8)
    check("B8 target paused: pending names the target node",
          pending2["phase"] == "verifying",
          json.dumps(pending2["verification"].get("unreachable")))

    t0 = time.monotonic()
    short = read([k0, k1, MISSING_KEY], 500)
    elapsed = (time.monotonic() - t0) * 1000
    rows = by_key(short)
    check("B9 target outage: batch returns all 3 key results",
          short.get("ok") is True and len(short["results"]) == 3,
          json.dumps(short.get("summary")))
    check("B9 target outage: unmoved k1 still hit on healthy source",
          rows[k1]["status"] == "hit", f"k1={rows[k1]['status']} {rows[k1].get('error') or ''}")
    check("B9 target outage: moved k0 converges to timeout/error within budget",
          rows[k0]["status"] in ("timeout", "error"),
          f"k0={rows[k0]['status']} hops={rows[k0]['hops']} err={rows[k0].get('error')}")
    check("B9 target outage: batch wall time within budget+slack (%.0fms)", elapsed < 2500,
          f"wall={elapsed:.0f}ms summary_elapsed={short['summary']['elapsed_ms']}ms")

    print("  waiting for node2 pause to expire ...")
    recovered2 = wait_status(lambda s: s["verification"].get("state") == "ok"
                              and s["phase"] == "migrating" and s["copied"] == [k0],
                             deadline_s=20)
    check("B10 after target recovery: resumed bookkeeping intact",
          recovered2["copied"] == [k0], str(recovered2["copied"]))

    m3 = api("/api/migrate-next", {})
    check("B11 continuation after outage moves the remaining k1",
          m3["ok"] and m3.get("migrated") == k1,
          f"migrated={m3.get('migrated')} err={m3.get('error')}")
    cf = api("/api/commit-slot", {})
    check("B11 commit after recovery succeeds with no drops",
          cf["ok"] and cf.get("dropped") == [], str(cf.get("error")))

    api("/api/reset", {})

    # ======================================================================
    # Phase C: hard node failure (SHUTDOWN) + process restart.
    # ======================================================================
    print("\n== Phase C: hard node shutdown/restart ==")
    can_control = bool(os.environ.get("REDIS_SERVER") or shutil.which("redis-server")) \
        and os.path.isdir(ROOT) and not os.environ.get("WEB_RESTART_CMD")
    if not can_control:
        skip("Phase C hard node restart", "REDIS_SERVER/CLUSTER_DEMO_ROOT unavailable or WEB_RESTART_CMD set")
    else:
        api("/api/reset", {})
        mc = api("/api/migrate-next", {})
        check("C0 reset + migrate k0", mc["ok"] and mc.get("migrated") == k0, str(mc.get("error")))
        st = api("/api/status")
        spare = "node3" if source != "node3" and target != "node3" else "node1"
        print(f"  shutting down {spare} ...")
        try:
            redis_cmd(st, spare, "SHUTDOWN", "NOSAVE", timeout=2.0)
        except Exception as exc:  # noqa: BLE001 - server closes the connection
            print(f"  shutdown reply/close: {exc}")
        wait_port_closed(st, spare)
        pc = wait_status(lambda s: s["verification"].get("state") == "pending"
                         and spare in s["verification"].get("unreachable", []), deadline_s=10)
        check("C3 hard outage: status pending with " + spare,
              pc["phase"] == "verifying", json.dumps(pc["verification"].get("unreachable")))
        cbatch = read([k0, k1], 1000)
        crows = by_key(cbatch)
        check("C4 batch read unaffected for slot keys on node1/node2",
              cbatch["summary"]["hit"] == 2
              and crows[k0]["status"] == "hit" and crows[k1]["status"] == "hit",
              json.dumps(cbatch["summary"]))
        print(f"  restarting {spare} ...")
        restart_redis_node(st, spare)
        rc = wait_status(lambda s: s["verification"].get("state") == "ok"
                          and s["phase"] == "migrating" and s["copied"] == [k0],
                         deadline_s=40)
        check("C6 after node restart: verification recovers, k0 progress intact",
              rc["copied"] == [k0], f"phase={rc['phase']} verify={rc['verification'].get('state')}")
        m4 = api("/api/migrate-next", {})
        check("C7 continuation after hard outage moves k1",
              m4["ok"] and m4.get("migrated") == k1, str(m4.get("error")))
        cc = api("/api/commit-slot", {})
        check("C7 commit after hard-outage recovery", cc["ok"], str(cc.get("error")))
        api("/api/reset", {})

    print()
    if skips:
        print(f"skipped: {skips}")
    if failures:
        print(f"{len(failures)} FAILURE(S): {failures}")
        return 1
    print("all recovery checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
