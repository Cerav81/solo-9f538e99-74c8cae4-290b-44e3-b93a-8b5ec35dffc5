"""Read-only reconciliation of demo progress against Redis cluster reality.

The Web process keeps its phase/copied bookkeeping in memory (``Demo``), so
restarting only the Web container/process loses it while Redis keeps migrating
the slot.  This module re-derives the truth without writing anything:

* every configured node is probed in parallel with ``CLUSTER MYID`` and
  ``CLUSTER SLOTS`` -- the slot owner each node reports;
* every sample key is probed on every node with ``ASKING`` + ``EXISTS`` so a
  key sitting in an ``IMPORTING`` slot on the target is visible too.

The result drives the UI ("待核对" when a node is unreachable or the reported
owners disagree) and the Demo's recovered phase / copied-key set.  Nothing
here issues SETSLOT/MIGRATE/DEL/SET.
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .config import Config
from .resp import NodeConnection, ProtocolError, ReadTimedOut, RespError

STATE_OK = "ok"
STATE_PENDING = "pending"

REASON_NODE_UNREACHABLE = "node_unreachable"
REASON_OWNERSHIP_MISMATCH = "ownership_mismatch"
REASON_UNEXPECTED_OWNER = "unexpected_owner"

REASON_TEXT = {
    REASON_NODE_UNREACHABLE: "有 Redis 节点不可达，无法核对槽归属与样例键位置",
    REASON_OWNERSHIP_MISMATCH: "各节点报告的槽归属不一致，迁移状态可能处于半途",
    REASON_UNEXPECTED_OWNER: "槽归属到了源/目标之外的节点，状态无法判定",
}

PHASE_HINT_IDLE = "idle"
PHASE_HINT_MIGRATING = "migrating"
PHASE_HINT_COMMITTED = "committed"
PHASE_HINT_UNKNOWN = "unknown"


def _slot_owner(slots_reply: Any, slot: int) -> tuple[str, str, int] | None:
    """Return (node_id, ip, port) of the master owning ``slot`` in a SLOTS reply."""
    if not isinstance(slots_reply, list):
        return None
    for entry in slots_reply:
        if not isinstance(entry, list) or len(entry) < 3:
            continue
        try:
            start, end = int(entry[0]), int(entry[1])
        except (TypeError, ValueError):
            continue
        if not (start <= slot <= end):
            continue
        master = entry[2]
        if not isinstance(master, list) or len(master) < 3:
            return None
        ip_raw, port_raw, node_id_raw = master[0], master[1], master[2]
        if not isinstance(node_id_raw, bytes):
            return None
        node_id = node_id_raw.decode("utf-8", "replace")
        ip = ip_raw.decode("utf-8", "replace") if isinstance(ip_raw, bytes) else str(ip_raw)
        try:
            port = int(port_raw)
        except (TypeError, ValueError):
            return None
        return node_id, ip, port
    return None


def _probe_node(config: Config, name: str, timeout_s: float) -> dict[str, Any]:
    """Probe one configured node. Always returns a JSON-safe report dict."""
    host, port = config.nodes[name]
    report: dict[str, Any] = {
        "name": name,
        "endpoint": f"{host}:{port}",
        "reachable": False,
        "myid": None,
        "owner_id": None,
        "owner_addr": None,
        "key_checks": {},
        "error": None,
    }
    deadline = time.monotonic() + timeout_s
    try:
        conn = NodeConnection(host, port, deadline)
    except (OSError, ReadTimedOut, ProtocolError) as exc:
        report["error"] = f"connect failed: {exc}"
        return report

    try:
        try:
            myid = conn.command("CLUSTER", "MYID")
        except (ReadTimedOut, ProtocolError, OSError) as exc:
            report["error"] = f"CLUSTER MYID failed: {exc}"
            return report
        if isinstance(myid, bytes):
            myid = myid.decode("utf-8", "replace")
        if isinstance(myid, str) and myid:
            report["myid"] = myid

        try:
            slots = conn.command("CLUSTER", "SLOTS")
        except (ReadTimedOut, ProtocolError, OSError) as exc:
            report["error"] = f"CLUSTER SLOTS failed: {exc}"
            return report

        owner = _slot_owner(slots, config.slot)
        if owner is not None:
            owner_id, ip, owner_port = owner
            report["owner_id"] = owner_id
            # A bare/empty IP means Redis would advertise the peer address;
            # keep whatever the reply carries (the reader maps it as needed).
            report["owner_addr"] = f"{ip}:{owner_port}" if ip else f"{host}:{owner_port}"
        report["reachable"] = True

        for key in config.sample_keys:
            try:
                ask_reply, exists_reply = conn.commands(
                    ("ASKING",), ("EXISTS", key)
                )
            except (ReadTimedOut, ProtocolError, OSError) as exc:
                report["key_checks"][key] = {"state": "error", "error": str(exc)}
                continue
            if isinstance(ask_reply, RespError):
                report["key_checks"][key] = {
                    "state": "error", "error": f"ASKING rejected: {ask_reply.message}"
                }
                continue
            if isinstance(exists_reply, RespError):
                first = exists_reply.message.split(" ", 1)[0]
                if first in ("MOVED", "ASK"):
                    report["key_checks"][key] = {
                        "state": "redirect", "redirect": exists_reply.message
                    }
                else:
                    report["key_checks"][key] = {
                        "state": "error", "error": exists_reply.message
                    }
                continue
            try:
                present = int(exists_reply) == 1
            except (TypeError, ValueError):
                report["key_checks"][key] = {
                    "state": "error", "error": f"unexpected EXISTS reply: {exists_reply!r}"
                }
            else:
                report["key_checks"][key] = {
                    "state": "present" if present else "absent"
                }
    finally:
        conn.close()
    return report


def reconcile_cluster(config: Config, timeout_s: float | None = None) -> dict[str, Any]:
    """Probe all nodes and derive the verified phase.

    Returns a JSON-safe verification document::

        {
          "state": "ok" | "pending",
          "reason": None | REASON_*,
          "reason_text": str,
          "checked_at": epoch seconds,
          "timeout_ms": int,
          "nodes": {name: report},
          "id_to_name": {cluster_node_id: config_name},
          "owner_id", "owner_name", "owner_addr",
          "unreachable": [names],
          "owner_reports": {name: owner_id},
          "key_positions": {key: {"present_on": name|None, "present_on_list": [...]}},
          "phase_hint": idle|migrating|committed|unknown,
          "recovered_copied": [keys observed on the target],
          "blocking": [human-readable problems],
        }
    """
    timeout = config.verify_timeout_s if timeout_s is None else timeout_s
    names = list(config.nodes)
    with ThreadPoolExecutor(max_workers=len(names) or 1) as pool:
        futures = [pool.submit(_probe_node, config, name, timeout) for name in names]
        reports = [future.result() for future in futures]
    # Preserve configured node order for stable rendering.
    report_by_name = {r["name"]: r for r in reports}
    ordered = [report_by_name[name] for name in names]
    nodes = {r["name"]: r for r in ordered}

    id_to_name: dict[str, str] = {}
    for report in ordered:
        if report["myid"]:
            id_to_name[report["myid"]] = report["name"]

    unreachable = [r["name"] for r in ordered if not r["reachable"]]
    owner_reports = {r["name"]: r["owner_id"] for r in ordered if r["owner_id"]}
    owner_ids = [r["owner_id"] for r in ordered if r["owner_id"]]

    # Where each sample key actually is: the node whose ASKING+EXISTS said 1.
    key_positions: dict[str, dict[str, Any]] = {}
    for key in config.sample_keys:
        present_on = [
            r["name"]
            for r in ordered
            if r["key_checks"].get(key, {}).get("state") == "present"
        ]
        key_positions[key] = {
            "present_on": present_on[0] if len(present_on) == 1 else (present_on or None),
            "present_on_list": present_on,
        }

    result: dict[str, Any] = {
        "state": STATE_OK,
        "reason": None,
        "reason_text": "",
        "checked_at": time.time(),
        "timeout_ms": int(timeout * 1000),
        "slot": config.slot,
        "source": config.source,
        "target": config.target,
        "nodes": nodes,
        "id_to_name": id_to_name,
        "owner_id": None,
        "owner_name": None,
        "owner_addr": None,
        "unreachable": unreachable,
        "owner_reports": owner_reports,
        "key_positions": key_positions,
        "phase_hint": PHASE_HINT_UNKNOWN,
        "recovered_copied": [],
        "blocking": [],
    }

    def pending(reason: str, blocking: list[str]) -> dict[str, Any]:
        result["state"] = STATE_PENDING
        result["reason"] = reason
        result["reason_text"] = REASON_TEXT[reason]
        result["blocking"] = blocking
        return result

    if unreachable:
        return pending(
            REASON_NODE_UNREACHABLE,
            [f"{name} ({nodes[name]['endpoint']}): {nodes[name]['error'] or 'no reply'}"
             for name in unreachable],
        )

    if len(owner_ids) != len(names) or len(set(owner_ids)) > 1:
        detail = ", ".join(
            f"{name}->{owner_reports.get(name) or '?'}" for name in names
        )
        return pending(
            REASON_OWNERSHIP_MISMATCH,
            [f"slot {config.slot} owners reported: {detail}"],
        )

    owner_id = owner_ids[0]
    owner_name = id_to_name.get(owner_id)
    owner_report = next(r for r in ordered if r["owner_id"] == owner_id)
    result["owner_id"] = owner_id
    result["owner_name"] = owner_name
    result["owner_addr"] = owner_report["owner_addr"]

    if owner_name == config.target:
        result["phase_hint"] = PHASE_HINT_COMMITTED
        # After the switch, keys physically on the target are the ones that
        # were migrated (keys left on the source are dropped at commit).
        result["recovered_copied"] = [
            key for key in config.sample_keys
            if key_positions[key]["present_on"] == config.target
        ]
        return result

    if owner_name == config.source:
        moved = [
            key for key in config.sample_keys
            if key_positions[key]["present_on"] == config.target
        ]
        result["recovered_copied"] = moved
        result["phase_hint"] = (
            PHASE_HINT_MIGRATING if moved else PHASE_HINT_IDLE
        )
        return result

    return pending(
        REASON_UNEXPECTED_OWNER,
        [f"slot {config.slot} owner {owner_id} is neither "
         f"{config.source} nor {config.target}"],
    )
