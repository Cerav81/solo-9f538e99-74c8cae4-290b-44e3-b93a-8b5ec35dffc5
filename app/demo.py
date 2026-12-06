"""Demo state: cluster reader, slot-move bookkeeping, concurrent batch reads.

Progress is anchored in Redis, not in process memory: every status check and
every migration/commit action first runs a read-only reconciliation
(:mod:`app.reconcile`) of slot ownership on all nodes plus the actual
location of each sample key.  A Web restart therefore recovers the exact
point the migration reached instead of reporting "not started".
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from . import migrate, reconcile
from .cluster_reader import ClusterReader, NodeError
from .config import Config

PHASE_IDLE = "idle"
PHASE_MIGRATING = "migrating"
PHASE_COMMITTED = "committed"
PHASE_VERIFYING = "verifying"


def _unverified() -> dict:
    """Placeholder before the first read-only check (the status API checks)."""
    return {
        "state": "unchecked",
        "reason": None,
        "reason_text": "尚未核对集群状态",
        "checked_at": None,
        "nodes": {},
        "id_to_name": {},
        "owner_id": None,
        "owner_name": None,
        "owner_addr": None,
        "unreachable": [],
        "owner_reports": {},
        "key_positions": {},
        "phase_hint": reconcile.PHASE_HINT_UNKNOWN,
        "recovered_copied": [],
        "blocking": [],
    }


class Demo:
    def __init__(self, config: Config):
        self.config = config
        self.lock = threading.RLock()
        # The reader's initial CLUSTER SLOTS refresh is best-effort: if Redis
        # is briefly unavailable at boot the page must still come up and show
        # "待核对" instead of crashing the whole Web process.
        try:
            self.reader = ClusterReader(
                config.addresses(), connect_timeout=config.connect_timeout_s
            )
        except NodeError:
            self.reader = ClusterReader(
                config.addresses(),
                connect_timeout=config.connect_timeout_s,
                refresh_on_init=False,
            )
        self.copied: set[str] = set()
        self.slot_state = "stable"  # stable | moving | committed (bookkeeping)
        self.last_migration_error: str | None = None
        self.migration_log: list[str] = []
        self.verification: dict = _unverified()

    # -- status + reconciliation ---------------------------------------------
    def status(self, reconcile_now: bool = False) -> dict:
        """Build the status payload.

        ``reconcile_now=True`` runs the read-only Redis cross-check first
        (used by ``GET /api/status`` so a page refresh after a Web restart or
        after a node recovers re-derives progress from Redis).
        """
        with self.lock:
            if reconcile_now:
                self._run_reconcile_locked()
            return self._status_payload_locked()

    def _run_reconcile_locked(self, update_reader: bool = True) -> dict:
        """Probe Redis read-only and adopt the verified progress.

        Must be called with ``self.lock`` held (RLock makes re-entry safe).
        The probe itself only opens short-lived read-only connections.

        ``update_reader=False`` is used right after the in-process commit:
        the bookkeeping/verification is refreshed, but the redirect reader
        keeps the old owner so the following batch still observes the real
        ``MOVED`` redirect on the wire (the demo's teaching point).  A Web
        restart rebuilds the map from ``CLUSTER SLOTS`` anyway.
        """
        verification = reconcile.reconcile_cluster(self.config)
        self.verification = verification
        if verification["state"] == reconcile.STATE_OK:
            self._adopt_verification_locked(verification, update_reader=update_reader)
        return verification

    def _adopt_verification_locked(self, v: dict, update_reader: bool = True) -> None:
        """Make in-process bookkeeping match the verified Redis reality."""
        owner_id = v.get("owner_id")
        owner_addr = v.get("owner_addr")
        if update_reader and owner_id and owner_addr:
            host, _, port = str(owner_addr).rpartition(":")
            if host and port.isdigit():
                # Route the reader at the exact address Redis advertised.
                self.reader.learn_slot_owner(
                    self.config.slot, owner_id, (host, int(port))
                )

        hint = v.get("phase_hint")
        recovered = set(v.get("recovered_copied") or [])
        if hint == reconcile.PHASE_HINT_COMMITTED:
            # Slot ownership has switched to the target: the page must show
            # 已提交 even though this Web process never performed the commit.
            self.slot_state = "committed"
            self.copied = recovered
        elif hint == reconcile.PHASE_HINT_MIGRATING:
            # Pre-switch and at least one sample key is already on the target:
            # resume with the remaining key(s) instead of re-moving the first.
            # NOTE: slot_state uses the internal vocabulary "moving" (the API
            # phase string is "migrating" via _phase()).
            self.slot_state = "moving"
            self.copied = recovered
        elif hint == reconcile.PHASE_HINT_IDLE:
            self.slot_state = "stable"
            self.copied.clear()

    def _status_payload_locked(self) -> dict:
        v = self.verification
        phase = self._phase()
        copied = sorted(self.copied)
        all_copied = all(k in self.copied for k in self.config.sample_keys)
        pending_check = v.get("state") == reconcile.STATE_PENDING
        return {
            "phase": phase,
            "slot": self.config.slot,
            "slot_state": self.slot_state,
            "source": self.config.source,
            "target": self.config.target,
            "nodes": {name: f"{h}:{p}" for name, (h, p) in self.config.nodes.items()},
            "sample_keys": list(self.config.sample_keys),
            "copied": copied,
            "all_keys_copied": all_copied,
            "owner": self._owner_label(self.config.slot),
            "read_timeout_ms": int(self.config.read_timeout_s * 1000),
            "verify_timeout_ms": int(self.config.verify_timeout_s * 1000),
            "migration_log": list(self.migration_log),
            "last_migration_error": self.last_migration_error,
            "verification": v,
            # The UI gates the mutating buttons on these server-derived flags.
            "can_migrate": (
                not pending_check
                and phase != PHASE_COMMITTED
                and not all_copied
            ),
            "can_commit": (
                not pending_check
                and phase == PHASE_MIGRATING
                and bool(self.copied)
            ),
        }

    def _phase(self) -> str:
        # A failed cross-check is the most recent authoritative observation:
        # show 待核对 and refuse mutations until a refresh verifies again.
        if self.verification.get("state") == reconcile.STATE_PENDING:
            return PHASE_VERIFYING
        if self.slot_state == "committed":
            return PHASE_COMMITTED
        if self.slot_state == "moving":
            return PHASE_MIGRATING
        return PHASE_IDLE

    def _owner_label(self, slot: int) -> str:
        id_to_name = self.verification.get("id_to_name") or {}
        node_id = self.reader.owner_id(slot) or self.verification.get("owner_id")
        if node_id is None:
            return "unknown"
        name = id_to_name.get(node_id)
        if name:
            return name
        addr = self.reader.address_of(node_id)
        if addr is None:
            return node_id
        for name, node_addr in self.config.nodes.items():
            if node_addr == addr:
                return name
        # A MOVED learned from a container IP that is not a seed address:
        # match on the port, which is unique in the local demo cluster.
        for name, node_addr in self.config.nodes.items():
            if node_addr[1] == addr[1]:
                return name
        return f"{addr[0]}:{addr[1]}"

    def cluster_view(self) -> dict:
        """What each node itself reports for the migrated slot."""
        view: dict = {"slot": self.config.slot, "nodes": {}}
        for name, addr in self.config.nodes.items():
            entry: dict = {}
            try:
                slots = self.reader.raw_command(addr, "CLUSTER", "SLOTS")
                entry["owner_addr"] = _slot_owner_addr(slots, self.config.slot)
                entry["keys_in_slot"] = self.reader.raw_command(
                    addr, "CLUSTER", "COUNTKEYSINSLOT", self.config.slot
                )
                entry["slot_flags"] = _slot_flags(slots, self.config.slot)
            except Exception as exc:  # noqa: BLE001 - diagnostic endpoint
                entry["error"] = str(exc)
            view["nodes"][name] = entry
        return view

    # -- migration ------------------------------------------------------------
    def _blocked_payload(self, action: str) -> dict:
        v = self.verification
        reason = v.get("reason_text") or "集群状态待核对"
        detail = "; ".join(v.get("blocking") or [])
        error = f"{action}已拒绝：{reason}" + (f"（{detail}）" if detail else "")
        self.last_migration_error = error
        self.migration_log.append(f"BLOCKED {action}: {error}")
        return {"ok": False, "blocked": True, "error": error, "status": self.status()}

    def migrate_next_key(self) -> dict:
        """Copy the first sample key not yet on the target; returns UI payload.

        Progress is re-derived read-only from Redis first, so after a Web
        restart with one key already moved this migrates the *remaining* key
        instead of attempting the first one again.
        """
        with self.lock:
            verification = self._run_reconcile_locked()
            if verification["state"] != reconcile.STATE_OK:
                return self._blocked_payload("迁移键")

            if self.slot_state == PHASE_COMMITTED:
                return {
                    "ok": False,
                    "error": "槽归属已提交到目标节点，无需再迁移；请先重置演示",
                    "status": self.status(),
                }

            pending = [k for k in self.config.sample_keys if k not in self.copied]
            if not pending:
                return {"ok": True, "done": True, "migrated": None, "status": self.status()}
            key = pending[0]
            resumed = False
            try:
                if self.slot_state != "moving":
                    migrate.begin_slot_move(self.config)
                    self.slot_state = "moving"
                    self.migration_log.append(
                        f"SETSLOT {self.config.slot} IMPORTING/MIGRATING "
                        f"({self.config.source} -> {self.config.target})"
                    )
                elif self.copied:
                    # Process restarted (or otherwise lost its memory) with a
                    # key already on the target: continue with the next key.
                    resumed = True
                    self.migration_log.append(
                        f"resume: slot {self.config.slot} already moving; "
                        f"continue with {key} (recovered copied: {sorted(self.copied)})"
                    )
                try:
                    migrate.migrate_key(
                        self.config, key, timeout=max(2.0, self.config.read_timeout_s * 3)
                    )
                except migrate.MigrationError:
                    # Recover from a half-done previous run: if the key is
                    # already on the target but the source cannot MIGRATE it
                    # (known-source-key error), just treat it as copied.
                    if not self._key_on_target(key):
                        raise
                    self.migration_log.append(f"{key} already present on {self.config.target}")
                self.copied.add(key)
                self.migration_log.append(f"MIGRATE COPY {key} -> {self.config.target}")
                self.last_migration_error = None
                return {
                    "ok": True,
                    "done": len(self.copied) == len(self.config.sample_keys),
                    "migrated": key,
                    "resumed": resumed,
                    "status": self.status(),
                }
            except migrate.MigrationError as exc:
                self.last_migration_error = str(exc)
                self.migration_log.append(f"ERROR: {exc}")
                return {"ok": False, "error": str(exc), "status": self.status()}

    def _key_on_target(self, key: str) -> bool:
        try:
            return migrate.key_exists_on_target(self.config, key)
        except migrate.MigrationError:
            return False

    def commit_slot(self) -> dict:
        """Switch slot ownership to the target once at least one key has moved."""
        with self.lock:
            verification = self._run_reconcile_locked()
            if verification["state"] != reconcile.STATE_OK:
                return self._blocked_payload("提交槽归属")

            if not self.copied:
                return {
                    "ok": False,
                    "error": "migrate at least one key before committing the slot",
                    "status": self.status(),
                }
            if self.slot_state != "moving":
                return {"ok": False, "error": "no slot move in progress", "status": self.status()}
            try:
                unmoved = [k for k in self.config.sample_keys if k not in self.copied]
                dropped = migrate.commit_slot(self.config, drop_keys=unmoved)
                for key in dropped:
                    self.migration_log.append(
                        f"DEL {key} on {self.config.source} (never migrated, dropped at commit)"
                    )
                self.slot_state = "committed"
                self.migration_log.append(
                    f"SETSLOT {self.config.slot} NODE {self.config.target} (committed)"
                )
                # Re-verify read-only so the returned status carries the
                # post-switch ownership observed on every node.  Do not push
                # the new owner into the redirect reader: the next batch is
                # supposed to witness MOVED on the wire.
                self._run_reconcile_locked(update_reader=False)
                if self.verification.get("state") == reconcile.STATE_PENDING:
                    return {
                        "ok": True,
                        "dropped": dropped,
                        "warning": self.verification.get("reason_text"),
                        "status": self.status(),
                    }
                return {"ok": True, "dropped": dropped, "status": self.status()}
            except migrate.MigrationError as exc:
                self.last_migration_error = str(exc)
                self.migration_log.append(f"ERROR: {exc}")
                return {"ok": False, "error": str(exc), "status": self.status()}

    def reset(self) -> dict:
        """Restore a stable pre-migration state for a rerun."""
        with self.lock:
            try:
                migrate.reset_cluster(self.config)
            except migrate.MigrationError as exc:
                self.last_migration_error = str(exc)
                self.migration_log.append(f"ERROR: {exc}")
                return {"ok": False, "error": str(exc), "status": self.status()}
            try:
                self.reader.refresh_from_cluster()
            except NodeError as exc:
                self.migration_log.append(f"WARN: reader refresh failed after reset: {exc}")
            self.copied.clear()
            self.slot_state = "stable"
            self.last_migration_error = None
            self.migration_log.append(
                f"reset: slot {self.config.slot} restored to {self.config.source}, samples reseeded"
            )
            # Confirm the restored reality read-only and adopt it.
            self._run_reconcile_locked()
            return {"ok": True, "status": self.status()}

    # -- reads ----------------------------------------------------------------
    def read_batch(self, keys: list[str], timeout_ms: int | None = None) -> dict:
        keys = [k.strip() for k in keys if k and k.strip()]
        if not keys:
            return {"ok": False, "error": "enter at least one key"}
        if len(keys) > self.config.max_batch:
            return {
                "ok": False,
                "error": f"at most {self.config.max_batch} keys per batch",
            }
        timeout_s = self.config.read_timeout_s if timeout_ms is None else timeout_ms / 1000.0
        timeout_s = max(0.05, min(timeout_s, 30.0))
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=len(keys)) as pool:
            results = list(pool.map(lambda k: self.reader.masked_get(k, timeout_s), keys))
        elapsed_ms = round((time.monotonic() - started) * 1000, 1)
        return {
            "ok": True,
            "results": [r.to_dict() for r in results],
            "summary": {
                "requested": len(keys),
                "hit": sum(1 for r in results if r.status == "hit"),
                "miss": sum(1 for r in results if r.status == "miss"),
                "timeout": sum(1 for r in results if r.status == "timeout"),
                "error": sum(1 for r in results if r.status == "error"),
                "connections": sum(r.connections for r in results),
                "distinct_slots": sorted({r.slot for r in results}),
                "elapsed_ms": elapsed_ms,
                "timeout_ms": int(timeout_s * 1000),
            },
            "status": self.status(),
        }


def _slot_owner_addr(slots_reply, slot: int) -> str | None:
    if not isinstance(slots_reply, list):
        return None
    for entry in slots_reply:
        if isinstance(entry, list) and len(entry) >= 3 and int(entry[0]) <= slot <= int(entry[1]):
            master = entry[2]
            if isinstance(master, list) and len(master) >= 2:
                return f"{master[0].decode() if isinstance(master[0], bytes) else master[0]}:{master[1]}"
    return None


def _slot_flags(slots_reply, slot: int) -> dict[str, bool]:
    flags = {"importing": False, "migrating": False}
    if not isinstance(slots_reply, list):
        return flags
    for entry in slots_reply:
        if isinstance(entry, list) and len(entry) >= 3 and int(entry[0]) <= slot <= int(entry[1]):
            if len(entry) > 3:
                flags["importing"] = bool(entry[3])
            if len(entry) > 4:
                flags["migrating"] = bool(entry[4])
            return flags
    return flags
