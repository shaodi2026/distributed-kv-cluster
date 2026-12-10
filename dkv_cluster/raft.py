"""Raft consensus with Pre-Vote, snapshots and joint-consensus membership.

Implemented from the Raft paper (Ongaro & Ousterhout) plus two
well-known extensions:

* **Pre-Vote** (dissertation section 9.6): a node first checks whether
  it *could* win an election without bumping its term.  A partitioned
  node therefore never inflates terms and cannot disrupt a healthy
  leader when the partition heals.
* **Joint consensus** (paper section 6): a membership change goes
  through a transitional ``C_old,new`` configuration in which every
  decision (election, commit) needs a majority of the old set *and* a
  majority of the new set.  Only single-server changes are accepted,
  and only one change may be in flight at a time.

Durable state per node (in its data directory):

* ``meta.json``      -- current term, vote, snapshot point, config,
  commit/apply watermarks
* ``raft_log.log``   -- CRC-framed log entries after the snapshot point
* ``snapshot.json``  -- last state-machine snapshot + its config
* LSM files          -- see :mod:`dkv_cluster.lsm`

Everything runs on the simulated clock; a node only acts when the
cluster calls :meth:`RaftNode.tick` or delivers a message.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .clock import SimClock
from .lsm import frame_record, parse_record
from .metrics import Metrics
from .network import SimulatedNetwork
from .state_machine import KVStateMachine

MAX_BATCH = 64


@dataclass
class LogEntry:
    index: int
    term: int
    command: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {"index": self.index, "term": self.term, "command": self.command}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LogEntry":
        return cls(index=data["index"], term=data["term"], command=data["command"])


@dataclass(frozen=True)
class Config:
    """A cluster configuration, possibly joint (``old`` set)."""

    old: frozenset[str] | None
    new: frozenset[str]

    @property
    def union(self) -> frozenset[str]:
        if self.old is None:
            return self.new
        return self.old | self.new

    @property
    def is_joint(self) -> bool:
        return self.old is not None

    def has_majority(self, supporters: set[str]) -> bool:
        """Joint consensus: need a majority of *each* set."""
        if len(supporters & self.new) * 2 <= len(self.new):
            return False
        if self.old is not None and len(supporters & self.old) * 2 <= len(self.old):
            return False
        return True

    def to_dict(self) -> dict[str, Any]:
        return {
            "old": sorted(self.old) if self.old is not None else None,
            "new": sorted(self.new),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Config":
        old = frozenset(data["old"]) if data.get("old") is not None else None
        return cls(old=old, new=frozenset(data["new"]))


def majority_size(n: int) -> int:
    return n // 2 + 1


class RaftNode:
    def __init__(
        self,
        node_id: str,
        data_dir: str | Path,
        network: SimulatedNetwork,
        clock: SimClock,
        rng: random.Random,
        initial_config: Config,
        snapshot_threshold: int = 50,
        memtable_threshold: int = 16,
        heartbeat_interval: int = 3,
        election_timeout: tuple[int, int] = (10, 20),
    ) -> None:
        self.node_id = node_id
        self.dir = Path(data_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.network = network
        self.clock = clock
        self._rng = rng
        self.snapshot_threshold = snapshot_threshold
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout

        self.alive = True
        self.decommissioned = False
        self.role = "follower"  # follower | candidate | leader
        self._phase = "prevote"  # candidate sub-phase: prevote | election
        self.leader_id: str | None = None

        # Durable state (loaded below).
        self.current_term = 0
        self.voted_for: str | None = None
        self.snapshot_index = 0
        self.snapshot_term = 0
        self._entries: list[LogEntry] = []
        self.commit_index = 0
        self.last_applied = 0
        self.config = initial_config
        self.config_index = 0
        self._snapshot_data: dict[str, str] = {}

        self._metrics = Metrics()
        self.state_machine = KVStateMachine(
            self.dir, memtable_threshold, metrics=self._metrics
        )
        self._load_persistent(initial_config)

        # Volatile leader state.
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.learners: set[str] = set()
        self._leader_commit_in_term = False
        self._hb_seq = 0
        self._last_heartbeat_sent = -10**9
        self._pending_reads: dict[int, dict[str, Any]] = {}
        self._next_read_id = 1
        # (key, expire_at) pairs this leader has already appended an
        # expire entry for and not yet seen applied or superseded.
        self._pending_expires: set[tuple[str, int]] = set()
        self._prevotes: set[str] = set()
        self._votes: set[str] = set()
        self._prospective_term = 0

        self._last_leader_contact = clock.now
        self._election_deadline = clock.now
        self._reset_election_timer()

        self.stats = {
            "elections_started": 0,
            "times_leader": 0,
            "snapshots_taken": 0,
            "snapshots_installed": 0,
            "snapshots_sent": 0,
            "entries_appended": 0,
        }
        network.register(self)

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------
    def _load_persistent(self, initial_config: Config) -> None:
        meta_path = self.dir / "meta.json"
        meta: dict[str, Any] = {}
        if meta_path.exists():
            meta = json.loads(meta_path.read_text())
            self.current_term = meta.get("current_term", 0)
            self.voted_for = meta.get("voted_for")
            self.snapshot_index = meta.get("snapshot_index", 0)
            self.snapshot_term = meta.get("snapshot_term", 0)
            self.commit_index = meta.get("commit_index", 0)
            self.last_applied = meta.get("last_applied", 0)

        snap_path = self.dir / "snapshot.json"
        config = initial_config
        if snap_path.exists():
            snap = json.loads(snap_path.read_text())
            self._snapshot_data = snap.get("data", {})
            if snap.get("config") is not None:
                config = Config.from_dict(snap["config"])

        log_path = self.dir / "raft_log.log"
        if log_path.exists():
            for line in log_path.read_bytes().splitlines():
                record = parse_record(line)
                if record is None:
                    break
                entry = LogEntry.from_dict(record)
                if entry.index > self.snapshot_index:
                    self._entries.append(entry)

        # The authoritative config is the snapshot config replayed
        # through any config entries still in the log.
        self.config = config
        self.config_index = self.snapshot_index if snap_path.exists() else 0
        for entry in self._entries:
            self._apply_config_entry(entry, persist=False)

        self.commit_index = min(self.commit_index, self.last_log_index)
        self.commit_index = max(self.commit_index, self.snapshot_index)
        self.last_applied = min(self.last_applied, self.commit_index)
        self.last_applied = max(self.last_applied, self.snapshot_index)

    def _persist_meta(self) -> None:
        tmp = self.dir / "meta.json.tmp"
        tmp.write_text(
            json.dumps(
                {
                    "current_term": self.current_term,
                    "voted_for": self.voted_for,
                    "snapshot_index": self.snapshot_index,
                    "snapshot_term": self.snapshot_term,
                    "commit_index": self.commit_index,
                    "last_applied": self.last_applied,
                }
            )
        )
        tmp.replace(self.dir / "meta.json")

    def _persist_log(self) -> None:
        tmp = self.dir / "raft_log.log.tmp"
        with open(tmp, "wb") as fh:
            for entry in self._entries:
                fh.write(frame_record(entry.to_dict()))
        tmp.replace(self.dir / "raft_log.log")

    def _persist_snapshot(self) -> None:
        tmp = self.dir / "snapshot.json.tmp"
        tmp.write_text(
            json.dumps(
                {
                    "index": self.snapshot_index,
                    "term": self.snapshot_term,
                    "data": self._snapshot_data,
                    "config": self.config.to_dict(),
                }
            )
        )
        tmp.replace(self.dir / "snapshot.json")

    # ------------------------------------------------------------------
    # Log helpers
    # ------------------------------------------------------------------
    @property
    def last_log_index(self) -> int:
        return self.snapshot_index + len(self._entries)

    @property
    def last_log_term(self) -> int:
        if self._entries:
            return self._entries[-1].term
        return self.snapshot_term

    def term_at(self, index: int) -> int | None:
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index or index > self.last_log_index:
            return None
        return self._entries[index - self.snapshot_index - 1].term

    def entry_at(self, index: int) -> LogEntry | None:
        if index <= self.snapshot_index or index > self.last_log_index:
            return None
        return self._entries[index - self.snapshot_index - 1]

    def _log_is_up_to_date(self, cand_last_term: int, cand_last_index: int) -> bool:
        if cand_last_term != self.last_log_term:
            return cand_last_term > self.last_log_term
        return cand_last_index >= self.last_log_index

    # ------------------------------------------------------------------
    # Timers / role transitions
    # ------------------------------------------------------------------
    def _reset_election_timer(self) -> None:
        lo, hi = self.election_timeout
        self._election_deadline = self.clock.now + self._rng.randint(lo, hi)

    def _is_member(self) -> bool:
        return self.node_id in self.config.union

    def _step_down(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._persist_meta()
        if self.role == "leader":
            for read in self._pending_reads.values():
                read["failed"] = True
        self._pending_expires.clear()
        self.role = "follower"
        self.leader_id = None
        self._leader_commit_in_term = False

    def _become_leader(self) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        self._last_leader_contact = self.clock.now
        self._leader_commit_in_term = False
        self._pending_expires.clear()
        self.stats["times_leader"] += 1
        self._metrics.inc("elections_won")
        peers = self._replication_peers()
        self.next_index = {p: self.last_log_index + 1 for p in peers}
        self.match_index = {p: 0 for p in peers}
        # A no-op in the new term lets the leader commit prior-term
        # entries and unlocks read-index reads.
        self._append_entry({"type": "noop"})
        self._broadcast_append_entries()

    def _generate_expire_entries(self, now: int) -> None:
        """Append replicated expire entries for leases due at ``now``.

        Each ``(key, expire_at)`` pair is appended at most once per
        leadership: pairs stay in ``_pending_expires`` until the lease
        is applied away or superseded by a newer write.  The state
        machine additionally ignores an expire entry whose deadline
        no longer matches the stored lease, so an expire entry that
        survives a leader change can never delete a fresher value.
        """
        leases = self.state_machine.leases()
        self._pending_expires = {
            pair for pair in self._pending_expires if leases.get(pair[0]) == pair[1]
        }
        appended = False
        for key in sorted(leases):
            expire_at = leases[key]
            if expire_at > now or (key, expire_at) in self._pending_expires:
                continue
            self._append_entry(
                {
                    "type": "expire",
                    "key": key,
                    "expire_at": expire_at,
                    "tick": now,
                }
            )
            self._pending_expires.add((key, expire_at))
            appended = True
        if appended:
            self._broadcast_append_entries()
            self._advance_commit()  # single-node clusters commit immediately

    def _replication_peers(self) -> set[str]:
        peers = set(self.config.union) - {self.node_id}
        peers |= self.learners
        return peers

    def _election_peers(self) -> set[str]:
        return set(self.config.union) - {self.node_id}

    # ------------------------------------------------------------------
    # Tick / message dispatch
    # ------------------------------------------------------------------
    def tick(self, now: int) -> None:
        if not self.alive or self.decommissioned:
            return
        if self.role == "leader":
            self._last_leader_contact = now
            self._generate_expire_entries(now)
            if now - self._last_heartbeat_sent >= self.heartbeat_interval:
                self._broadcast_append_entries()
            return
        if self._is_member() and now >= self._election_deadline:
            self._start_prevote()

    def receive(self, msg: dict[str, Any]) -> None:
        if not self.alive or self.decommissioned:
            return
        handler = {
            "PreVote": self._handle_prevote,
            "PreVoteReply": self._handle_prevote_reply,
            "RequestVote": self._handle_request_vote,
            "RequestVoteReply": self._handle_request_vote_reply,
            "AppendEntries": self._handle_append_entries,
            "AppendEntriesReply": self._handle_append_entries_reply,
            "InstallSnapshot": self._handle_install_snapshot,
            "InstallSnapshotReply": self._handle_install_snapshot_reply,
        }[msg["type"]]
        handler(msg["sender"], msg["payload"])

    def _send(self, peer: str, msg_type: str, payload: dict[str, Any]) -> None:
        self.network.enqueue(self.node_id, peer, msg_type, payload, self.clock.now)

    # ------------------------------------------------------------------
    # Elections (Pre-Vote, then a real vote)
    # ------------------------------------------------------------------
    def _start_prevote(self) -> None:
        self.role = "candidate"
        self._phase = "prevote"
        self._prospective_term = self.current_term + 1
        self._prevotes = {self.node_id}
        self._reset_election_timer()
        if self.config.has_majority(self._prevotes):
            self._start_election()
            return
        for peer in sorted(self._election_peers()):
            self._send(
                peer,
                "PreVote",
                {
                    "term": self._prospective_term,
                    "candidate_id": self.node_id,
                    "last_log_index": self.last_log_index,
                    "last_log_term": self.last_log_term,
                },
            )

    def _handle_prevote(self, sender: str, payload: dict[str, Any]) -> None:
        granted = False
        if (
            self._is_member()
            and sender in self.config.union
            and payload["term"] >= self.current_term
            and self._log_is_up_to_date(
                payload["last_log_term"], payload["last_log_index"]
            )
            and self.clock.now - self._last_leader_contact >= self.election_timeout[0]
        ):
            granted = True
        self._send(
            sender,
            "PreVoteReply",
            {"term": self.current_term, "vote_granted": granted},
        )

    def _handle_prevote_reply(self, sender: str, payload: dict[str, Any]) -> None:
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
            return
        if self.role != "candidate" or self._phase != "prevote":
            return
        if payload["vote_granted"]:
            self._prevotes.add(sender)
            if self.config.has_majority(self._prevotes):
                self._start_election()

    def _start_election(self) -> None:
        self.current_term += 1
        self.voted_for = self.node_id
        self._persist_meta()
        self.role = "candidate"
        self._phase = "election"
        self.leader_id = None
        self._votes = {self.node_id}
        self.stats["elections_started"] += 1
        self._metrics.inc("elections_started")
        self._reset_election_timer()
        if self.config.has_majority(self._votes):
            self._become_leader()
            return
        for peer in sorted(self._election_peers()):
            self._send(
                peer,
                "RequestVote",
                {
                    "term": self.current_term,
                    "candidate_id": self.node_id,
                    "last_log_index": self.last_log_index,
                    "last_log_term": self.last_log_term,
                },
            )

    def _handle_request_vote(self, sender: str, payload: dict[str, Any]) -> None:
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
        granted = False
        if (
            payload["term"] == self.current_term
            and self._is_member()
            and sender in self.config.union
            and self.voted_for in (None, sender)
            and self._log_is_up_to_date(
                payload["last_log_term"], payload["last_log_index"]
            )
        ):
            granted = True
            self.voted_for = sender
            self._persist_meta()
            self._reset_election_timer()
        self._send(
            sender,
            "RequestVoteReply",
            {"term": self.current_term, "vote_granted": granted},
        )

    def _handle_request_vote_reply(self, sender: str, payload: dict[str, Any]) -> None:
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
            return
        if self.role != "candidate" or self._phase != "election":
            return
        if payload["vote_granted"]:
            self._votes.add(sender)
            if self.config.has_majority(self._votes):
                self._become_leader()

    # ------------------------------------------------------------------
    # Log replication
    # ------------------------------------------------------------------
    def _append_entry(self, command: dict[str, Any]) -> LogEntry:
        entry = LogEntry(
            index=self.last_log_index + 1, term=self.current_term, command=command
        )
        self._entries.append(entry)
        self._persist_log()
        self.stats["entries_appended"] += 1
        self._apply_config_entry(entry, persist=True)
        return entry

    def _apply_config_entry(self, entry: LogEntry, persist: bool) -> None:
        ctype = entry.command.get("type")
        if ctype == "config_joint":
            self.config = Config(
                old=frozenset(entry.command["old"]),
                new=frozenset(entry.command["new"]),
            )
            self.config_index = entry.index
        elif ctype == "config_final":
            self.config = Config(old=None, new=frozenset(entry.command["new"]))
            self.config_index = entry.index
        else:
            return
        if self.role == "leader":
            for peer in self._replication_peers():
                self.next_index.setdefault(peer, self.last_log_index + 1)
                self.match_index.setdefault(peer, 0)
            self.learners &= set(self.config.union) | self.learners
            self.learners -= set(self.config.union)

    def _broadcast_append_entries(self) -> None:
        self._last_heartbeat_sent = self.clock.now
        self._hb_seq += 1
        for peer in sorted(self._replication_peers()):
            self._send_append_entries(peer)

    def _send_append_entries(self, peer: str) -> None:
        if peer not in self.next_index:
            self.next_index[peer] = self.last_log_index + 1
            self.match_index.setdefault(peer, 0)
        next_idx = self.next_index[peer]
        if next_idx <= self.snapshot_index:
            self.stats["snapshots_sent"] += 1
            self._send(
                peer,
                "InstallSnapshot",
                {
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    "snapshot_index": self.snapshot_index,
                    "snapshot_term": self.snapshot_term,
                    "data": dict(self._snapshot_data),
                    "config": self.config.to_dict(),
                },
            )
            return
        prev_index = next_idx - 1
        prev_term = self.term_at(prev_index)
        assert prev_term is not None
        entries = []
        idx = next_idx
        while idx <= self.last_log_index and len(entries) < MAX_BATCH:
            entry = self.entry_at(idx)
            assert entry is not None
            entries.append(entry.to_dict())
            idx += 1
        if entries:
            self._metrics.inc("entries_replicated", len(entries))
            self._metrics.inc(
                "bytes_replicated",
                sum(len(json.dumps(e).encode("utf-8")) for e in entries),
            )
        self._send(
            peer,
            "AppendEntries",
            {
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_index,
                "prev_log_term": prev_term,
                "entries": entries,
                "leader_commit": self.commit_index,
                "hb_seq": self._hb_seq,
            },
        )

    def _handle_append_entries(self, sender: str, payload: dict[str, Any]) -> None:
        def reply(success: bool, **extra: Any) -> None:
            self._send(
                sender,
                "AppendEntriesReply",
                {
                    "term": self.current_term,
                    "success": success,
                    "hb_seq": payload.get("hb_seq", 0),
                    **extra,
                },
            )

        if payload["term"] < self.current_term:
            reply(False, hint_index=self.last_log_index + 1)
            return
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
        self.role = "follower"
        self.leader_id = sender
        self._last_leader_contact = self.clock.now
        self._reset_election_timer()

        prev_index = payload["prev_log_index"]
        prev_term = payload["prev_log_term"]
        entries = [LogEntry.from_dict(e) for e in payload["entries"]]

        if prev_index < self.snapshot_index:
            entries = [e for e in entries if e.index > self.snapshot_index]
            prev_index = self.snapshot_index
            prev_term = self.snapshot_term
        if prev_index == self.snapshot_index:
            if prev_term != self.snapshot_term:
                reply(False, hint_index=self.snapshot_index)
                return
        elif prev_index > self.last_log_index:
            reply(False, hint_index=self.last_log_index + 1)
            return
        elif self.term_at(prev_index) != prev_term:
            conflict_term = self.term_at(prev_index)
            hint = prev_index
            while hint > self.snapshot_index + 1 and self.term_at(hint - 1) == conflict_term:
                hint -= 1
            reply(False, hint_index=hint)
            return

        changed = False
        for entry in entries:
            if entry.index <= self.last_log_index:
                existing = self.entry_at(entry.index)
                if existing is not None and existing.term != entry.term:
                    # Conflict: truncate this entry and everything after it.
                    cut = entry.index - self.snapshot_index - 1
                    self._entries = self._entries[:cut]
                    self._entries.append(entry)
                    changed = True
                    self._apply_config_entry(entry, persist=True)
                # Same index+term: already have it.
            else:
                self._entries.append(entry)
                changed = True
                self._apply_config_entry(entry, persist=True)
        if changed:
            self._persist_log()

        last_new_index = prev_index + len(payload["entries"])
        if payload["leader_commit"] > self.commit_index:
            self.commit_index = min(payload["leader_commit"], last_new_index)
            self._persist_meta()
            self._apply_committed()
        reply(True, match_index=last_new_index)

    def _handle_append_entries_reply(self, sender: str, payload: dict[str, Any]) -> None:
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
            return
        if self.role != "leader":
            return
        if payload["success"]:
            match = payload.get("match_index", 0)
            if match > self.match_index.get(sender, 0):
                self.match_index[sender] = match
            self.next_index[sender] = self.match_index[sender] + 1
            self._note_read_ack(sender, payload.get("hb_seq", 0), payload["term"])
            self._advance_commit()
        else:
            hint = payload.get("hint_index")
            current_next = self.next_index.get(sender, self.last_log_index + 1)
            new_next = current_next - 1
            if hint is not None:
                new_next = min(new_next, hint)
            self.next_index[sender] = max(1, new_next)
            self._send_append_entries(sender)

    def _advance_commit(self) -> None:
        if self.role != "leader":
            return
        for n in range(self.last_log_index, self.commit_index, -1):
            if self.term_at(n) != self.current_term:
                continue
            supporters = {self.node_id}
            for peer, match in self.match_index.items():
                if peer in self.config.union and match >= n:
                    supporters.add(peer)
            if self.config.has_majority(supporters):
                self.commit_index = n
                self._leader_commit_in_term = True
                self._persist_meta()
                self._apply_committed()
                self._broadcast_append_entries()
                return

    # ------------------------------------------------------------------
    # Applying committed entries, snapshots
    # ------------------------------------------------------------------
    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.entry_at(self.last_applied)
            assert entry is not None
            self.state_machine.apply(entry.command)
            self._persist_meta()
            self._check_reads()
            # Joint consensus: once C_old,new is committed, move to C_new.
            if (
                self.role == "leader"
                and self.config.is_joint
                and self.config_index <= self.commit_index
            ):
                self._append_entry(
                    {"type": "config_final", "new": sorted(self.config.new)}
                )
                self._broadcast_append_entries()
            # A leader removed by a committed C_new steps down.
            if (
                self.role == "leader"
                and not self.config.is_joint
                and self.node_id not in self.config.new
                and self.config_index <= self.commit_index
            ):
                self._step_down(self.current_term)
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self._take_snapshot()

    def _take_snapshot(self) -> None:
        if self.last_applied <= self.snapshot_index:
            return
        term = self.term_at(self.last_applied)
        assert term is not None
        self._snapshot_data = self.state_machine.snapshot()
        self.snapshot_term = term
        cut = self.last_applied - self.snapshot_index
        self._entries = self._entries[cut:]
        self.snapshot_index = self.last_applied
        self._persist_snapshot()
        self._persist_log()
        self._persist_meta()
        self.stats["snapshots_taken"] += 1
        self._metrics.inc("snapshots_taken")

    def force_snapshot(self) -> None:
        self._take_snapshot()

    def _handle_install_snapshot(self, sender: str, payload: dict[str, Any]) -> None:
        if payload["term"] < self.current_term:
            self._send(
                sender,
                "InstallSnapshotReply",
                {"term": self.current_term, "success": False},
            )
            return
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
        self.role = "follower"
        self.leader_id = sender
        self._last_leader_contact = self.clock.now
        self._reset_election_timer()

        snap_index = payload["snapshot_index"]
        snap_term = payload["snapshot_term"]
        if snap_index <= self.commit_index:
            self._send(
                sender,
                "InstallSnapshotReply",
                {"term": self.current_term, "success": True},
            )
            return
        # Retain log entries after the snapshot point if they agree.
        retain: list[LogEntry] = []
        if self.term_at(snap_index) == snap_term:
            retain = [e for e in self._entries if e.index > snap_index]
        self.state_machine.install_snapshot(payload["data"])
        self._snapshot_data = dict(payload["data"])
        self._entries = retain
        self.snapshot_index = snap_index
        self.snapshot_term = snap_term
        self.commit_index = max(self.commit_index, snap_index)
        self.last_applied = max(self.last_applied, snap_index)
        self.config = Config.from_dict(payload["config"])
        self.config_index = snap_index
        for entry in self._entries:
            self._apply_config_entry(entry, persist=False)
        self._persist_snapshot()
        self._persist_log()
        self._persist_meta()
        self.stats["snapshots_installed"] += 1
        self._metrics.inc("snapshots_installed")
        self._send(
            sender,
            "InstallSnapshotReply",
            {"term": self.current_term, "success": True},
        )

    def _handle_install_snapshot_reply(self, sender: str, payload: dict[str, Any]) -> None:
        if payload["term"] > self.current_term:
            self._step_down(payload["term"])
            return
        if self.role != "leader" or not payload.get("success"):
            return
        self.match_index[sender] = max(
            self.match_index.get(sender, 0), self.snapshot_index
        )
        self.next_index[sender] = self.match_index[sender] + 1
        self._send_append_entries(sender)

    # ------------------------------------------------------------------
    # Client-facing leader API
    # ------------------------------------------------------------------
    def submit_client(self, command: dict[str, Any]) -> int:
        if self.role != "leader":
            raise RuntimeError(f"node {self.node_id} is not the leader")
        entry = self._append_entry(command)
        self._broadcast_append_entries()
        self._advance_commit()  # single-node clusters commit immediately
        return entry.index

    def submit_system(self, command: dict[str, Any]) -> int:
        """Append a system entry (expire/restore style).  Leader only.

        System entries carry no client session, so they bypass the
        exactly-once dedup table; the state machine makes each of
        them safe to apply more than once.
        """
        if self.role != "leader":
            raise RuntimeError(f"node {self.node_id} is not the leader")
        entry = self._append_entry(command)
        self._broadcast_append_entries()
        self._advance_commit()
        return entry.index

    def cached_result(self, client_id: str, seq: int) -> dict[str, Any] | None:
        return self.state_machine.cached_result(client_id, seq)

    def metrics(self) -> dict[str, int]:
        """This node's operation counters (see :mod:`dkv_cluster.metrics`)."""
        return self._metrics.as_dict()

    def start_read(self, key: str) -> int:
        """Begin a read-index linearizable single-key read.  Leader only."""
        return self._start_read("get", key=key)

    def start_read_multi(self, keys: list[str]) -> int:
        """Begin a read-index linearizable multi-key read.  Leader only."""
        return self._start_read("multi", keys=list(keys))

    def start_scan_read(self, prefix: str = "", limit: int | None = None) -> int:
        """Begin a read-index linearizable prefix scan.  Leader only."""
        return self._start_read("scan", prefix=prefix, limit=limit)

    def start_watch_read(
        self,
        since_revision: int = 0,
        key: str | None = None,
        prefix: str | None = None,
    ) -> int:
        """Begin a read-index linearizable watch poll.  Leader only."""
        return self._start_read(
            "watch", since_revision=since_revision, key=key, prefix=prefix
        )

    def _start_read(self, kind: str, **params: Any) -> int:
        if self.role != "leader":
            raise RuntimeError(f"node {self.node_id} is not the leader")
        read_id = self._next_read_id
        self._next_read_id += 1
        read: dict[str, Any] = {
            "kind": kind,
            "key": params.get("key"),
            "keys": params.get("keys"),
            "prefix": params.get("prefix"),
            "limit": params.get("limit"),
            "since_revision": params.get("since_revision", 0),
            "read_index": None,
            "hb_seq": None,
            "acks": {self.node_id},
            "done": False,
            "failed": False,
            "value": None,
        }
        self._pending_reads[read_id] = read
        if self._leader_commit_in_term:
            self._arm_read(read)
        return read_id

    def _arm_read(self, read: dict[str, Any]) -> None:
        read["read_index"] = self.commit_index
        self._broadcast_append_entries()
        read["hb_seq"] = self._hb_seq
        self._check_reads()

    def _note_read_ack(self, sender: str, hb_seq: int, term: int) -> None:
        if term != self.current_term:
            return
        for read in self._pending_reads.values():
            if read["done"] or read["failed"] or read["hb_seq"] is None:
                continue
            if hb_seq >= read["hb_seq"]:
                read["acks"].add(sender)
        self._check_reads()

    def _check_reads(self) -> None:
        if self.role != "leader":
            return
        for read in self._pending_reads.values():
            if read["done"] or read["failed"]:
                continue
            if read["read_index"] is None:
                if self._leader_commit_in_term:
                    self._arm_read(read)
                continue
            if (
                self.config.has_majority(read["acks"])
                and self.last_applied >= read["read_index"]
            ):
                read["value"] = self._serve_read(read)
                read["done"] = True

    def _serve_read(self, read: dict[str, Any]) -> Any:
        """Answer a confirmed read from local state and count it."""
        now = self.clock.now
        kind = read["kind"]
        if kind == "get":
            self._metrics.inc("gets")
            self._metrics.inc("reads_served")
            return self.state_machine.get(read["key"], now=now)
        if kind == "multi":
            keys = read["keys"] or []
            self._metrics.inc("gets", len(keys))
            self._metrics.inc("reads_served")
            return {k: self.state_machine.get(k, now=now) for k in keys}
        if kind == "scan":
            self._metrics.inc("scans_served")
            return self.state_machine.scan(
                read["prefix"] or "", limit=read["limit"], now=now
            )
        if kind == "watch":
            self._metrics.inc("watch_polls")
            return self.state_machine.events_since(
                read["since_revision"], key=read["key"], prefix=read["prefix"]
            )
        raise ValueError(f"unknown read kind: {kind!r}")

    def read_result(self, read_id: int) -> tuple[str, Any]:
        """Return ("pending"|"done"|"failed", value).

        ``value`` is a string or ``None`` for single-key reads, a dict
        for multi-key reads, a list of ``(key, value)`` tuples for
        scans and an ``(events, revision)`` tuple for watch polls.
        """
        read = self._pending_reads.get(read_id)
        if read is None:
            return ("failed", None)
        if read["failed"]:
            return ("failed", None)
        if read["done"]:
            return ("done", read["value"])
        return ("pending", None)

    # ------------------------------------------------------------------
    # Membership changes
    # ------------------------------------------------------------------
    def propose_membership(self, new_members: set[str]) -> int:
        """Propose a single-server change via joint consensus. Leader only."""
        if self.role != "leader":
            raise RuntimeError(f"node {self.node_id} is not the leader")
        if self.config.is_joint:
            raise RuntimeError("a membership change is already in flight")
        if self.config_index > self.commit_index:
            raise RuntimeError("previous config entry is not committed yet")
        current = set(self.config.new)
        if len(current ^ set(new_members)) != 1:
            raise ValueError("only single-server membership changes are supported")
        entry = self._append_entry(
            {
                "type": "config_joint",
                "old": sorted(current),
                "new": sorted(new_members),
            }
        )
        self._broadcast_append_entries()
        self._advance_commit()
        return entry.index

    def add_learner(self, node_id: str) -> None:
        """Start replicating to a future member without counting it yet."""
        self.learners.add(node_id)
        self.next_index[node_id] = self.last_log_index + 1
        self.match_index[node_id] = 0
        if self.role == "leader":
            self._send_append_entries(node_id)

    # ------------------------------------------------------------------
    # Observability
    # ------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "alive": self.alive and not self.decommissioned,
            "decommissioned": self.decommissioned,
            "role": self.role,
            "term": self.current_term,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "last_log_index": self.last_log_index,
            "log_length": len(self._entries),
            "snapshot_index": self.snapshot_index,
            "members": sorted(self.config.new),
            "joint": self.config.is_joint,
            "kv_size": len(self.state_machine.kv_items(now=self.clock.now)),
            "revision": self.state_machine.revision,
        }
