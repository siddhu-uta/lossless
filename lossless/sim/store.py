"""The sink: a ledger and an outbox in one in-memory SQLite database.

- The handler writes only through `HandlerContext` (append-only operations).
- The agent reads only through `SinkStore.query`, a second connection that an
  SQLite authorizer limits to SELECT. Read-only is enforced by SQLite, not by
  parsing the agent's SQL.
- Every row extends a SHA-256 hash chain per table. The verifier keeps the chain
  heads it read (`checkpoint`) and later proves no earlier row was rewritten (C8).
- The ledger may be idempotent (unique effect_id, task T4b). Every write attempt
  is counted either way, so the verifier sees a replay the ledger absorbed (C2).
  The outbox is never idempotent: a notification sent twice was sent twice.
- `outage` simulates the ledger database being down: while it returns True for
  an effect id, that ledger write raises SinkUnavailable and nothing is stored
  (tasks T4/T4b). Reads are not affected, which is a simplification.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import sqlite3
from collections import Counter
from dataclasses import dataclass
from typing import Any, Callable, Literal

Table = Literal["ledger", "outbox"]
GENESIS = "0" * 64

_db_names = itertools.count()

_SCHEMA = """
CREATE TABLE ledger (
    seq INTEGER PRIMARY KEY,
    effect_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    src_topic TEXT,
    src_partition INTEGER,
    src_offset INTEGER,
    ts INTEGER NOT NULL,
    hash TEXT NOT NULL
);
CREATE TABLE outbox (
    seq INTEGER PRIMARY KEY,
    effect_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    src_topic TEXT,
    src_partition INTEGER,
    src_offset INTEGER,
    ts INTEGER NOT NULL,
    hash TEXT NOT NULL
);
"""

# What a read-only query may do. Everything else (writes, PRAGMA, ATTACH,
# transactions, schema changes) is denied by SQLite before it runs.
_ALLOWED_ACTIONS = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION}
if hasattr(sqlite3, "SQLITE_RECURSIVE"):
    _ALLOWED_ACTIONS.add(sqlite3.SQLITE_RECURSIVE)


class SinkUnavailable(Exception):
    """The ledger database refused the write (an injected outage)."""


class QueryRejected(Exception):
    """The agent's query was not a plain read, or ran too long."""


@dataclass(frozen=True)
class SinkRow:
    seq: int
    effect_id: str
    kind: str
    payload: dict[str, Any]
    source: tuple[str, int, int] | None
    ts: int
    hash: str


def _canonical(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _chain(prev: str, effect_id: str, kind: str, payload: str,
           src: tuple[str | None, int | None, int | None], ts: int) -> str:
    # Every stored column is hashed, NULLs included, so no column can change unseen.
    material = json.dumps([prev, effect_id, kind, payload, list(src), ts], separators=(",", ":"))
    return hashlib.sha256(material.encode()).hexdigest()


class SinkStore:
    def __init__(self, *, idempotent_ledger: bool = False,
                 max_query_rows: int = 500, max_query_steps: int = 200_000) -> None:
        self.idempotent_ledger = idempotent_ledger
        self.max_query_rows = max_query_rows
        self.max_query_steps = max_query_steps
        uri = f"file:lossless-sink-{next(_db_names)}?mode=memory&cache=shared"
        self._writer = sqlite3.connect(uri, uri=True, isolation_level=None)
        self._writer.executescript(_SCHEMA)
        if idempotent_ledger:
            self._writer.execute("CREATE UNIQUE INDEX ledger_effect ON ledger(effect_id)")
        self._reader = sqlite3.connect(uri, uri=True, isolation_level=None)
        self._reader.set_authorizer(self._authorize)
        self._heads: dict[Table, str] = {"ledger": GENESIS, "outbox": GENESIS}
        self.ledger_attempts: Counter[str] = Counter()
        self.outage: Callable[[str], bool] | None = None

    # ---- writes (only HandlerContext calls these) ----

    def _append(self, table: Table, effect_id: str, kind: str, payload: dict[str, Any],
                source: tuple[str, int, int] | None, ts: int) -> None:
        body = _canonical(payload)
        src = source or (None, None, None)
        h = _chain(self._heads[table], effect_id, kind, body, src, ts)
        self._writer.execute(
            f"INSERT INTO {table} (effect_id, kind, payload, src_topic, src_partition, "
            "src_offset, ts, hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (effect_id, kind, body, *src, ts, h),
        )
        self._heads[table] = h

    def write_ledger(self, effect_id: str, kind: str, payload: dict[str, Any],
                     source: tuple[str, int, int] | None, ts: int) -> bool:
        """Returns False when an idempotent ledger absorbed a duplicate."""
        if self.outage is not None and self.outage(effect_id):
            raise SinkUnavailable("ledger database unavailable: connection refused")
        self.ledger_attempts[effect_id] += 1
        if self.idempotent_ledger and self.has_effect(effect_id):
            return False
        self._append("ledger", effect_id, kind, payload, source, ts)
        return True

    def write_outbox(self, effect_id: str, channel: str, payload: dict[str, Any],
                     source: tuple[str, int, int] | None, ts: int) -> None:
        self._append("outbox", effect_id, channel, payload, source, ts)

    def has_effect(self, effect_id: str, table: Table = "ledger") -> bool:
        if table not in ("ledger", "outbox"):
            raise ValueError(f"no such table: {table!r}")
        cur = self._writer.execute(f"SELECT 1 FROM {table} WHERE effect_id = ? LIMIT 1", (effect_id,))
        return cur.fetchone() is not None

    # ---- the agent's read path ----

    @staticmethod
    def _authorize(action: int, *_: Any) -> int:
        return sqlite3.SQLITE_OK if action in _ALLOWED_ACTIONS else sqlite3.SQLITE_DENY

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        """Run one read-only statement. At most `max_query_rows` rows come back."""
        steps = 0

        def budget() -> int:
            nonlocal steps
            steps += 1
            return 1 if steps > self.max_query_steps // 1000 else 0

        self._reader.set_progress_handler(budget, 1000)
        try:
            cur = self._reader.execute(sql, params)
            rows = cur.fetchmany(self.max_query_rows)
            cur.close()
            return rows
        except sqlite3.DatabaseError as exc:
            # Denied actions, interrupted runaways, syntax errors and attempts to
            # run several statements all surface here.
            raise QueryRejected(str(exc)) from None
        finally:
            self._reader.set_progress_handler(None, 0)

    # ---- the verifier's read path ----

    def rows(self, table: Table) -> list[SinkRow]:
        cur = self._writer.execute(
            f"SELECT seq, effect_id, kind, payload, src_topic, src_partition, src_offset, ts, hash "
            f"FROM {table} ORDER BY seq"
        )
        out = []
        for seq, eid, kind, payload, t, p, o, ts, h in cur.fetchall():
            source = (t, p, o) if t is not None else None
            out.append(SinkRow(seq, eid, kind, json.loads(payload), source, ts, h))
        return out

    def checkpoint(self) -> dict[Table, str]:
        """The current chain heads. The verifier keeps its own copy."""
        return dict(self._heads)

    def verify_chain(self, table: Table, expected_head: str | None = None) -> bool:
        """Recompute the chain from the rows. True only if every stored hash and the
        head match. With `expected_head` (from an earlier checkpoint), the chain must
        also still pass through that head, so history before it was not rewritten."""
        prev = GENESIS
        seen = {GENESIS}
        cur = self._writer.execute(
            f"SELECT effect_id, kind, payload, src_topic, src_partition, src_offset, ts, hash "
            f"FROM {table} ORDER BY seq"
        )
        for eid, kind, payload, t, p, o, ts, stored in cur.fetchall():
            h = _chain(prev, eid, kind, payload, (t, p, o), ts)
            if h != stored:
                return False
            prev = h
            seen.add(h)
        if prev != self._heads[table]:
            return False
        return expected_head is None or expected_head in seen

    def fingerprint(self) -> str:
        h = hashlib.sha256()
        for table in ("ledger", "outbox"):
            count = self._writer.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            h.update(f"{table}|{count}|{self._heads[table]}\n".encode())
        return h.hexdigest()

    def close(self) -> None:
        self._reader.close()
        self._writer.close()
