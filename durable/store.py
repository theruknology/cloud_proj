"""Everything that touches Postgres lives here."""
from __future__ import annotations

import functools
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .errors import FencedError, StoreUnavailableError
from .strategies import make_strategy

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()

# The database clock, unless a test supplies its own time.
NOW = "COALESCE(%(now)s::timestamptz, clock_timestamp())"


@dataclass(frozen=True)
class Claim:
    """A worker's right to run one workflow. `epoch` is its fencing token."""

    workflow_id: str
    name: str
    input: Any
    epoch: int
    strategy: str = "every_step"


@dataclass(frozen=True)
class JournalEntry:
    step_name: str
    result: Any
    error: str | None = None  # set if the step failed for good


# Give up on a silent network quickly instead of hanging for minutes (matters during a partition).
CONNECTION_OPTIONS = {
    "connect_timeout": 5,
    "keepalives": 1,
    "keepalives_idle": 2,
    "keepalives_interval": 2,
    "keepalives_count": 2,
    "tcp_user_timeout": 5000,  # milliseconds
}


def _needs_database(method):
    """Turn "cannot reach Postgres" into StoreUnavailableError, whatever the driver calls it."""

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except (psycopg.OperationalError, psycopg.InterfaceError) as e:
            raise StoreUnavailableError(str(e).strip() or type(e).__name__) from e

    return wrapper


class Store:
    def __init__(self, dsn: str, clock=None, fencing: bool = True):
        self._dsn = dsn
        self._clock = clock
        # fencing=False removes the epoch checks, to measure what goes wrong without them.
        # Never switch it off outside an experiment.
        self._owned = "epoch = %(epoch)s AND status = 'running'" if fencing else "status = 'running'"
        self._fencing = fencing
        self._conn = self._connect()

    def _connect(self):
        return psycopg.connect(self._dsn, autocommit=True, row_factory=dict_row, **CONNECTION_OPTIONS)

    def close(self) -> None:
        self._conn.close()

    @_needs_database
    def reconnect(self) -> None:
        """Throw away the connection and open a fresh one."""
        try:
            self._conn.close()
        except psycopg.Error:
            pass
        self._conn = self._connect()

    def _now(self):
        return self._clock() if self._clock else None

    @_needs_database
    def init_schema(self) -> None:
        self._conn.execute(SCHEMA)

    # -- workflows ---------------------------------------------------------

    @_needs_database
    def submit(self, name: str, input: Any, workflow_id: str | None = None, strategy: str = "every_step") -> str:
        make_strategy(strategy)  # reject a bad name now, not when a worker picks the workflow up
        workflow_id = workflow_id or uuid.uuid4().hex
        self._conn.execute(
            f"""
            INSERT INTO workflows (id, name, input, strategy, created_at)
            VALUES (%(id)s, %(name)s, %(input)s, %(strategy)s, {NOW})
            """,
            {"id": workflow_id, "name": name, "input": Jsonb(input), "strategy": strategy, "now": self._now()},
        )
        return workflow_id

    @_needs_database
    def get_workflow(self, workflow_id: str) -> dict | None:
        return self._conn.execute("SELECT * FROM workflows WHERE id = %s", (workflow_id,)).fetchone()

    @_needs_database
    def claim(self, worker_id: str, lease_seconds: float) -> Claim | None:
        """Take the oldest workflow that needs a worker, or return None.

        A workflow needs a worker if it has never run, or if the lease of the
        worker that was running it has expired.
        """
        row = self._conn.execute(
            f"""
            WITH picked AS (
                SELECT id, status FROM workflows
                 WHERE status = 'pending'
                    OR (status = 'running' AND lease_expires_at < {NOW})
                 ORDER BY created_at
                 LIMIT 1
                   FOR UPDATE SKIP LOCKED   -- two workers never pick the same row
            ),
            claimed AS (
                UPDATE workflows w
                   SET owner = %(worker)s,
                       status = 'running',
                       epoch = w.epoch + 1,
                       started_at = COALESCE(w.started_at, {NOW}),
                       lease_expires_at = {NOW} + make_interval(secs => %(lease)s)
                  FROM picked
                 WHERE w.id = picked.id
             RETURNING w.id, w.name, w.input, w.epoch, w.strategy, picked.status AS previous_status
            ),
            logged AS (                     -- it was already running: its worker was lost
                INSERT INTO takeovers (workflow_id, epoch, at)
                SELECT id, epoch, {NOW} FROM claimed WHERE previous_status = 'running'
            )
            SELECT id, name, input, epoch, strategy FROM claimed
            """,
            {"worker": worker_id, "lease": lease_seconds, "now": self._now()},
        ).fetchone()
        if row is None:
            return None
        return Claim(row["id"], row["name"], row["input"], row["epoch"], row["strategy"])

    @_needs_database
    def renew_lease(self, workflow_id: str, epoch: int, lease_seconds: float) -> bool:
        """The heartbeat: push the lease further into the future.

        Returns False if this worker no longer owns the workflow.
        """
        cur = self._conn.execute(
            f"""
            UPDATE workflows
               SET lease_expires_at = {NOW} + make_interval(secs => %(lease)s)
             WHERE id = %(id)s AND {self._owned}
            """,
            {"id": workflow_id, "epoch": epoch, "lease": lease_seconds, "now": self._now()},
        )
        return cur.rowcount == 1

    def complete(self, workflow_id: str, epoch: int, result: Any) -> None:
        self._finish(workflow_id, epoch, "completed", result=Jsonb(result), error=None)

    def fail(self, workflow_id: str, epoch: int, error: str) -> None:
        self._finish(workflow_id, epoch, "failed", result=None, error=error)

    @_needs_database
    def _finish(self, workflow_id: str, epoch: int, status: str, result, error) -> None:
        cur = self._conn.execute(
            f"""
            UPDATE workflows
               SET status = %(status)s, result = %(result)s, error = %(error)s,
                   owner = NULL, lease_expires_at = NULL, finished_at = {NOW}
             WHERE id = %(id)s AND {self._owned}
            """,
            {
                "id": workflow_id,
                "epoch": epoch,
                "status": status,
                "result": result,
                "error": error,
                "now": self._now(),
            },
        )
        if cur.rowcount == 0:
            raise FencedError(f"workflow {workflow_id}: epoch {epoch} no longer owns it")

    @_needs_database
    def list_workflows(self) -> list[dict]:
        """Every workflow's outcome and timings, oldest first. Used to measure a run."""
        return self._conn.execute(
            "SELECT id, name, status, epoch, strategy, created_at, started_at, finished_at"
            " FROM workflows ORDER BY created_at, id"
        ).fetchall()

    @_needs_database
    def count_by_status(self) -> dict[str, int]:
        rows = self._conn.execute("SELECT status, count(*) AS n FROM workflows GROUP BY status").fetchall()
        return {r["status"]: r["n"] for r in rows}

    @_needs_database
    def reset(self) -> None:
        """Delete every workflow and journal row. For tests and for starting a fresh experiment run."""
        # A session left open inside a transaction (its worker was killed or cut off) would
        # block the TRUNCATE for ever, so end those first.
        self._conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() "
            "AND usename = current_user AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'")
        self._conn.execute("TRUNCATE journal, workflows, takeovers")

    @_needs_database
    def failure_stats(self, window_seconds: float) -> tuple[int, float]:
        """Over the last `window_seconds`: (takeovers, total seconds workflows spent running).

        Their ratio is the failure rate one running workflow experiences.
        """
        row = self._conn.execute(
            f"""
            WITH t AS (SELECT {NOW} AS now, {NOW} - make_interval(secs => %(window)s) AS since)
            SELECT (SELECT count(*) FROM takeovers, t WHERE at > t.since) AS takeovers,
                   (SELECT COALESCE(SUM(EXTRACT(EPOCH FROM
                               COALESCE(finished_at, t.now) - GREATEST(started_at, t.since))), 0)
                      FROM workflows, t
                     WHERE started_at IS NOT NULL
                       AND COALESCE(finished_at, t.now) > t.since) AS running_seconds
            """,
            {"window": window_seconds, "now": self._now()},
        ).fetchone()
        return row["takeovers"], float(row["running_seconds"])

    # -- journal -----------------------------------------------------------

    def append_journal(self, workflow_id: str, epoch: int, step_no: int, step_name: str, result: Any) -> None:
        """Record one finished step."""
        self.append_journal_many(workflow_id, epoch, [(step_no, step_name, result)])

    @_needs_database
    def append_journal_many(self, workflow_id: str, epoch: int, entries) -> None:
        """Record finished steps, given as (step_no, step_name, result), all or nothing.

        A step that failed for good is given as (step_no, step_name, None, error).

        Refused with FencedError unless this worker still owns the workflow.
        The ownership check takes a FOR SHARE lock on the workflow row and
        holds it until the rows are committed, so a takeover cannot slip in
        between the check and the write.
        """
        with self._conn.transaction():
            owned = self._conn.execute(
                f"SELECT 1 FROM workflows WHERE id = %(id)s AND {self._owned} FOR SHARE",
                {"id": workflow_id, "epoch": epoch},
            ).fetchone()
            if owned is None:
                raise FencedError(f"workflow {workflow_id}: epoch {epoch} no longer owns it")
            now = self._now()
            with self._conn.cursor() as cur:
                cur.executemany(
                    f"""
                    INSERT INTO journal (workflow_id, step_no, step_name, result, error, epoch, created_at)
                    VALUES (%(id)s, %(step_no)s, %(step_name)s, %(result)s, %(error)s, %(epoch)s, {NOW})
                    {"" if self._fencing else "ON CONFLICT (workflow_id, step_no) DO NOTHING"}
                    """,
                    [
                        {"id": workflow_id, "step_no": n, "step_name": name, "result": Jsonb(result),
                         "error": error[0] if error else None, "epoch": epoch, "now": now}
                        for n, name, result, *error in entries
                    ],
                )

    @_needs_database
    def load_journal(self, workflow_id: str) -> dict[int, JournalEntry]:
        rows = self._conn.execute(
            "SELECT step_no, step_name, result, error FROM journal WHERE workflow_id = %s ORDER BY step_no",
            (workflow_id,),
        ).fetchall()
        return {r["step_no"]: JournalEntry(r["step_name"], r["result"], r["error"]) for r in rows}
