"""Single-volume block storage backed by SQLite.

The virtual volume is a flat array of fixed-size blocks (4 KiB) addressed by a
logical block address (LBA, zero based).  A block is *allocated* when a row for
its LBA exists in the ``blocks`` table; a missing row is a *hole*.  An
explicitly written all-zero block keeps its row and therefore counts as
allocated, not as a hole.

Alongside ``blocks`` a second table, ``allocated_extents``, stores the maximal
contiguous runs of allocated LBAs (inclusive ``start``/``end``).  It is updated
in the same transaction as every write, free and move, which makes compact
range queries run in ``O(log n + number of extents in the range)`` time: a
query never walks allocated LBAs one by one and never enumerates hole LBAs.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from dataclasses import dataclass

BLOCK_SIZE = 4096
DEFAULT_VOLUME_BLOCKS = 1024


class VolumeError(Exception):
    """Base class for storage level errors."""

    status_code = 400

    def __init__(self, message: str, detail: dict | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.detail = detail or {}


class OutOfRangeError(VolumeError):
    status_code = 422


class DestinationOccupiedError(VolumeError):
    status_code = 409


class InvalidBlockSizeError(VolumeError):
    status_code = 422


@dataclass(frozen=True)
class MoveResult:
    moved_blocks: int
    rewritten_blocks: int
    source: int
    destination: int


def _extents(lbas: list[int]) -> list[dict[str, int]]:
    """Compress a sorted list of LBAs into inclusive ``[start, end]`` extents."""
    out: list[dict[str, int]] = []
    if not lbas:
        return out
    start = prev = lbas[0]
    for lba in lbas[1:]:
        if lba == prev + 1:
            prev = lba
            continue
        out.append({"start": start, "end": prev})
        start = prev = lba
    out.append({"start": start, "end": prev})
    return out


class VolumeStorage:
    """Thread-safe SQLite implementation of the single-volume block store."""

    def __init__(self, db_path: str, volume_blocks: int = DEFAULT_VOLUME_BLOCKS) -> None:
        if volume_blocks <= 0:
            raise ValueError("volume_blocks must be positive")
        self.db_path = db_path
        self.volume_blocks = volume_blocks
        # Writers are serialized so each move/write takes one coherent
        # snapshot of the volume. WAL lets readers run concurrently with that.
        self._lock = threading.RLock()
        directory = os.path.dirname(os.path.abspath(db_path))
        os.makedirs(directory, exist_ok=True)
        self._conn = sqlite3.connect(
            db_path,
            check_same_thread=False,
            isolation_level=None,  # explicit transaction control
            timeout=30.0,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.execute("PRAGMA temp_store=MEMORY")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS blocks (
                lba  INTEGER PRIMARY KEY,
                data BLOB NOT NULL
            )
            """
        )
        # Guard against mounting an existing volume with a larger address
        # space than configured: writing/reading above VOLUME_BLOCKS would
        # otherwise be rejected in surprising ways.  MAX(lba) is an O(log n)
        # jump on the primary-key index.
        max_lba = self._conn.execute("SELECT MAX(lba) FROM blocks").fetchone()[0]
        if max_lba is not None and max_lba >= self.volume_blocks:
            self._conn.close()
            raise ValueError(
                "existing volume contains blocks beyond the configured "
                f"VOLUME_BLOCKS={volume_blocks} (highest LBA is {max_lba}); "
                "set VOLUME_BLOCKS to at least the highest LBA + 1"
            )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS allocated_extents (
                start INTEGER PRIMARY KEY,
                end   INTEGER NOT NULL CHECK (end >= start)
            )
            """
        )
        # The end-column index lets a query jump straight to the first extent
        # that reaches into the requested range, and the primary key on start
        # then walks only the extents inside it.
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS allocated_extents_by_end "
            "ON allocated_extents(end)"
        )
        self._build_extent_index_if_needed()

        # Read-only side connection.  Keeping inspection on its own connection
        # means a SELECT can never observe the uncommitted intermediate state
        # of a move running on the writer connection: in WAL mode it always
        # sees the last fully committed snapshot and uncommitted work simply
        # disappears if the writer rolls back.  It also lets queries proceed
        # while a move is in flight.
        self._read_lock = threading.Lock()
        self._read_conn = sqlite3.connect(
            db_path,
            check_same_thread=False,
            isolation_level=None,
            timeout=30.0,
        )
        self._read_conn.row_factory = sqlite3.Row
        self._read_conn.execute("PRAGMA busy_timeout=30000")
        self._read_conn.execute("PRAGMA query_only=ON")

    def _build_extent_index_if_needed(self) -> None:
        """Build the extent index for a pre-existing ``blocks``-only volume.

        A database written by an older version (or supplied as an existing
        data volume) has no ``allocated_extents`` table.  It is rebuilt once at
        open time with a single set-based SQL statement; afterwards requests
        only read the small extent table.  A non-empty blocks table with an
        empty extent table is the unambiguous "not built yet" marker.
        """
        has_blocks = self._conn.execute("SELECT 1 FROM blocks LIMIT 1").fetchone()
        has_extents = self._conn.execute(
            "SELECT 1 FROM allocated_extents LIMIT 1"
        ).fetchone()
        if not has_blocks or has_extents:
            return
        conn = self._conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO allocated_extents(start, end)
                SELECT MIN(lba), MAX(lba)
                FROM (
                    SELECT lba, lba - ROW_NUMBER() OVER (ORDER BY lba) AS run
                    FROM blocks
                )
                GROUP BY run
                """
            )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def close(self) -> None:
        with self._read_lock:
            self._read_conn.close()
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------ helpers
    def _check_lba(self, lba: int) -> None:
        if not isinstance(lba, int) or lba < 0 or lba >= self.volume_blocks:
            raise OutOfRangeError(
                f"lba {lba!r} is outside the volume",
                {"lba": lba, "volume_blocks": self.volume_blocks},
            )

    def _check_range(self, start: int, count: int) -> None:
        if not isinstance(start, int) or not isinstance(count, int):
            raise OutOfRangeError("start and count must be integers")
        if start < 0 or count <= 0:
            raise OutOfRangeError(
                "start must be >= 0 and count must be > 0",
                {"start": start, "count": count},
            )
        if start + count > self.volume_blocks:
            raise OutOfRangeError(
                "range extends beyond the volume",
                {
                    "start": start,
                    "count": count,
                    "end_exclusive": start + count,
                    "volume_blocks": self.volume_blocks,
                },
            )

    def _set_region_extents(
        self,
        conn: sqlite3.Connection,
        lo: int,
        hi: int,
        runs: list[tuple[int, int]],
    ) -> None:
        """Replace the extent rows covering ``[lo, hi)`` by ``runs``.

        ``runs`` are the new maximal allocated runs inside the region, as
        inclusive ``(start, end)`` pairs.  Extents that straddle the region
        boundary are split and their portions outside the region are kept, so
        the table always stays maximal and disjoint.  Work is proportional to
        the number of extents touching the region plus the region length; a
        single block write/free touches one LBA and therefore never scans the
        volume.
        """
        context: list[tuple[int, int]] = []
        # Extents overlapping the region, including those that start before it
        # or end after it.
        rows = conn.execute(
            "SELECT start, end FROM allocated_extents "
            "WHERE end >= ? AND start <= ?",
            (lo, hi - 1),
        ).fetchall()
        context.extend((row["start"], row["end"]) for row in rows)
        # Immediate neighbours, which may merge with runs at the boundaries.
        left = conn.execute(
            "SELECT start, end FROM allocated_extents WHERE end = ?", (lo - 1,)
        ).fetchone()
        if left is not None:
            context.append((left["start"], left["end"]))
        right = conn.execute(
            "SELECT start, end FROM allocated_extents WHERE start = ?", (hi,)
        ).fetchone()
        if right is not None:
            context.append((right["start"], right["end"]))

        intervals: list[tuple[int, int]] = []
        for start, end in context:
            if start < lo:
                intervals.append((start, min(end, lo - 1)))
            if end >= hi:
                intervals.append((max(start, hi), end))
        intervals.extend(runs)

        merged: list[tuple[int, int]] = []
        for start, end in sorted(intervals):
            if merged and start <= merged[-1][1] + 1:
                if end > merged[-1][1]:
                    merged[-1] = (merged[-1][0], end)
            else:
                merged.append((start, end))

        for start, _end in context:
            conn.execute("DELETE FROM allocated_extents WHERE start = ?", (start,))
        conn.executemany(
            "INSERT INTO allocated_extents(start, end) VALUES (?, ?)", merged
        )

    @staticmethod
    def _runs_from_bitmap(
        lo: int, hi: int, allocated: "callable[[int], bool]"
    ) -> list[tuple[int, int]]:
        runs: list[tuple[int, int]] = []
        run_start = None
        last = None
        for lba in range(lo, hi):
            if allocated(lba):
                if run_start is None:
                    run_start = lba
                last = lba
            elif run_start is not None:
                runs.append((run_start, last))
                run_start = None
        if run_start is not None:
            runs.append((run_start, last))
        return runs

    # ------------------------------------------------------------------ block I/O
    def write_block(self, lba: int, data: bytes) -> None:
        self._check_lba(lba)
        if not isinstance(data, (bytes, bytearray)) or len(data) != BLOCK_SIZE:
            raise InvalidBlockSizeError(
                f"block payload must be exactly {BLOCK_SIZE} bytes",
                {"received_bytes": len(data) if data is not None else None,
                 "expected_bytes": BLOCK_SIZE},
            )
        with self._lock:
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                exists = conn.execute(
                    "SELECT 1 FROM blocks WHERE lba = ?", (lba,)
                ).fetchone()
                if exists is not None:
                    # Overwriting an allocated block changes no allocation.
                    conn.execute(
                        "UPDATE blocks SET data = ? WHERE lba = ?",
                        (bytes(data), lba),
                    )
                else:
                    conn.execute(
                        "INSERT INTO blocks(lba, data) VALUES (?, ?)",
                        (lba, bytes(data)),
                    )
                    self._set_region_extents(conn, lba, lba + 1, [(lba, lba)])
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def read_block(self, lba: int) -> bytes | None:
        self._check_lba(lba)
        with self._read_lock:
            row = self._read_conn.execute(
                "SELECT data FROM blocks WHERE lba = ?", (lba,)
            ).fetchone()
        return None if row is None else bytes(row["data"])

    def free_block(self, lba: int) -> bool:
        self._check_lba(lba)
        with self._lock:
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute("DELETE FROM blocks WHERE lba = ?", (lba,))
                freed = cur.rowcount > 0
                if freed:
                    self._set_region_extents(conn, lba, lba + 1, [])
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            return freed

    def is_allocated(self, lba: int) -> bool:
        self._check_lba(lba)
        with self._read_lock:
            row = self._read_conn.execute(
                "SELECT 1 FROM blocks WHERE lba = ? LIMIT 1", (lba,)
            ).fetchone()
        return row is not None

    # ------------------------------------------------------------------ inspection
    def range_info(self, start: int, count: int) -> dict:
        """Original full listing: every allocated and hole LBA in the range."""
        self._check_range(start, count)
        end_exclusive = start + count
        with self._read_lock:
            rows = self._read_conn.execute(
                "SELECT lba FROM blocks WHERE lba >= ? AND lba < ? ORDER BY lba",
                (start, end_exclusive),
            ).fetchall()
        allocated = [row["lba"] for row in rows]
        allocated_set = set(allocated)
        holes = [lba for lba in range(start, end_exclusive) if lba not in allocated_set]
        return {
            "start": start,
            "count": count,
            "end_exclusive": end_exclusive,
            "allocated_blocks": allocated,
            "hole_blocks": holes,
            "allocated_extents": _extents(allocated),
            "hole_extents": _extents(holes),
        }

    def _overlapping_allocated_extents(
        self, start: int, end_exclusive: int
    ) -> list[dict[str, int]]:
        """Allocated extents intersecting ``[start, end_exclusive)``.

        One statement locates the first extent that reaches into the range via
        the ``end`` index (as a sub-select) and then walks only extents whose
        ``start`` lies inside the range.  Because extents are disjoint and
        sorted, those are exactly the intersecting extents.  Cost is
        ``O(log n + extents in range)`` regardless of the range length, and a
        single statement observes one committed snapshot.
        """
        with self._read_lock:
            rows = self._read_conn.execute(
                """
                SELECT start, end FROM allocated_extents
                WHERE start >= (
                    SELECT start FROM allocated_extents
                    WHERE end >= :start
                    ORDER BY end LIMIT 1
                )
                  AND start <= :end_inclusive
                ORDER BY start
                """,
                {"start": start, "end_inclusive": end_exclusive - 1},
            ).fetchall()
        return [
            {
                "start": max(row["start"], start),
                "end": min(row["end"], end_exclusive - 1),
            }
            for row in rows
        ]

    def range_extents(self, start: int, count: int) -> dict:
        """Compact view: merged allocated and hole extents only.

        Returns ``{"allocated_extents": [...], "hole_extents": [...]}`` with
        inclusive ``start``/``end`` bounds.  Hole extents are the complement of
        the allocated extents inside the requested range and are derived from
        the extent endpoints, not by enumerating hole LBAs.

        The single read statement runs on the read-only connection and
        therefore observes one complete committed snapshot: a committed
        write/free/move is reflected immediately, an in-flight move is
        invisible, and a rolled back move leaves the previous distribution.
        """
        self._check_range(start, count)
        end_exclusive = start + count
        allocated_extents = self._overlapping_allocated_extents(start, end_exclusive)

        hole_extents: list[dict[str, int]] = []
        cursor = start
        for extent in allocated_extents:
            if extent["start"] > cursor:
                hole_extents.append({"start": cursor, "end": extent["start"] - 1})
            cursor = extent["end"] + 1
        if cursor < end_exclusive:
            hole_extents.append({"start": cursor, "end": end_exclusive - 1})
        return {
            "allocated_extents": allocated_extents,
            "hole_extents": hole_extents,
        }

    def stats(self) -> dict:
        with self._read_lock:
            allocated = self._read_conn.execute(
                "SELECT COUNT(*) AS n FROM blocks"
            ).fetchone()["n"]
        return {
            "block_size": BLOCK_SIZE,
            "volume_blocks": self.volume_blocks,
            "capacity_bytes": self.volume_blocks * BLOCK_SIZE,
            "allocated_blocks": allocated,
            "hole_blocks": self.volume_blocks - allocated,
        }

    # ------------------------------------------------------------------ the move
    def move_blocks(self, source: int, destination: int, count: int) -> MoveResult:
        """Move ``count`` blocks from ``source`` to ``destination``.

        The two ranges may overlap. Every destination LBA that is not part of
        the source range must currently be a hole, otherwise the move is
        rejected and nothing changes. On success the destination range holds
        the pre-move source contents (including holes) and the part of the
        source range outside the destination range becomes holes.

        ``rewritten_blocks`` counts payloads that had to be physically written
        to an already allocated destination LBA (possible only inside the
        overlap). Blocks relocated purely by changing their address mapping
        (row key) are not counted.
        """
        self._check_range(source, count)
        self._check_range(destination, count)

        src_end = source + count
        dst_end = destination + count
        src_lbas = set(range(source, src_end))
        dst_lbas = set(range(destination, dst_end))
        source_only = sorted(src_lbas - dst_lbas)

        with self._lock:
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                # The move only touches the source and destination ranges.
                # Snapshot each range separately instead of the whole span
                # between them, so a disjoint move far across the volume costs
                # O(count), not O(|destination - source|).  Adjacent or
                # overlapping ranges are merged into one interval so their
                # extents are rebuilt together.
                intervals: list[tuple[int, int]] = []
                for lo_i, hi_i in sorted(((source, src_end), (destination, dst_end))):
                    if intervals and lo_i <= intervals[-1][1]:
                        intervals[-1] = (intervals[-1][0], max(hi_i, intervals[-1][1]))
                    else:
                        intervals.append((lo_i, hi_i))

                snapshot: dict[int, bytes] = {}
                for lo_i, hi_i in intervals:
                    for row in conn.execute(
                        "SELECT lba, data FROM blocks WHERE lba >= ? AND lba < ?",
                        (lo_i, hi_i),
                    ):
                        snapshot[row["lba"]] = bytes(row["data"])

                # Precondition: destination outside source must be holes.
                occupied_outside = sorted(
                    lba for lba in dst_lbas - src_lbas if lba in snapshot
                )
                if occupied_outside:
                    raise DestinationOccupiedError(
                        "destination range is occupied outside the source range",
                        {
                            "occupied_lbas": occupied_outside,
                            "allocated_extents": _extents(occupied_outside),
                        },
                    )

                # Classify every source LBA against the snapshot.
                relocations: list[tuple[int, int]] = []
                rewrites: list[tuple[int, int]] = []
                hole_targets: list[int] = []
                for i in range(count):
                    s = source + i
                    d = destination + i
                    if s not in snapshot:
                        hole_targets.append(d)          # hole travels with the data
                    elif d not in snapshot:
                        relocations.append((s, d))      # mapping change only
                    else:
                        rewrites.append((s, d))         # payload must be copied

                # Phase 1: pure address-map relocations. Proven disjoint, so no
                # PRIMARY KEY collision can occur.
                for s, d in relocations:
                    conn.execute(
                        "UPDATE blocks SET lba = ? WHERE lba = ?", (d, s)
                    )

                # Phase 2: overlap blocks whose destination already held data
                # get the source payload physically written.
                for s, d in rewrites:
                    conn.execute(
                        """
                        INSERT INTO blocks(lba, data) VALUES (?, ?)
                        ON CONFLICT(lba) DO UPDATE SET data = excluded.data
                        """,
                        (d, snapshot[s]),
                    )

                # Phase 3: destinations that correspond to source holes must
                # end up as holes (they can hold rows after phase 1 chains).
                for d in hole_targets:
                    conn.execute("DELETE FROM blocks WHERE lba = ?", (d,))

                # Phase 4: release the part of the source range not covered by
                # the destination range.
                for lba in source_only:
                    conn.execute("DELETE FROM blocks WHERE lba = ?", (lba,))

                # Phase 5: rewrite the extent rows for every interval whose
                # allocation can have changed.  The new allocation bitmap is
                # derived from the same snapshot that drove the block changes:
                # a destination LBA inherits the allocation of its source LBA;
                # source-only LBAs are holes; LBAs in neither range (possible
                # when the ranges are disjoint) are unchanged.
                delta = destination - source

                def new_allocation(x: int) -> bool:
                    if x in dst_lbas:
                        return (x - delta) in snapshot
                    if x in src_lbas:
                        return False
                    return x in snapshot

                for lo_i, hi_i in intervals:
                    runs = self._runs_from_bitmap(lo_i, hi_i, new_allocation)
                    self._set_region_extents(conn, lo_i, hi_i, runs)

                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

        return MoveResult(
            moved_blocks=count,
            rewritten_blocks=len(rewrites),
            source=source,
            destination=destination,
        )
