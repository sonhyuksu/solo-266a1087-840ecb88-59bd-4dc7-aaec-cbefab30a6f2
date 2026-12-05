"""Compact ``/ranges`` mode: extent-only queries, snapshots and scalability."""

import time

import pytest

from app.storage import BLOCK_SIZE, DestinationOccupiedError, VolumeStorage


def blk(seed: int) -> bytes:
    return bytes([seed & 0xFF]) * BLOCK_SIZE


@pytest.fixture()
def store(tmp_path):
    s = VolumeStorage(str(tmp_path / "compact.db"), volume_blocks=64)
    yield s
    s.close()


def _naive_extents(store: VolumeStorage, start: int, count: int):
    """Reference implementation that checks one LBA at a time."""
    allocated = [lba for lba in range(start, start + count) if store.is_allocated(lba)]
    holes = [lba for lba in range(start, start + count) if not store.is_allocated(lba)]

    def merge(lbas):
        out = []
        if not lbas:
            return out
        first = prev = lbas[0]
        for lba in lbas[1:]:
            if lba == prev + 1:
                prev = lba
                continue
            out.append({"start": first, "end": prev})
            first = prev = lba
        out.append({"start": first, "end": prev})
        return out

    return merge(allocated), merge(holes)


def test_compact_matches_legacy_extents(store):
    for lba in (0, 1, 2, 6, 7, 15, 63):
        store.write_block(lba, blk(lba))
    for start, count in ((0, 64), (0, 3), (3, 13), (8, 56), (63, 1), (10, 1)):
        compact = store.range_extents(start, count)
        legacy = store.range_info(start, count)
        assert compact["allocated_extents"] == legacy["allocated_extents"]
        assert compact["hole_extents"] == legacy["hole_extents"]
        assert compact["allocated_extents"] == _naive_extents(store, start, count)[0]
        assert compact["hole_extents"] == _naive_extents(store, start, count)[1]


def test_compact_returns_only_extent_fields(store):
    store.write_block(5, blk(5))
    body = store.range_extents(0, 10)
    assert set(body) == {"allocated_extents", "hole_extents"}
    assert body["allocated_extents"] == [{"start": 5, "end": 5}]
    assert body["hole_extents"] == [
        {"start": 0, "end": 4},
        {"start": 6, "end": 9},
    ]


def test_compact_empty_and_full_allocation(store):
    assert store.range_extents(0, 8) == {
        "allocated_extents": [],
        "hole_extents": [{"start": 0, "end": 7}],
    }
    for lba in range(8):
        store.write_block(lba, blk(lba))
    assert store.range_extents(0, 8) == {
        "allocated_extents": [{"start": 0, "end": 7}],
        "hole_extents": [],
    }


def test_zero_block_stays_allocated_in_compact_mode(store):
    store.write_block(4, b"\x00" * BLOCK_SIZE)
    body = store.range_extents(0, 8)
    assert body["allocated_extents"] == [{"start": 4, "end": 4}]
    assert body["hole_extents"] == [
        {"start": 0, "end": 3},
        {"start": 5, "end": 7},
    ]


def test_compact_reflects_write_and_free_immediately(store):
    before = store.range_extents(0, 8)
    store.write_block(3, blk(3))
    after_write = store.range_extents(0, 8)
    assert after_write != before
    assert after_write["allocated_extents"] == [{"start": 3, "end": 3}]
    assert after_write["hole_extents"] == [
        {"start": 0, "end": 2},
        {"start": 4, "end": 7},
    ]
    store.free_block(3)
    assert store.range_extents(0, 8) == before


def test_compact_reflects_overlapping_move_commit(store):
    for lba, seed in ((0, 1), (1, 2), (3, 4)):
        store.write_block(lba, blk(seed))
    before = store.range_extents(0, 8)
    assert before["allocated_extents"] == [{"start": 0, "end": 1}, {"start": 3, "end": 3}]

    result = store.move_blocks(0, 2, 4)
    assert result.rewritten_blocks == 1
    after = store.range_extents(0, 8)
    assert after["allocated_extents"] == [{"start": 2, "end": 3}, {"start": 5, "end": 5}]
    assert after["hole_extents"] == [
        {"start": 0, "end": 1},
        {"start": 4, "end": 4},
        {"start": 6, "end": 7},
    ]


def test_compact_distribution_unchanged_after_failed_move(store):
    store.write_block(0, blk(1))
    store.write_block(9, blk(99))  # destination-only LBA blocks the move
    before = store.range_extents(0, 12)
    with pytest.raises(DestinationOccupiedError):
        store.move_blocks(0, 8, 3)
    assert store.range_extents(0, 12) == before


def _delete_lba_in_txn(store, lba):
    """Emulate a free's block+extent maintenance inside an open transaction."""
    store._conn.execute("DELETE FROM blocks WHERE lba = ?", (lba,))
    store._set_region_extents(store._conn, lba, lba + 1, [])


def test_compact_sees_committed_snapshot_only(store):
    store.write_block(2, blk(2))
    store.write_block(3, blk(3))
    committed = store.range_extents(0, 8)

    # An open writer transaction must be invisible to the compact query.
    with store._lock:
        store._conn.execute("BEGIN IMMEDIATE")
        _delete_lba_in_txn(store, 2)
        assert store.range_extents(0, 8) == committed  # uncommitted delete hidden
        store._conn.execute("ROLLBACK")
    assert store.range_extents(0, 8) == committed  # rollback: original distribution

    store.free_block(2)
    assert store.range_extents(0, 8)["allocated_extents"] == [{"start": 3, "end": 3}]


def test_compact_distribution_restored_after_mid_move_rollback(store):
    for lba, seed in ((0, 1), (1, 2), (3, 4)):
        store.write_block(lba, blk(seed))
    before = store.range_extents(0, 8)

    # Simulate the failure path of a move: apply phase 1 relocations and
    # phase 2 rewrites inside an open transaction, observe the compact view
    # (it must still show the last committed distribution), then roll back.
    with store._lock:
        conn = store._conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("UPDATE blocks SET lba = 6 WHERE lba = 3")
            conn.execute(
                "INSERT INTO blocks(lba, data) VALUES (3, ?) ON CONFLICT DO UPDATE SET data=excluded.data",
                (blk(2),),
            )
            store._set_region_extents(conn, 0, 6, [(0, 1)])
            assert store.range_extents(0, 8) == before
            raise RuntimeError("injected failure")
        except RuntimeError:
            conn.execute("ROLLBACK")
    assert store.range_extents(0, 8) == before
    assert store.read_block(3) == blk(4)
    assert store.read_block(6) is None


def test_compact_query_reads_only_extent_index(store):
    """The compact query must never scan the ``blocks`` table itself."""
    for lba in (0, 1, 2, 8, 30, 63):
        store.write_block(lba, blk(lba))
    with store._read_lock:
        plan = store._read_conn.execute(
            """
            EXPLAIN QUERY PLAN
            SELECT start, end FROM allocated_extents
            WHERE start >= (
                SELECT start FROM allocated_extents
                WHERE end >= ? ORDER BY end LIMIT 1
            )
              AND start <= ?
            ORDER BY start
            """,
            (0, 63),
        ).fetchall()
    details = " ".join(row["detail"] for row in plan)
    assert "blocks" not in details
    assert "allocated_extents" in details


def test_extent_table_is_maximal_and_disjoint_after_mutations(store):
    """Regression guard: every mutation keeps the extent index canonical."""
    import random

    rng = random.Random(7)
    for _ in range(300):
        op = rng.random()
        if op < 0.4:
            store.write_block(rng.randrange(64), blk(1))
        elif op < 0.6:
            store.free_block(rng.randrange(64))
        else:
            src = rng.randrange(0, 58)
            count = rng.randrange(1, min(6, 64 - src) + 1)
            dst = rng.randrange(0, 64 - count + 1)
            try:
                store.move_blocks(src, dst, count)
            except DestinationOccupiedError:
                pass
        rows = store._conn.execute(
            "SELECT start, end FROM allocated_extents ORDER BY start"
        ).fetchall()
        realized = set()
        for row in rows:
            assert row["start"] <= row["end"]
            realized.update(range(row["start"], row["end"] + 1))
        blocks = {
            row["lba"]
            for row in store._conn.execute("SELECT lba FROM blocks").fetchall()
        }
        assert realized == blocks
        for left, right in zip(rows, rows[1:]):
            assert right["start"] > left["end"] + 1, "adjacent extents not merged"


def test_existing_blocks_only_volume_builds_extent_index(tmp_path):
    import sqlite3

    path = str(tmp_path / "legacy.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE blocks (lba INTEGER PRIMARY KEY, data BLOB NOT NULL)")
    conn.executemany(
        "INSERT INTO blocks(lba, data) VALUES (?, ?)",
        [(lba, blk(lba)) for lba in (0, 1, 4, 9, 10, 11)],
    )
    conn.commit()
    conn.close()

    store = VolumeStorage(path, volume_blocks=16)
    try:
        assert store.range_extents(0, 16) == {
            "allocated_extents": [
                {"start": 0, "end": 1},
                {"start": 4, "end": 4},
                {"start": 9, "end": 11},
            ],
            "hole_extents": [
                {"start": 2, "end": 3},
                {"start": 5, "end": 8},
                {"start": 12, "end": 15},
            ],
        }
    finally:
        store.close()


def test_existing_volume_rejects_too_small_volume_blocks(tmp_path):
    store = VolumeStorage(str(tmp_path / "existing.db"), volume_blocks=16)
    store.write_block(15, blk(15))
    store.close()
    with pytest.raises(ValueError, match="VOLUME_BLOCKS"):
        VolumeStorage(str(tmp_path / "existing.db"), volume_blocks=16 - 1)
    reopened = VolumeStorage(str(tmp_path / "existing.db"), volume_blocks=16)
    try:
        assert reopened.range_extents(0, 16)["allocated_extents"] == [
            {"start": 15, "end": 15}
        ]
    finally:
        reopened.close()


def test_compact_long_sparse_range_does_not_enumerate_blocks(tmp_path):
    # A billion-block volume cannot be walked block by block; a compact query
    # over the full range must still return promptly from a handful of rows.
    store = VolumeStorage(str(tmp_path / "huge.db"), volume_blocks=10**9)
    try:
        for lba in (0, 5, 10**6, 10**6 + 1, 10**9 - 1):
            store.write_block(lba, blk(lba))
        started = time.perf_counter()
        body = store.range_extents(0, 10**9)
        elapsed = time.perf_counter() - started
        assert elapsed < 5.0, f"compact query took {elapsed:.3f}s"
        assert body == {
            "allocated_extents": [
                {"start": 0, "end": 0},
                {"start": 5, "end": 5},
                {"start": 10**6, "end": 10**6 + 1},
                {"start": 10**9 - 1, "end": 10**9 - 1},
            ],
            "hole_extents": [
                {"start": 1, "end": 4},
                {"start": 6, "end": 10**6 - 1},
                {"start": 10**6 + 2, "end": 10**9 - 2},
            ],
        }

        # Single-block mutations remain O(1)-ish and never rescan the volume.
        started = time.perf_counter()
        store.write_block(10**8, blk(1))
        store.free_block(10**8)
        elapsed = time.perf_counter() - started
        assert elapsed < 1.0, f"write+free took {elapsed:.3f}s"
        assert store.range_extents(0, 10**9) == body
    finally:
        store.close()


def test_compact_out_of_range_validation(store):
    from app.storage import OutOfRangeError

    with pytest.raises(OutOfRangeError):
        store.range_extents(-1, 2)
    with pytest.raises(OutOfRangeError):
        store.range_extents(0, 65)
