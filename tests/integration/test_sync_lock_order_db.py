"""Two concurrent album-sync batches that share artists must not deadlock (#48).

In production a burst of album-sync messages ran under 10-way Lambda concurrency;
batches sharing artists in different orders deadlocked on the artists upsert and
SQS retried them without progress. This drives the real service from two threads
against a real Postgres.

The interleave is forced rather than left to luck: each batch runs its artists
upsert one row at a time and, after the first row, waits for the other batch to
have locked ITS first row. Unsorted, the first rows differ, so both proceed and
then need each other's row — a deadlock. Sorted, both start on the same row,
the second batch blocks inside Postgres and never signals, the first times out
of the wait, commits, and releases it.

The wait is bounded, so a batch that is slower than that to start would run
alone and not deadlock. The test therefore also asserts that both batches took
the artist rows in the same order, which does not depend on timing.

The batches commit for real (a rolled-back outer transaction cannot span two
connections), so the rows carry a per-run prefix and are deleted afterwards.
"""
from __future__ import annotations

import os
import threading
import uuid

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import sessionmaker

import worker.service.sync_service as sync_service
from worker.service.sync_service import AlbumSyncService

_TEST_DB_URL = os.environ.get("TEST_DB_URL")

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not _TEST_DB_URL,
        reason="integration test requires TEST_DB_URL env var (Postgres test database)",
    ),
]

# How long a batch waits for the other one to lock its first row.
_RENDEZVOUS_SEC = 2.0


class _InterleavingSession:
    """A real Session whose artists upsert pauses after the first row."""

    def __init__(self, session, locked_first, other_locked_first, order):
        self._session = session
        self._locked_first = locked_first
        self._other_locked_first = other_locked_first
        self._order = order

    def __enter__(self):
        self._session.__enter__()
        return self

    def __exit__(self, *exc):
        return self._session.__exit__(*exc)

    def __getattr__(self, name):
        return getattr(self._session, name)

    def execute(self, statement, params=None):
        if not (isinstance(params, list) and "INSERT INTO artists" in str(statement)):
            return self._session.execute(statement, params)
        self._order.extend(row["sid"] for row in params)
        first, *rest = params
        result = self._session.execute(statement, first)
        self._locked_first.set()
        self._other_locked_first.wait(timeout=_RENDEZVOUS_SEC)
        for row in rest:
            result = self._session.execute(statement, row)
        return result


def _album(prefix: str, batch: str, artist_ids: list[str]) -> dict:
    return {
        "id": f"{prefix}_album_{batch}",
        "name": "Lock Order",
        "artists": [{"id": sid, "name": sid} for sid in artist_ids],
        "total_tracks": 1,
        "tracks": {"items": [{
            "id": f"{prefix}_track_{batch}", "name": "T", "track_number": 1,
            "duration_ms": 1000, "artists": [{"id": artist_ids[0], "name": artist_ids[0]}],
        }]},
    }


def _delete_rows(engine, prefix: str) -> None:
    like = {"p": f"{prefix}%"}
    with engine.begin() as conn:
        for table, column, parent in (
            ("track_artists", "track_id", "tracks"),
            ("album_artists", "album_id", "albums"),
        ):
            conn.execute(
                text(f"DELETE FROM {table} WHERE {column} IN "
                     f"(SELECT id FROM {parent} WHERE spotify_id LIKE :p)"),
                like,
            )
        for table in ("tracks", "albums", "artists"):
            conn.execute(text(f"DELETE FROM {table} WHERE spotify_id LIKE :p"), like)


@pytest.fixture
def engine():
    eng = create_engine(_TEST_DB_URL, future=True)

    # A broken run must fail, not hang the suite. SET after connecting, because
    # connection poolers reject this as a startup option.
    @event.listens_for(eng, "connect")
    def _lock_timeout(dbapi_conn, _record):
        with dbapi_conn.cursor() as cursor:
            cursor.execute("SET lock_timeout = '20s'")
        dbapi_conn.commit()

    yield eng
    eng.dispose()


@pytest.fixture
def prefix(engine):
    value = f"itest_lock_{uuid.uuid4().hex[:8]}"
    yield value
    _delete_rows(engine, value)


def test_batches_sharing_artists_in_opposite_order_do_not_deadlock(
    engine, prefix, monkeypatch
):
    # New artists have no photo, so the service would go on to call Spotify.
    monkeypatch.setattr(sync_service, "enrich_artists", lambda factory, ids: 0)

    x, y = f"{prefix}_artist_x", f"{prefix}_artist_y"
    payloads = {"one": [x, y], "two": [y, x]}
    locked = {name: threading.Event() for name in payloads}
    orders: dict[str, list[str]] = {name: [] for name in payloads}
    errors: dict[str, BaseException] = {}
    start = threading.Barrier(len(payloads), timeout=10)
    make_session = sessionmaker(bind=engine, autoflush=False, future=True)

    def run(name: str, other: str) -> None:
        def factory():
            return _InterleavingSession(
                make_session(), locked[name], locked[other], orders[name]
            )

        try:
            start.wait()
            AlbumSyncService(factory).sync_fetched_albums(
                [_album(prefix, name, payloads[name])]
            )
        except BaseException as exc:  # surfaced by the assert below
            errors[name] = exc

    threads = [
        threading.Thread(target=run, args=("one", "two"), daemon=True),
        threading.Thread(target=run, args=("two", "one"), daemon=True),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert not any(thread.is_alive() for thread in threads), "a batch never finished"
    assert not errors, f"concurrent batches failed: {errors}"
    # Guards the harness: if the upsert stops being one executemany, nothing
    # above was interleaved and a pass would mean nothing.
    assert all(len(order) == 2 for order in orders.values()), orders
    assert orders["one"] == orders["two"], f"batches lock artists in different orders: {orders}"

    with engine.connect() as conn:
        linked = conn.execute(
            text(
                "SELECT count(*) FROM album_artists aa JOIN albums a ON a.id = aa.album_id "
                "WHERE a.spotify_id LIKE :p"
            ),
            {"p": f"{prefix}%"},
        ).scalar_one()
    assert linked == 4
