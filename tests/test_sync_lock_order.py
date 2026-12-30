"""The bulk upserts must take their rows in spotify_id order.

``ON CONFLICT DO UPDATE`` locks each row as it goes, so two concurrent
transactions that list shared rows in different orders can deadlock. No database
here: the order of the parameter rows IS the lock order, so recording what the
service hands to ``execute`` is enough.

The artists sort (#48) is the one that stopped a production deadlock, reproduced
in ``tests/integration/test_sync_lock_order_db.py``. The albums and tracks sorts
(#66) follow the same rule but have no such reproduction: two sync batches that
share an album also share its artists, so they queue on the artists rows before
either reaches albums or tracks.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from worker.service.sync_service import AlbumSyncService


def _album(album_id: str, artist_id: str, track_ids: list[str]) -> dict:
    return {
        "id": album_id,
        "name": "Lock Order",
        "artists": [{"id": artist_id, "name": artist_id}],
        "total_tracks": len(track_ids),
        "tracks": {"items": [
            {
                "id": track_id, "name": "T", "track_number": 1,
                "duration_ms": 1000, "artists": [{"id": "artist_m", "name": "M"}],
            }
            for track_id in track_ids
        ]},
    }


def _payload() -> list[dict]:
    """Nothing arrives in spotify_id order: not albums, tracks or artists."""
    return [
        _album("album_z", "artist_z", ["track_d", "track_b"]),
        _album("album_a", "artist_a", ["track_c", "track_a"]),
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("artists", ["artist_a", "artist_m", "artist_z"]),
        ("albums", ["album_a", "album_z"]),
        ("tracks", ["track_a", "track_b", "track_c", "track_d"]),
    ],
)
def test_bulk_upsert_rows_are_sorted_by_spotify_id(table, expected):
    session = MagicMock()
    session.__enter__.return_value = session
    session.execute.return_value.fetchall.return_value = []

    AlbumSyncService(MagicMock(return_value=session)).sync_fetched_albums(_payload())

    upserts = [
        call.args[1]
        for call in session.execute.call_args_list
        if f"INSERT INTO {table} (" in str(call.args[0])
    ]
    assert len(upserts) == 1
    assert [row["sid"] for row in upserts[0]] == expected, (
        "unsorted bulk upserts deadlock under concurrency"
    )
