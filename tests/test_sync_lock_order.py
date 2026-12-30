"""The artists bulk upsert must take its rows in spotify_id order (regression for #48).

``ON CONFLICT DO UPDATE`` locks each row as it goes, so two concurrent album-sync
batches that share artists deadlock when they list them in different orders. No
database here: the order of the parameter rows IS the lock order, so recording
what the service hands to ``execute`` is enough. The deadlock itself is
reproduced in ``tests/integration/test_sync_lock_order_db.py``.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from worker.service.sync_service import AlbumSyncService


def _album() -> dict:
    """Artists appear in the payload as z, a, m — not in spotify_id order."""
    return {
        "id": "lockorder_album",
        "name": "Lock Order",
        "artists": [{"id": "artist_z", "name": "Z"}, {"id": "artist_a", "name": "A"}],
        "total_tracks": 1,
        "tracks": {"items": [{
            "id": "lockorder_track", "name": "T", "track_number": 1,
            "duration_ms": 1000, "artists": [{"id": "artist_m", "name": "M"}],
        }]},
    }


@pytest.mark.unit
def test_artist_upsert_rows_are_sorted_by_spotify_id():
    session = MagicMock()
    session.__enter__.return_value = session
    session.execute.return_value.fetchall.return_value = []

    AlbumSyncService(MagicMock(return_value=session)).sync_fetched_albums([_album()])

    upserts = [
        call.args[1]
        for call in session.execute.call_args_list
        if "INSERT INTO artists" in str(call.args[0])
    ]
    assert len(upserts) == 1
    sids = [row["sid"] for row in upserts[0]]
    assert sids == ["artist_a", "artist_m", "artist_z"], (
        "unsorted bulk upserts deadlock under concurrency"
    )
