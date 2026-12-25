"""Unit tests for incremental lyrics collection (FEAT-lyrics-corpus Step 3).

Two units, both DB-free:

  * ``LrclibClient`` — the ``/api/search`` adapter, with ``httpx`` mocked, asserting the
    no-match vs transient-error split (404/empty -> ``[]``; 5xx/429/transport ->
    ``LrclibTransientError`` after retries).
  * ``LyricsIncrementalService.collect`` — the alias-fill orchestration over a fake client
    + stubbed selection + mock session, asserting per-row commit, sentinel counting,
    transient-skip isolation, the wall-clock budget guard, and the matched-consistency
    guard. The pure matcher itself is covered by ``test_lyrics_matcher.py``.
"""
from __future__ import annotations

import json
import threading
import time
import uuid
from unittest.mock import MagicMock, patch

import httpx
import pytest

from worker.clients.lrclib_client import LrclibClient, LrclibTransientError
from worker.service.lyrics_incremental_service import LyricsIncrementalService
from worker.service.lyrics_matcher import (
    STATUS_MATCHED,
    Candidate,
    MatchOutcome,
    decide_match,
)
from worker.service.lyrics_promote import (
    BASIS_BEST_OF_AMBIGUOUS,
)


# --------------------------------------------------------------------------
# LrclibClient — /api/search adapter
# --------------------------------------------------------------------------
def _resp(status_code, json_body=None):
    r = MagicMock()
    r.status_code = status_code
    r.json.return_value = json_body if json_body is not None else []
    r.raise_for_status.return_value = None
    return r


class TestLrclibClient:
    def test_404_is_legitimate_no_match(self):
        client = LrclibClient()
        client._client.get = MagicMock(return_value=_resp(404))
        assert client.search_candidates("Hello", "Adele") == []

    def test_empty_list_is_no_match(self):
        client = LrclibClient()
        client._client.get = MagicMock(return_value=_resp(200, []))
        assert client.search_candidates("Hello", "Adele") == []

    def test_good_response_adapts_candidates(self):
        client = LrclibClient()
        client._client.get = MagicMock(return_value=_resp(200, [
            {"id": 1, "trackName": "Hello", "artistName": "Adele",
             "albumName": "25", "duration": 295.0, "instrumental": False,
             "plainLyrics": "Hello, it's me", "syncedLyrics": None},
        ]))
        cands = client.search_candidates("Hello", "Adele")
        assert len(cands) == 1
        assert isinstance(cands[0], Candidate)
        assert cands[0].title == "Hello" and cands[0].duration_sec == 295.0

    @patch("worker.clients.lrclib_client.time.sleep", return_value=None)
    def test_retryable_status_raises_transient_after_retries(self, _sleep):
        client = LrclibClient()
        client._client.get = MagicMock(return_value=_resp(503))
        with pytest.raises(LrclibTransientError):
            client.search_candidates("Hello", "Adele", max_retries=3)
        assert client._client.get.call_count == 3  # exhausted retries, never a not_found

    @patch("worker.clients.lrclib_client.time.sleep", return_value=None)
    def test_transport_error_raises_transient(self, _sleep):
        client = LrclibClient()
        client._client.get = MagicMock(side_effect=httpx.ConnectError("boom"))
        with pytest.raises(LrclibTransientError):
            client.search_candidates("Hello", "Adele", max_retries=2)

    @pytest.mark.parametrize("call", [
        lambda c: c.search_candidates("Hello", "Adele"),
        lambda c: c.get_by_id(1),
    ], ids=["search", "get_by_id"])
    @patch("worker.clients.lrclib_client.time.sleep", return_value=None)
    def test_a_200_that_is_not_json_is_transient(self, _sleep, call):
        client = LrclibClient()
        page = httpx.Response(200, text="<html>maintenance</html>",
                              request=httpx.Request("GET", "https://lrclib.test"))
        client._client.get = MagicMock(return_value=page)
        with pytest.raises(LrclibTransientError):
            call(client)


# --------------------------------------------------------------------------
# LyricsIncrementalService.collect — alias-fill orchestration
# --------------------------------------------------------------------------
def _matching_candidate():
    return Candidate(
        id=1, title="Hello", artist="Adele", album="25", duration_sec=295.0,
        instrumental=False, plain_lyrics="Hello, it's me", synced_lyrics=None,
    )


def _track_row(title="Hello", artist="Adele", duration=295):
    return {
        "id": uuid.uuid4(),
        "title": title,
        "duration_sec": duration,
        "artist_names": [artist],
        "aliases": [],
    }


class _FakeClient:
    """Stands in for LrclibClient — returns canned candidates or raises transient."""

    def __init__(self, result=None, raise_exc=None):
        self.result = result if result is not None else []
        self.raise_exc = raise_exc
        self.closed = False

    def search_candidates(self, title, artist, **kw):
        if self.raise_exc is not None:
            raise self.raise_exc
        return list(self.result)

    def close(self):
        self.closed = True


def _service(client, tracks, **kw):
    session = MagicMock()
    # Concurrent-run write gate re-checks existence via session.execute(...).first();
    # None = still uncorpused, so the gate passes by default in these units.
    session.execute.return_value.first.return_value = None
    svc = LyricsIncrementalService(session, client=client, **kw)
    svc._fetch_uncorpused_tracks = MagicMock(return_value=tracks)
    return svc, session


def test_empty_pool_returns_zero_metrics_no_client_call():
    client = _FakeClient()
    svc, session = _service(client, [])
    metrics = svc.collect()
    assert metrics["evaluated"] == 0
    session.execute.assert_not_called()


def test_matched_track_is_written_per_row():
    client = _FakeClient(result=[_matching_candidate()])
    svc, session = _service(client, [_track_row()])
    metrics = svc.collect()
    assert metrics["evaluated"] == 1
    assert metrics[STATUS_MATCHED] == 1
    # per-row commit: gate re-check SELECT + writer INSERT, one commit
    assert session.execute.call_count == 2
    # One commit closes the materialized-selection transaction before LRCLIB;
    # the other persists this row's outcome.
    assert session.commit.call_count == 2


def test_no_candidate_writes_not_found_sentinel():
    client = _FakeClient(result=[])  # legitimate no-match
    svc, session = _service(client, [_track_row()])
    metrics = svc.collect()
    assert metrics["evaluated"] == 1
    assert metrics["not_found"] == 1
    assert session.execute.call_count == 2  # gate re-check + sentinel row written -> leaves the pool


def test_transient_error_is_skipped_not_written():
    client = _FakeClient(raise_exc=LrclibTransientError("outage"))
    svc, session = _service(client, [_track_row()])
    metrics = svc.collect()
    assert metrics["evaluated"] == 0
    assert metrics["skipped_transient"] == 1
    session.execute.assert_not_called()  # never poisoned as not_found


def test_budget_holds_when_requests_hang():
    """The deadline used to be checked only when a fetch completed, so a hung LRCLIB held
    the run for the full length of its own retries (~66 s per wave)."""
    release = threading.Event()

    class _HangingClient(_FakeClient):
        def search_candidates(self, title, artist, **kw):
            if title != "Hello":
                release.wait(timeout=10)
            return super().search_candidates(title, artist, **kw)

    tracks = [_track_row()] + [_track_row(title=f"Hang {i}") for i in range(5)]
    svc, session = _service(
        _HangingClient(result=[_matching_candidate()]), tracks,
        concurrency=2, time_budget_sec=0.5,
    )
    started = time.monotonic()
    try:
        metrics = svc.collect()
        elapsed = time.monotonic() - started
    finally:
        release.set()
    assert elapsed < 3
    assert metrics["evaluated"] == 1          # what did answer is kept
    assert metrics["skipped_budget"] == 5     # the rest stays selectable


def test_over_budget_tracks_are_left_for_next_run():
    client = _FakeClient(result=[_matching_candidate()])
    # a negative budget makes the deadline already past -> every result is skipped
    svc, session = _service(client, [_track_row(), _track_row()], time_budget_sec=-1.0)
    metrics = svc.collect()
    assert metrics["evaluated"] == 0
    assert metrics["skipped_budget"] == 2
    session.execute.assert_not_called()


def test_consistency_violation_is_not_written():
    client = _FakeClient(result=[_matching_candidate()])
    svc, session = _service(client, [_track_row()])
    bad = MatchOutcome(
        track_id=uuid.uuid4(), match_status=STATUS_MATCHED, evidence={},
        version_agrees=False,
    )
    with patch("worker.service.lyrics_eval_core.decide_match", return_value=bad):
        metrics = svc.collect()
    assert metrics["consistency_errors"] == 1
    assert metrics["evaluated"] == 0
    session.execute.assert_not_called()


def test_owned_client_is_closed():
    client = _FakeClient(result=[_matching_candidate()])
    svc, _ = _service(client, [_track_row()])
    # client was injected (not owned) -> service must NOT close it
    svc.collect()
    assert client.closed is False


# --------------------------------------------------------------------------
# Best-of promotion inside the shared eval loop
# (FEAT-lyrics-best-of-promotion Step 2 — promote_best runs after decide_match)
# --------------------------------------------------------------------------
def _dup_noise_candidates():
    """The best-of RFC's canonical duplicate-noise shape (Come Back to Earth):
    three same-recording uploads whose base titles differ only by a track-number
    prefix / a non-rendition parenthetical. Since FIX-lyrics-matcher-noise these
    collapse into ONE group and resolve `matched` at source (no promotion)."""
    def c(title, cid, duration=162.0, plain="la la", synced=None):
        return Candidate(
            id=cid, title=title, artist="Mac Miller", album=None,
            duration_sec=duration, instrumental=False,
            plain_lyrics=plain, synced_lyrics=synced,
        )
    return [
        c("Come Back to Earth", cid=10, synced="[00:01.00] la la"),
        c("Come Back to Earth (Paused)", cid=11, duration=161.84),
        c("01 - Come Back to Earth", cid=12),
    ]


def _still_ambiguous_candidates():
    """A shape that still parks post-noise-fix: an exact group plus a genuinely
    distinct fuzzy base title -> multiple_plausible; tier 1 promotes the exact
    group's pick."""
    def c(title, cid, duration=162.0, plain="la la", synced=None):
        return Candidate(
            id=cid, title=title, artist="Mac Miller", album=None,
            duration_sec=duration, instrumental=False,
            plain_lyrics=plain, synced_lyrics=synced,
        )
    return [
        c("Come Back to Earth", cid=10, synced="[00:01.00] la la"),
        c("Come Back to Earth II", cid=13, duration=161.5),
    ]


def _mac_miller_row():
    return {
        "id": uuid.uuid4(),
        "title": "Come Back to Earth",
        "duration_sec": 161.0,
        "artist_names": ["Mac Miller"],
        "aliases": [],
    }


def test_noise_trio_resolves_at_source_in_loop():
    # FIX-lyrics-matcher-noise: the duplicate-noise trio no longer parks at all —
    # decide_match resolves it as a genuine exact-title match, promotion untouched.
    client = _FakeClient(result=_dup_noise_candidates())
    svc, session = _service(client, [_mac_miller_row()])
    metrics = svc.collect()
    assert metrics["evaluated"] == 1
    assert metrics[STATUS_MATCHED] == 1
    assert metrics["ambiguous"] == 0
    assert metrics["promoted_ambiguous"] == 0   # nothing left to promote
    assert metrics["consistency_errors"] == 0
    params = session.execute.call_args[0][1]
    assert params["match_status"] == STATUS_MATCHED
    evidence = json.loads(params["evidence"])
    assert evidence["match_basis"] == "exact-title"
    assert params["matcher_version"] == "step4-v1"  # no +best-of suffix
    assert params["lyric_synced"] == "[00:01.00] la la"  # richest agreeing rep


def test_ambiguous_candidates_promote_to_best_of_matched():
    client = _FakeClient(result=_still_ambiguous_candidates())
    svc, session = _service(client, [_mac_miller_row()])
    metrics = svc.collect()
    # promoted row is written as matched (one row, per-row commit)
    assert metrics["evaluated"] == 1
    assert metrics[STATUS_MATCHED] == 1
    assert metrics["ambiguous"] == 0            # no longer parked
    assert metrics["promoted_ambiguous"] == 1
    assert metrics["promoted_review"] == 0
    assert metrics["promotion_criteria"]["exact-base-title"] == 1
    assert metrics["consistency_errors"] == 0
    assert session.execute.call_count == 2  # gate re-check + INSERT
    # the written row carries the best-of basis + the promotion block + a lyric body
    params = session.execute.call_args[0][1]
    assert params["match_status"] == STATUS_MATCHED
    evidence = json.loads(params["evidence"])
    assert evidence["match_basis"] == BASIS_BEST_OF_AMBIGUOUS
    assert evidence["promotion"]["criterion"] == "exact-base-title"
    assert evidence["promotion"]["from_status"] == "ambiguous"
    assert evidence["reason"] == "multiple_plausible"  # original evidence preserved
    assert params["lyric_synced"] == "[00:01.00] la la"  # richest (synced) tier-1 pick


def test_review_sibling_resolves_at_source():
    # FIX-lyrics-matcher-noise: the representative now prefers the version-AGREEING
    # clean sibling over the richer Live upload -> matched at source, no promotion
    # (was: _richest elected the Live one -> version_token_mismatch -> best-of-review).
    cands = [
        Candidate(id=20, title="Song", artist="Adele", album=None, duration_sec=200.0,
                  instrumental=False, plain_lyrics="hello", synced_lyrics=None),
        Candidate(id=21, title="Song (Live)", artist="Adele", album=None, duration_sec=200.5,
                  instrumental=False, plain_lyrics="hello",
                  synced_lyrics="[00:01.00] hello"),
    ]
    client = _FakeClient(result=cands)
    row = {"id": uuid.uuid4(), "title": "Song", "duration_sec": 200.0,
           "artist_names": ["Adele"], "aliases": []}
    svc, session = _service(client, [row])
    metrics = svc.collect()
    assert metrics[STATUS_MATCHED] == 1
    assert metrics["promoted_review"] == 0
    assert metrics["review_required"] == 0
    params = session.execute.call_args[0][1]
    evidence = json.loads(params["evidence"])
    assert evidence["match_basis"] == "exact-title"
    assert evidence["lrclib_id"] == 20


def test_unpromotable_ambiguous_stays_parked_and_counted():
    # Two genuinely distinct fuzzy base titles, neither equal to the track's ->
    # no tier-1 candidate; the row stays parked with the attempt recorded.
    cands = [
        Candidate(id=30, title="Hello Worlds", artist="Adele", album=None,
                  duration_sec=200.0, instrumental=False,
                  plain_lyrics="x", synced_lyrics=None),
        Candidate(id=31, title="Hello Worldz", artist="Adele", album=None,
                  duration_sec=200.0, instrumental=False,
                  plain_lyrics="y", synced_lyrics=None),
    ]
    client = _FakeClient(result=cands)
    row = {"id": uuid.uuid4(), "title": "Hello World", "duration_sec": 200.0,
           "artist_names": ["Adele"], "aliases": []}
    svc, session = _service(client, [row])
    metrics = svc.collect()
    assert metrics["ambiguous"] == 1             # still parked (row written as sentinel)
    assert metrics["promoted_ambiguous"] == 0
    assert metrics["promotion_parked"] == 1
    assert session.execute.call_count == 2  # gate re-check + sentinel write
    params = session.execute.call_args[0][1]
    evidence = json.loads(params["evidence"])
    assert evidence["promotion"]["reason"] == "no_tier1_candidate"
    assert params["lyric_plain"] is None         # unresolved stays NULL (V33 CHECK)


def test_best_of_matched_row_passes_basis_aware_invariant():
    # A best-of matched row must NOT be refused as a consistency error (the invariant
    # is basis-aware: best-of requires the promotion block, which promote_best sets).
    client = _FakeClient(result=_dup_noise_candidates())
    svc, session = _service(client, [_mac_miller_row()])
    metrics = svc.collect()
    assert metrics["consistency_errors"] == 0
    assert session.execute.call_count == 2  # gate re-check + INSERT


def test_race_lost_row_is_guard_kept_not_overwritten():
    # Near-real-time chaining: a peer invocation corpused this track between our
    # selection and our write — the gate re-check sees the row and keeps it, so
    # last-writer-wins can never replace the peer's outcome with ours.
    client = _FakeClient(result=[_matching_candidate()])
    svc, session = _service(client, [_track_row()])
    session.execute.return_value.first.return_value = (1,)  # row exists by write time
    metrics = svc.collect()
    assert metrics["guard_kept"] == 1
    assert metrics["evaluated"] == 0
    # One commit closes the materialized selection and another closes the guard
    # query, because no writer commit follows a lost race.
    assert session.commit.call_count == 2


def test_stray_best_of_without_promotion_block_is_refused():
    # Defensive: a best-of matched row that lost its promotion provenance is refused.
    client = _FakeClient(result=[_matching_candidate()])
    svc, session = _service(client, [_track_row()])
    stray = MatchOutcome(
        track_id=uuid.uuid4(), match_status=STATUS_MATCHED, evidence={},
        match_basis=BASIS_BEST_OF_AMBIGUOUS, version_agrees=True,
    )
    with patch("worker.service.lyrics_eval_core.decide_match", return_value=stray):
        metrics = svc.collect()
    assert metrics["consistency_errors"] == 1
    assert metrics["evaluated"] == 0
    session.execute.assert_not_called()
