"""MusicBrainz outage behaviour of the two jobs that call it (alias fill, release poll).

Production 2026-12-25: during a 503 spell both jobs ran into the 120 s Lambda limit,
because musicbrainzngs retried 8 times inside one call. These tests run the REAL library
— its retry loop, rate limiter and XML parser — over a fake HTTP opener and a fake clock,
so they see what a mocked `search_artists` cannot: the number, spacing and duration of the
requests that actually go out.
"""
from __future__ import annotations

import socket
import time
import uuid
from datetime import date
from types import SimpleNamespace
from urllib.error import HTTPError, URLError

import musicbrainzngs
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from worker.clients.musicbrainz_client import (
    MBID_NOT_FOUND,
    MusicBrainzTransientError,
    fetch_artist_mbid_and_aliases,
    search_upcoming_release_groups,
)
from worker.service.release_upcoming_service import run_release_upcoming_poll
from worker.service.sync_service import generate_and_save_aliases

pytestmark = pytest.mark.unit

_NS = 'xmlns="http://musicbrainz.org/ns/mmd-2.0#" xmlns:ext="http://musicbrainz.org/ns/ext#-2.0"'
_NO_MATCH = f'<metadata {_NS}><artist-list count="0" offset="0"/></metadata>'.encode()


def _search_hit(*mbids: str) -> bytes:
    artists = "".join(f'<artist id="{m}" ext:score="100"><name>N</name></artist>' for m in mbids)
    return (
        f'<metadata {_NS}><artist-list count="{len(mbids)}" offset="0">{artists}'
        "</artist-list></metadata>"
    ).encode()


def _detail(mbid: str) -> bytes:
    return f'<metadata {_NS}><artist id="{mbid}"><name>N</name></artist></metadata>'.encode()


def _http_error(code: int) -> HTTPError:
    return HTTPError("https://musicbrainz.org", code, "error", None, None)


class _FakeMusicBrainz:
    """The HTTP layer under musicbrainzngs plus the clock it sleeps on.

    `answer(url)` returns the body or raises; every request costs `latency` seconds.
    """

    def __init__(self) -> None:
        self.now = 1_000.0
        self.latency = 0.5
        self.answer = lambda url: _NO_MATCH
        self.requests: list[tuple[float, str]] = []
        self.on_request = lambda: None

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def open(self, req, *_args):
        self.requests.append((self.now, req.full_url))
        self.on_request()
        self.now += self.latency
        body = self.answer(req.full_url)
        if isinstance(body, Exception):
            raise body
        return SimpleNamespace(read=lambda: body)


@pytest.fixture
def mb(monkeypatch):
    fake = _FakeMusicBrainz()
    monkeypatch.setattr(musicbrainzngs.compat, "build_opener", lambda *_handlers: fake)
    monkeypatch.setattr(time, "sleep", fake.sleep)
    monkeypatch.setattr(time, "time", lambda: fake.now)
    monkeypatch.setattr(time, "monotonic", lambda: fake.now)
    # The limiter keeps its last call time across tests; start each one fresh.
    limiter = musicbrainzngs.musicbrainz._mb_request
    monkeypatch.setattr(limiter, "last_call", 0.0)
    monkeypatch.setattr(limiter, "remaining_requests", None)
    return fake


@pytest.fixture
def engine():
    eng = create_engine(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE artists (spotify_id TEXT PRIMARY KEY, name TEXT, genres TEXT,"
            " musicbrainz_id TEXT UNIQUE, aliases TEXT)"
        ))
    yield eng
    eng.dispose()


@pytest.fixture
def factory(engine):
    return sessionmaker(bind=engine, autoflush=False, future=True)


def _seed(engine, *sids: str) -> None:
    with engine.begin() as conn:
        for sid in sids:
            conn.execute(
                text("INSERT INTO artists (spotify_id, name) VALUES (:s, :s)"), {"s": sid}
            )


def _mbids(engine) -> dict:
    with engine.connect() as conn:
        return dict(
            conn.execute(text("SELECT spotify_id, musicbrainz_id FROM artists")).fetchall()
        )


# --- one call ----------------------------------------------------------------


def test_a_503_costs_two_requests_and_stays_polite(mb):
    mb.answer = lambda url: _http_error(503)
    mb.latency = 0.05  # a fast 503 is what would let a retry and the next call bunch up

    started = mb.now
    for _ in range(3):
        with pytest.raises(MusicBrainzTransientError):
            search_upcoming_release_groups("mbid", "2026-01-01", "2026-06-01")

    starts = [at for at, _url in mb.requests]
    assert len(starts) == 6
    assert mb.now - started < 12
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    assert min(gaps) >= 0.99, f"more than 1 request per second: {gaps}"


@pytest.mark.parametrize(
    "failure",
    [
        _http_error(503),
        URLError(ConnectionRefusedError(111, "refused")),
        URLError(socket.timeout("connect timed out")),
        socket.timeout("read timed out"),
        b"<html>maintenance",
    ],
    ids=["503", "refused", "connect-timeout", "read-timeout", "not-xml"],
)
def test_an_outage_is_not_a_no_match(mb, engine, factory, failure):
    _seed(engine, "a")
    mb.answer = lambda url: failure
    generate_and_save_aliases(factory)
    assert _mbids(engine) == {"a": None}

    # MusicBrainz is back: the same row is looked up again and now gets its verdict.
    mb.answer = lambda url: _NO_MATCH
    generate_and_save_aliases(factory)
    assert _mbids(engine) == {"a": MBID_NOT_FOUND}


def test_a_query_musicbrainz_refuses_still_gets_the_sentinel(mb):
    mb.answer = lambda url: _http_error(400)
    assert fetch_artist_mbid_and_aliases("X") == (MBID_NOT_FOUND, [])
    assert len(mb.requests) == 1


# --- the alias job -----------------------------------------------------------


def test_alias_job_ends_inside_the_lambda_limit_when_every_call_is_slow(mb, engine, factory):
    sids = [f"s{i}" for i in range(10)]
    _seed(engine, *sids)
    mb.answer = lambda url: _http_error(503)
    mb.latency = 14.0  # just under the 15 s socket timeout

    started = mb.now
    generate_and_save_aliases(factory)  # a normal end: nothing raised

    assert mb.now - started < 110
    assert set(_mbids(engine).values()) == {None}, "every artist stays eligible"


def test_alias_job_stops_between_the_candidates_of_one_artist(mb, engine, factory):
    """One artist can need a detail request per candidate; the budget holds there too."""
    _seed(engine, "a")
    with engine.begin() as conn:
        conn.execute(text("UPDATE artists SET genres = 'k-pop'"))
    candidates = [f"00000000-0000-4000-8000-00000000000{i}" for i in range(10)]
    # No candidate has a hangul alias, so the KR tiebreak rejects each after its detail call.
    mb.answer = lambda url: (
        _search_hit(*candidates) if "query=" in url else _detail(url.split("/")[-1][:36])
    )
    mb.latency = 14.0
    # SQLite has no array type: hand the job the list Postgres would return.
    real_execute = factory.class_.execute

    class _Session(factory.class_):
        def execute(self, stmt, *args, **kw):
            result = real_execute(self, stmt, *args, **kw)
            if "genres" not in str(stmt):
                return result
            rows = [(r[0], r[1], [r[2]]) for r in result.fetchall()]
            return SimpleNamespace(fetchall=lambda: rows)

    started = mb.now
    generate_and_save_aliases(sessionmaker(bind=engine, class_=_Session, future=True))

    assert mb.now - started < 110
    assert _mbids(engine) == {"a": None}, "undecided, so no sentinel"


def test_artists_that_always_fail_do_not_block_the_queue(mb, engine, factory):
    """Ten rows that fail every time used to fill the fixed LIMIT 10 window for ever."""
    _seed(engine, *[f"a-broken{i}" for i in range(10)], "z-good")
    mb.answer = lambda url: _http_error(503) if "broken" in url else _NO_MATCH

    for _ in range(30):  # each run misses z-good with probability 1/11
        generate_and_save_aliases(factory)
        if _mbids(engine)["z-good"]:
            break

    assert _mbids(engine)["z-good"] == MBID_NOT_FOUND


def test_no_transaction_is_open_during_a_musicbrainz_request(mb, engine, factory):
    """The taken-MBID check reads the DB right before the candidate's detail request."""
    _seed(engine, "a")
    mbid = str(uuid.uuid4())
    mb.answer = lambda url: _search_hit(mbid) if "query=" in url else _detail(mbid)

    depth = [0]
    event.listen(engine, "begin", lambda _c: depth.__setitem__(0, depth[0] + 1))
    for name in ("commit", "rollback"):
        event.listen(engine, name, lambda _c: depth.__setitem__(0, depth[0] - 1))
    seen = []
    mb.on_request = lambda: seen.append(depth[0])

    generate_and_save_aliases(factory)

    assert seen == [0, 0]
    assert _mbids(engine) == {"a": mbid}


# --- the upcoming-release poll -----------------------------------------------


@pytest.mark.parametrize("latency", [1.75, 14.0], ids=["as-in-production", "worst-case"])
def test_release_poll_ends_inside_the_lambda_limit_during_a_503_spell(mb, latency):
    rows = [SimpleNamespace(artist_id=i, musicbrainz_id=f"mb-{i}") for i in range(70)]

    class _Session:
        def execute(self, *_a):
            return SimpleNamespace(fetchall=lambda: rows)

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    mb.answer = lambda url: _http_error(503)
    mb.latency = latency

    started = mb.now
    counters = run_release_upcoming_poll(
        _Session, mode="musicbrainz", mb_search=search_upcoming_release_groups,
        tick_index=0, today=date(2026, 12, 25),
    )

    assert mb.now - started < 110
    assert counters["budget_stop"] == 1
    assert counters["errors"] >= 2
