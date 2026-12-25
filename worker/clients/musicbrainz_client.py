from __future__ import annotations

import logging
import re
import socket
import time
from functools import partial
from typing import Any, Callable, Optional
from urllib.error import HTTPError

import musicbrainzngs

logger = logging.getLogger(__name__)

# musicbrainzngs uses urllib under the hood and exposes no per-request timeout,
# so a hung MB connection would otherwise block until the Lambda 120s ceiling.
# Bound it with a process-default socket timeout. The other worker clients are
# unaffected: httpx (Spotify) passes explicit timeout=20, and the DB engine's
# batch upserts complete well under this. A stall surfaces as
# MusicBrainzTransientError, which both callers isolate to the one artist.
socket.setdefaulttimeout(15)

# musicbrainzngs retries a 503 or a stalled read 8 times INSIDE one call, with 56 s of
# sleeps, and offers no public knob — two such calls outlive the 120 s Lambda while the
# jobs can only check their time budget between calls. Turn its loop off and retry once in
# `_mb_call` instead, where every try also passes the library's 1 req/s limiter (its own
# retries bypass it).
musicbrainzngs.musicbrainz._safe_read = partial(
    musicbrainzngs.musicbrainz._safe_read, max_retries=1
)
_MB_TRIES = 2
_MB_RETRY_DELAY_SEC = 2.0

# BUG-15 Step 4 — hangul tiebreaker. Step 1 의 country=NULL pass-through 사각지대
# (hint=KR + candidate.country 미정의 → permissive accept) 가 Step 2 reset 후 prod
# 표본에서 V.I/JA$/SUGA 류 sticky false-match 6+ 행을 남김. 정상 매치 ~30 행은
# 같은 경로지만 MB alias 에 한글 보유 — 후보 alias 의 한글 존재 여부가 결정적 신호.
_HANGUL_RE = re.compile(r"[가-힣]")

# BUG-14 — Lucene 특수문자 escape. `search_artists(query=...)` 가 raw Lucene
# 표현식을 받으므로 사용자/Spotify 가 준 raw name 을 그대로 넣으면 +/-/( 등
# 이 토큰 연산자로 해석돼 0건 또는 의도치 않은 union 으로 빠짐.
# AND/OR/NOT 같은 boolean keyword 는 대문자 단독 토큰일 때만 reserved 인데
# prod artists.name 조회 시 0행 (2026-05-30 RFC Q1) 이라 처리 생략.
_LUCENE_SPECIAL = set(r'+-&|!(){}[]^"~*?:\/')


def _escape_lucene(s: str) -> str:
    return "".join("\\" + c if c in _LUCENE_SPECIAL else c for c in s)


musicbrainzngs.set_useragent("myblog-music-review", "1.0", "zlxlgus123@gmail.com")
musicbrainzngs.set_rate_limit(limit_or_interval=1.0)

# Score threshold for considering a search result a confident match
_MIN_SCORE = 90

# Sentinel stored in musicbrainz_id when we searched but found no match.
# Prevents the worker from re-querying the same artist on every EventBridge run.
MBID_NOT_FOUND = "not_found"


class MusicBrainzTransientError(Exception):
    """MusicBrainz gave no usable answer (503, refused, timeout, unreadable body) —
    retry the artist on a later run, never ``not_found``."""


def _mb_call(fn: Callable[..., dict], *args: Any, **kwargs: Any) -> dict:
    """One MusicBrainz lookup, tried at most ``_MB_TRIES`` times."""
    last: Optional[Exception] = None
    for attempt in range(_MB_TRIES):
        if attempt:
            time.sleep(_MB_RETRY_DELAY_SEC)
        try:
            return fn(*args, **kwargs)
        except musicbrainzngs.NetworkError as exc:
            last = exc
        except musicbrainzngs.ResponseError as exc:
            if isinstance(exc.cause, HTTPError):
                raise  # 400/404/411 — MB answered; asking again changes nothing
            last = exc  # a 200 whose body is not MusicBrainz XML
    raise MusicBrainzTransientError(str(last)) from last

# Spotify-genre substring → ISO 3166-1 alpha-2 country code.
# BUG-15 RFC Step 3 — 한국 origin 의 needle 을 추가. Spotify 가 ko-KR locale 로
# 보내는 토큰 ([[project-prod-artists-genres-korean]]) 이 영문 needle 에 안 잡혀
# BUG-18 pre-check 가 false-match 누적을 가속화한 부작용을 차단.
#
# prod 빈도 (2026-05-29 기준):
#   "한국 랩" 253, "K-발라드" 91, "케이팝" 49, "한국 록" 35 — 총 428행.
# 3 needle ("한국" / "케이팝" / "k-발라드") 로 위 4 토큰 모두 포괄.
#
# JP/CN/기타는 다음 라운드 (false-positive 위험 평가 후).
_COUNTRY_HINTS: tuple[tuple[str, str], ...] = (
    ("k-pop", "KR"),
    ("korean", "KR"),
    ("j-pop", "JP"),
    ("japanese", "JP"),
    ("british", "GB"),
    ("uk ", "GB"),
    ("american", "US"),
    ("us ", "US"),
    # BUG-15 Step 3 — Korean hint widening
    ("한국", "KR"),
    ("케이팝", "KR"),
    ("k-발라드", "KR"),
)


def _country_hint_from_genres(genres: Optional[list[str]]) -> Optional[str]:
    """Return the first matched country code, or None if no hint fires."""
    for g in genres or []:
        gl = g.lower()
        for needle, code in _COUNTRY_HINTS:
            if needle in gl:
                return code
    return None


def _is_plausible_match(candidate: dict, spotify_genres: Optional[list[str]]) -> bool:
    """Cross-check the MB candidate against the Spotify-derived country hint.

    False only when BOTH the hint and the candidate country are present AND
    disagree. Missing data on either side → True (avoid false-negatives).
    """
    hint = _country_hint_from_genres(spotify_genres)
    if hint is None:
        return True
    candidate_country = candidate.get("country")
    if not candidate_country:
        return True
    return candidate_country == hint


def _has_hangul(s: str) -> bool:
    return bool(_HANGUL_RE.search(s or ""))


def _aliases_have_hangul(raw_aliases: list[dict]) -> bool:
    return any(_has_hangul(a.get("alias", "")) for a in raw_aliases)


def fetch_artist_mbid_and_aliases(
    name: str,
    spotify_genres: Optional[list[str]] = None,
    is_mbid_taken: Optional[Callable[[str], bool]] = None,
    deadline: Optional[float] = None,
) -> tuple[Optional[str], list[str]]:
    """Search MusicBrainz for an artist by name and return (mbid, aliases).

    Iterates the top-10 candidates by score descending; rejects any that fail
    the Spotify-genre cross-check. Returns MBID_NOT_FOUND when no confident +
    plausible match exists so the caller can write a sentinel to prevent
    re-querying. Aliases may be an empty list on success.

    `is_mbid_taken` (BUG-18 pre-check): optional callable, queried with each
    candidate's MBID after the cross-check passes. If it returns True the
    candidate is rejected and iteration continues to the next one. Best-effort
    optimization to evict the same false-match MBID from re-appearing across
    cycles; safety net is the partial UNIQUE on artists.musicbrainz_id (BUG-13)
    + per-row IntegrityError catch in the caller (BUG-17). Default `None`
    preserves the pre-BUG-18 behavior (unit tests + back-compat).

    Raises MusicBrainzTransientError when MusicBrainz could not be asked, or when
    `deadline` (a `time.monotonic()` value) passes before a candidate's detail
    request — one artist can need up to 10 of those. The artist is undecided then,
    so the caller must not write the sentinel.
    """
    try:
        # BUG-14 — `query=` 자유형 Lucene 으로 전환해 default 필드 union
        # (artist + sort name + alias 등) 을 모두 검색. 기존 `artist=name` 은
        # 내부적으로 `artist:"X"` 로 좁혀 한글 alias index 를 못 잡았음.
        result = _mb_call(musicbrainzngs.search_artists, query=_escape_lucene(name), limit=10)
        artist_list = result.get("artist-list", [])

        if not artist_list:
            logger.info("MB: no results for '%s'", name)
            return MBID_NOT_FOUND, []

        candidates = sorted(
            artist_list,
            key=lambda c: int(c.get("ext:score", 0)),
            reverse=True,
        )

        for candidate in candidates:
            score = int(candidate.get("ext:score", 0))
            if score < _MIN_SCORE:
                break

            if not _is_plausible_match(candidate, spotify_genres):
                logger.info(
                    "MB cross-check reject: name=%s candidate=%s candidate_country=%s spotify_genres=%s",
                    name,
                    candidate.get("name"),
                    candidate.get("country"),
                    spotify_genres,
                )
                continue

            mbid = candidate["id"]

            if is_mbid_taken is not None and is_mbid_taken(mbid):
                logger.info(
                    "MB pre-check reject: name=%s candidate=%s mbid=%s already in DB",
                    name,
                    candidate.get("name"),
                    mbid,
                )
                continue

            if deadline is not None and time.monotonic() > deadline:
                raise MusicBrainzTransientError("time budget reached")
            detail = _mb_call(musicbrainzngs.get_artist_by_id, mbid, includes=["aliases"])
            artist_data = detail.get("artist", {})
            raw_aliases = artist_data.get("alias-list", [])

            # BUG-15 Step 4 — hint=KR + candidate.country=NULL 으로 cross-check
            # 가 pass-through 한 경우에만 추가 게이트. alias 한글 ≥1 이어야 accept,
            # 아니면 다음 후보로. country 가 명시되면 Step 1 이 이미 통과/거절을
            # 결정했으니 tiebreaker 비활성.
            hint = _country_hint_from_genres(spotify_genres)
            if hint == "KR" and not candidate.get("country"):
                if not _aliases_have_hangul(raw_aliases):
                    logger.info(
                        "MB hangul-tiebreak reject: name=%s candidate=%s mbid=%s hint=%s",
                        name,
                        candidate.get("name"),
                        mbid,
                        hint,
                    )
                    continue

            aliases = [
                a["alias"].strip()
                for a in raw_aliases
                if a.get("alias", "").strip() and a["alias"].strip().lower() != name.lower()
            ]

            logger.info("MB: '%s' → mbid=%s aliases=%s", name, mbid, aliases)
            return mbid, aliases

        logger.info("MB: no plausible match for '%s' after cross-check", name)
        return MBID_NOT_FOUND, []

    except MusicBrainzTransientError:
        raise
    except musicbrainzngs.ResponseError as exc:
        logger.warning("MB API error for '%s': %s", name, exc)
        return MBID_NOT_FOUND, []
    except Exception as exc:
        logger.warning("MB lookup failed for '%s': %s", name, exc)
        return MBID_NOT_FOUND, []


def search_upcoming_release_groups(mbid: str, date_from: str, date_to: str) -> list[dict]:
    """FEAT-release-calendar Step 4 — release groups by artist within a
    firstreleasedate window (one request per artist; RG level deliberately —
    the 2026-07-12 probe showed RG `firstreleasedate` == release date 11/11
    while release-level missed 2 announce-stage albums).

    `mbid` and the ISO dates are hard IDs / fixed formats, so no Lucene
    escaping is needed. Errors raise to the caller, which isolates the one
    artist (log + continue) instead of failing the tick. musicbrainzngs'
    process-wide 1 req/s rate limiter provides the MB throttle."""
    result = _mb_call(
        musicbrainzngs.search_release_groups,
        query=f"arid:{mbid} AND firstreleasedate:[{date_from} TO {date_to}]",
        limit=100,
    )
    return result.get("release-group-list", [])
