# worker/service/lyrics_eval_core.py
"""Shared bounded LRCLIB-evaluation loop for FEAT-lyrics-corpus Steps 3 & 4.

Both the incremental collector (Step 3) and the reassessment job (Step 4) run the same
subtle loop: fetch LRCLIB candidates for each track across a bounded thread pool, decide
with the canonical ``decide_match``, and commit per row inside a hard wall-clock budget so
the worker Lambda (120s) never times out mid-run. They differ only in (a) which tracks they
select and (b) whether a given outcome may overwrite the existing row (Step 4's replacement
guard). This module owns the loop; each service owns its selection SQL + write gate. RFC:
``docs/rfcs/FEAT-lyrics-corpus.md``.
"""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from sqlalchemy.orm import Session

from worker.clients.lrclib_client import LrclibClient, LrclibTransientError
from worker.service.lyrics_candidates import (
    drop_rejected,
    judge_candidates,
    load_rejections,
    replace_candidate_set,
)
from worker.service.lyrics_matcher import (
    STATUS_AMBIGUOUS,
    STATUS_MATCHED,
    STATUS_REVIEW_REQUIRED,
    Candidate,
    MatchOutcome,
    TrackLyricsWriter,
    decide_match,
)
from worker.service.lyrics_promote import (
    BASIS_BEST_OF_AMBIGUOUS,
    BASIS_BEST_OF_REVIEW,
    promote_best,
)

logger = logging.getLogger(__name__)

# should_write(row, outcome, candidates) -> bool | Verdict. ``row`` may carry
# 'existing_status' / 'existing_basis' (+ the Step 2 'existing_*' fields); ``candidates``
# are the LRCLIB rows the outcome was decided from. A plain bool is the original contract;
# a ``Verdict`` can additionally carry an evidence patch and a metrics counter.
WriteGate = Callable[[Dict[str, Any], MatchOutcome, List[Candidate]], Any]


@dataclass
class Verdict:
    """A write gate's decision plus optional bookkeeping (FEAT-lyrics-match-correction Step 2).

    ``write`` is the gate's answer. ``evidence`` is a patch merged into the row's evidence —
    into the new outcome when it is written, onto the existing row (``patch_evidence``) when
    it is kept — so a re-judged row records what the current matcher found either way.
    ``counter`` names a metrics key to increment. Truthiness is ``write``, so the loop treats
    a Verdict exactly like the bool the other gates return.
    """

    write: bool
    counter: Optional[str] = None
    evidence: Optional[Dict[str, Any]] = None

    def __bool__(self) -> bool:
        return self.write

# ── Primary-artist selection (shared by every selection query that feeds this loop) ────
#
# ``fetch_one`` below searches LRCLIB with ``artist_names[0]`` — LRCLIB's ``/api/search``
# takes a single ``artist_name``, so element 0 IS the search artist. The original queries
# built ``artist_names`` with ``ARRAY_AGG(DISTINCT a.name)``, which sorts ALPHABETICALLY,
# so on a multi-credit track a featured guest silently became the search artist:
# *"Ariana Grande — I Don't Do Drugs (feat. Ariana Grande)"*. 62% of the parked
# ``not_found`` pool has >=2 credits, so this was a large, invisible miss source.
#
# There is no stored credit order to fix it with: ``track_artists.role`` is NULL on all
# 44,568 rows and Spotify's artist order is not captured at sync time. The primary is
# therefore DERIVED, cheapest signal first:
#   1. a credit that also credits the track's ALBUM (``album_artists``) — the album artist
#      is the primary; this is what separates the主 artist from a more famous guest
#      (*"Private Landing (feat. Justin Bieber & Future)"* -> Don Toliver, not Bieber),
#   2. then highest ``artists.popularity`` (100% populated; myblog_music's
#      ``_sort_artists_by_popularity`` BUG-19 Q1a precedent),
#   3. then name — a deterministic tiebreak, so the pick never flickers between runs.
#
# Postgres rejects ``ARRAY_AGG(DISTINCT x ORDER BY y)`` when y is not x ("in an aggregate
# with DISTINCT, ORDER BY expressions must appear in argument list"), hence the LATERAL.
# ``DISTINCT ON (a2.name)`` preserves the old dedupe-by-name contract.
#
# This is RETRIEVAL-only: ``decide_match`` consumes ``artist_names`` as an unordered
# identity set, so reordering can change which candidates LRCLIB returns but never how a
# candidate is judged, and it rewrites no stored row.
#
# The caller must alias ``tracks`` as ``t`` (the block reads ``t.id`` / ``t.album_id``),
# select ``primary_artists.artist_names``, and add that column to its GROUP BY.
# TWIN: the same block is duplicated in the workspace repo's ``tools/lyrics_*.py`` batch
# tools, which cannot import from this repo — change both together.
PRIMARY_ARTIST_NAMES_LATERAL = """
                JOIN LATERAL (
                    SELECT ARRAY_AGG(c.name ORDER BY c.is_album_artist DESC,
                                                     c.popularity DESC NULLS LAST,
                                                     c.name) AS artist_names
                    FROM (
                        SELECT DISTINCT ON (a2.name)
                               a2.name, a2.popularity,
                               (aa.artist_id IS NOT NULL) AS is_album_artist
                        FROM track_artists ta2
                        JOIN artists a2 ON a2.id = ta2.artist_id
                        LEFT JOIN album_artists aa
                               ON aa.album_id = t.album_id AND aa.artist_id = a2.id
                        WHERE ta2.track_id = t.id
                        ORDER BY a2.name, (aa.artist_id IS NOT NULL) DESC,
                                 a2.popularity DESC NULLS LAST
                    ) c
                ) primary_artists ON true"""

# The conservative matcher's exact-title/fuzzy bases, whose ``matched`` rows must carry
# version agreement (a ``matched`` + ``version_agrees=False`` is a matcher bug). Best-of
# bases (FEAT-lyrics-best-of-promotion) are validated by the presence of an
# ``evidence["promotion"]`` block instead — the basis-aware form of the invariant so
# that opening the gated tiers later cannot silently zero out best-of writes as
# consistency errors (RFC §Target state).
_BEST_OF_BASES = {BASIS_BEST_OF_AMBIGUOUS, BASIS_BEST_OF_REVIEW}


def _consistency_ok(outcome: MatchOutcome) -> bool:
    """Basis-aware matched-row invariant.

    ``exact-title`` / ``fuzzy-title`` / unknown bases ⇒ the conservative rule: a
    matched row must agree on version tokens. ``best-of-*`` ⇒ the promotion block must
    be present (the matched row came from a promotion, which records its choice + why).
    Under v1 tier-1-only every promotion also carries ``version_agrees=True``, so the
    version rule still holds for best-of rows; this just refuses a best-of ``matched``
    row that lost its provenance block.
    """
    if outcome.match_status != STATUS_MATCHED:
        return True
    if outcome.match_basis in _BEST_OF_BASES:
        ev = outcome.evidence or {}
        return isinstance(ev.get("promotion"), dict)
    # Conservative basis: version agreement is the invariant.
    return outcome.version_agrees is not False


def new_metrics() -> Dict[str, Any]:
    """Fresh zeroed metrics dict (RFC §Metrics + loop bookkeeping).

    ``promoted_ambiguous`` / ``promoted_review`` count rows this run lifted out of the
    parked pool via ``promote_best`` (a ``best-of-*`` ``matched`` or the
    all-instrumental ``no_lyrics`` resolution). ``promotion_criteria`` is the
    per-criterion breakdown (tier-1 = ``exact-base-title``); ``promotion_parked`` counts
    rows that *stayed* parked after a promotion attempt (reason recorded in evidence).
    """
    return {
        "evaluated": 0,          # rows written this run
        STATUS_MATCHED: 0,
        "no_lyrics": 0,
        "not_found": 0,
        "ambiguous": 0,
        "review_required": 0,
        "skipped_transient": 0,  # LRCLIB error — left for the next run, never poisoned
        "skipped_budget": 0,     # not reached before the wall-clock budget expired
        "consistency_errors": 0, # invariant breach (never written) — basis-aware now
        "guard_kept": 0,         # existing row protected by the write gate (not overwritten)
        "promoted_ambiguous": 0,  # best-of-ambiguous promotions this run
        "promoted_review": 0,     # best-of-review promotions this run
        "promotion_parked": 0,    # promotion attempted, row stayed parked
        "promotion_criteria": {  # per-criterion breakdown of promotions
            "exact-base-title": 0,
        },
        # A best-of-* row upgraded to a strictly stronger basis this run — the supersession
        # FEAT-lyrics-best-of-promotion promised and DATA-catalog-noise Step 3b made
        # reachable. Distinct from `promoted_*` (which count rows lifted OUT of the parked
        # pool INTO a best-of basis); this counts rows leaving that basis for a real match.
        "bestof_superseded": 0,
        # FEAT-lyrics-match-correction Step 2 — RESOLVED rows written by another matcher
        # version, re-judged under the running one (lyrics_reassessment_service
        # .replacement_verdict). One of these fires per such row; the stamp it leaves is what
        # stops the row being selected again before the next version bump.
        "resweep_replaced": 0,    # lateral: different body in a strictly larger cluster
        "resweep_superseded": 0,  # strictly stronger basis (a best-of row counts in bestof_superseded too)
        "resweep_unchanged": 0,   # the running matcher picks the same body
        "resweep_kept": 0,        # different body, but not a strictly larger cluster
        "resweep_parked": 0,      # the running matcher could not match; stored row kept
        "resweep_locked": 0,      # hand-fixed row; never replaced
        # shadow mode (LYRICS_RESWEEP_SHADOW): what the real pass would rewrite; nothing written
        "resweep_would_replace": 0,
        "resweep_would_supersede": 0,
        # FEAT-lyrics-match-correction Step 3a: the writer refused the outcome at write time
        # (owner lock, or a candidate rejected after this run read the rejections). Also
        # counted in guard_kept.
        "write_refused": 0,
    }


def run_eval_batch(
    session: Session,
    tracks: List[Dict[str, Any]],
    *,
    concurrency: int,
    time_budget_sec: float,
    client: Optional[LrclibClient] = None,
    should_write: Optional[WriteGate] = None,
    touch_on_guard_kept: bool = False,
    touch_on_consistency_error: bool = False,
    persist_candidates: bool = False,
    log_prefix: str = "Lyrics eval",
) -> Dict[str, Any]:
    """Evaluate ``tracks`` against LRCLIB and persist outcomes, bounded by a wall clock.

    ``tracks``: dicts ``{id, title, duration_sec, artist_names, aliases}`` (+ optional
    ``existing_status`` / ``existing_basis`` for a write gate). The caller materializes the
    selection and owns the session; per-row commits keep the connection warm through the slow
    LRCLIB loop (reference-db-session-across-long-external-loop).

    ``should_write``: consulted before persisting each outcome (default: always write), with
    the row, the outcome and the candidates it was decided from. A falsy answer leaves the
    existing row intact and counts it under ``guard_kept``. A ``Verdict`` may also carry an
    evidence patch — merged into the outcome when written, stamped onto the kept row
    otherwise — and a metrics counter to bump (FEAT-lyrics-match-correction Step 2).

    ``touch_on_guard_kept``: bump ``updated_at`` on a guard-kept row. OFF by default because
    the two callers mean different things by a kept row. For **reassessment**, the row was
    selected from the queue and re-checked, and only its content is protected — its rotation
    cursor must still advance or a permanently-unwritable row pins the queue head forever
    (DATA-catalog-noise Step 3b). For the **incremental collector**, a kept row means a peer
    invocation corpused the track between our selection and our write: that row belongs to
    the peer's outcome, this run did nothing to it, and touching it would falsify a
    freshness timestamp we have no claim on.

    **Rejected candidates** (FEAT-lyrics-match-correction Step 3a) are dropped from every
    track's candidates before ``decide_match``, so no producer that runs through this loop
    can attach, cluster or promote one again. The ids are read once, up front, and the read
    transaction is committed before the LRCLIB loop starts.

    ``persist_candidates``: also store the judged candidate set for the owner's panel
    (``track_lyrics_candidates``). Only the explicit single-track re-check sets it — the
    scheduled jobs never write the set (owner decision 2026-10-16). A failure to store it
    is logged and never costs the evaluation itself.
    """
    metrics = new_metrics()
    if not tracks:
        logger.info("%s: nothing to process", log_prefix)
        return metrics

    rejections = load_rejections(session, [row["id"] for row in tracks])

    logger.info("%s: %d tracks, concurrency=%d, budget=%.0fs",
                log_prefix, len(tracks), concurrency, time_budget_sec)

    owns_client = client is None
    client = client or LrclibClient(max_connections=concurrency + 4)
    writer = TrackLyricsWriter(session)
    deadline = time.monotonic() + time_budget_sec

    def fetch_one(row: Dict[str, Any]):
        """Worker thread: only the slow LRCLIB fetch — no DB, no shared mutable state."""
        artist = (row["artist_names"] or [""])[0]
        try:
            return row, client.search_candidates(row["title"], artist), None
        except LrclibTransientError as exc:
            return row, None, exc

    # as_completed (NOT executor.map): map submits every fetch eagerly and the executor's
    # context-exit waits for ALL of them, so a stalled LRCLIB could run past the 120s Lambda
    # timeout. Here, hitting the deadline cancels not-yet-started fetches (cancel_futures) and
    # returns without waiting on in-flight ones — a real wall-clock cap. The timeout makes it
    # hold when every in-flight fetch hangs and none completes to run the check. Completion
    # order is immaterial: rows are independent, and selection order only governs which tracks
    # we chose.
    ex = ThreadPoolExecutor(max_workers=concurrency)
    try:
        futures = [ex.submit(fetch_one, row) for row in tracks]
        for fut in as_completed(futures, timeout=max(0.0, deadline - time.monotonic())):
            if time.monotonic() > deadline:
                logger.warning("%s: time budget hit — deferring remainder", log_prefix)
                break
            row, fetched, exc = fut.result()
            if exc is not None:
                metrics["skipped_transient"] += 1
                logger.warning("%s: skip track %s (%r) — LRCLIB transient: %s",
                               log_prefix, row["id"], row["title"], exc)
                continue
            rejected = rejections.get(str(row["id"]))
            candidates = drop_rejected(fetched, rejected)

            outcome = decide_match(
                track_id=row["id"],
                title=row["title"],
                artist_names=list(row["artist_names"] or []),
                aliases=list(row["aliases"] or []),
                duration_sec=row["duration_sec"],
                candidates=candidates,
            )
            # Step 2 (FEAT-lyrics-best-of-promotion): lift a parked ambiguous /
            # review_required outcome to a tagged best-of-* matched/no_lyrics. Runs
            # before the consistency invariant + the writer, reusing the SAME
            # in-memory candidates the fetch just produced — the candidate bodies live
            # here (only stripped when flattened into evidence), so promotion attaches a
            # lyric with no second LRCLIB round trip.
            if outcome.match_status in (STATUS_AMBIGUOUS, STATUS_REVIEW_REQUIRED):
                outcome = promote_best(
                    outcome,
                    title=row["title"],
                    artist_names=list(row["artist_names"] or []),
                    aliases=list(row["aliases"] or []),
                    duration_sec=row["duration_sec"],
                    candidates=candidates,
                )

            if persist_candidates:
                _persist_candidates(session, row, fetched, outcome, rejected, log_prefix)

            # Consistency invariant (basis-aware): a matched row must satisfy the
            # invariant for its basis — exact-title requires version agreement; a
            # best-of-* row requires its promotion block. A violation is a matcher bug
            # — never write the bad row.
            if not _consistency_ok(outcome):
                metrics["consistency_errors"] += 1
                logger.error("%s: CONSISTENCY VIOLATION track %s matched (basis=%s) "
                             "but invariant failed — row NOT written",
                             log_prefix, row["id"], outcome.match_basis)
                if touch_on_consistency_error:
                    # Reassessment only: rotate it like a guard-kept row so a deterministic
                    # violation does not hold the head of a stalest-first queue (or the
                    # re-sweep) every run. The demand-source job reads a touch as "evaluated"
                    # and would advance its backoff ladder, so it does not opt in.
                    writer.touch(row["id"])
                continue

            verdict = should_write(row, outcome, candidates) if should_write is not None else True
            patch = getattr(verdict, "evidence", None)
            counter = getattr(verdict, "counter", None)
            if counter:
                metrics[counter] = metrics.get(counter, 0) + 1
            if not verdict:
                metrics["guard_kept"] += 1
                if patch:
                    # Step 2: re-judged under the running matcher and kept. Stamp the verdict
                    # on the row (this also advances its rotation cursor) so the sweep does
                    # not select it again before the next matcher version.
                    writer.patch_evidence(row["id"], patch)
                elif touch_on_guard_kept:
                    # The row was re-checked; only its CONTENT is protected. Advance the
                    # rotation cursor so a permanently-unsupersedable row cannot pin the
                    # head of a stalest-first queue (DATA-catalog-noise Step 3b).
                    writer.touch(row["id"])
                continue

            if patch:
                outcome.evidence = {**(outcome.evidence or {}), **patch}
            if writer.write_one(outcome) == "refused":  # per-row commit (sentinel included)
                # The writer re-read the lock and the owner's rejections and refused (Step 3a):
                # the row was locked, or the outcome attaches a candidate rejected after this
                # run read them. Treated like a guard-kept row — nothing changed, and a caller
                # that rotates its queue must still advance this row's cursor, or a locked row
                # pins the head of a stalest-first selection (the demand job's ladder too).
                metrics["guard_kept"] += 1
                metrics["write_refused"] += 1
                if touch_on_guard_kept:
                    writer.touch(row["id"])
                continue
            metrics["evaluated"] += 1
            metrics[outcome.match_status] = metrics.get(outcome.match_status, 0) + 1
            _count_promotion(metrics, outcome)
            _count_supersession(metrics, row, outcome)
    except FuturesTimeoutError:
        logger.warning("%s: time budget hit with fetches in flight — deferring remainder",
                       log_prefix)
    finally:
        # Whatever we didn't reach (budget) simply stays selectable for the next run.
        metrics["skipped_budget"] = (
            len(tracks) - metrics["evaluated"] - metrics["skipped_transient"]
            - metrics["consistency_errors"] - metrics["guard_kept"]
        )
        ex.shutdown(wait=False, cancel_futures=True)
        if owns_client:
            client.close()

    logger.info("%s complete: %s", log_prefix, metrics)
    return metrics


def _persist_candidates(
    session: Session,
    row: Dict[str, Any],
    fetched: List[Candidate],
    outcome: MatchOutcome,
    rejected: Optional[set],
    log_prefix: str,
) -> None:
    """Judge ``fetched`` against ``outcome`` and replace the track's stored set."""
    try:
        judged = judge_candidates(
            title=row["title"],
            artist_names=list(row["artist_names"] or []),
            aliases=list(row["aliases"] or []),
            duration_sec=row["duration_sec"],
            candidates=fetched,
            outcome=outcome,
            rejected=rejected,
        )
        replace_candidate_set(session, row["id"], judged)
    except Exception:  # noqa: BLE001 - the panel cache must never cost the evaluation
        session.rollback()
        logger.exception("%s: candidate set not stored for track %s", log_prefix, row["id"])


def _count_supersession(
    metrics: Dict[str, Any], row: Dict[str, Any], outcome: MatchOutcome
) -> None:
    """Count a written row that left a ``best-of-*`` basis for a stronger one.

    Read off the row's PRE-existing basis rather than recomputed from the ladder: by the
    time this runs the write gate has already applied the strictly-``>`` rule, so any
    written outcome whose existing basis was best-of and whose new basis is not IS a
    supersession. This is the number that says whether Step 3b's queue flip is doing its
    job in prod, where LOG_LEVEL=WARNING hides the per-run info log.
    """
    existing = row.get("existing_basis") or ""
    if not existing.startswith("best-of-"):
        return
    if outcome.match_status == STATUS_MATCHED and outcome.match_basis not in _BEST_OF_BASES:
        metrics["bestof_superseded"] += 1


def _count_promotion(metrics: Dict[str, Any], outcome: MatchOutcome) -> None:
    """Tally best-of promotion counters for a written outcome.

    A parked outcome that ``promote_best`` lifted to ``matched`` / ``no_lyrics`` carries
    a ``best-of-*`` basis + an ``evidence["promotion"]`` block; count it by its origin
    status and the criterion that fired. A best-of outcome still parked (no body / no
    tier-1 candidate) keeps its parked status and counts under ``promotion_parked``.
    No-op for every non-best-of outcome (the conservative matcher's rows are unaffected).
    """
    ev = outcome.evidence or {}
    promotion = ev.get("promotion")
    if not isinstance(promotion, dict):
        return
    # A row that stayed parked (no_body_candidate / no_tier1_candidate /
    # no_plausible_candidate) is a promotion attempt that did not lift the row.
    if outcome.match_status in (STATUS_AMBIGUOUS, STATUS_REVIEW_REQUIRED):
        metrics["promotion_parked"] += 1
        return
    from_status = promotion.get("from_status")
    if from_status == STATUS_AMBIGUOUS:
        metrics["promoted_ambiguous"] += 1
    elif from_status == STATUS_REVIEW_REQUIRED:
        metrics["promoted_review"] += 1
    criterion = promotion.get("criterion")
    if criterion:
        criteria = metrics["promotion_criteria"]
        criteria[criterion] = criteria.get(criterion, 0) + 1
