"""Build and send the personalized daily digest.

For each active subscriber:
  1. Compute a per-user taste vector from their rating history:
     mean(embeddings of positives) - mean(embeddings of negatives). Neutrals
     are ignored. A per-user, per-domain Bayesian-smoothed score is also
     computed from explicit "fewer from {domain}" feedback plus story ratings
     aggregated by domain.
  2. Candidates are pulled from article_log (past CANDIDATE_HOURS) once per
     run, filtered by Tranco rank and BLOCKED_URLS, joined to
     article_embeddings (missing embeddings computed and inserted on the fly).
     Each subscriber then gets per-user anti-repeat against story_impressions
     in Python, so any story shown to them before is excluded forever.
  3. Score each candidate: cosine(candidate, taste) + DOMAIN_WEIGHT * domain_score.
     Pick up to EXPLOIT_SLOTS whose score exceeds EXPLOIT_THRESHOLD, subject
     to MAX_EXPLOIT_PER_BUCKET diversity. Always pick EXPLORE_SLOTS more from
     buckets where the user has fewest ratings (coverage-based exploration).
  4. Skip the subscriber entirely if total picks == 0.
  5. Render email and send via Postmark; log impressions.

Cold-start (no positive AND no negative ratings yet): taste is None,
exploit scores are all 0, so only explore slots fire — exactly what we want
while signal is being gathered.

Usage:
    python scripts/build_daily_digest.py --dry-run --save-html /tmp/preview.html
    python scripts/build_daily_digest.py --test-recipient you@you.com
    python scripts/build_daily_digest.py
"""

from __future__ import annotations

import argparse
import datetime
import html as html_lib
import os
import random
import sys
from pathlib import Path

import numpy as np
from google.cloud import bigquery

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
os.environ.setdefault("GCP_PROJECT_ID", PROJECT_ID)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import BLOCKED_URLS  # noqa: E402
from scripts import postmark as postmark_module  # noqa: E402
from scripts.article_classifier import (  # noqa: E402
    EMBED_MODEL_ID,
    TOPIC_BUCKETS,
    embed_texts,
)
from scripts.digest_common import (  # noqa: E402
    DATASET,
    HMAC_SECRET_NAME,
    ensure_postmark_from,
    fetch_active_subscribers,
    get_secret,
    insert_impressions,
    render_email,
    utc_now_iso,
)

# --- Tunable knobs --------------------------------------------------------

EXPLOIT_SLOTS = 8                # max stories scored above threshold
EXPLORE_SLOTS = 2                # always-2 coverage-based exploration slots
EXPLOIT_THRESHOLD = 0.0          # final_score must be > this for exploits
MAX_EXPLOIT_PER_BUCKET = 2       # diversity cap: at most N exploit picks from any one bucket
LOW_COVERAGE_N = 5               # bucket counts as "low coverage" if user has < N ratings
CANDIDATE_HOURS = 48             # how far back to pull fresh candidates
TRANCO_RANK_CUTOFF = 100_000     # quality filter — established sources only
SMOOTHING_PRIOR = 5              # Bayesian prior strength: pulls per-domain scores toward 0
DOMAIN_WEIGHT = 1.0              # how strongly domain score reweights centroid score

INTRO_HTML_TEMPLATE = (
    "<p>Hi {name},</p>"
    "<p>Here are today's picks based on what you've rated so far. "
    "Tap 👍 / 😐 / 👎 on anything that strikes you — every reaction tunes "
    "tomorrow's digest.</p>"
)
INTRO_TEXT_TEMPLATE = (
    "Hi {name},\n\n"
    "Here are today's picks based on what you've rated so far. React with "
    "the links to tune tomorrow's digest.\n\n"
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--candidate-hours", type=int, default=CANDIDATE_HOURS,
                   help=f"Look back N hours for fresh candidates (default: {CANDIDATE_HOURS})")
    p.add_argument("--digest-id",
                   help="Override digest_id (default: daily-YYYY-MM-DD)")
    p.add_argument("--dry-run", action="store_true",
                   help="Render but don't send and don't log impressions")
    p.add_argument("--save-html",
                   help="Write the first rendered email's HTML to this path")
    p.add_argument("--test-recipient",
                   help="Send to this address only; uses the first active subscriber's "
                        "rating history. Impressions are NOT logged.")
    p.add_argument("--redirector-uri",
                   default=os.environ.get("REDIRECTOR_URI"),
                   help="Public URI of the redirector function (default: $REDIRECTOR_URI)")
    p.add_argument("--seed", type=int,
                   help="Seed for explore-slot random shuffle (default: time-based)")
    p.add_argument("--show-scores", action="store_true",
                   help="Annotate each pick in the email with its kind "
                        "(exploit / explore-low-coverage / explore-fallback) "
                        "and smoothed bucket score. Useful for calibrating "
                        "EXPLOIT_THRESHOLD before going live.")
    return p.parse_args()


# --- BigQuery: preferences and candidates ---------------------------------

def compute_taste_vectors(bq: bigquery.Client) -> dict[str, np.ndarray | None]:
    """{user_id: taste_vector | None}.

    taste = mean(embedding of positives) - mean(embedding of negatives).
    Neutrals are intentionally ignored — they conflate "indifferent" with
    "good topic, wrong domain" and only blur the centroid.

    Cold start: if a user has neither positives nor negatives, taste is
    None and the picker treats every centroid score as 0.0. If they have
    only positives or only negatives, taste is well-defined from the one
    available side (mean(pos) or -mean(neg)).
    """
    sql = f"""
        WITH latest AS (
          SELECT user_id, story_id, digest_id, rating
          FROM (
            SELECT *,
              ROW_NUMBER() OVER (
                PARTITION BY user_id, story_id, digest_id
                ORDER BY rated_at DESC
              ) AS rn
            FROM `{PROJECT_ID}.{DATASET}.ratings`
          )
          WHERE rn = 1 AND rating IN ('positive', 'negative')
        )
        SELECT l.user_id, l.rating, e.embedding
        FROM latest l
        JOIN `{PROJECT_ID}.{DATASET}.story_impressions` i
          USING (user_id, story_id, digest_id)
        JOIN `{PROJECT_ID}.{DATASET}.article_embeddings` e
          ON e.url = i.url AND e.model = @model_id
    """
    params = [bigquery.ScalarQueryParameter("model_id", "STRING", EMBED_MODEL_ID)]
    rows = bq.query(
        sql, job_config=bigquery.QueryJobConfig(query_parameters=params)
    ).result()

    pos: dict[str, list[np.ndarray]] = {}
    neg: dict[str, list[np.ndarray]] = {}
    for r in rows:
        vec = np.asarray(r["embedding"], dtype=np.float32)
        target = pos if r["rating"] == "positive" else neg
        target.setdefault(r["user_id"], []).append(vec)

    out: dict[str, np.ndarray | None] = {}
    for user_id in set(pos) | set(neg):
        p_mean = np.mean(np.stack(pos[user_id]), axis=0) if user_id in pos else None
        n_mean = np.mean(np.stack(neg[user_id]), axis=0) if user_id in neg else None
        if p_mean is None and n_mean is None:
            out[user_id] = None
        elif p_mean is None:
            out[user_id] = -n_mean
        elif n_mean is None:
            out[user_id] = p_mean
        else:
            out[user_id] = p_mean - n_mean
    return out


def compute_bucket_coverage(bq: bigquery.Client) -> dict[str, dict[str, int]]:
    """{user_id: {topic_bucket: n_rated}} — counts of any rating per
    (user, bucket). Used only by the explore slot (low-coverage check);
    exploit no longer reads bucket means.
    """
    sql = f"""
        WITH latest AS (
          SELECT user_id, story_id, digest_id
          FROM (
            SELECT *,
              ROW_NUMBER() OVER (
                PARTITION BY user_id, story_id, digest_id
                ORDER BY rated_at DESC
              ) AS rn
            FROM `{PROJECT_ID}.{DATASET}.ratings`
          )
          WHERE rn = 1
        )
        SELECT l.user_id, i.topic_bucket, COUNT(*) AS n_rated
        FROM latest l
        JOIN `{PROJECT_ID}.{DATASET}.story_impressions` i
          USING (user_id, story_id, digest_id)
        WHERE i.topic_bucket IS NOT NULL
        GROUP BY 1, 2
    """
    out: dict[str, dict[str, int]] = {}
    for r in bq.query(sql).result():
        out.setdefault(r["user_id"], {})[r["topic_bucket"]] = int(r["n_rated"])
    return out


def compute_domain_prefs(bq: bigquery.Client) -> dict[str, dict[str, float]]:
    """{user_id: {domain: smoothed_score}}.

    Two signal sources, summed before smoothing:
      (a) explicit "fewer from {domain}" clicks → -1 each
      (b) story ratings aggregated by domain → +1/-1 (neutrals dropped, same
          reasoning as the centroid)
    Then Bayesian-smoothed with SMOOTHING_PRIOR so a single click only nudges.
    """
    sql = f"""
        WITH latest AS (
          SELECT user_id, story_id, digest_id, rating
          FROM (
            SELECT *,
              ROW_NUMBER() OVER (
                PARTITION BY user_id, story_id, digest_id
                ORDER BY rated_at DESC
              ) AS rn
            FROM `{PROJECT_ID}.{DATASET}.ratings`
          )
          WHERE rn = 1 AND rating IN ('positive', 'negative')
        ),
        story_signal AS (
          SELECT
            l.user_id,
            NET.REG_DOMAIN(i.url) AS domain,
            CASE l.rating WHEN 'positive' THEN 1.0 ELSE -1.0 END AS value
          FROM latest l
          JOIN `{PROJECT_ID}.{DATASET}.story_impressions` i
            USING (user_id, story_id, digest_id)
        ),
        domain_signal AS (
          SELECT user_id, domain,
            CASE signal WHEN 'down' THEN -1.0 WHEN 'up' THEN 1.0 ELSE 0.0 END AS value
          FROM `{PROJECT_ID}.{DATASET}.domain_ratings`
        ),
        combined AS (
          SELECT * FROM story_signal
          UNION ALL
          SELECT * FROM domain_signal
        )
        SELECT
          user_id,
          domain,
          SUM(value) / (COUNT(*) + {SMOOTHING_PRIOR}) AS smoothed_score
        FROM combined
        WHERE domain IS NOT NULL
        GROUP BY 1, 2
    """
    out: dict[str, dict[str, float]] = {}
    for r in bq.query(sql).result():
        out.setdefault(r["user_id"], {})[r["domain"]] = float(r["smoothed_score"])
    return out


def fetch_candidates(bq: bigquery.Client, hours: int) -> list[dict]:
    """All fresh candidates (past `hours` hours) passing the quality filters.

    Quality filter: title present, topic_bucket present, Tranco top
    TRANCO_RANK_CUTOFF, not in BLOCKED_URLS. Embeddings are left-joined;
    missing ones are computed lazily by the caller.

    Per-user anti-repeat is applied in Python by the caller (see
    `fetch_seen_urls`), so this scan runs once per digest rather than once
    per subscriber.
    """
    blocked_clauses = " AND ".join(
        f"a.url NOT LIKE '%{d}%'" for d in BLOCKED_URLS
    ) or "TRUE"

    sql = f"""
        WITH eligible AS (
          SELECT
            a.url,
            ANY_VALUE(a.title) AS title,
            ANY_VALUE(a.domain) AS domain,
            ANY_VALUE(a.topic_bucket) AS topic_bucket
          FROM `{PROJECT_ID}.{DATASET}.article_log` a
          LEFT JOIN `{PROJECT_ID}.{DATASET}.tranco_top1m` t
            ON a.domain = t.domain
          WHERE a.discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @hours HOUR)
            AND a.topic_bucket IS NOT NULL
            AND a.title IS NOT NULL
            AND t.rank IS NOT NULL
            AND t.rank <= @tranco_cutoff
            AND {blocked_clauses}
          GROUP BY a.url
        )
        SELECT e.url, e.title, e.domain, e.topic_bucket, emb.embedding AS embedding
        FROM eligible e
        LEFT JOIN `{PROJECT_ID}.{DATASET}.article_embeddings` emb
          ON emb.url = e.url AND emb.model = @model_id
    """
    params = [
        bigquery.ScalarQueryParameter("hours", "INT64", hours),
        bigquery.ScalarQueryParameter("tranco_cutoff", "INT64", TRANCO_RANK_CUTOFF),
        bigquery.ScalarQueryParameter("model_id", "STRING", EMBED_MODEL_ID),
    ]
    rows = bq.query(
        sql, job_config=bigquery.QueryJobConfig(query_parameters=params)
    ).result()
    return [dict(r) for r in rows]


def fetch_seen_urls(bq: bigquery.Client) -> dict[str, set[str]]:
    """{user_id: {urls already shown to this user}} across all past digests.

    Drives per-user anti-repeat: a story shown to a user once is excluded
    from their future digests forever. Fetched once per run and intersected
    against the shared candidate set in Python.
    """
    sql = f"""
        SELECT user_id, ARRAY_AGG(DISTINCT url) AS urls
        FROM `{PROJECT_ID}.{DATASET}.story_impressions`
        GROUP BY user_id
    """
    return {r["user_id"]: set(r["urls"]) for r in bq.query(sql).result()}


def ensure_candidate_embeddings(
    bq: bigquery.Client, candidates: list[dict]
) -> None:
    """Embed any candidates whose `embedding` is None, write results to
    article_embeddings, and mutate the dicts in place. Idempotent: calling
    twice produces no extra writes (the BQ join would now return non-null).
    """
    missing = [c for c in candidates if not c.get("embedding")]
    if not missing:
        return
    titles = [c["title"] for c in missing]
    vectors = embed_texts(titles)
    embedded_at = utc_now_iso()
    rows = []
    for cand, vec in zip(missing, vectors, strict=True):
        cand["embedding"] = vec
        rows.append({
            "url": cand["url"],
            "embedding": vec,
            "model": EMBED_MODEL_ID,
            "embedded_at": embedded_at,
        })
    errors = bq.insert_rows_json(
        f"{PROJECT_ID}.{DATASET}.article_embeddings", rows
    )
    if errors:
        print(f"article_embeddings insert errors (continuing): {errors}")


def _cosine(a: np.ndarray, b: np.ndarray) -> float:
    denom = float(np.linalg.norm(a) * np.linalg.norm(b))
    if denom == 0.0:
        return 0.0
    return float(np.dot(a, b) / denom)


# --- Picking logic --------------------------------------------------------

def _annotate_pick(
    cand: dict,
    kind: str,
    *,
    score: float | None = None,
    centroid: float | None = None,
    domain: float | None = None,
    n_rated: int | None = None,
):
    """Attach _meta_text/_meta_html to a picked candidate so render_email can
    show pick-kind + score components next to the rating buttons. Used for
    threshold calibration; only called when show_scores=True. Centroid and
    domain components are shown separately to make calibration legible.
    """
    parts = [kind]
    if n_rated is not None:
        parts.append(f"n_rated={n_rated}")
    if score is not None:
        parts.append(f"score {score:+.2f}")
    if centroid is not None:
        parts.append(f"c {centroid:+.2f}")
    if domain is not None:
        parts.append(f"d {domain:+.2f}")
    text = " · ".join(parts)
    cand["_meta_text"] = text
    cand["_meta_html"] = (
        "<span style='color:#888;font-size:0.8em;margin-left:0.6em'>"
        f"{html_lib.escape(text)}</span>"
    )


def pick_for_user(
    taste: np.ndarray | None,
    bucket_coverage: dict[str, int],
    domain_prefs: dict[str, float],
    candidates: list[dict],
    rng: random.Random,
    show_scores: bool = False,
) -> tuple[dict[str, list[dict]], dict[str, int]]:
    """Returns (by_bucket grouping for render_email, slot accounting dict).

    Slot accounting reports {"exploit": N, "explore": M, "total": N+M} so
    callers can log a coherent summary per subscriber.

    Scoring:
      final = cosine(candidate.embedding, taste) + DOMAIN_WEIGHT * domain_score

    When `taste is None` (cold start), every centroid term is 0 and no
    candidate clears EXPLOIT_THRESHOLD on centroid alone — explore slots
    carry the digest until signal accumulates.

    A candidate without an embedding (unusual; should be backfilled at the
    call site) is treated as centroid_score=0 so it can still win on
    domain score or via explore slots.
    """
    def centroid_score(cand: dict) -> float:
        if taste is None or not cand.get("embedding"):
            return 0.0
        return _cosine(np.asarray(cand["embedding"], dtype=np.float32), taste)

    def domain_score(cand: dict) -> float:
        return domain_prefs.get(cand.get("domain") or "", 0.0)

    def final_score(cand: dict) -> float:
        return centroid_score(cand) + DOMAIN_WEIGHT * domain_score(cand)

    # Exploit pool: above-threshold, sorted desc, then take greedily up to
    # EXPLOIT_SLOTS while enforcing MAX_EXPLOIT_PER_BUCKET so a single hot
    # bucket can't sweep the email. The cap still uses topic_bucket because
    # readers value visible variety per email even when the centroid model
    # would happily concentrate on one cluster.
    above = sorted(
        (c for c in candidates if final_score(c) > EXPLOIT_THRESHOLD),
        key=final_score,
        reverse=True,
    )
    exploit_picks: list[dict] = []
    per_bucket_count: dict[str, int] = {}
    for c in above:
        b = c["topic_bucket"]
        if per_bucket_count.get(b, 0) >= MAX_EXPLOIT_PER_BUCKET:
            continue
        exploit_picks.append(c)
        per_bucket_count[b] = per_bucket_count.get(b, 0) + 1
        if len(exploit_picks) >= EXPLOIT_SLOTS:
            break
    exploit_urls = {c["url"] for c in exploit_picks}

    # Explore pool: candidates whose bucket is "low coverage" for this user.
    # Bucket coverage is still useful here even though the exploit model no
    # longer reads bucket means — coverage is about how confidently we know
    # the user's taste within a bucket, which independently warrants showing
    # them more from underexplored buckets.
    low_coverage = {
        b for b in TOPIC_BUCKETS
        if bucket_coverage.get(b, 0) < LOW_COVERAGE_N
    }
    explore_pool = [
        c for c in candidates
        if c["url"] not in exploit_urls and c["topic_bucket"] in low_coverage
    ]
    rng.shuffle(explore_pool)
    explore_low_coverage = explore_pool[:EXPLORE_SLOTS]

    # Fallback: if low-coverage doesn't fill EXPLORE_SLOTS, top up from any
    # non-already-picked candidate. Honors the "always EXPLORE_SLOTS" spec.
    explore_fallback: list[dict] = []
    if len(explore_low_coverage) < EXPLORE_SLOTS:
        already = exploit_urls | {c["url"] for c in explore_low_coverage}
        fallback_pool = [c for c in candidates if c["url"] not in already]
        rng.shuffle(fallback_pool)
        explore_fallback = fallback_pool[: EXPLORE_SLOTS - len(explore_low_coverage)]

    if show_scores:
        for c in exploit_picks:
            _annotate_pick(
                c, "exploit",
                score=final_score(c),
                centroid=centroid_score(c),
                domain=domain_score(c),
            )
        for c in explore_low_coverage:
            n = bucket_coverage.get(c["topic_bucket"], 0)
            _annotate_pick(
                c, "explore · low-coverage",
                score=final_score(c),
                centroid=centroid_score(c),
                domain=domain_score(c),
                n_rated=n,
            )
        for c in explore_fallback:
            _annotate_pick(
                c, "explore · fallback",
                score=final_score(c),
                centroid=centroid_score(c),
                domain=domain_score(c),
            )

    explore_picks = explore_low_coverage + explore_fallback
    by_bucket: dict[str, list[dict]] = {}
    for c in exploit_picks + explore_picks:
        by_bucket.setdefault(c["topic_bucket"], []).append(c)

    return by_bucket, {
        "exploit": len(exploit_picks),
        "explore": len(explore_picks),
        "total": len(exploit_picks) + len(explore_picks),
    }


# --- Orchestration --------------------------------------------------------

def build_intro(subscriber: dict) -> tuple[str, str]:
    name = subscriber.get("display_name") or "there"
    return (
        INTRO_HTML_TEMPLATE.format(name=html_lib.escape(name)),
        INTRO_TEXT_TEMPLATE.format(name=name),
    )


def run_for_all_subscribers(
    *,
    bq: bigquery.Client,
    redirector_uri: str,
    dry_run: bool = False,
    candidate_hours: int = CANDIDATE_HOURS,
    show_scores: bool = False,
    digest_id: str | None = None,
    save_html: str | None = None,
    test_recipient: str | None = None,
    seed: int | None = None,
) -> tuple[int, int]:
    """Programmatic entrypoint shared by CLI and Cloud Function callers.

    Returns (sent_count, skipped_count). Treats `dry_run=True` as a render-
    only path: no emails sent, no impressions logged, but the rest of the
    pipeline (queries, picking, rendering) runs fully so calibration runs
    are realistic.
    """
    digest_id = digest_id or f"daily-{datetime.date.today().isoformat()}"
    rng = random.Random(seed)

    print(f"digest_id: {digest_id}")
    taste_vectors = compute_taste_vectors(bq)
    bucket_coverage = compute_bucket_coverage(bq)
    domain_prefs_all = compute_domain_prefs(bq)
    n_with_taste = sum(1 for v in taste_vectors.values() if v is not None)
    print(
        f"Computed taste vectors for {n_with_taste}/{len(taste_vectors)} user(s); "
        f"domain prefs for {len(domain_prefs_all)} user(s)."
    )

    if test_recipient:
        active = fetch_active_subscribers(bq)
        if not active:
            print("Test mode requires at least one active subscriber to borrow rating history from.")
            return 0, 0
        subscribers = [{
            "user_id": active[0]["user_id"],
            "email": test_recipient,
            "display_name": active[0].get("display_name"),
        }]
        print(f"\nTest mode: rendering for user_id={active[0]['user_id']}, "
              f"sending to {test_recipient} (no impressions logged).")
    else:
        subscribers = fetch_active_subscribers(bq)
        print(f"\nFound {len(subscribers)} active subscriber(s).")

    if not subscribers:
        print("No recipients — nothing to send.")
        return 0, 0

    secret = get_secret(HMAC_SECRET_NAME)
    if not dry_run:
        ensure_postmark_from()

    # Candidates and their embeddings are shared across all subscribers, so
    # fetch and embed them once; per-user anti-repeat is applied in Python.
    all_candidates = fetch_candidates(bq, candidate_hours)
    ensure_candidate_embeddings(bq, all_candidates)
    seen_by_user = fetch_seen_urls(bq)
    print(f"Fetched {len(all_candidates)} candidate(s) from the past {candidate_hours}h.")

    sent_at = utc_now_iso()
    subject_date = digest_id.removeprefix("daily-")
    subject = f"News Alerts — {subject_date}"

    saved_first = False
    sent_count = 0
    skipped_count = 0
    for sub in subscribers:
        taste = taste_vectors.get(sub["user_id"])
        coverage = bucket_coverage.get(sub["user_id"], {})
        domain_prefs = domain_prefs_all.get(sub["user_id"], {})
        seen = seen_by_user.get(sub["user_id"], set())
        candidates = [c for c in all_candidates if c["url"] not in seen]
        by_bucket, slots = pick_for_user(
            taste, coverage, domain_prefs, candidates, rng,
            show_scores=show_scores,
        )

        print(f"  {sub['email']}: {len(candidates)} candidate(s) -> "
              f"{slots['exploit']} exploit + {slots['explore']} explore = {slots['total']}")

        if slots["total"] == 0:
            print("    (skipped — no eligible candidates)")
            skipped_count += 1
            continue

        intro_html, intro_text = build_intro(sub)
        html_body, text_body = render_email(
            sub, by_bucket, digest_id, redirector_uri, secret,
            intro_html, intro_text,
        )

        if save_html and not saved_first:
            Path(save_html).write_text(html_body, encoding="utf-8")
            print(f"    Wrote HTML preview to {save_html}")
            saved_first = True

        if dry_run:
            print("    [dry-run] would send")
            continue

        postmark_module.send_email([sub["email"]], subject, html_body, text_body)
        if not test_recipient:
            insert_impressions(bq, sub["user_id"], digest_id, by_bucket, sent_at)
        sent_count += 1

    print(f"\nSent: {sent_count}, skipped: {skipped_count}, "
          f"total subscribers: {len(subscribers)}")
    return sent_count, skipped_count


def main() -> int:
    args = parse_args()

    if not args.dry_run and not args.redirector_uri:
        print("ERROR: --redirector-uri is required (or set REDIRECTOR_URI env var).")
        return 1

    bq = bigquery.Client(project=PROJECT_ID)
    redirector_uri = args.redirector_uri or "https://redirector.invalid"
    run_for_all_subscribers(
        bq=bq,
        redirector_uri=redirector_uri,
        dry_run=args.dry_run,
        candidate_hours=args.candidate_hours,
        show_scores=args.show_scores,
        digest_id=args.digest_id,
        save_html=args.save_html,
        test_recipient=args.test_recipient,
        seed=args.seed,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
