"""Tests for the daily-digest picking logic.

The BigQuery query paths (compute_taste_vectors, compute_bucket_coverage,
compute_domain_prefs, fetch_candidates_for_user) require live data and
aren't covered here. This file pins the deterministic picking behavior —
centroid + domain scoring, exploit threshold, explore-slot constancy,
anti-double-pick, empty-pool skip, cold-start fallback — which is the
part most likely to silently misbehave.
"""

from __future__ import annotations

import random
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.build_daily_digest import (
    DOMAIN_WEIGHT,
    EXPLOIT_SLOTS,
    EXPLOIT_THRESHOLD,
    EXPLORE_SLOTS,
    LOW_COVERAGE_N,
    MAX_EXPLOIT_PER_BUCKET,
    pick_for_user,
)


def _vec(x: float, y: float = 0.0, dim: int = 4) -> list[float]:
    """Build a small embedding-like vector. The picker only cares about
    cosine similarity, so any low-dim vector works in tests."""
    v = [0.0] * dim
    v[0] = x
    v[1] = y
    return v


def _candidate(
    url: str, bucket: str, *, domain: str = "example.com",
    embedding: list[float] | None = None,
) -> dict:
    return {
        "url": url,
        "title": f"Title for {url}",
        "domain": domain,
        "topic_bucket": bucket,
        "embedding": embedding if embedding is not None else _vec(1.0),
    }


def _rng() -> random.Random:
    return random.Random(42)


# --- Cold start and empty pool --------------------------------------------

def test_no_candidates_returns_empty():
    by_bucket, slots = pick_for_user(None, {}, {}, [], _rng())
    assert by_bucket == {}
    assert slots == {"exploit": 0, "explore": 0, "total": 0}


def test_cold_start_taste_none_yields_no_exploits_only_explore():
    """Before any positive/negative ratings, centroid score is 0 for every
    candidate, so nothing clears the strict > 0 threshold. Explore slots
    still fire — that's the whole point of the explore path during the
    cold-start period."""
    candidates = [
        _candidate("a", "policy"),
        _candidate("b", "hardware"),
        _candidate("c", "safety"),
    ]
    _, slots = pick_for_user(
        taste=None, bucket_coverage={}, domain_prefs={},
        candidates=candidates, rng=_rng(),
    )
    assert slots["exploit"] == 0
    assert slots["explore"] == EXPLORE_SLOTS


# --- Centroid scoring -----------------------------------------------------

def test_candidates_close_to_taste_get_exploited():
    """Candidate pointing the same way as taste -> high cosine sim -> exploit.
    Candidate pointing the opposite way -> negative score -> excluded."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    aligned = _candidate("aligned", "policy", embedding=_vec(1.0))
    opposed = _candidate("opposed", "policy", embedding=_vec(-1.0))
    by_bucket, slots = pick_for_user(
        taste=taste, bucket_coverage={"policy": 10},
        domain_prefs={}, candidates=[aligned, opposed], rng=_rng(),
    )
    picked = [s["url"] for stories in by_bucket.values() for s in stories]
    assert "aligned" in picked
    # "opposed" can only land via explore (low-coverage buckets exist
    # because most buckets have coverage 0). Verify it's not an exploit.
    assert slots["exploit"] == 1


def test_domain_score_penalizes_otherwise_good_candidate():
    """A candidate strongly aligned with taste but on a heavily-downvoted
    domain should fall below threshold once domain_score is added."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    cand = _candidate("c", "policy", domain="bad.com", embedding=_vec(1.0))
    # Domain score that pushes final below EXPLOIT_THRESHOLD even though
    # centroid is +1.0: need final = 1.0 + DOMAIN_WEIGHT * d <= 0, so
    # d <= -1.0 / DOMAIN_WEIGHT.
    domain_prefs = {"bad.com": -1.0 / DOMAIN_WEIGHT - 0.01}
    _, slots = pick_for_user(
        taste=taste, bucket_coverage={"policy": 10},
        domain_prefs=domain_prefs, candidates=[cand], rng=_rng(),
    )
    assert slots["exploit"] == 0


def test_domain_score_rescues_marginal_candidate():
    """A candidate whose centroid score is marginal can clear the threshold
    when a trusted domain adds positive weight."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    # Embedding nearly perpendicular to taste => cosine ≈ 0.
    cand = _candidate("c", "policy", domain="good.com",
                      embedding=_vec(0.01, 1.0))
    domain_prefs = {"good.com": 0.5}
    _, slots = pick_for_user(
        taste=taste, bucket_coverage={"policy": 10},
        domain_prefs=domain_prefs, candidates=[cand], rng=_rng(),
    )
    assert slots["exploit"] == 1


# --- Exploit constraints --------------------------------------------------

def test_per_bucket_cap_prevents_single_bucket_dominance():
    """A single bucket with many high-score candidates must NOT sweep the
    email. The cap is what stops '8 Policy + 2 Business' outputs."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    candidates = [
        _candidate(f"p{i}", "policy", embedding=_vec(1.0)) for i in range(12)
    ]
    _, slots = pick_for_user(
        taste=taste, bucket_coverage={"policy": 20},
        domain_prefs={}, candidates=candidates, rng=_rng(),
    )
    assert slots["exploit"] == MAX_EXPLOIT_PER_BUCKET


def test_exploit_fills_slots_across_many_buckets():
    """When every bucket has enough above-threshold candidates, exploit
    fills to EXPLOIT_SLOTS by drawing from multiple buckets — capped per
    bucket — and the slot cap binds first."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    candidates = []
    for b in ("policy", "product", "research", "business", "safety"):
        for i in range(3):
            candidates.append(_candidate(f"{b}-{i}", b, embedding=_vec(1.0)))
    coverage = {b: 20 for b in ("policy", "product", "research", "business", "safety")}
    _, slots = pick_for_user(
        taste=taste, bucket_coverage=coverage,
        domain_prefs={}, candidates=candidates, rng=_rng(),
    )
    assert slots["exploit"] == EXPLOIT_SLOTS


def test_exploit_threshold_strict_inequality():
    """A candidate at exactly the threshold must NOT supply exploit picks."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    # Perpendicular vector => cosine = 0.0 = EXPLOIT_THRESHOLD.
    cand = _candidate("p1", "policy", embedding=_vec(0.0, 1.0))
    _, slots = pick_for_user(
        taste=taste, bucket_coverage={"policy": 10},
        domain_prefs={}, candidates=[cand], rng=_rng(),
    )
    assert slots["exploit"] == 0


# --- Explore slots --------------------------------------------------------

def test_low_coverage_bucket_drives_explore():
    """Buckets with < LOW_COVERAGE_N ratings should win explore over
    well-rated buckets."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    coverage = {"policy": LOW_COVERAGE_N + 10}  # 'policy' is saturated
    candidates = [
        # Exploit candidate (well-aligned, saturated bucket)
        _candidate("p_a", "policy", embedding=_vec(1.0)),
        # Available explore candidates
        _candidate("p_b", "policy", embedding=_vec(0.01, 1.0)),    # fallback only
        _candidate("h_a", "hardware", embedding=_vec(0.01, 1.0)),  # low-coverage
    ]
    by_bucket, _ = pick_for_user(
        taste=taste, bucket_coverage=coverage,
        domain_prefs={}, candidates=candidates, rng=_rng(),
    )
    picked = [s["url"] for stories in by_bucket.values() for s in stories]
    # Low-coverage 'h_a' should be in picks before 'p_b' fallback.
    assert "h_a" in picked


def test_explore_count_constant_when_pool_is_thin():
    """If exploit pool consumes every candidate, explore drops to 0."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    coverage = {b: LOW_COVERAGE_N + 5
                for b in ("policy", "product", "research")}
    candidates = [
        _candidate("a", "policy", embedding=_vec(1.0)),
        _candidate("b", "product", embedding=_vec(1.0)),
        _candidate("c", "research", embedding=_vec(1.0)),
    ]
    _, slots = pick_for_user(
        taste=taste, bucket_coverage=coverage,
        domain_prefs={}, candidates=candidates, rng=_rng(),
    )
    assert slots["exploit"] == 3
    assert slots["explore"] == 0
    assert slots["total"] == 3


def test_explore_skips_urls_already_in_exploit():
    """A story shouldn't appear in both exploit and explore. Anti-double-pick
    is enforced by the exploit_urls set."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    coverage = {"policy": 2}  # low-coverage (qualifies for both pools)
    candidates = [
        _candidate("only_one", "policy", embedding=_vec(1.0)),     # exploit
        # perpendicular -> cosine 0 -> not exploit, but available for explore
        _candidate("low_cov_2", "hardware", embedding=_vec(0.0, 1.0)),
    ]
    by_bucket, slots = pick_for_user(
        taste=taste, bucket_coverage=coverage,
        domain_prefs={}, candidates=candidates, rng=_rng(),
    )
    all_urls = [s["url"] for stories in by_bucket.values() for s in stories]
    assert len(all_urls) == len(set(all_urls))
    assert slots["exploit"] == 1
    assert slots["explore"] >= 1


# --- show_scores annotations ----------------------------------------------

def test_show_scores_off_leaves_no_meta_annotations():
    """Default show_scores=False means picks have no _meta_text/_meta_html.
    Production sends should NOT leak score info to recipients."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    candidates = [
        _candidate("p1", "policy", embedding=_vec(1.0)),
        _candidate("h1", "hardware", embedding=_vec(1.0)),
    ]
    by_bucket, _ = pick_for_user(
        taste=taste, bucket_coverage={"policy": 10},
        domain_prefs={}, candidates=candidates, rng=_rng(),
    )
    for stories in by_bucket.values():
        for s in stories:
            assert "_meta_text" not in s
            assert "_meta_html" not in s


def test_show_scores_breaks_down_centroid_and_domain():
    """When show_scores=True, picks show the centroid and domain components
    separately so threshold calibration can target each independently."""
    taste = np.asarray(_vec(1.0), dtype=np.float32)
    candidates = [
        _candidate("p1", "policy", domain="good.com", embedding=_vec(1.0)),
    ]
    by_bucket, _ = pick_for_user(
        taste=taste, bucket_coverage={"policy": 10},
        domain_prefs={"good.com": 0.3},
        candidates=candidates, rng=_rng(), show_scores=True,
    )
    label = by_bucket["policy"][0]["_meta_text"]
    assert label.startswith("exploit · ")
    assert "score" in label
    assert "c " in label  # centroid component
    assert "d " in label  # domain component
