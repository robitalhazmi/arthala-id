"""Online Z-score & pure-Python Streaming Isolation Forest tick anomaly detector (Task 6.2).

Designed strictly for the 1 vCPU / 2 GB Coolify VPS guardrail (``arthala-worker`` hard cap
``mem_limit: 250m``):
- Zero heavy native dependencies (no ``numpy``, ``pandas``, ``scipy``, or ``scikit-learn``).
- Strictly causal out-of-sample evaluation: every incoming IDX tick is scored against the
  ticker's *prior* rolling feature window before updating the window (no self-contamination).
- Bounded memory: fixed-size per-ticker sliding ``deque`` windows + LRU eviction across at
  most ``max_tracked_tickers`` symbols (~1-2 MiB worst-case memory footprint).
- Implements the exact Liu, Ting & Zhou (2008) Isolation Forest path-length normalization
  ``s(x, n) = 2^(-E[h(x)] / c(n))`` over standardized 4D OHLCV tick features.
"""

from __future__ import annotations

import math
import random
from collections import OrderedDict, deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal

from prometheus_client import Counter, Histogram
from pydantic import BaseModel, Field

AlertSeverity = Literal["CRITICAL", "HIGH", "MEDIUM"]
DetectorSource = Literal["threshold", "zscore", "isolation_forest"]

_EULER_MASCHERONI = 0.5772156649015329
# Minimum scale floors prevent calm blue chips with tiny rolling variance from
# firing noisy Z-scores on trivial +/-0.3% intraday moves.
_STD_FLOORS: tuple[float, float, float, float] = (0.25, 0.15, 0.25, 0.15)
_WINSORIZE_SIGMA = 4.0

WORKER_TICK_ANOMALIES_TOTAL = Counter(
    "worker_tick_anomalies_detected_total",
    "Total IDX streaming tick anomalies detected by detector source and severity",
    labelnames=("detector", "severity"),
)
WORKER_TICK_IFOREST_SCORE = Histogram(
    "worker_tick_iforest_anomaly_score",
    "Distribution of online Isolation Forest anomaly scores [0, 1] on IDX tick stream",
    buckets=(0.35, 0.45, 0.55, 0.65, 0.72, 0.78, 0.85, 0.95),
)


def average_path_length(sample_size: int) -> float:
    """Compute Liu et al. (2008) average unsuccessful BST path length ``c(n)``."""
    if sample_size <= 1:
        return 0.0
    if sample_size == 2:
        return 1.0
    n_f = float(sample_size)
    harmonic = math.log(n_f - 1.0) + _EULER_MASCHERONI
    return 2.0 * harmonic - (2.0 * (n_f - 1.0) / n_f)


@dataclass(frozen=True, slots=True)
class _ITreeNode:
    """Compact binary isolation tree node storing split bounds for streaming out-of-box scoring."""

    size: int
    split_dim: int | None = None
    split_val: float = 0.0
    split_lo: float = 0.0
    split_hi: float = 0.0
    left: _ITreeNode | None = None
    right: _ITreeNode | None = None


def _build_itree(
    points: Sequence[tuple[float, ...]],
    *,
    depth: int,
    max_depth: int,
    rng: random.Random,
) -> _ITreeNode:
    n = len(points)
    if depth >= max_depth or n <= 1:
        return _ITreeNode(size=n)

    n_dims = len(points[0])
    # Collect dimensions with non-degenerate spread so splits always partition cleanly.
    candidate_dims: list[tuple[int, float, float]] = []
    for dim in range(n_dims):
        col_min = points[0][dim]
        col_max = col_min
        for pt in points[1:]:
            val = pt[dim]
            if val < col_min:
                col_min = val
            elif val > col_max:
                col_max = val
        if col_max - col_min > 1e-9:
            candidate_dims.append((dim, col_min, col_max))

    if not candidate_dims:
        return _ITreeNode(size=n)

    dim, lo, hi = candidate_dims[rng.randrange(len(candidate_dims))]
    split_val = rng.uniform(lo, hi)
    left_pts: list[tuple[float, ...]] = []
    right_pts: list[tuple[float, ...]] = []
    for pt in points:
        if pt[dim] < split_val:
            left_pts.append(pt)
        else:
            right_pts.append(pt)

    if not left_pts or not right_pts:
        return _ITreeNode(size=n)

    return _ITreeNode(
        size=n,
        split_dim=dim,
        split_val=split_val,
        split_lo=lo,
        split_hi=hi,
        left=_build_itree(left_pts, depth=depth + 1, max_depth=max_depth, rng=rng),
        right=_build_itree(right_pts, depth=depth + 1, max_depth=max_depth, rng=rng),
    )


def _path_length(node: _ITreeNode, point: tuple[float, ...], depth: int = 0) -> float:
    """Compute exact Liu et al. (2008) path length with analytical out-of-support isolation."""
    dim = node.split_dim
    left = node.left
    right = node.right
    if dim is None or left is None or right is None:
        return float(depth) + average_path_length(node.size)

    val = point[dim]
    span = max(node.split_hi - node.split_lo, 1e-9)
    if val < node.split_lo:
        gap = node.split_lo - val
        p_iso = gap / (span + gap)
        return p_iso * float(depth + 1) + (1.0 - p_iso) * _path_length(left, point, depth + 1)
    if val > node.split_hi:
        gap = val - node.split_hi
        p_iso = gap / (span + gap)
        return p_iso * float(depth + 1) + (1.0 - p_iso) * _path_length(right, point, depth + 1)

    child = left if val < node.split_val else right
    return _path_length(child, point, depth + 1)


class OnlineIsolationForest:
    """Pure-Python deterministic Isolation Forest for low-RAM streaming anomaly scoring."""

    def __init__(
        self,
        *,
        n_trees: int = 24,
        subsample_size: int = 32,
        seed: int = 42,
    ) -> None:
        self._n_trees = max(4, n_trees)
        self._subsample_size = max(8, subsample_size)
        self._seed = seed
        self._trees: list[_ITreeNode] = []
        self._psi: int = 0

    @property
    def is_fitted(self) -> bool:
        return bool(self._trees) and self._psi >= 2

    def fit(self, standardized_points: Sequence[tuple[float, ...]]) -> None:
        """Fit an ensemble of isolation trees over standardized rolling window vectors."""
        n = len(standardized_points)
        if n < 2:
            self._trees = []
            self._psi = 0
            return

        psi = min(self._subsample_size, n)
        max_depth = max(1, math.ceil(math.log2(psi)))
        rng = random.Random(self._seed + n)  # noqa: S311
        pts_list = list(standardized_points)

        trees: list[_ITreeNode] = []
        for _ in range(self._n_trees):
            sample = rng.sample(pts_list, psi) if n > psi else pts_list
            trees.append(_build_itree(sample, depth=0, max_depth=max_depth, rng=rng))

        self._trees = trees
        self._psi = psi

    def anomaly_score(self, standardized_point: tuple[float, ...]) -> float:
        """Return normalized anomaly score in ``(0, 1]`` (values >= 0.65 flag outliers)."""
        if not self.is_fitted:
            return 0.0
        c_psi = average_path_length(self._psi)
        if c_psi <= 0.0:
            return 0.0
        total_path = sum(_path_length(tree, standardized_point) for tree in self._trees)
        mean_path = total_path / len(self._trees)
        score = math.pow(2.0, -mean_path / c_psi)
        return max(0.0, min(1.0, score))


class TickAnomalyAssessment(BaseModel):
    """Structured multi-detector assessment produced for each streaming IDX tick."""

    ticker: str
    is_anomaly: bool
    severity: AlertSeverity | None = None
    detectors_triggered: tuple[DetectorSource, ...] = ()
    effective_volume_ratio: float | None = None
    zscore_price: float | None = None
    zscore_volume: float | None = None
    zscore_range: float | None = None
    composite_zscore: float | None = None
    iforest_score: float | None = None
    window_size: int = Field(default=0, ge=0)
    reason_en: str = ""
    reason_id: str = ""


@dataclass(slots=True)
class _TickerAnomalyState:
    """Bounded per-ticker rolling feature window and incrementally refitted Isolation Forest."""

    features: deque[tuple[float, float, float, float]]
    raw_volumes: deque[float]
    forest: OnlineIsolationForest
    ticks_since_fit: int = 0
    total_seen: int = 0


def _compute_window_moments(
    window: Sequence[tuple[float, float, float, float]],
) -> tuple[tuple[float, float, float, float], tuple[float, float, float, float]]:
    """Compute per-dimension mean & sample std with stability floors in one pass."""
    n = len(window)
    if n == 0:
        return (0.0, 0.0, 0.0, 0.0), _STD_FLOORS

    s0 = s1 = s2 = s3 = 0.0
    for v0, v1, v2, v3 in window:
        s0 += v0
        s1 += v1
        s2 += v2
        s3 += v3
    inv_n = 1.0 / n
    m0, m1, m2, m3 = s0 * inv_n, s1 * inv_n, s2 * inv_n, s3 * inv_n

    if n < 2:
        return (m0, m1, m2, m3), _STD_FLOORS

    ss0 = ss1 = ss2 = ss3 = 0.0
    for v0, v1, v2, v3 in window:
        d0 = v0 - m0
        d1 = v1 - m1
        d2 = v2 - m2
        d3 = v3 - m3
        ss0 += d0 * d0
        ss1 += d1 * d1
        ss2 += d2 * d2
        ss3 += d3 * d3
    inv_dof = 1.0 / (n - 1)
    stds = (
        max(math.sqrt(ss0 * inv_dof), _STD_FLOORS[0]),
        max(math.sqrt(ss1 * inv_dof), _STD_FLOORS[1]),
        max(math.sqrt(ss2 * inv_dof), _STD_FLOORS[2]),
        max(math.sqrt(ss3 * inv_dof), _STD_FLOORS[3]),
    )
    return (m0, m1, m2, m3), stds


def _standardize_vector(
    vec: tuple[float, float, float, float],
    means: tuple[float, float, float, float],
    stds: tuple[float, float, float, float],
) -> tuple[float, float, float, float]:
    return (
        (vec[0] - means[0]) / stds[0],
        (vec[1] - means[1]) / stds[1],
        (vec[2] - means[2]) / stds[2],
        (vec[3] - means[3]) / stds[3],
    )


def _winsorize_vector(
    vec: tuple[float, float, float, float],
    means: tuple[float, float, float, float],
    stds: tuple[float, float, float, float],
) -> tuple[float, float, float, float]:
    """Clamp extreme outliers to +/-4 sigma when updating the rolling baseline."""
    clamped: list[float] = []
    for val, mu, sigma in zip(vec, means, stds, strict=True):
        bound = _WINSORIZE_SIGMA * sigma
        clamped.append(max(mu - bound, min(mu + bound, val)))
    return (clamped[0], clamped[1], clamped[2], clamped[3])


@dataclass(slots=True)
class StreamingTickAnomalyDetector:
    """Hybrid online Z-score + Streaming Isolation Forest + static-threshold tick detector.

    Combines:
    1. Cold-start deterministic guardrails (``price_spike_pct``, ``volume_spike_ratio``,
       and upstream ``is_anomaly_candidate``).
    2. Causal per-ticker rolling Z-score across return, log-volume, and intraday range.
    3. Pure-Python Liu et al. (2008) Isolation Forest over 4D standardized rolling windows.
    """

    price_spike_pct: float = 5.0
    volume_spike_ratio: float = 2.5
    window_size: int = 60
    min_samples: int = 10
    zscore_threshold: float = 3.0
    zscore_critical_threshold: float = 4.5
    iforest_trees: int = 24
    iforest_subsample_size: int = 32
    iforest_threshold: float = 0.65
    iforest_critical_threshold: float = 0.78
    iforest_refit_interval: int = 5
    max_tracked_tickers: int = 512
    seed: int = 42
    _states: OrderedDict[str, _TickerAnomalyState] = field(
        default_factory=OrderedDict,
        init=False,
        repr=False,
    )

    def __post_init__(self) -> None:
        self.window_size = max(12, self.window_size)
        self.min_samples = max(5, min(self.min_samples, self.window_size))
        self.iforest_trees = max(4, self.iforest_trees)
        self.iforest_subsample_size = max(8, min(self.iforest_subsample_size, self.window_size))
        self.iforest_refit_interval = max(1, self.iforest_refit_interval)
        self.max_tracked_tickers = max(16, self.max_tracked_tickers)

    @property
    def tracked_ticker_count(self) -> int:
        """Number of tickers currently held in the bounded LRU anomaly cache."""
        return len(self._states)

    def _get_or_create_state(self, ticker: str) -> _TickerAnomalyState:
        state = self._states.get(ticker)
        if state is not None:
            self._states.move_to_end(ticker)
            return state
        if len(self._states) >= self.max_tracked_tickers:
            self._states.popitem(last=False)
        state = _TickerAnomalyState(
            features=deque(maxlen=self.window_size),
            raw_volumes=deque(maxlen=self.window_size),
            forest=OnlineIsolationForest(
                n_trees=self.iforest_trees,
                subsample_size=self.iforest_subsample_size,
                seed=self.seed,
            ),
        )
        self._states[ticker] = state
        return state

    def evaluate(
        self,
        *,
        ticker: str,
        close_price: float,
        daily_change_pct: float,
        volume: int = 0,
        high_price: float = 0.0,
        low_price: float = 0.0,
        volume_ratio: float | None = None,
        is_anomaly_candidate: bool = False,
    ) -> TickAnomalyAssessment:
        """Score an incoming IDX tick causally and update the ticker's rolling window."""
        norm_ticker = ticker.strip().upper()
        state = self._get_or_create_state(norm_ticker)
        prior_n = len(state.features)

        # Derive rolling volume ratio when producer omitted avg_volume_20d / volume_ratio.
        effective_vol_ratio = volume_ratio
        if (
            effective_vol_ratio is None
            and volume > 0
            and len(state.raw_volumes) >= self.min_samples
        ):
            mean_vol = sum(state.raw_volumes) / len(state.raw_volumes)
            if mean_vol > 0.0:
                effective_vol_ratio = round(volume / mean_vol, 3)

        intraday_range_pct = (
            ((high_price - low_price) / close_price) * 100.0
            if high_price > low_price > 0.0 and close_price > 0.0
            else abs(daily_change_pct)
        )
        log_vol = (
            math.log1p(max(float(volume), 0.0))
            if volume > 0
            else math.log1p(max(effective_vol_ratio or 0.0, 0.0))
        )
        vol_ratio_log = math.log1p(max(effective_vol_ratio or 1.0, 0.0))
        raw_vec = (float(daily_change_pct), log_vol, float(intraday_range_pct), vol_ratio_log)

        # --- 1. Static threshold / upstream candidate check (works even at cold start) ---
        abs_chg = abs(daily_change_pct)
        price_hit = abs_chg >= self.price_spike_pct
        volume_hit = (
            effective_vol_ratio is not None and effective_vol_ratio >= self.volume_spike_ratio
        )
        threshold_hit = price_hit or volume_hit or is_anomaly_candidate

        # --- 2. Causal online rolling Z-score + Streaming Isolation Forest ---
        z_price: float | None = None
        z_vol: float | None = None
        z_range: float | None = None
        composite_z: float | None = None
        iforest_score: float | None = None
        zscore_hit = False
        iforest_hit = False

        means: tuple[float, float, float, float] | None = None
        stds: tuple[float, float, float, float] | None = None

        if prior_n >= self.min_samples:
            means, stds = _compute_window_moments(state.features)
            std_vec = _standardize_vector(raw_vec, means, stds)
            z_price = round(std_vec[0], 2)
            z_vol = round(std_vec[1], 2)
            z_range = round(std_vec[2], 2)
            # Return is two-sided (surge or plunge); volume & intraday range are upside spikes.
            composite_z = round(max(abs(std_vec[0]), std_vec[1], std_vec[2], std_vec[3]), 2)
            zscore_hit = composite_z >= self.zscore_threshold

            min_iforest_samples = max(self.min_samples, 12)
            if prior_n >= min_iforest_samples:
                if (
                    not state.forest.is_fitted
                    or state.ticks_since_fit >= self.iforest_refit_interval
                ):
                    std_window = [_standardize_vector(pt, means, stds) for pt in state.features]
                    state.forest.fit(std_window)
                    state.ticks_since_fit = 0
                raw_iforest = state.forest.anomaly_score(std_vec)
                iforest_score = round(raw_iforest, 4)
                WORKER_TICK_IFOREST_SCORE.observe(iforest_score)
                # Guard against quiet boundary points: require mild statistical elevation or
                # extreme isolation score before firing Isolation Forest alone.
                elevated_move = composite_z >= 1.75 or abs_chg >= 2.0
                iforest_hit = (iforest_score >= self.iforest_threshold and elevated_move) or (
                    iforest_score >= self.iforest_critical_threshold
                )

        # --- 3. Causal state update AFTER scoring (winsorized to protect baseline) ---
        if means is not None and stds is not None and (zscore_hit or iforest_hit or threshold_hit):
            state.features.append(_winsorize_vector(raw_vec, means, stds))
        else:
            state.features.append(raw_vec)
        if volume > 0:
            state.raw_volumes.append(float(volume))
        state.ticks_since_fit += 1
        state.total_seen += 1

        detectors: list[DetectorSource] = []
        if threshold_hit:
            detectors.append("threshold")
        if zscore_hit:
            detectors.append("zscore")
        if iforest_hit:
            detectors.append("isolation_forest")

        if not detectors:
            return TickAnomalyAssessment(
                ticker=norm_ticker,
                is_anomaly=False,
                severity=None,
                detectors_triggered=(),
                effective_volume_ratio=effective_vol_ratio,
                zscore_price=z_price,
                zscore_volume=z_vol,
                zscore_range=z_range,
                composite_zscore=composite_z,
                iforest_score=iforest_score,
                window_size=len(state.features),
            )

        # --- 4. Calibrated severity fusion across triggered detectors ---
        is_critical = (
            abs_chg >= 10.0
            or (effective_vol_ratio is not None and effective_vol_ratio >= 5.0)
            or (composite_z is not None and composite_z >= self.zscore_critical_threshold)
            or (
                iforest_score is not None
                and iforest_score >= self.iforest_critical_threshold
                and composite_z is not None
                and composite_z >= self.zscore_threshold
            )
            or (
                len(detectors) == 3
                and composite_z is not None
                and composite_z >= self.zscore_threshold + 0.5
            )
        )
        is_high = (
            price_hit
            or (effective_vol_ratio is not None and effective_vol_ratio >= 3.0)
            or (composite_z is not None and composite_z >= self.zscore_threshold + 0.5)
            or (iforest_score is not None and iforest_score >= 0.72)
            or len(detectors) >= 2
        )
        severity: AlertSeverity = "CRITICAL" if is_critical else ("HIGH" if is_high else "MEDIUM")

        for det in detectors:
            WORKER_TICK_ANOMALIES_TOTAL.labels(detector=det, severity=severity).inc()

        reason_en, reason_id = _format_anomaly_rationale(
            detectors=detectors,
            z_price=z_price,
            z_vol=z_vol,
            z_range=z_range,
            composite_z=composite_z,
            iforest_score=iforest_score,
        )

        return TickAnomalyAssessment(
            ticker=norm_ticker,
            is_anomaly=True,
            severity=severity,
            detectors_triggered=tuple(detectors),
            effective_volume_ratio=effective_vol_ratio,
            zscore_price=z_price,
            zscore_volume=z_vol,
            zscore_range=z_range,
            composite_zscore=composite_z,
            iforest_score=iforest_score,
            window_size=len(state.features),
            reason_en=reason_en,
            reason_id=reason_id,
        )


def _format_anomaly_rationale(
    *,
    detectors: Sequence[DetectorSource],
    z_price: float | None,
    z_vol: float | None,
    z_range: float | None,
    composite_z: float | None,
    iforest_score: float | None,
) -> tuple[str, str]:
    en_parts: list[str] = []
    id_parts: list[str] = []

    if composite_z is not None and ("zscore" in detectors or "isolation_forest" in detectors):
        drivers_en: list[str] = []
        drivers_id: list[str] = []
        if z_price is not None and abs(z_price) >= 2.0:
            drivers_en.append(f"return {z_price:+.1f} SD")
            drivers_id.append(f"harga {z_price:+.1f} SD")
        if z_vol is not None and z_vol >= 2.0:
            drivers_en.append(f"vol +{z_vol:.1f} SD")
            drivers_id.append(f"volume +{z_vol:.1f} SD")
        if z_range is not None and z_range >= 2.0:
            drivers_en.append(f"range +{z_range:.1f} SD")
            drivers_id.append(f"rentang +{z_range:.1f} SD")
        drv_en = f" ({', '.join(drivers_en)})" if drivers_en else ""
        drv_id = f" ({', '.join(drivers_id)})" if drivers_id else ""
        en_parts.append(f"Online Z-Score {composite_z:.1f} SD{drv_en}")
        id_parts.append(f"Z-Score Online {composite_z:.1f} SD{drv_id}")

    if iforest_score is not None and "isolation_forest" in detectors:
        en_parts.append(f"Isolation Forest {iforest_score:.2f}")
        id_parts.append(f"Isolation Forest {iforest_score:.2f}")

    if not en_parts:
        en_parts.append("Threshold breakout")
        id_parts.append("Penembusan ambang batas")

    return " | ".join(en_parts), " | ".join(id_parts)
