"""
基于缠论笔、线段端点，搜索最优 EMA 均线参数。

算法：
    1. 对每个候选 EMA 周期，计算均线在笔 / 线段端点（分型）处的“压力、支撑”贴合度：
       - 底分型（支撑）：EMA 在低点附近，且位于低点下方（允许小幅下穿）时得分最高；
       - 顶分型（压力）：EMA 在高点附近，且位于高点上方（允许小幅上穿）时得分最高。
       贴合度 = 1 - |EMA - 端点价| / (端点价 * tolerance)，超出容差为 0。
    2. 短均线用笔端点评分，长均线用线段端点评分。
    3. 参数对得分 = 短均线得分 * 0.5 + 长均线得分 * 0.5，
       并要求 long >= short * min_long_short_ratio。

说明：
    - 端点价取分型极值所在原始K线的高 / 低点，EMA 使用原始K线收盘价计算。
    - 这里不把端点与“随机K线”做基线比较：均线在非转折点位于价格一侧属于趋势延续，
      与转折点处的支撑 / 压力不是同一种含义。
    - 为避免极小周期“贴着价格”带来的虚假高分，请通过 short_periods / long_periods
      设置合理的最小周期（默认参考 DEFAULT_SHORT_PERIODS / DEFAULT_LONG_PERIODS）。
"""

import numpy as np
import pandas as pd

try:
    import talib
except ImportError:  # pragma: no cover - 未安装 TA-Lib 时回退到 pandas
    talib = None

from chanlun.cl_interface import ICL, LINE, Kline
from chanlun.cl_utils import query_cl_chart_config, web_batch_get_cl_datas

DEFAULT_SHORT_PERIODS = range(15, 41)
DEFAULT_LONG_PERIODS = range(30, 201)
DEFAULT_TOLERANCE = 0.02
DEFAULT_BREACH_RATIO = 0.25
DEFAULT_MIN_LONG_SHORT_RATIO = 1.5


def normalize_search_params(
    short_min: int | str | None = None,
    short_max: int | str | None = None,
    long_min: int | str | None = None,
    long_max: int | str | None = None,
    min_ratio: float | str | None = None,
) -> tuple[range, range, float]:
    """
    规范化 EMA 均线搜索参数，限制合理范围并处理非法值。

    :param short_min: 短均线最小周期，默认取 DEFAULT_SHORT_PERIODS 起点，限制 2 ~ 200
    :param short_max: 短均线最大周期，默认取 DEFAULT_SHORT_PERIODS 终点，限制 2 ~ 200
    :param long_min: 长均线最小周期，默认取 DEFAULT_LONG_PERIODS 起点，限制 2 ~ 500
    :param long_max: 长均线最大周期，默认取 DEFAULT_LONG_PERIODS 终点，限制 2 ~ 500
    :param min_ratio: 长短均线最小倍数，默认 1.5，限制 1.0 ~ 10.0
    :return: (短均线周期 range, 长均线周期 range, 长短最小倍数)
    """

    def _clamp_int(value, default, minimum, maximum):
        try:
            value = int(value)
        except (TypeError, ValueError):
            return default
        return min(max(value, minimum), maximum)

    short_min = _clamp_int(short_min, DEFAULT_SHORT_PERIODS.start, 2, 200)
    short_max = _clamp_int(short_max, DEFAULT_SHORT_PERIODS.stop - 1, 2, 200)
    if short_min > short_max:
        short_min, short_max = short_max, short_min

    long_min = _clamp_int(long_min, DEFAULT_LONG_PERIODS.start, 2, 500)
    long_max = _clamp_int(long_max, DEFAULT_LONG_PERIODS.stop - 1, 2, 500)
    if long_min > long_max:
        long_min, long_max = long_max, long_min

    if min_ratio is None:
        ratio = DEFAULT_MIN_LONG_SHORT_RATIO
    else:
        try:
            ratio = float(min_ratio)
        except (TypeError, ValueError):
            ratio = DEFAULT_MIN_LONG_SHORT_RATIO
        if not (1.0 <= ratio <= 10.0):
            ratio = DEFAULT_MIN_LONG_SHORT_RATIO

    return (
        range(short_min, short_max + 1),
        range(long_min, long_max + 1),
        ratio,
    )


def find_optimal_ema_params(
    market: str,
    code: str,
    klines: pd.DataFrame,
    frequency: str,
    cl_config: dict | None = None,
    short_periods: range | list[int] | None = None,
    long_periods: range | list[int] | None = None,
    tolerance: float = DEFAULT_TOLERANCE,
    breach_ratio: float = DEFAULT_BREACH_RATIO,
    min_long_short_ratio: float = DEFAULT_MIN_LONG_SHORT_RATIO,
) -> dict:
    """
    计算缠论数据并搜索最优的短、长 EMA 均线参数。

    :param market: 市场，例如 a
    :param code: 标的代码，例如 SH.000001
    :param klines: 原始K线数据，列需要包括 date open high low close volume
    :param frequency: K线周期，例如 d、30m
    :param cl_config: 缠论配置，不传则读取 WEB 端配置
    :param short_periods: 短均线候选周期，默认 15 ~ 40
    :param long_periods: 长均线候选周期，默认 30 ~ 200
    :param tolerance: 端点与 EMA 的贴近容差（占端点价的比例），默认 0.02（2%）
    :param breach_ratio: 允许均线落在端点错误一侧的比例（占 tolerance），默认 0.25
    :param min_long_short_ratio: 长均线周期至少是短均线的倍数，默认 1.5
    :return: 长短均线参数，例如 {"short": 30, "long": 100}
    """
    if cl_config is None:
        cl_config = query_cl_chart_config(market, code)
    cd = web_batch_get_cl_datas(market, code, {frequency: klines}, cl_config)[0]
    return analyze_ema_support_resistance(
        cd=cd,
        short_periods=short_periods,
        long_periods=long_periods,
        tolerance=tolerance,
        breach_ratio=breach_ratio,
        min_long_short_ratio=min_long_short_ratio,
    )


def analyze_ema_support_resistance(
    cd: ICL,
    short_periods: range | list[int] | None = None,
    long_periods: range | list[int] | None = None,
    tolerance: float = DEFAULT_TOLERANCE,
    breach_ratio: float = DEFAULT_BREACH_RATIO,
    min_long_short_ratio: float = DEFAULT_MIN_LONG_SHORT_RATIO,
) -> dict:
    """
    在已计算好的缠论数据上，搜索最优的短、长 EMA 均线参数。

    短均线用笔端点评分，长均线用线段端点评分；低分型看支撑，高分型看压力。

    :param cd: 缠论数据对象（ICL）
    :param short_periods: 短均线候选周期
    :param long_periods: 长均线候选周期
    :param tolerance: 端点与 EMA 的贴近容差（占端点价的比例）
    :param breach_ratio: 允许均线落在端点错误一侧的比例（占 tolerance）
    :param min_long_short_ratio: 长均线周期至少是短均线的倍数
    :return: 长短均线参数，例如 {"short": 30, "long": 100}
    """
    if not 0 < tolerance < 1:
        raise ValueError(f"tolerance 必须位于 (0, 1) 区间，当前值: {tolerance}")
    if breach_ratio < 0:
        raise ValueError(f"breach_ratio 不能小于 0，当前值: {breach_ratio}")
    if min_long_short_ratio < 1:
        raise ValueError(
            f"min_long_short_ratio 不能小于 1，当前值: {min_long_short_ratio}"
        )

    src_klines = cd.get_src_klines()
    if len(src_klines) < 2:
        raise ValueError("原始K线数量不足，无法计算 EMA")

    closes = np.array([k.c for k in src_klines], dtype=float)
    bi_points = _collect_endpoint_points(cd.get_bis(), src_klines)
    xd_points = _collect_endpoint_points(cd.get_xds(), src_klines)
    if not bi_points["ding"] and not bi_points["di"]:
        raise ValueError("没有可用的已完成笔端点，无法进行参数搜索")
    if not xd_points["ding"] and not xd_points["di"]:
        raise ValueError("没有可用的已完成线段端点，无法进行参数搜索")

    short_periods = _normalize_periods(
        short_periods, DEFAULT_SHORT_PERIODS, "short_periods"
    )
    long_periods = _normalize_periods(
        long_periods, DEFAULT_LONG_PERIODS, "long_periods"
    )
    periods = sorted(set(short_periods) | set(long_periods))

    breach = tolerance * breach_ratio
    short_scores: dict[int, float] = {}
    long_scores: dict[int, float] = {}
    for period in periods:
        ema_values = _ema(closes, period)
        bi_top = _group_score(
            ema_values, bi_points["ding"], "resistance", tolerance, breach
        )
        bi_bottom = _group_score(
            ema_values, bi_points["di"], "support", tolerance, breach
        )
        xd_top = _group_score(
            ema_values, xd_points["ding"], "resistance", tolerance, breach
        )
        xd_bottom = _group_score(
            ema_values, xd_points["di"], "support", tolerance, breach
        )
        short_score = _mean_group_score(bi_top, bi_bottom)
        long_score = _mean_group_score(xd_top, xd_bottom)
        if short_score is not None:
            short_scores[period] = short_score
        if long_score is not None:
            long_scores[period] = long_score

    best = None
    for short_period in short_periods:
        if short_period not in short_scores:
            continue
        for long_period in long_periods:
            if long_period not in long_scores:
                continue
            if long_period < short_period * min_long_short_ratio:
                continue
            score = short_scores[short_period] * 0.5 + long_scores[long_period] * 0.5
            if best is None or score > best[0]:
                best = (score, short_period, long_period)
    if best is None:
        raise ValueError(
            "没有满足 long >= short * min_long_short_ratio 的参数对，"
            "请扩大 short_periods / long_periods 范围或降低 min_long_short_ratio"
        )

    return {"short": best[1], "long": best[2]}


def _normalize_periods(
    periods: range | list[int] | None, default: range, name: str
) -> list[int]:
    if periods is None:
        periods = default
    normalized = sorted({int(_p) for _p in periods})
    if not normalized:
        raise ValueError(f"{name} 不能为空")
    if normalized[0] < 2:
        raise ValueError(f"{name} 中的周期必须 >= 2，当前最小值: {normalized[0]}")
    return normalized


def _ema(closes: np.ndarray, period: int) -> np.ndarray:
    """
    计算 EMA。

    优先使用 TA-Lib：C 实现，速度约为 pandas 的 8~10 倍；采用标准 SMA 种子，
    前 period-1 个值为 NaN，未预热完成的端点在评分时会被忽略。
    未安装 TA-Lib 时回退到 pandas ewm(adjust=False)（首值种子，与前端 Pine EMA 一致）。
    """
    if talib is not None:
        return talib.EMA(closes, timeperiod=period)
    return pd.Series(closes).ewm(span=period, adjust=False).mean().to_numpy()


def _collect_endpoint_points(
    lines: list[LINE], src_klines: list[Kline]
) -> dict[str, list[tuple[int, float]]]:
    """
    收集已完成笔 / 线段的端点，按分型类型分组并以K线索引去重。

    返回：{"ding": [(k线索引, 高点), ...], "di": [(k线索引, 低点), ...]}
    """
    points: dict[str, list[tuple[int, float]]] = {"ding": [], "di": []}
    seen: set[tuple[str, int]] = set()
    for line in lines:
        if not line.is_done():
            continue
        for fx in (line.start, line.end):
            key = (fx.type, fx.k.k_index)
            if key in seen:
                continue
            seen.add(key)
            kline = _fx_extreme_kline(fx, src_klines)
            if fx.type == "ding":
                points["ding"].append((kline.index, kline.h))
            else:
                points["di"].append((kline.index, kline.l))
    return points


def _fx_extreme_kline(fx, src_klines: list[Kline]) -> Kline:
    """
    获取分型极值所在的原始K线（顶分型取最高、底分型取最低）
    """
    if fx.k.klines:
        if fx.type == "ding":
            return max(fx.k.klines, key=lambda _k: _k.h)
        return min(fx.k.klines, key=lambda _k: _k.l)
    return src_klines[fx.k.k_index]


def _group_score(
    ema_values: np.ndarray,
    points: list[tuple[int, float]],
    side: str,
    tolerance: float,
    breach: float,
) -> dict | None:
    """
    计算均线在一组端点上的贴合得分

    side = support 时，均线在低点下方为正确方向；
    side = resistance 时，均线在高点上方为正确方向。
    """
    if not points:
        return None
    idxs = np.fromiter((_p[0] for _p in points), dtype=int, count=len(points))
    prices = np.fromiter((_p[1] for _p in points), dtype=float, count=len(points))
    ema_vals = ema_values[idxs]
    if side == "support":
        gaps = (prices - ema_vals) / prices
    else:
        gaps = (ema_vals - prices) / prices
    # TA-Lib 的 EMA 前 period-1 个值为 NaN，未预热完成的端点不参与评分
    scored = ~np.isnan(gaps)
    if not scored.any():
        return None
    gaps = gaps[scored]
    valid = (gaps >= -breach) & (gaps <= tolerance)
    quality = np.where(valid, 1.0 - np.abs(gaps) / tolerance, 0.0)
    return {
        "score": float(quality.mean()),
        "hits": int(valid.sum()),
        "total": len(points),
    }


def _mean_group_score(*groups: dict | None) -> float | None:
    scores = [_group["score"] for _group in groups if _group is not None]
    if not scores:
        return None
    return float(np.mean(scores))
