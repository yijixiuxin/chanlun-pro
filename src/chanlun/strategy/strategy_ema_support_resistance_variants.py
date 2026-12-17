import numpy as np
import pandas as pd
import talib

from chanlun import cl
from chanlun.backtesting.base import POSITION, MarketDatas, Operation
from chanlun.strategy.strategy_ema_support_resistance import (
    StrategyEmaSupportResistance,
)
from chanlun.tools.ema_optimizer import _ema, analyze_ema_support_resistance
from chanlun.tools.klines_tool import klines_to_heikin_ashi_klines


EMA_PROFILES = {
    "original": {
        "short_periods": range(15, 41),
        "long_periods": range(30, 201),
        "min_long_short_ratio": 1.5,
    },
    "ema20_50": {
        "short_periods": range(20, 50),
        "long_periods": range(50, 201),
        "min_long_short_ratio": 2.0,
    },
}


class StrategyEmaSupportResistanceVariants(StrategyEmaSupportResistance):
    """
    开仓位置与止损位置研究策略，只做多。
    filter_mode：none 为全部买点，optimized 为当前 1/2/3 买过滤规则。
    entry_mode：pause 为笔停顿，done_ha_red 为笔完成且平均 K 线转红。
    clear 使用笔低点止损，kline_low close_uid 记录买入 K 线低点止损。
    """

    def __init__(
        self, filter_mode: str, entry_mode: str, ema_profile: str = "original", **kwargs
    ):
        super().__init__(**kwargs)
        if filter_mode not in ["none", "optimized"]:
            raise ValueError(f"未知 filter_mode: {filter_mode}")
        if entry_mode not in ["pause", "done_ha_red"]:
            raise ValueError(f"未知 entry_mode: {entry_mode}")
        if ema_profile not in EMA_PROFILES:
            raise ValueError(f"未知 ema_profile: {ema_profile}")
        self.filter_mode = filter_mode
        self.entry_mode = entry_mode
        self.ema_profile = ema_profile

    def _optimize(
        self, code: str, cd, klines: pd.DataFrame, bar_index: int
    ) -> dict:
        state = self._states.setdefault(code, {})
        if (
            state.get("params") is not None
            and bar_index - state["optimized_bar"] < self.optimize_interval
        ):
            return state

        state["optimized_bar"] = bar_index
        window = klines.iloc[max(0, len(klines) - self.optimize_window) :].copy()
        try:
            window_cd = cl.CL(
                code, cd.get_frequency(), cd.get_config()
            ).process_klines(window)
            state["params"] = analyze_ema_support_resistance(
                window_cd, **EMA_PROFILES[self.ema_profile]
            )
        except ValueError:
            state["params"] = None
        return state

    def _entry_mmds(
        self, bi, market_context: dict | None, closes, highs, lows
    ) -> tuple[list[str], float, float]:
        if self.filter_mode == "none":
            all_mmds = ["1buy", "2buy", "l2buy", "3buy", "l3buy"]
            return [
                mmd for mmd in all_mmds if bi.mmd_exists([mmd], "|")
            ], np.nan, np.nan

        regime = market_context["market_regime"]
        mmds = []
        expected_mmd = "2buy" if regime == "bull" else "1buy"
        if bi.mmd_exists([expected_mmd], "|"):
            mmds.append(expected_mmd)

        rsi14 = np.nan
        atr_pct = np.nan
        if regime != "bear" and bi.mmd_exists(["3buy"], "|"):
            rsi14 = float(talib.RSI(closes, timeperiod=14)[-1])
            atr14 = float(talib.ATR(highs, lows, closes, timeperiod=14)[-1])
            atr_pct = atr14 / closes[-1]
            if np.isfinite(rsi14) and np.isfinite(atr_pct) and rsi14 >= 60 and 0.03 <= atr_pct < 0.05:
                mmds.append("3buy")
        return mmds, rsi14, atr_pct

    def open(
        self, code: str, market_data: MarketDatas, poss: list[POSITION]
    ) -> list[Operation]:
        cd = market_data.get_cl_data(code, market_data.frequencys[0])
        src_klines = cd.get_src_klines()
        if len(src_klines) < 2 or len(cd.get_bis()) == 0:
            return []

        bi = cd.get_bis()[-1]
        if bi.type != "down":
            return []
        klines = market_data.klines(code, market_data.frequencys[0])
        if self.entry_mode == "pause":
            if not self.bi_td(bi, cd):
                return []
        else:
            if not bi.is_done():
                return []
            ha_klines = klines_to_heikin_ashi_klines(klines)
            if ha_klines.iloc[-1]["close"] <= ha_klines.iloc[-1]["open"]:
                return []

        market_context = None
        if self.filter_mode == "optimized":
            index_klines = market_data.klines(
                self.index_code, market_data.frequencys[0]
            )
            market_context = self._get_market_context(index_klines)
            if market_context is None:
                return []

        closes = np.array([_k.c for _k in src_klines], dtype=float)
        highs = np.array([_k.h for _k in src_klines], dtype=float)
        lows = np.array([_k.l for _k in src_klines], dtype=float)
        mmds, rsi14, atr_pct = self._entry_mmds(
            bi, market_context, closes, highs, lows
        )
        if not mmds:
            return []

        bar_index = len(src_klines) - 1
        state = self._optimize(code, cd, klines, bar_index)
        if state.get("params") is None:
            return []
        close = closes[-1]
        ema_values = {
            ema_type: float(_ema(closes, period)[-1])
            for ema_type, period in state["params"].items()
        }
        matched = self._matched_emas(bi, close, ema_values)
        if not matched:
            return []

        ema_role = "+".join(_m["type"] for _m in matched)
        matched_msg = "，".join(
            f"{_m['type']} EMA{state['params'][_m['type']]}={_m['value']:.2f}"
            for _m in matched
        )
        opts = []
        for mmd in mmds:
            info = {
                "side": "long",
                "signal_type": "support",
                "filter_mode": self.filter_mode,
                "entry_mode": self.entry_mode,
                "ema_profile": self.ema_profile,
                "ema_role": ema_role,
                "ema_params": dict(state["params"]),
                "ema_values": ema_values,
                "ema_matched": matched,
                "optimized_bar": state["optimized_bar"],
                "open_bar": bar_index,
                "open_price": close,
                "open_bi_index": bi.index,
                "bi_end_date": bi.end.k.date,
                "bi_low": bi.low,
                "bi_high": bi.high,
                "stop_bi_low": bi.low,
                "stop_kline_low": src_klines[-1].l,
                "rsi14": rsi14,
                "atr_pct": atr_pct,
                "rapid_active": False,
                "limit_up_count": 0,
                "limit_up_active": False,
                "last_limit_up_price": None,
            }
            if market_context is not None:
                info.update(market_context)
            opts.append(
                Operation(
                    code=code,
                    opt="buy",
                    mmd=mmd,
                    loss_price=bi.low,
                    key=f"{self.entry_mode}:{bi.index}:{bi.end.k.date}",
                    msg=f"{self.entry_mode} 入场，{mmd}，{matched_msg} 形成支撑",
                    info=info,
                )
            )
        return opts

    @staticmethod
    def _market_exit_operations(
        code: str, mmd: str, msg: str, exit_type: str
    ) -> list[Operation]:
        return [
            Operation(
                code=code,
                opt="sell",
                mmd=mmd,
                msg=msg,
                close_uid="kline_low",
            ),
            Operation(
                code=code,
                opt="sell",
                mmd=mmd,
                msg=msg,
                close_uid="clear",
            ),
        ]

    def close(
        self, code: str, mmd: str, pos: POSITION, market_data: MarketDatas
    ) -> list[Operation]:
        if pos.balance == 0:
            return []

        cd = market_data.get_cl_data(code, market_data.frequencys[0])
        if len(cd.get_bis()) == 0:
            return []
        src_klines = cd.get_src_klines()
        last_k = src_klines[-1]
        stop_operations = []
        for close_uid, stop_key in [("kline_low", "stop_kline_low"), ("clear", "stop_bi_low")]:
            stop_price = pos.info[stop_key]
            if last_k.l <= stop_price:
                stop_operations.append(
                    Operation(
                        code=code,
                        opt="sell",
                        mmd=mmd,
                        loss_price=stop_price,
                        msg=f"触及{stop_key} {stop_price:.2f} 止损",
                        close_uid=close_uid,
                    )
                )
        if stop_operations:
            return stop_operations

        if self.filter_mode == "optimized":
            previous_close = src_klines[-2].c
            daily_return = last_k.c / previous_close - 1
            limit_threshold = 0.195 if code.startswith("SZ.30") else 0.095
            is_limit_up = daily_return >= limit_threshold and last_k.c >= last_k.h * 0.999
            pos.info["limit_up_count"] = (
                pos.info.get("limit_up_count", 0) + 1 if is_limit_up else 0
            )
            if is_limit_up:
                pos.info["last_limit_up_price"] = last_k.c
            if pos.info["limit_up_count"] >= 2:
                pos.info["limit_up_active"] = True

            if mmd in ["1buy", "2buy"]:
                current_bar = len(src_klines) - 1
                if (
                    current_bar - pos.info.get("open_bar", 0) >= 5
                    and last_k.c / src_klines[-6].c - 1 >= 0.15
                ):
                    pos.info["rapid_active"] = True
                if pos.info.get("rapid_active") and len(src_klines) >= 5:
                    ma5 = sum(_k.c for _k in src_klines[-5:]) / 5
                    if last_k.c < ma5:
                        pos.info["exit_type"] = "快速上涨后跌破MA5"
                        return self._market_exit_operations(
                            code,
                            mmd,
                            f"快速上涨后跌破 MA5 {ma5:.2f}，平仓",
                            "快速上涨后跌破MA5",
                        )

            last_limit_up_price = pos.info.get("last_limit_up_price")
            if (
                pos.info.get("limit_up_active")
                and last_limit_up_price is not None
                and last_k.c < last_limit_up_price
            ):
                pos.info["exit_type"] = "连续涨停后跌破最后涨停价"
                return self._market_exit_operations(
                    code,
                    mmd,
                    f"连续涨停后跌破最后涨停价 {last_limit_up_price:.2f}，平仓",
                    "连续涨停后跌破最后涨停价",
                )

        open_bi_index = pos.info["open_bi_index"]
        for bi in reversed(cd.get_bis()):
            if bi.index <= open_bi_index:
                break
            if bi.type != "up" or not bi.is_done():
                continue
            if self.bi_td(bi, cd):
                pos.info["exit_type"] = "反向笔停顿"
                pos.info["exit_bi_index"] = bi.index
                pos.info["exit_bar"] = len(src_klines) - 1
                return self._market_exit_operations(
                    code, mmd, "下一向上笔完成并停顿，平仓", "反向笔停顿"
                )
        return []
