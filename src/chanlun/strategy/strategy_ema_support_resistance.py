import numpy as np
import pandas as pd

from chanlun import cl
from chanlun.backtesting.base import POSITION, MarketDatas, Operation, Strategy
from chanlun.tools.ema_optimizer import _ema, analyze_ema_support_resistance


class StrategyEmaSupportResistance(Strategy):
    """
    动态 EMA 支撑与缠论笔买卖点组合策略，只做多。

    开仓：熊市和震荡市做一买，牛市做二买；下跌笔停顿且重新站上短或长 EMA。
    平仓：开仓笔低点止损、快速上涨后跌破 MA5、连续涨停后跌破最后涨停价，
    或开仓后的向上笔完成并停顿。
    """

    def __init__(
        self,
        optimize_window: int = 750,
        optimize_interval: int = 60,
        index_code: str = "SH.000001",
    ):
        super().__init__()
        self.optimize_window = optimize_window
        self.optimize_interval = optimize_interval
        self.index_code = index_code
        self._states: dict[str, dict] = {}

    @staticmethod
    def _get_market_context(index_klines: pd.DataFrame) -> dict | None:
        if len(index_klines) < 200:
            return None
        closes = index_klines["close"].to_numpy(dtype=float)
        close = float(closes[-1])
        ma20 = float(closes[-20:].mean())
        ma60 = float(closes[-60:].mean())
        ma200 = float(closes[-200:].mean())
        if close > ma200 and ma20 > ma60:
            regime = "bull"
        elif close < ma200 and ma20 < ma60:
            regime = "bear"
        else:
            regime = "mixed"
        return {
            "market_regime": regime,
            "index_close": close,
            "index_ma20": ma20,
            "index_ma60": ma60,
            "index_ma200": ma200,
        }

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
            state["params"] = analyze_ema_support_resistance(window_cd)
        except ValueError:
            state["params"] = None
        return state

    @staticmethod
    def _matched_emas(bi, close: float, ema_values: dict[str, float]) -> list[dict]:
        matched = []
        for ema_type, ema_value in ema_values.items():
            if not np.isfinite(ema_value):
                continue
            if bi.type == "down" and bi.low < ema_value < close:
                matched.append(
                    {"type": ema_type, "value": ema_value, "signal_type": "support"}
                )
        return matched

    def open(
        self, code: str, market_data: MarketDatas, poss: list[POSITION]
    ) -> list[Operation]:
        cd = market_data.get_cl_data(code, market_data.frequencys[0])
        src_klines = cd.get_src_klines()
        if len(src_klines) < 2 or len(cd.get_bis()) == 0:
            return []

        bi = cd.get_bis()[-1]
        if bi.type != "down" or not bi.mmd_exists(["1buy", "2buy"], "|"):
            return []
        if not self.bi_td(bi, cd):
            return []

        index_klines = market_data.klines(self.index_code, market_data.frequencys[0])
        market_context = self._get_market_context(index_klines)
        if market_context is None:
            return []
        expected_mmd = "2buy" if market_context["market_regime"] == "bull" else "1buy"
        if not bi.mmd_exists([expected_mmd], "|"):
            return []

        klines = market_data.klines(code, market_data.frequencys[0])
        bar_index = len(src_klines) - 1
        state = self._optimize(code, cd, klines, bar_index)
        if state.get("params") is None:
            return []

        closes = np.array([_k.c for _k in src_klines], dtype=float)
        close = closes[-1]
        ema_values = {
            ema_type: float(_ema(closes, period)[-1])
            for ema_type, period in state["params"].items()
        }
        matched = self._matched_emas(bi, close, ema_values)
        if not matched:
            return []

        ema_role = "+".join(_m["type"] for _m in matched)
        loss_price = bi.low
        matched_msg = "，".join(
            f"{_m['type']} EMA{state['params'][_m['type']]}={_m['value']:.2f}"
            for _m in matched
        )
        opts = []
        for mmd in [expected_mmd]:
            opts.append(
                Operation(
                    code=code,
                    opt="buy",
                    mmd=mmd,
                    loss_price=loss_price,
                    key=f"{bi.index}:{bi.end.k.date}",
                    msg=(
                        f"{bi.type} 笔 {mmd} 停顿，{matched_msg} 形成支撑，"
                        f"最新价 {close:.2f}"
                    ),
                    info={
                        "side": "long",
                        "signal_type": "support",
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
                        **market_context,
                        "rapid_active": False,
                        "limit_up_count": 0,
                        "limit_up_active": False,
                        "last_limit_up_price": None,
                    },
                )
            )
        return opts

    def close(
        self, code: str, mmd: str, pos: POSITION, market_data: MarketDatas
    ) -> Operation | None:
        if pos.balance == 0:
            return None

        cd = market_data.get_cl_data(code, market_data.frequencys[0])
        if len(cd.get_bis()) == 0:
            return None
        src_klines = cd.get_src_klines()
        last_k = src_klines[-1]
        if last_k.l <= pos.loss_price:
            pos.info["exit_type"] = "开仓笔低点止损"
            return Operation(
                code=code,
                opt="sell",
                mmd=mmd,
                loss_price=pos.loss_price,
                msg=f"触及开仓笔低点 {pos.loss_price:.2f} 止损",
                close_uid="clear",
            )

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
                return Operation(
                    code=code,
                    opt="sell",
                    mmd=mmd,
                    msg=f"5 日涨幅曾达到 15%，当前跌破 MA5 {ma5:.2f}，平仓",
                    close_uid="clear",
                )

        last_limit_up_price = pos.info.get("last_limit_up_price")
        if (
            pos.info.get("limit_up_active")
            and last_limit_up_price is not None
            and last_k.c < last_limit_up_price
        ):
            pos.info["exit_type"] = "连续涨停后跌破最后涨停价"
            return Operation(
                code=code,
                opt="sell",
                mmd=mmd,
                msg=f"连续涨停后跌破最后涨停价 {last_limit_up_price:.2f}，平仓",
                close_uid="clear",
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
                pos.info["exit_bar"] = len(cd.get_src_klines()) - 1
                return Operation(
                    code=code,
                    opt="sell",
                    mmd=mmd,
                    msg="下一向上笔完成并停顿，平仓",
                    close_uid="clear",
                )
        return None

    def clear(self):
        self._states = {}
