import numpy as np
import talib

from chanlun.backtesting.base import POSITION, MarketDatas, Operation
from chanlun.strategy.strategy_ema_support_resistance import (
    StrategyEmaSupportResistance,
)
from chanlun.tools.ema_optimizer import _ema


class StrategyEmaSupportResistance3Buy(StrategyEmaSupportResistance):
    """
    只做三类买点：非熊市、ATR(14) 占价格 3%～5%、RSI(14) 不低于 60。
    连续两次涨停后跌破最后涨停价退出，原反向笔停顿退出作为兜底。
    """

    def open(
        self, code: str, market_data: MarketDatas, poss: list[POSITION]
    ) -> list[Operation]:
        cd = market_data.get_cl_data(code, market_data.frequencys[0])
        src_klines = cd.get_src_klines()
        if len(src_klines) < 2 or len(cd.get_bis()) == 0:
            return []

        bi = cd.get_bis()[-1]
        if bi.type != "down" or not bi.mmd_exists(["3buy"], "|"):
            return []
        if not self.bi_td(bi, cd):
            return []

        index_klines = market_data.klines(self.index_code, market_data.frequencys[0])
        market_context = self._get_market_context(index_klines)
        if market_context is None or market_context["market_regime"] == "bear":
            return []

        closes = np.array([_k.c for _k in src_klines], dtype=float)
        highs = np.array([_k.h for _k in src_klines], dtype=float)
        lows = np.array([_k.l for _k in src_klines], dtype=float)
        rsi14 = float(talib.RSI(closes, timeperiod=14)[-1])
        atr14 = float(talib.ATR(highs, lows, closes, timeperiod=14)[-1])
        atr_pct = atr14 / closes[-1]
        if not np.isfinite(rsi14) or not np.isfinite(atr_pct):
            return []
        if rsi14 < 60 or not 0.03 <= atr_pct < 0.05:
            return []

        klines = market_data.klines(code, market_data.frequencys[0])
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
        return [
            Operation(
                code=code,
                opt="buy",
                mmd="3buy",
                loss_price=bi.low,
                key=f"{bi.index}:{bi.end.k.date}",
                msg=(
                    f"{market_context['market_regime']} 市场，RSI14={rsi14:.2f}，"
                    f"ATR%={atr_pct:.2%}，3buy 停顿，{matched_msg} 形成支撑"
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
                    "rsi14": rsi14,
                    "atr14": atr14,
                    "atr_pct": atr_pct,
                    "limit_up_count": 0,
                    "limit_up_active": False,
                    "last_limit_up_price": None,
                },
            )
        ]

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
                pos.info["exit_bar"] = len(src_klines) - 1
                return Operation(
                    code=code,
                    opt="sell",
                    mmd=mmd,
                    msg="下一向上笔完成并停顿，平仓",
                    close_uid="clear",
                )
        return None
