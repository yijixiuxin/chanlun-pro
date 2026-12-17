import numpy as np
import talib


def cal_cmcm(src_klines) -> tuple[np.ndarray, np.ndarray]:
    highs = np.array([_k.h for _k in src_klines], dtype=float)
    lows = np.array([_k.l for _k in src_klines], dtype=float)
    closes = np.array([_k.c for _k in src_klines], dtype=float)

    hhv_h_8 = talib.MAX(highs, timeperiod=8)
    llv_l_8 = talib.MIN(lows, timeperiod=8)
    price_range = hhv_h_8 - llv_l_8
    wl = np.divide(
        hhv_h_8 - closes,
        price_range,
        out=np.full(len(closes), np.nan),
        where=price_range != 0,
    ) * 100 - 70
    mwl = talib.EMA(wl, timeperiod=15)

    rsv = np.divide(
        closes - llv_l_8,
        price_range,
        out=np.full(len(closes), np.nan),
        where=price_range != 0,
    ) * 100
    k = talib.EMA(rsv, timeperiod=5)
    d = talib.EMA(k, timeperiod=5)
    a = (d - mwl) / 2

    ma_c_6 = talib.SMA(closes, timeperiod=6)
    gl = np.divide(
        (closes - ma_c_6) * 200,
        ma_c_6,
        out=np.full(len(closes), np.nan),
        where=ma_c_6 != 0,
    ) + 20
    return a, gl
