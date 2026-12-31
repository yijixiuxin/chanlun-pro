import copy
import datetime
import traceback
import warnings
from contextlib import nullcontext

import pandas as pd
import pytz
from easy_tdx import MacClient
from easy_tdx.client import TdxClient
from easy_tdx.exceptions import TdxCommandError, TdxConnectionError, TdxDecodeError
from easy_tdx.mac.enums import Category
from tenacity import retry, retry_if_result, stop_after_attempt, wait_random

from chanlun import fun
from chanlun.base import Market
from chanlun.config import get_data_path
from chanlun.db import db
from chanlun.exchange.exchange import Exchange, Tick, convert_stock_kline_frequency
from chanlun.exchange.stocks_bkgn import StocksBKGN
from chanlun.exchange.tdx_a_codes import tdx_codes_by_error
from chanlun.file_db import FileCacheDB
from chanlun.tools import tdx_best_ip as best_ip
from chanlun.tools.easy_tdx_client import QUOTE_FIELDS


@fun.singleton
class ExchangeTDX(Exchange):
    """
    通达信行情接口
    """

    g_all_stocks = []

    # 对外代码与 easy_tdx 请求代码的对照修正表
    tdx_code_maps = {"SH.000001": "SH.999999"}
    tdx_display_code_maps = {tdx: display for display, tdx in tdx_code_maps.items()}

    def __init__(self):
        # super().__init__()

        try:
            # 选择最优的服务器，并保存到 cache 中
            self.connect_info = db.cache_get("easy_tdx_connect_ip")
            # self.connect_info = None  # 手动重新选择最优服务器
            # self.connect_info = {"ip": "180.153.18.170", "port": 7709}  # 手动指定服务器
            if self.connect_info is None:
                self.connect_info = self.reset_tdx_ip()
            else:
                self._connect_clients()
            # print(f"最优服务器：{self.connect_info}")
        except Exception:  # noqa: BLE001
            print(traceback.format_exc())
            print("通达信 沪深行情接口初始化失败，沪深行情不可用")

        # 板块概念信息
        self.stock_bkgn = StocksBKGN()

        # 文件缓存
        self.fdb = FileCacheDB()

        # 设置时区
        self.tz = pytz.timezone("Asia/Shanghai")

    def reset_tdx_ip(self):
        """
        重新选择tdx最优ip，并返回
        """
        connect_info = best_ip.select_best_ip("stock")
        connect_info = {"ip": connect_info["ip"], "port": int(connect_info["port"])}
        db.cache_set("easy_tdx_connect_ip", connect_info)
        self.connect_info = connect_info
        self._connect_clients()
        return connect_info

    def _connect_clients(self):
        for client_name in ("mac_client", "tdx_client"):
            client = getattr(self, client_name, None)
            if client is not None:
                client.close()
        self.mac_client = MacClient(
            self.connect_info["ip"],
            self.connect_info["port"],
            heartbeat_interval=0,
        )
        self.tdx_client = TdxClient(
            self.connect_info["ip"],
            self.connect_info["port"],
            heartbeat_interval=0,
        )
        self.mac_client.connect()
        self.tdx_client.connect()

    def default_code(self):
        return "SH.000001"

    def support_frequencys(self):
        return {
            "y": "Y",
            "m": "M",
            "w": "W",
            "d": "D",
            "60m": "60m",
            "30m": "30m",
            "15m": "15m",
            "5m": "5m",
            "1m": "1m",
        }

    def all_stocks(self):
        """
        使用 通达信的方式获取所有股票代码
        """
        if len(self.g_all_stocks) > 0:
            return self.g_all_stocks

        __all_stocks = []
        __codes = []
        try:
            categories = (
                Category.A,
                Category.ETF,
                Category.LOF,
                Category.ZS,
                Category.BOARD_ALL,
            )
            for category in categories:
                stocks = self.mac_client.get_stock_quotes_list(category, count=10000)
                for stock in stocks.to_dict("records"):
                    market = int(stock["market"])
                    code = stock["code"]
                    sse = {0: "SZ", 1: "SH", 2: "BJ"}[market]
                    if market == 2:
                        _type = "index_cn" if code.startswith("899") else "stock_cn"
                    else:
                        _type = self.for_sz(code) if market == 0 else self.for_sh(code)
                    if _type in ["bond_cn", "undefined", "stockB_cn"]:
                        continue
                    code = f"{sse}.{code}"
                    # 通达信返回的上证指数代码为 999999，对外统一使用 000001
                    code = self.tdx_display_code_maps.get(code, code)
                    if code in __codes:
                        continue
                    __codes.append(code)
                    __all_stocks.append(
                        {
                            "code": code,
                            "name": stock["name"],
                            "type": _type,
                            "precision": 100 if _type == "stock_cn" else 1000,
                        }
                    )
        except TdxConnectionError:
            print("连接失败，重新选择最优服务器")
            self.reset_tdx_ip()
            return self.all_stocks()

        # 错误的代码过滤
        __all_stocks = [
            _s for _s in __all_stocks if _s["code"] not in tdx_codes_by_error
        ]

        self.g_all_stocks = __all_stocks
        # print(f"股票共获取数量：{len(self.g_all_stocks)}")
        return self.g_all_stocks

    def to_tdx_code(self, code):
        """
        转换为 tdx 对应的代码
        """
        # 统一使用对外代码（如 SH.000001）查询股票类型
        code = self.tdx_display_code_maps.get(code, code)

        market = code[:3]
        if market == "SH.":
            market = 1
        elif market == "SZ.":
            market = 0
        elif market == "BJ.":
            market = 2
        else:
            market = None

        if market == 2 and code[-6:].startswith("899"):
            _type = "index_cn"
        else:
            all_stocks = self.all_stocks()
            stock = [_s for _s in all_stocks if _s["code"] == code]
            _type = stock[0]["type"] if stock else None

        # 转换为 easy_tdx 请求代码（上证指数为 SH.999999）
        code = self.tdx_code_maps.get(code, code)
        return market, code[-6:], _type

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_random(min=1, max=5),
        retry=retry_if_result(lambda _r: _r is None),
    )
    def klines(
        self,
        code: str,
        frequency: str,
        start_date: str = None,
        end_date: str = None,
        args=None,
    ) -> pd.DataFrame | None:
        """
        通达信，不支持按照时间查找
        """
        if args is None:
            args = {}
        if "fq" not in args:
            args["fq"] = "qfq"
        if "use_cache" not in args:
            args["use_cache"] = True
        if "pages" not in args:
            args["pages"] = 8
        else:
            args["pages"] = int(args["pages"])

        frequency_map = {
            "y": 11,
            "m": 6,
            "w": 4,
            "d": 4,
            "120m": 3,
            "60m": 3,
            "30m": 2,
            "15m": 1,
            "10m": 0,
            "5m": 0,
            "2m": 8,
            "1m": 8,
        }
        # 周线数据，使用日线复权后的数据进行合并，所以多请求点数据
        if frequency == "w":
            args["pages"] = 12

        market, tdx_code, _type = self.to_tdx_code(code)
        if market is None or _type is None:
            return None

        try:
            with nullcontext(self.mac_client) as client:

                def get_bars(start, count):
                    data = client.get_stock_kline(
                        market,
                        tdx_code,
                        frequency_map[frequency],
                        start,
                        count,
                    )
                    if "index" not in _type and not data.empty:
                        data.loc[:, "vol"] = data["vol"] / 100
                    return data

                ks: pd.DataFrame = self.fdb.get_tdx_klines(
                    Market.A.value, f"easy_tdx_v2_{code}", frequency
                )
                if ks is None or len(ks) == 0:
                    # 获取 8*700 = 5600 条数据
                    ks = pd.concat(
                        [
                            get_bars((i - 1) * 700, 700)
                            for i in range(1, args["pages"] + 1)
                        ],
                        axis=0,
                        sort=False,
                    )
                    if len(ks) == 0:
                        return pd.DataFrame([])
                    ks.loc[:, "date"] = pd.to_datetime(ks["datetime"])
                    ks.sort_values("date", inplace=True)
                else:
                    for i in range(1, args["pages"] + 1):
                        # print(f'{code} 使用缓存，更新获取第 {i} 页')
                        _ks = get_bars((i - 1) * 700, 700)
                        if len(_ks) == 0:
                            break
                        _ks.loc[:, "date"] = pd.to_datetime(_ks["datetime"])
                        _ks.sort_values("date", inplace=True)
                        new_start_dt = _ks.iloc[0]["date"]
                        old_end_dt = ks.iloc[-1]["date"]
                        ks = pd.concat([ks, _ks], ignore_index=True)
                        # 如果请求的第一个时间大于缓存的最后一个时间，退出
                        if old_end_dt >= new_start_dt:
                            break
            # TODO 如果是分钟数据，当天的数据会有问题，在 13:00，应该是 11:00
            if len(frequency) >= 2 and frequency.endswith("m"):
                # 将 13:00 修改为 11:30
                def dt_1300_to_1130(_d: datetime.datetime):
                    if _d.hour == 13 and _d.minute == 0:
                        return _d.replace(hour=11, minute=30)
                    return _d

                ks["date"] = ks["date"].apply(dt_1300_to_1130)

            # 删除重复数据
            ks = ks.drop_duplicates(["date"], keep="last").sort_values("date")

            self.fdb.save_tdx_klines(
                Market.A.value, f"easy_tdx_v2_{code}", frequency, ks
            )

            ks.loc[:, "code"] = code
            ks.loc[:, "volume"] = ks["vol"]

            # 转换时区
            ks["date"] = ks["date"].dt.tz_localize(self.tz)
            if frequency in ["d", "w", "m", "q", "y"]:
                # 将时间转换成 15:00:00
                ks["date"] = ks["date"].apply(lambda _d: _d.replace(hour=15, minute=0))

            if frequency == "m":  # 月设置为每月的一号
                ks["date"] = ks["date"].apply(lambda _d: _d.replace(day=1))
            if frequency == "y":  # 年设置为一月一号
                ks["date"] = ks["date"].apply(lambda _d: _d.replace(month=1, day=1))
            ks = ks.drop_duplicates(["date"], keep="last").sort_values("date")

            if args["fq"] in ["qfq", "hfq"]:
                ks = self.klines_fq(ks, self.xdxr(market, code, tdx_code), args["fq"])

            ks.reset_index(inplace=True)
            if frequency in ["w", "120m", "10m", "2m"]:
                ks = convert_stock_kline_frequency(ks, frequency)

            ks = ks[["code", "date", "open", "close", "high", "low", "volume"]]
            return ks
        except TdxConnectionError:
            print("连接失败，重新选择最优服务器")
            self.reset_tdx_ip()
        except (TdxDecodeError, TdxCommandError):
            print("函数调用失败")
            self.reset_tdx_ip()
        except Exception as e:  # noqa: BLE001
            print(f"获取行情异常 {code} Exception ：{e!s}")
            print(traceback.format_exc())
        finally:
            pass
            # print(f'请求行情用时：{time.time() - _s_time}')
        return None

    def stock_info(self, code: str) -> dict | None:
        """
        获取股票名称
        """
        all_stock = self.all_stocks()
        stock = [_s for _s in all_stock if _s["code"] == code]
        if not stock:
            return None
        return stock[0]

    def ticks(self, codes: list[str]) -> dict[str, Tick]:
        ticks = {}
        if len(codes) == 0:
            return ticks
        query_stocks = []
        for _c in codes:
            _m, _c, _t = self.to_tdx_code(_c)
            if _m is not None:
                query_stocks.append((_m, _c))
        with nullcontext(self.mac_client) as client:
            # 获取总数据量
            total_quotes = len(query_stocks)
            # 分批次获取数据
            batch_size = 80
            quotes = []
            error_codes = []
            for i in range(0, total_quotes, batch_size):
                batch_stocks = query_stocks[i : i + batch_size]
                try:
                    batch_quotes = client.get_stock_quotes(
                        batch_stocks, fields=QUOTE_FIELDS
                    )
                except Exception as e:  # noqa: BLE001
                    error_codes += batch_stocks
                    print(f"获取数据失败: {e}")
                    continue
                quotes.extend(batch_quotes.to_dict("records"))
            for _q in quotes:
                if _q["code"] == "999999":
                    _code = "SH.000001"
                else:
                    _code = [
                        _c
                        for _c in codes
                        if _c[-6:] == _q["code"]
                        and (
                            (_c[:2] == "SZ" and _q["market"] == 0)
                            or (_c[:2] == "SH" and _q["market"] == 1)
                            or (_c[:2] == "BJ" and _q["market"] == 2)
                        )
                    ]
                    if len(_code) == 0:
                        continue
                    _code = _code[0]
                ticks[_code] = Tick(
                    code=_code,
                    last=_q["close"],
                    buy1=_q["bid_price"],
                    sell1=_q["ask_price"],
                    low=_q["low"],
                    high=_q["high"],
                    volume=_q["vol"],
                    open=_q["open"],
                    rate=(
                        round(
                            (_q["close"] - _q["pre_close"]) / _q["pre_close"] * 100, 2
                        )
                        if _q["close"] != 0
                        else 0
                    ),
                )

        return ticks

    def now_trading(self):
        """
        返回当前是否是交易时间
        周一至周五，09:30-11:30 13:00-15:00
        """
        now_dt = datetime.datetime.now()
        if now_dt.weekday() in [5, 6]:  # 周六日不交易
            return False
        hour = now_dt.hour
        minute = now_dt.minute
        if hour == 9 and minute >= 30:
            return True
        if hour in [10, 13, 14]:
            return True
        return bool(hour == 11 and minute < 30)

    @staticmethod
    def for_sz(code):
        """深市代码分类
        Arguments:
            code {[type]} -- [description]
        Returns:
            [type] -- [description]
        """

        if str(code)[:2] in ["00", "30", "02"]:
            return "stock_cn"
        elif str(code)[:2] in ["39"]:
            return "index_cn"
        elif str(code)[:2] in ["15", "16"]:
            return "etf_cn"
        elif str(code)[:3] in [
            "101",
            "104",
            "105",
            "106",
            "107",
            "108",
            "109",
            "111",
            "112",
            "114",
            "115",
            "116",
            "117",
            "118",
            "119",
            "123",
            "127",
            "128",
            "131",
            "139",
        ]:
            # 10xxxx 国债现货
            # 11xxxx 债券
            # 12xxxx 可转换债券

            # 123
            # 127
            # 12xxxx 国债回购
            return "bond_cn"

        elif str(code)[:2] in ["20"]:
            return "stockB_cn"
        else:
            return "undefined"

    @staticmethod
    def for_sh(code):
        if str(code)[0] == "6":
            return "stock_cn"
        elif str(code)[:3] in ["000", "880", "999"]:
            return "index_cn"
        elif str(code)[:2] in ["51", "52", "53", "55", "56", "58"]:
            return "etf_cn"
        # 110×××120×××企业债券；
        # 129×××100×××可转换债券；
        # 113A股对应可转债 132
        elif str(code)[:3] in [
            "102",
            "110",
            "113",
            "120",
            "122",
            "124",
            "130",
            "132",
            "133",
            "134",
            "135",
            "136",
            "140",
            "141",
            "143",
            "144",
            "147",
            "148",
        ]:
            return "bond_cn"
        else:
            return "undefined"

    def stock_owner_plate(self, code: str):
        """
        使用已经保存好的板块概念信息
        """

        code_type = ""
        if "SH." in code:
            code_type = self.for_sh(code.split(".")[1])
        elif "SZ." in code:
            code_type = self.for_sz(code.split(".")[1])
        if code_type != "stock_cn":
            return {"HY": [], "GN": []}
        bkgn = self.stock_bkgn.get_code_bkgn(code.split(".")[1])
        hys = [{"code": n, "name": n} for n in bkgn["HY"]]
        gns = [{"code": n, "name": n} for n in bkgn["GN"]]
        return {"HY": hys, "GN": gns}

    def plate_stocks(self, code: str):
        """
        使用已经保存好的板块概念信息
        """
        stock_codes = self.stock_bkgn.get_codes_by_gn(code)
        stock_codes += self.stock_bkgn.get_codes_by_hy(code)

        stock_codes = self.stock_bkgn.ths_to_tdx_codes(stock_codes)

        stocks = []
        for _c in stock_codes:
            _stock = self.stock_info(_c)
            if _stock:
                stocks.append(_stock)
        return stocks

    def balance(self):
        raise Exception("交易所不支持")  # noqa: TRY002

    def positions(self, code: str = ""):
        raise Exception("交易所不支持")  # noqa: TRY002

    def order(self, code: str, o_type: str, amount: float, args=None):
        raise Exception("交易所不支持")  # noqa: TRY002

    def xdxr(self, market: int, project_code: str, code: str):
        """
        读取除权除息信息
        """
        xdxr_path = get_data_path() / "xdxr"
        if xdxr_path.is_dir() is False:
            xdxr_path.mkdir()
        xdxr_file = xdxr_path / f"new_xdxr_{market}_{project_code}.pkl"
        now_day = fun.datetime_to_str(datetime.datetime.now(), "%Y-%m-%d")
        need_update = False  # 判断是否需要更新
        if (
            xdxr_file.is_file() is False
            or fun.timeint_to_str(int(xdxr_file.stat().st_mtime), "%Y-%m-%d") != now_day
        ):
            need_update = True
        if need_update:
            with nullcontext(self.tdx_client) as client:
                data = client.get_xdxr_info(market, code)
            if len(data) > 0:
                data["date"] = pd.to_datetime(data["date"])
            try:
                data.to_pickle(str(xdxr_file))
            except OSError as e:
                # 缓存不可写时，使用本次获取到的除权数据继续计算
                print(f"写入除权除息缓存失败 {xdxr_file}：{e}")
        else:
            # print('直接读取缓存')
            data = pd.read_pickle(str(xdxr_file))

        return data

    def klines_fq(self, fq_klines: pd.DataFrame, xdxr_data, fq_type: str):
        """
        对行情进行复权处理
        """
        if len(xdxr_data) == 0:
            return fq_klines

        # 先处理扩缩股数据 (category==11)
        suogu_info = copy.deepcopy(xdxr_data.query("category==11"))
        if len(suogu_info) > 0:
            # 处理扩缩股数据，对日期之前的行情数据进行缩股处理
            suogu_info.loc[:, "idx_date"] = (
                suogu_info["date"].dt.tz_localize(self.tz).dt.tz_convert("UTC")
            )
            suogu_info.set_index("idx_date", inplace=True)

            fq_klines = fq_klines.assign(if_trade=1)
            fq_klines.loc[:, "idx_date"] = fq_klines["date"].dt.tz_convert("UTC")
            fq_klines.set_index("idx_date", inplace=True)

            # 对每个扩缩股事件，将日期之前的行情数据除以suogu值
            for idx, row in suogu_info.iterrows():
                if "suogu" in row and row["suogu"] > 0:
                    # 找到该日期之前的所有K线数据
                    before_data = fq_klines.loc[fq_klines.index < idx]
                    if len(before_data) > 0:
                        # 对价格数据进行缩股处理
                        for col in ["open", "high", "low", "close"]:
                            if col in before_data.columns:
                                fq_klines.loc[fq_klines.index < idx, col] = (
                                    fq_klines.loc[fq_klines.index < idx, col]
                                    / row["suogu"]
                                )
                        # 对成交量数据进行扩股处理（成交量应该乘以suogu）
                        if "volume" in before_data.columns:
                            fq_klines.loc[fq_klines.index < idx, "volume"] = (
                                fq_klines.loc[fq_klines.index < idx, "volume"]
                                * row["suogu"]
                            )
                        elif "vol" in before_data.columns:
                            fq_klines.loc[fq_klines.index < idx, "vol"] = (
                                fq_klines.loc[fq_klines.index < idx, "vol"]
                                * row["suogu"]
                            )

            # 重置索引，准备后续处理
            fq_klines = fq_klines.reset_index(drop=True)
            fq_klines = fq_klines.drop(columns=["idx_date"], errors="ignore")

        # 再处理除权除息数据 (category==1)
        info = copy.deepcopy(xdxr_data.query("category==1"))
        if len(info) == 0:
            return fq_klines
        info.loc[:, "idx_date"] = (
            info["date"].dt.tz_localize(self.tz).dt.tz_convert("UTC")
        )
        info.set_index("idx_date", inplace=True)

        # 如果之前没有处理扩缩股，需要重新设置索引
        if "idx_date" not in fq_klines.columns:
            fq_klines = fq_klines.assign(if_trade=1)
            fq_klines.loc[:, "idx_date"] = fq_klines["date"].dt.tz_convert("UTC")
            fq_klines.set_index("idx_date", inplace=True)

        if len(info) > 0:
            # 有除权数据
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", category=FutureWarning)
                data = pd.concat(
                    [
                        fq_klines,
                        info.loc[
                            fq_klines.index[0] : fq_klines.index[-1], ["category"]
                        ],
                    ],
                    axis=1,
                )
                data["if_trade"].fillna(value=0, inplace=True)
                data = data.fillna(method="ffill")
                data = pd.concat(
                    [
                        data,
                        info.loc[
                            fq_klines.index[0] : fq_klines.index[-1],
                            ["fenhong", "peigu", "peigujia", "songzhuangu"],
                        ],
                    ],
                    axis=1,
                )
        else:
            data = pd.concat(
                [
                    fq_klines,
                    info.loc[
                        :, ["category", "fenhong", "peigu", "peigujia", "songzhuangu"]
                    ],
                ],
                axis=1,
            )

        # 数据补全
        data = data.fillna(0)

        # 计算前日收盘，easy_tdx 返回的 fenhong/peigu/songzhuangu 均为每股口径
        data["preclose"] = (
            data["close"].shift(1)
            - data["fenhong"]
            + data["peigu"] * data["peigujia"]
        ) / (1 + data["peigu"] + data["songzhuangu"])

        # 前复权
        if fq_type == "qfq":
            data["adj"] = (
                (data["preclose"].shift(-1) / data["close"]).fillna(1)[::-1].cumprod()
            )
            # ohlc 数据进行复权计算
            for col in ["open", "high", "low", "close"]:
                data[col] = round(data[col] * data["adj"], 3)

        # 后复权
        if fq_type == "hfq":
            data["adj"] = (
                (data["close"] / data["preclose"].shift(-1))
                .cumprod()
                .shift(1)
                .fillna(1)
            )
            # ohlc 数据进行复权计算
            for col in ["open", "high", "low", "close"]:
                data[col] = round(data[col] * data["adj"], 3)

        # data['volume'] = data['volume'] / data['adj'] if 'volume' in data.columns else data['vol'] / data['adj']

        data = data.query("if_trade==1 and open != 0")

        return data[["code", "date", "open", "close", "high", "low", "volume"]]


if __name__ == "__main__":
    ex = ExchangeTDX()
    all_stocks = ex.all_stocks()
    print(len(all_stocks))
    for _s in all_stocks:
        if "SH.88" in _s["code"]:
            print(_s)

    # etf_codes = [_s["code"] for _s in all_stocks if _s["type"] == "etf_cn"]

    # klines = ex.klines("SZ.000001", "5m")
    # print(klines.head(5))
    # print(klines.tail(10))
    # print(len(klines))

    # print("use time : ", time.time() - s_time)
    # 207735
    #
    # klines = ex.klines("SH.000001", "1m")
    # print(klines.tail(20))

    # ticks = ex.ticks(["SH.000001"])
    # print(ticks)

    # stock = ex.stock_info("SH.512800")
    # print(stock)

    # error_codes = []
    # for _c in tqdm(etf_codes):
    #     try:
    #         ticks = ex.ticks([_c])
    #         if ticks is None or len(ticks) == 0:
    #             print(f"获取行情失败 {_c}")
    #             error_codes.append(_c)
    #     except Exception as e:
    #         print(f"获取行情失败 {_c} Exception ：{e!s}")
    #         error_codes.append(_c)

    # ticks = ex.ticks(etf_codes)

    # print("etf codes count : ", len(etf_codes))
    # print("ticks count : ", len(ticks))
    # print("error codes count : ", len(error_codes))
    # print("error codes : ", error_codes)

    # 获取复权相关信息
    # code = "SZ.002165"
    # market, tdx_code, _ = ex.to_tdx_code(code)
    # xdxr_data = ex.xdxr(market, code, tdx_code)
    # print(xdxr_data)
