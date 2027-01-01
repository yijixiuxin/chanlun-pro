"""
币安 USDT 永续合约交易所接口（WebSocket 实现）

与 exchange_binance.py（ccxt 实现）功能对齐，底层改用币安官方 Python SDK：
binance-sdk-derivatives-trading-usds-futures

通信方式：
- 账户、持仓、下单、撤单、查单、盘口行情：WebSocket API（wss://ws-fapi.binance.com）
- 实时 24h ticker：WebSocket Streams（wss://fstream.binance.com）
- 历史 K 线、交易对信息等：官方 SDK 的 REST 接口
  （币安 WebSocket API 没有历史 K 线 / exchangeInfo 接口，这部分只能用官方 REST）
- K 线落盘沿用 ExchangeDB("currency")，与 ccxt 实现共用同一数据表
"""

import asyncio
import datetime
import logging
import threading
import time
import traceback
from decimal import ROUND_DOWN, Decimal

import pandas as pd
import pytz
from binance_common.configuration import (
    ConfigurationRestAPI,
    ConfigurationWebSocketAPI,
    ConfigurationWebSocketStreams,
)
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    DerivativesTradingUsdsFutures,
)
from binance_sdk_derivatives_trading_usds_futures.websocket_streams.models import (
    IndividualSymbolTickerStreamsResponse,
)
from tzlocal import get_localzone

from chanlun import config, fun
from chanlun.exchange.exchange import Exchange, Tick, convert_currency_kline_frequency
from chanlun.exchange.exchange_db import ExchangeDB
from chanlun.utils import config_get_proxy

logger = logging.getLogger(__name__)

FAPI_REST_URL = "https://fapi.binance.com"
# 部分代理出口 IP 会被 fapi 域名返回 451（受限制地区），www.binance.com 下同样提供 /fapi 接口
FAPI_REST_FALLBACK_URL = "https://www.binance.com"

# 内部周期 -> 币安 K 线周期（与 exchange_binance.py 保持一致）
FREQUENCY_MAP = {
    "w": "1w",
    "d": "1d",
    "12h": "12h",
    "8h": "8h",
    "6h": "6h",
    "4h": "4h",
    "3h": "1h",
    "60m": "1h",
    "30m": "30m",
    "15m": "15m",
    "10m": "5m",
    "5m": "5m",
    "3m": "3m",
    "2m": "1m",
    "1m": "1m",
}


@fun.singleton
class ExchangeBinanceWS(Exchange):
    """
    数字货币交易所接口（币安 USDT 永续合约，WebSocket API 版本）
    """

    def __init__(self):
        # 设置时区（与 exchange_db 数字货币市场保持一致）
        self.tz = pytz.timezone(str(get_localzone()))

        self.db_exchange = ExchangeDB("currency")

        # 持仓模式（hedge 双向 / oneway 单向），首次使用时从交易所查询
        self._dual_side_position = None

        # 交易对信息（exchangeInfo 缓存）
        self._markets = {}
        self._all_stocks = []
        self._markets_lock = threading.Lock()

        # 实时 ticker 缓存（来自 WebSocket Streams）
        self._ticker_cache = {}
        self._ticker_lock = threading.Lock()
        self._stream_handles = {}
        self._stream_handles_lock = threading.Lock()

        self._rest_lock = threading.RLock()
        self._rest_use_fallback = False

        proxy = config_get_proxy()
        proxy_conf = None
        if proxy["host"] != "":
            proxy_conf = {
                "protocol": "http",
                "host": proxy["host"],
                "port": int(proxy["port"]),
            }

        api_key = getattr(config, "BINANCE_APIKEY", "") or None
        api_secret = getattr(config, "BINANCE_SECRET", "") or None

        self._client = DerivativesTradingUsdsFutures(
            config_rest_api=ConfigurationRestAPI(
                api_key=api_key,
                api_secret=api_secret,
                base_path=FAPI_REST_URL,
                timeout=15000,
                proxy=proxy_conf,
                retries=2,
            ),
            config_ws_api=ConfigurationWebSocketAPI(
                api_key=api_key,
                api_secret=api_secret,
                timeout=15000,
                proxy=proxy_conf,
            ),
            config_ws_streams=ConfigurationWebSocketStreams(proxy=proxy_conf),
        )
        self._rest_fallback = DerivativesTradingUsdsFutures(
            config_rest_api=ConfigurationRestAPI(
                api_key=api_key,
                api_secret=api_secret,
                base_path=FAPI_REST_FALLBACK_URL,
                timeout=15000,
                proxy=proxy_conf,
                retries=2,
            )
        ).rest_api
        self._rest = self._client.rest_api
        self._ws = self._client.websocket_api
        self._streams = self._client.websocket_streams

        # SDK 的 WebSocket 客户端是 asyncio 的，这里用后台线程跑事件循环，
        # 对上层仍然提供同步的 Exchange 接口
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(
            target=self._run_loop, daemon=True, name="binance-ws-loop"
        )
        self._loop_thread.start()

    # ------------------------------------------------------------------
    # 事件循环 / SDK 调用封装
    # ------------------------------------------------------------------

    def _run_loop(self):
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _run_coro(self, coro, timeout: float = 30):
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return future.result(timeout=timeout)

    async def _ensure_ws_async(self):
        if not self._ws.connections and not self._ws.reconnect_tasks:
            await self._ws.create_connection()
        if not self._ws.connections:
            raise ConnectionError(
                "币安 WebSocket API 连接失败，请检查网络或代理配置（config_get_proxy）"
            )

    async def _ensure_streams_async(self):
        if not self._streams.connections and not self._streams.reconnect_tasks:
            await self._streams.create_connection()
        if not self._streams.connections:
            raise ConnectionError(
                "币安 WebSocket Streams 连接失败，请检查网络或代理配置（config_get_proxy）"
            )

    def _ws_call(self, method: str, **kwargs):
        """
        调用币安 WebSocket API 请求接口并返回解析后的响应模型

        SDK 在服务端返回错误时不会抛异常，而是返回 {"error": ...}，这里统一转成异常
        """

        async def _call():
            await self._ensure_ws_async()
            response = await getattr(self._ws, method)(**kwargs)
            data = response.data()
            if isinstance(data, dict):
                raise Exception(
                    f"Binance WebSocket API {method} 调用失败: {data.get('error', data)}"
                )
            return data

        return self._run_coro(_call(), timeout=60)

    @staticmethod
    def _rest_should_fallback(exc: Exception) -> bool:
        status = getattr(exc, "status_code", None)
        if status in (403, 451, 500, 502, 503, 504):
            return True
        msg = str(exc).lower()
        return any(
            key in msg
            for key in (
                "restricted location",
                "eligibility",
                "timed out",
                "connection",
                "max retries",
            )
        )

    def _rest_call(self, method: str, **kwargs):
        """调用官方 SDK 的 REST 接口（主域名失败时用备用域名重试一次）"""
        with self._rest_lock:
            if not self._rest_use_fallback:
                try:
                    return getattr(self._rest, method)(**kwargs).data()
                except Exception as exc:
                    if not self._rest_should_fallback(exc):
                        raise
                    msg = str(exc).lower()
                    # 出口 IP 被限制地区，后续请求直接走备用域名
                    if (
                        getattr(exc, "status_code", None) == 451
                        or "restricted location" in msg
                        or "eligibility" in msg
                    ):
                        self._rest_use_fallback = True
                    logger.warning(
                        "REST %s 通过 %s 调用失败(%s)，改用 %s 重试",
                        method,
                        FAPI_REST_URL,
                        exc,
                        FAPI_REST_FALLBACK_URL,
                    )
            return getattr(self._rest_fallback, method)(**kwargs).data()

    @staticmethod
    def _unwrap(data):
        """解包 SDK 的 oneOf 响应模型"""
        if hasattr(data, "actual_instance"):
            return data.actual_instance
        return data

    def _model_to_dict(self, obj):
        if obj is None:
            return None
        if hasattr(obj, "actual_instance"):
            obj = obj.actual_instance
        if isinstance(obj, list):
            return [self._model_to_dict(x) for x in obj]
        if isinstance(obj, dict):
            return obj
        if hasattr(obj, "model_dump"):
            return obj.model_dump(by_alias=True, exclude_none=True)
        return obj

    # ------------------------------------------------------------------
    # 交易对 / 基础信息
    # ------------------------------------------------------------------

    @staticmethod
    def _code_to_symbol(code: str) -> str:
        symbol = code.split(":")[0]
        return symbol.replace("/", "").upper()

    @staticmethod
    def _symbol_to_code(symbol: str) -> str:
        if symbol.endswith("USDT"):
            return symbol[:-4] + "/USDT"
        return symbol

    @staticmethod
    def _power_of_ten(step: str | None, precision: int | None) -> int:
        if step:
            exponent = Decimal(step).normalize().as_tuple().exponent
            return 10 ** max(0, -exponent)
        return 10 ** int(precision or 0)

    def _load_markets(self) -> dict:
        if self._markets:
            return self._markets
        with self._markets_lock:
            if self._markets:
                return self._markets
            info = self._rest_call("exchange_information")
            markets = {}
            for s in info.symbols:
                if (
                    s.status != "TRADING"
                    or s.quote_asset != "USDT"
                    # PERPETUAL: 常规币种永续；TRADIFI_PERPETUAL: 股票/商品类永续
                    # （如 QCOMUSDT、XAUUSDT、TSLAUSDT，ccxt 中同样属于 swap）
                    or getattr(s, "contract_type", None)
                    not in ("PERPETUAL", "TRADIFI_PERPETUAL")
                ):
                    continue
                filters = {f.filter_type: f for f in (s.filters or [])}
                price_filter = filters.get("PRICE_FILTER")
                lot_filter = filters.get("LOT_SIZE")
                notional_filter = filters.get("MIN_NOTIONAL")
                price_step = (
                    price_filter.tick_size
                    if price_filter and price_filter.tick_size
                    else str(10 ** -int(s.price_precision))
                )
                amount_step = (
                    lot_filter.step_size
                    if lot_filter and lot_filter.step_size
                    else str(10 ** -int(s.quantity_precision))
                )
                min_amount = (
                    float(lot_filter.min_qty)
                    if lot_filter and lot_filter.min_qty
                    else 0.0
                )
                min_cost = (
                    float(notional_filter.notional)
                    if notional_filter and notional_filter.notional
                    else 0.0
                )
                code = f"{s.base_asset}/{s.quote_asset}"
                markets[code] = {
                    "id": s.symbol,
                    "symbol": code,
                    "base": s.base_asset,
                    "quote": s.quote_asset,
                    "settle": "USDT",
                    "type": "swap",
                    "spot": False,
                    "contract": True,
                    "linear": True,
                    "active": True,
                    "contractType": getattr(s, "contract_type", None),
                    "precision": {
                        "amount": float(amount_step),
                        "price": float(price_step),
                    },
                    "limits": {
                        "amount": {"min": min_amount},
                        "cost": {"min": min_cost},
                    },
                    "_price_precision": self._power_of_ten(
                        price_step, s.price_precision
                    ),
                }
            self._markets = markets
            return self._markets

    def market(self, code: str) -> dict:
        markets = self._load_markets()
        code = code.split(":")[0]
        if "/" not in code:
            symbol = code.upper()
            for m in markets.values():
                if m["id"] == symbol:
                    return m
        else:
            code = code.upper()
            if code in markets:
                return markets[code]
        raise ValueError(f"不支持的交易对: {code}")

    def market_id(self, code: str) -> str:
        """返回交易所内部 symbol，如 BCHUSDT"""
        return self.market(code)["id"]

    def default_code(self):
        return "BTC/USDT"

    def support_frequencys(self):
        return {
            "w": "Week",
            "d": "Day",
            "12h": "12H",
            "8h": "8H",
            "6h": "6H",
            "4h": "4H",
            "3h": "3H",
            "60m": "1H",
            "30m": "30m",
            "15m": "15m",
            "10m": "10m",
            "5m": "5m",
            "3m": "3m",
            "2m": "2m",
            "1m": "1m",
        }

    def now_trading(self):
        """"""
        return True

    def all_stocks(self):
        """返回所有 USDT 永续合约交易对（含股票/商品类 TRADIFI 永续，不含季度交割合约）"""
        if self._all_stocks:
            return self._all_stocks
        markets = self._load_markets()
        self._all_stocks = [
            {
                "code": m["symbol"],
                "name": m["symbol"],
                "type": m["contractType"],
                "precision": m["_price_precision"],
            }
            for m in markets.values()
        ]
        return self._all_stocks

    def stock_info(self, code: str) -> dict | None:
        for _s in self.all_stocks():
            if _s["code"] == code:
                return _s
        return None

    # ------------------------------------------------------------------
    # 行情数据
    # ------------------------------------------------------------------

    def _fetch_klines(
        self,
        symbol: str,
        interval: str,
        start_time: int = None,
        end_time: int = None,
        limit: int = 1000,
    ):
        kwargs = {"symbol": symbol, "interval": interval, "limit": limit}
        if start_time is not None:
            kwargs["start_time"] = int(start_time)
        if end_time is not None:
            kwargs["end_time"] = int(end_time)
        data = self._rest_call("kline_candlestick_data", **kwargs)
        return [list(k) for k in data]

    @staticmethod
    def _date_str_to_ms(value: str | None) -> int | None:
        if value is None:
            return None
        return int(
            datetime.datetime.timestamp(
                datetime.datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
            )
            * 1000
        )

    def _klines_to_dataframe(self, all_klines: list, code: str, frequency: str):
        kline_pd = pd.DataFrame(
            [[k[0], k[1], k[2], k[3], k[4], k[5]] for k in all_klines],
            columns=["date", "open", "high", "low", "close", "volume"],
        )
        kline_pd["code"] = code
        kline_pd["date"] = pd.to_datetime(
            kline_pd["date"], unit="ms", utc=True
        ).dt.tz_convert(self.tz)
        kline_pd[["open", "high", "low", "close", "volume"]] = kline_pd[
            ["open", "high", "low", "close", "volume"]
        ].astype(float)
        kline_pd = kline_pd[["code", "date", "open", "close", "high", "low", "volume"]]
        kline_pd.drop_duplicates(subset=["date"], keep="last", inplace=True)
        kline_pd.reset_index(drop=True, inplace=True)

        if frequency in ["10m", "2m", "3h"] and len(kline_pd) > 0:
            kline_pd = convert_currency_kline_frequency(kline_pd, frequency)

        return kline_pd

    def increment_klines_by_online(
        self,
        code: str,
        frequency: str,
        start_date: str = None,
        args=None,
    ) -> pd.DataFrame | None:
        """
        增量请求历史 K 线（币安 WebSocket API 未提供 K 线接口，使用官方 SDK REST 接口）

        start_date 为空时从最新数据往前取 10000 根；
        start_date 有值时从该时间往后取到最新。
        """
        if frequency not in FREQUENCY_MAP:
            raise Exception(f"不支持的周期: {frequency}")
        if args is None:
            args = {}

        symbol = self.market_id(code)
        interval = FREQUENCY_MAP[frequency]
        start_timestamp = self._date_str_to_ms(start_date)
        target_count = 10000
        all_klines = []

        if start_date is None:
            current_end = None
            while len(all_klines) < target_count:
                kline = self._fetch_klines(
                    symbol, interval, end_time=current_end, limit=1000
                )
                if len(kline) < 1000:
                    all_klines = kline + all_klines
                    break
                current_end = kline[0][0]
                all_klines = kline + all_klines
                if len(all_klines) >= target_count:
                    break
        else:
            current_start = start_timestamp
            while True:
                kline = self._fetch_klines(
                    symbol, interval, start_time=current_start, limit=1000
                )
                if len(kline) < 1000:
                    all_klines.extend(kline)
                    break
                all_klines.extend(kline)
                current_start = kline[-1][0]

        if len(all_klines) == 0:
            return None
        return self._klines_to_dataframe(all_klines, code, frequency)

    def online_klines(
        self,
        code: str,
        frequency: str,
        start_date: str = None,
        end_date: str = None,
        args=None,
    ) -> pd.DataFrame | None:
        """直接从交易所 API 请求一段 K 线，不读写数据库"""
        if args is None:
            args = {}
        if frequency not in FREQUENCY_MAP:
            raise Exception(f"不支持的周期: {frequency}")

        kwargs = {
            "symbol": self.market_id(code),
            "interval": FREQUENCY_MAP[frequency],
            "limit": 1000,
        }
        start_ms = self._date_str_to_ms(start_date)
        end_ms = self._date_str_to_ms(end_date)
        if start_ms is not None:
            kwargs["start_time"] = start_ms
        if end_ms is not None:
            kwargs["end_time"] = end_ms

        kline = self._fetch_klines(**kwargs)
        if len(kline) == 0:
            empty = pd.DataFrame(
                [], columns=["code", "date", "open", "close", "high", "low", "volume"]
            )
            return empty
        return self._klines_to_dataframe(kline, code, frequency)

    def klines(
        self,
        code: str,
        frequency: str,
        start_date: str = None,
        end_date: str = None,
        args=None,
    ) -> pd.DataFrame | None:
        """
        返回 k 线数据
        优先从数据库（currency）中获取，再通过官方 API 增量请求，合并后写入数据库
        """
        if args is None:
            args = {}

        if "use_online" in args.keys() and args["use_online"]:
            return self.online_klines(code, frequency, start_date, end_date, args)

        try:
            db_klines = self.db_exchange.klines(code, frequency, args={"limit": 10000})
            if len(db_klines) == 0:
                online_klines = self.increment_klines_by_online(
                    code, frequency, start_date=None
                )
                if online_klines is None or len(online_klines) == 0:
                    return None
                self.db_exchange.insert_klines(code, frequency, online_klines)
                return online_klines

            # 用倒数第二根的时间作为增量起点，保证最后一根未完成的 K 线也会被更新
            last_row = db_klines.iloc[-2] if len(db_klines) > 1 else db_klines.iloc[-1]
            last_datetime = last_row["date"].strftime("%Y-%m-%d %H:%M:%S")
            online_klines = self.increment_klines_by_online(
                code, frequency, start_date=last_datetime
            )
            if online_klines is None or len(online_klines) == 0:
                return db_klines[-10000::]
            self.db_exchange.insert_klines(code, frequency, online_klines)
            klines = pd.concat([db_klines, online_klines], ignore_index=True)
            klines.drop_duplicates(subset=["date"], keep="last", inplace=True)
            klines = klines.sort_values(by="date", ascending=True)
            return klines[-10000::]
        except Exception as e:
            print(f"{code} - {frequency} Error : {e}")
            print(traceback.format_exc())

        return None

    # ------------------------------------------------------------------
    # 实时行情（WebSocket Streams）
    # ------------------------------------------------------------------

    async def _subscribe_tickers_async(self, stream_symbols: list[str]):
        await self._ensure_streams_async()
        new_streams = []
        for stream_symbol in stream_symbols:
            if stream_symbol in self._stream_handles:
                continue
            new_streams.append((stream_symbol, f"{stream_symbol.lower()}@ticker"))
        if not new_streams:
            return
        await self._streams.subscribe(
            [stream for _, stream in new_streams],
            response_model=IndividualSymbolTickerStreamsResponse,
            stream_url="market",
        )
        for stream_symbol, stream in new_streams:
            self._streams.on("message", self._on_ticker_message, stream)
            self._stream_handles[stream_symbol] = stream

    def _on_ticker_message(self, data):
        try:
            symbol = data.s
            if not symbol or data.c is None:
                return
            last = float(data.c)
            with self._ticker_lock:
                self._ticker_cache[symbol] = {
                    "last": last,
                    "buy1": last,
                    "sell1": last,
                    "high": float(data.h),
                    "low": float(data.l),
                    "open": float(data.o),
                    "volume": float(data.q),
                    "rate": float(data.P),
                    "time": data.E,
                }
        except Exception as e:
            logger.warning("解析 ticker 推送数据失败: %s", e)

    def ticks(self, codes: list[str]) -> dict[str, Tick]:
        """
        获取 24h ticker
        通过 WebSocket Streams 的 <symbol>@ticker 订阅并缓存；
        超时仍未收到推送的代码使用 REST ticker24hr 兜底。
        """
        symbol_to_code = {}
        to_subscribe = []
        subscribe_failed = False
        with self._stream_handles_lock:
            for code in codes:
                stream_symbol = self._code_to_symbol(code)
                symbol_to_code[stream_symbol] = code
                if stream_symbol not in self._stream_handles:
                    to_subscribe.append(stream_symbol)
            if to_subscribe:
                try:
                    self._run_coro(
                        self._subscribe_tickers_async(to_subscribe), timeout=30
                    )
                except Exception as e:
                    subscribe_failed = True
                    logger.warning("订阅 ticker 失败: %s", e)

        deadline = time.time() + 5
        while not subscribe_failed:
            with self._ticker_lock:
                now_ms = time.time() * 1000
                missing = [
                    s for s in symbol_to_code if self._fresh_ticker(s, now_ms) is None
                ]
            if not missing or time.time() >= deadline:
                break
            time.sleep(0.05)

        res_ticks = {}
        with self._ticker_lock:
            now_ms = time.time() * 1000
            for stream_symbol, code in symbol_to_code.items():
                _t = self._fresh_ticker(stream_symbol, now_ms)
                if _t is None:
                    continue
                res_ticks[code] = Tick(
                    code=code,
                    last=_t["last"],
                    buy1=_t["buy1"],
                    sell1=_t["sell1"],
                    high=_t["high"],
                    low=_t["low"],
                    open=_t["open"],
                    volume=_t["volume"],
                    rate=_t["rate"],
                )

        # 没有收到推送的代码，使用 REST ticker24hr 兜底
        for stream_symbol, code in symbol_to_code.items():
            if code in res_ticks:
                continue
            try:
                data = self._rest_call(
                    "ticker24hr_price_change_statistics", symbol=stream_symbol
                )
                d = self._model_to_dict(data)
                if isinstance(d, list):
                    d = d[0] if d else {}
                last = float(d["lastPrice"])
                res_ticks[code] = Tick(
                    code=code,
                    last=last,
                    buy1=last,
                    sell1=last,
                    high=float(d["highPrice"]),
                    low=float(d["lowPrice"]),
                    open=float(d["openPrice"]),
                    volume=float(d["quoteVolume"]),
                    rate=float(d["priceChangePercent"]),
                )
            except Exception as e:
                logger.warning("获取 %s ticker 失败: %s", code, e)

        return res_ticks

    def _fresh_ticker(self, stream_symbol: str, now_ms: float):
        """取缓存中的 ticker，超过 60 秒没有更新的视为过期"""
        _t = self._ticker_cache.get(stream_symbol)
        if _t is None or now_ms - _t.get("time", 0) > 60000:
            return None
        return _t

    # ------------------------------------------------------------------
    # 账户与交易
    # ------------------------------------------------------------------

    def balance(self):
        data = self._ws_call("account_information_v2")
        d = self._model_to_dict(data.result)
        assets = d.get("assets") or []
        usdt = next((a for a in assets if a.get("asset") == "USDT"), None)
        total = (
            float(usdt.get("walletBalance", 0))
            if usdt
            else float(d.get("totalWalletBalance", 0))
        )
        free = (
            float(usdt.get("availableBalance", 0))
            if usdt
            else float(d.get("availableBalance", 0))
        )
        balances = {
            "total": total,
            "free": free,
            "used": total - free,
            "profit": float(d.get("totalUnrealizedProfit", 0)),
        }
        for asset in assets:
            balances[asset["asset"]] = {
                "total": float(asset.get("availableBalance", 0)),
                "profit": float(asset.get("unrealizedProfit", 0)),
            }
        return balances

    def positions(self, code: str = ""):
        symbol = self.market_id(code) if code != "" else None
        data = self._ws_call("position_information_v2", symbol=symbol)
        res_poss = []
        for p in data.result or []:
            d = self._model_to_dict(p)
            amt = float(d.get("positionAmt") or 0)
            entry = float(d.get("entryPrice") or 0)
            if amt == 0 or entry == 0:
                continue
            pos_side = d.get("positionSide")
            if pos_side == "LONG" or (pos_side == "BOTH" and amt > 0):
                side = "long"
            else:
                side = "short"
            unrealized = float(d.get("unRealizedProfit") or 0)
            initial_margin = float(d.get("initialMargin") or 0)
            notional = float(d.get("notional") or 0)
            res_poss.append(
                {
                    "symbol": self._symbol_to_code(d.get("symbol", "")),
                    "positionSide": pos_side,
                    "positionAmt": amt,
                    "contracts": abs(amt),
                    "side": side,
                    "entryPrice": entry,
                    "markPrice": float(d.get("markPrice") or 0),
                    "liquidationPrice": float(d.get("liquidationPrice") or 0),
                    "unrealizedPnl": unrealized,
                    "initialMargin": initial_margin,
                    "maintMargin": float(d.get("maintMargin") or 0),
                    "notional": notional,
                    "isolatedMargin": float(d.get("isolatedMargin") or 0),
                    "leverage": (
                        round(abs(notional) / initial_margin, 2)
                        if initial_margin
                        else None
                    ),
                    "percentage": (
                        unrealized / initial_margin * 100 if initial_margin else 0.0
                    ),
                    "updateTime": d.get("updateTime"),
                    "info": d,
                }
            )
        return res_poss

    def position_mode(self, refresh: bool = False) -> str:
        """
        返回账户持仓模式：hedge（双向） / oneway（单向）
        币安 WebSocket API 未提供该查询，使用官方 SDK REST 接口
        """
        if refresh or self._dual_side_position is None:
            try:
                data = self._rest_call("get_current_position_mode")
                d = self._model_to_dict(self._unwrap(data))
                self._dual_side_position = bool(d.get("dualSidePosition"))
            except Exception as e:
                # 查询失败时按双向持仓处理（与原 ccxt 实现的默认行为一致）
                logger.warning("查询持仓模式失败，按双向持仓处理: %s", e)
                self._dual_side_position = True
        return "hedge" if self._dual_side_position else "oneway"

    def set_margin_type(self, code: str, margin_type: str = "ISOLATED") -> bool:
        """设置保证金模式（默认逐仓）。已经是目标模式时返回 False。"""
        try:
            self._rest_call(
                "change_margin_type",
                symbol=self.market_id(code),
                margin_type=margin_type.upper(),
            )
            return True
        except Exception as e:
            msg = str(e)
            if "No need to change margin type" in msg or "-4046" in msg:
                return False
            raise

    def set_leverage(self, code: str, leverage: int, position_side: str = None):
        """设置杠杆（币安 WebSocket API 未提供该接口，使用官方 SDK REST 接口）"""
        data = self._rest_call(
            "change_initial_leverage",
            symbol=self.market_id(code),
            leverage=int(leverage),
        )
        return self._model_to_dict(data)

    def _order_params(self, position_side: str = None, reduce_only: bool = False):
        params = {}
        if self.position_mode() == "hedge":
            if position_side not in ("LONG", "SHORT"):
                raise ValueError("双向持仓模式下必须指定 position_side=LONG/SHORT")
            params["position_side"] = position_side
        else:
            params["position_side"] = "BOTH"
            if reduce_only:
                params["reduce_only"] = "true"
        return params

    def _normalize_order(self, d: dict, code: str = None) -> dict:
        avg_price = float(d.get("avgPrice") or 0)
        use_avg = avg_price > 0
        price = avg_price if use_avg else float(d.get("price") or 0)
        return {
            "id": str(d.get("orderId")) if d.get("orderId") is not None else None,
            "clientOrderId": d.get("clientOrderId"),
            "symbol": code or self._symbol_to_code(d.get("symbol", "")),
            "type": (d.get("type") or "").lower(),
            "side": (d.get("side") or "").lower(),
            "price": price,
            "average": avg_price if use_avg else None,
            "amount": float(d.get("origQty") or 0),
            "filled": float(d.get("executedQty") or 0),
            "status": (d.get("status") or "").lower(),
            "info": d,
        }

    def _query_order_after_place(self, res: dict, code: str) -> dict:
        """
        WebSocket API 的 order.place 响应模型没有 avgPrice（会被 SDK 丢弃），
        成交后（或部分成交）再查一次订单，补上真实成交均价
        """
        if (
            res.get("average") is None
            and res.get("id")
            and res.get("status")
            in (
                "filled",
                "partially_filled",
            )
        ):
            try:
                return self.fetch_order(code, res["id"])
            except Exception as e:
                logger.warning("查询订单成交均价失败: %s", e)
        return res

    def order(self, code: str, o_type: str, amount: float, args=None):
        """市价开平仓（下单请求走 WebSocket API）"""
        if args is None:
            args = {}
        trade_maps = {
            "open_long": {"side": "BUY", "positionSide": "LONG"},
            "open_short": {"side": "SELL", "positionSide": "SHORT"},
            "close_long": {"side": "SELL", "positionSide": "LONG"},
            "close_short": {"side": "BUY", "positionSide": "SHORT"},
        }
        if o_type not in trade_maps:
            raise ValueError(f"不支持的订单类型: {o_type}")

        if "open" in o_type:
            # 原 ccxt 实现为开仓时设置杠杆
            if args.get("leverage") is not None:
                self.set_leverage(code, int(args["leverage"]))

        params = self._order_params(
            trade_maps[o_type]["positionSide"],
            reduce_only=o_type.startswith("close"),
        )
        params.update(
            {
                "symbol": self.market_id(code),
                "side": trade_maps[o_type]["side"],
                "type": "MARKET",
                "quantity": self.amount_to_precision(code, float(amount)),
                "new_order_resp_type": "RESULT",
            }
        )
        data = self._ws_call("new_order", **params)
        res = self._normalize_order(self._model_to_dict(data.result), code)
        return self._query_order_after_place(res, code)

    def create_order_ex(
        self,
        code: str,
        side: str,
        order_type: str,
        amount: float = None,
        price: float = None,
        stop_price: float = None,
        position_side: str = None,
        reduce_only: bool = False,
        close_position: bool = False,
        post_only: bool = False,
        client_order_id: str = None,
    ):
        """
        统一下单接口（WebSocket API）

        :param side: buy / sell
        :param order_type: limit / market / stop_limit / stop_market / take_profit_market
        :param stop_price: 条件单触发价（走 algoOrder.place）
        :param close_position: 全平（条件单使用）
        :param post_only: 只做挂单方（GTX），仅限价单有效
        :param client_order_id: 自定义订单号，用于进程崩溃后找回订单
        """
        side = side.lower()
        order_type = order_type.lower()
        if side not in ("buy", "sell"):
            raise ValueError(f"不支持的买卖方向: {side}")
        symbol = self.market_id(code)
        params = self._order_params(position_side, reduce_only)

        if order_type in ("limit", "market"):
            if amount is None:
                raise ValueError("必须指定数量 amount")
            if order_type == "limit" and price is None:
                raise ValueError("限价单必须指定 price")
            params.update(
                {
                    "symbol": symbol,
                    "side": side.upper(),
                    "type": order_type.upper(),
                    "quantity": self.amount_to_precision(code, float(amount)),
                    "new_order_resp_type": "RESULT",
                }
            )
            if client_order_id:
                params["new_client_order_id"] = str(client_order_id)
            if order_type == "limit":
                params["price"] = self.price_to_precision(code, float(price))
                params["time_in_force"] = "GTX" if post_only else "GTC"
            data = self._ws_call("new_order", **params)
            res = self._normalize_order(self._model_to_dict(data.result), code)
            return self._query_order_after_place(res, code)

        algo_type_map = {
            "stop_limit": "STOP",
            "stop": "STOP",
            "stop_market": "STOP_MARKET",
            "take_profit_market": "TAKE_PROFIT_MARKET",
            "take_profit": "TAKE_PROFIT",
        }
        if order_type not in algo_type_map:
            raise ValueError(f"不支持的条件单类型: {order_type}")
        if stop_price is None:
            raise ValueError("条件单必须指定 stop_price")
        if close_position and reduce_only:
            raise ValueError("close_position 与 reduce_only 不能同时使用")
        if not close_position and amount is None:
            raise ValueError("条件单必须指定数量 amount（或使用 close_position）")
        if order_type in ("stop_limit", "stop", "take_profit") and price is None:
            raise ValueError("限价条件单必须指定 price")
        if post_only and order_type not in ("stop_limit", "stop", "take_profit"):
            raise ValueError("post_only 仅支持限价类委托")

        params.update(
            {
                "algo_type": "CONDITIONAL",
                "symbol": symbol,
                "side": side.upper(),
                "type": algo_type_map[order_type],
                "trigger_price": self.price_to_precision(code, float(stop_price)),
            }
        )
        if client_order_id:
            params["client_algo_id"] = str(client_order_id)
        if close_position:
            params["close_position"] = "true"
        else:
            params["quantity"] = self.amount_to_precision(code, float(amount))
        if order_type in ("stop_limit", "stop", "take_profit"):
            params["price"] = self.price_to_precision(code, float(price))
            params["time_in_force"] = "GTX" if post_only else "GTC"
        data = self._ws_call("new_algo_order", **params)
        d = self._model_to_dict(data.result)
        return {
            "id": str(d.get("algoId")) if d.get("algoId") is not None else None,
            "clientOrderId": d.get("clientAlgoId"),
            "symbol": code,
            "type": (d.get("orderType") or "").lower(),
            "side": (d.get("side") or "").lower(),
            "price": float(d.get("price") or 0),
            "triggerPrice": float(d.get("triggerPrice") or 0),
            "amount": float(d.get("quantity") or 0),
            "status": (d.get("algoStatus") or "").lower(),
            "info": d,
        }

    def cancel_order(self, code: str, order_id: str, conditional: bool = False):
        if conditional:
            data = self._ws_call("cancel_algo_order", algo_id=int(order_id))
            return self._model_to_dict(data.result)
        data = self._ws_call(
            "cancel_order", symbol=self.market_id(code), order_id=int(order_id)
        )
        return self._normalize_order(self._model_to_dict(data.result), code)

    def fetch_order(self, code: str, order_id: str, conditional: bool = False):
        if conditional:
            data = self._rest_call("query_algo_order", algo_id=int(order_id))
            return self._model_to_dict(data)
        data = self._ws_call(
            "query_order", symbol=self.market_id(code), order_id=int(order_id)
        )
        return self._normalize_order(self._model_to_dict(data.result), code)

    def fetch_order_by_client_id(self, code: str, client_order_id: str):
        """按客户端订单号查询（普通单走 WebSocket API，条件单走 REST）"""
        try:
            data = self._ws_call(
                "query_order",
                symbol=self.market_id(code),
                orig_client_order_id=str(client_order_id),
            )
            return self._normalize_order(self._model_to_dict(data.result), code)
        except Exception as e:
            msg = str(e).lower()
            if (
                "does not exist" not in msg
                and "unknown order" not in msg
                and "not found" not in msg
                and "-2013" not in msg
            ):
                raise
            data = self._rest_call(
                "query_algo_order", client_algo_id=str(client_order_id)
            )
            return self._model_to_dict(data)

    def fetch_open_orders(self, code: str, conditional: bool = False):
        """币安 WebSocket API 没有 openOrders 查询，使用官方 SDK REST 接口"""
        symbol = self.market_id(code)
        if conditional:
            data = self._rest_call("current_all_algo_open_orders", symbol=symbol)
        else:
            data = self._rest_call("current_all_open_orders", symbol=symbol)
        items = self._model_to_dict(data)
        if isinstance(items, dict):
            items = [items]
        return items or []

    def fetch_my_trades(self, code: str, since: int = None):
        kwargs = {"symbol": self.market_id(code), "limit": 1000}
        if since is not None:
            kwargs["start_time"] = int(since)
        data = self._rest_call("account_trade_list", **kwargs)
        return self._model_to_dict(data)

    def fetch_income(self, code: str, start_ms: int):
        """查询合约账户流水（REALIZED_PNL / COMMISSION / FUNDING_FEE 等）"""
        data = self._rest_call(
            "get_income_history",
            symbol=self.market_id(code),
            start_time=int(start_ms),
            limit=1000,
        )
        return self._model_to_dict(data)

    def market_constraints(self, code: str) -> dict:
        """返回下单需要的最小数量、最小名义价值与价格/数量精度"""
        market = self.market(code)
        return {
            "market_id": market["id"],
            "min_amount": float(market["limits"]["amount"]["min"] or 0),
            "min_cost": float(market["limits"]["cost"]["min"] or 0),
            "amount_step": market["precision"]["amount"],
            "price_step": market["precision"]["price"],
        }

    def leverage_bracket(self, code: str) -> dict:
        """返回第一档杠杆档位信息（最大杠杆、维持保证金率、名义价值上限）"""
        data = self._rest_call(
            "notional_and_leverage_brackets", symbol=self.market_id(code)
        )
        d = self._model_to_dict(data)
        if isinstance(d, list):
            d = d[0] if d else {}
        brackets = d.get("brackets") or []
        if not brackets:
            raise Exception(f"{code} 没有获取到杠杆档位")
        bracket = brackets[0]
        return {
            "max_leverage": int(bracket["initialLeverage"]),
            "mmr": float(bracket["maintMarginRatio"]),
            "notional_cap": float(bracket["notionalCap"]),
        }

    def best_bid_ask(self, code: str):
        """返回盘口买一/卖一价格（WebSocket API ticker.book）"""
        data = self._ws_call("symbol_order_book_ticker", symbol=self.market_id(code))
        d = self._model_to_dict(data)
        result = d.get("result", d) if isinstance(d, dict) else {}
        bid = float(result["bidPrice"]) if result.get("bidPrice") else None
        ask = float(result["askPrice"]) if result.get("askPrice") else None
        return bid, ask

    @staticmethod
    def _to_step(value: float, step: float) -> float:
        step_d = Decimal(str(step))
        value_d = Decimal(str(value))
        return float((value_d / step_d).to_integral_value(rounding=ROUND_DOWN) * step_d)

    def price_to_precision(self, code: str, price: float) -> float:
        return self._to_step(price, self.market(code)["precision"]["price"])

    def amount_to_precision(self, code: str, amount: float) -> float:
        return self._to_step(amount, self.market(code)["precision"]["amount"])

    def cancel_all_order(self, code: str):
        """撤销所有普通挂单（WebSocket API 无批量撤单接口，使用官方 SDK REST）"""
        self._rest_call("cancel_all_open_orders", symbol=self.market_id(code))
        return True

    def stock_owner_plate(self, code: str):
        raise Exception("交易所不支持")

    def plate_stocks(self, code: str):
        raise Exception("交易所不支持")

    def close(self):
        """关闭 WebSocket 连接与后台事件循环"""
        try:
            if self._loop.is_running():

                async def _close():
                    await self._ws.close_connection(close_session=True)
                    await self._streams.close_connection(close_session=True)

                self._run_coro(_close(), timeout=15)
                self._loop.call_soon_threadsafe(self._loop.stop)
        except Exception as e:
            logger.warning("关闭币安 WebSocket 连接失败: %s", e)


if __name__ == "__main__":
    ex = ExchangeBinanceWS()

    stocks = ex.all_stocks()
    print(f"USDT 永续合约数量: {len(stocks)}")

    klines = ex.klines("BTC/USDT", "d")
    print(klines)

    ticks = ex.ticks(["BTC/USDT", "ETH/USDT"])
    for _c, _t in ticks.items():
        print(
            _c, _t.last, _t.buy1, _t.sell1, _t.high, _t.low, _t.open, _t.volume, _t.rate
        )

    print(ex.best_bid_ask("BTC/USDT"))
    print(ex.balance())
