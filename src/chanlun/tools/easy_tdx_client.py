from easy_tdx import MacExClient
from easy_tdx.codec.bitmap import PresetField
from easy_tdx.ex.commands.get_markets import GetExMarketsCmd

QUOTE_FIELDS = PresetField.COMMON + PresetField.QUOTE


class EasyMacExClient(MacExClient):
    def get_markets(self):
        return self._execute(GetExMarketsCmd())


def get_ex_quotes(client, stocks):
    quotes = client.goods_quotes(stocks, fields=QUOTE_FIELDS)
    records = quotes.to_dict("records")
    aliases = {
        "price": "close",
        "bid1": "bid_price",
        "ask1": "ask_price",
        "zongliang": "vol",
        "MaiChu": "close",
        "ZuoJie": "pre_close",
        "JinKai": "open",
        "ZuiGao": "high",
        "ZuiDi": "low",
        "MaiRuJia": "bid_price",
        "MaiChuJia": "ask_price",
        "ZongLiang": "vol",
    }
    for record in records:
        for alias, source in aliases.items():
            record[alias] = record.get(source, 0)
    return records


def iter_ex_quotes(client, market):
    start = 0
    while True:
        instruments = client.goods_list(market, start=start, count=80)
        if instruments.empty:
            break
        stocks = [(market, code) for code in instruments["code"]]
        yield from get_ex_quotes(client, stocks)
        start += len(instruments)
        if len(instruments) < 80:
            break
