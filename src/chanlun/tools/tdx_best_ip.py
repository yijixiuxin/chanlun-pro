import datetime

from easy_tdx import MacClient, Period

from chanlun.tools.easy_tdx_client import EasyMacExClient

stock_ip = [
    {"ip": "121.36.248.138", "port": 7709, "name": "MAC 行情主站1"},
    {"ip": "123.60.47.136", "port": 7709, "name": "MAC 行情主站2"},
    {"ip": "121.37.207.165", "port": 7709, "name": "MAC 行情主站3"},
    # connect.cfg 中的标准协议服务器
    # {"ip": "110.41.147.114", "port": 7709, "name": "通达信深圳双线主站1"},
    # {"ip": "110.41.2.72", "port": 7709, "name": "通达信深圳双线主站2"},
    # {"ip": "101.33.225.16", "port": 7709, "name": "通达信深圳双线主站3"},
    # {"ip": "175.178.112.197", "port": 7709, "name": "通达信深圳双线主站4"},
    # {"ip": "175.178.128.227", "port": 7709, "name": "通达信深圳双线主站5"},
    # {"ip": "43.139.95.83", "port": 7709, "name": "通达信深圳双线主站6"},
    # {"ip": "124.223.163.242", "port": 7709, "name": "通达信上海双线主站1"},
    # {"ip": "122.51.120.217", "port": 7709, "name": "通达信上海双线主站2"},
    # {"ip": "150.158.160.2", "port": 7709, "name": "通达信上海双线主站3"},
    # {"ip": "123.60.164.122", "port": 7709, "name": "通达信上海双线主站4"},
    # {"ip": "111.229.247.189", "port": 7709, "name": "通达信上海双线主站5"},
    # {"ip": "124.70.199.56", "port": 7709, "name": "通达信上海双线主站6"},
    # {"ip": "62.234.50.143", "port": 7709, "name": "通达信北京双线主站1"},
    # {"ip": "81.70.151.186", "port": 7709, "name": "通达信北京双线主站2"},
    # {"ip": "82.156.214.79", "port": 7709, "name": "通达信北京双线主站3"},
    # {"ip": "159.75.29.111", "port": 7709, "name": "通达信广州双线主站1"},
    # {"ip": "43.139.18.171", "port": 7709, "name": "通达信广州双线主站2"},
    # {"ip": "81.71.32.47", "port": 7709, "name": "通达信广州双线主站3"},
    # {"ip": "122.51.232.182", "port": 7709, "name": "通达信上海双线主站7"},
    # {"ip": "118.25.98.114", "port": 7709, "name": "通达信上海双线主站8"},
    # {"ip": "121.36.225.169", "port": 7709, "name": "通达信上海双线主站9"},
    # {"ip": "123.60.70.228", "port": 7709, "name": "通达信上海双线主站10"},
    # {"ip": "123.60.73.44", "port": 7709, "name": "通达信上海双线主站11"},
    # {"ip": "124.70.133.119", "port": 7709, "name": "通达信上海双线主站12"},
    # {"ip": "124.71.187.72", "port": 7709, "name": "通达信上海双线主站13"},
    # {"ip": "124.71.187.122", "port": 7709, "name": "通达信上海双线主站14"},
    # {"ip": "119.97.185.59", "port": 7709, "name": "通达信武汉电信主站1"},
    # {"ip": "129.204.230.128", "port": 7709, "name": "通达信深圳双线主站7"},
    # {"ip": "101.42.240.54", "port": 7709, "name": "通达信北京双线主站4"},
    # {"ip": "124.71.9.153", "port": 7709, "name": "通达信广州双线主站4"},
    # {"ip": "123.60.84.66", "port": 7709, "name": "通达信上海双线主站15"},
    # {"ip": "111.230.186.52", "port": 7709, "name": "通达信深圳双线主站8"},
    # {"ip": "101.43.159.194", "port": 7709, "name": "通达信北京双线主站5"},
    # {"ip": "120.53.8.251", "port": 7709, "name": "通达信北京双线主站6"},
    # {"ip": "152.136.191.169", "port": 7709, "name": "通达信北京双线主站7"},
    # {"ip": "116.205.163.254", "port": 7709, "name": "通达信广州双线主站5"},
    # {"ip": "116.205.171.132", "port": 7709, "name": "通达信广州双线主站6"},
    # {"ip": "116.205.183.150", "port": 7709, "name": "通达信广州双线主站7"},
    # {"ip": "49.232.15.141", "port": 7709, "name": "通达信北京双线主站8"},
    # {"ip": "82.156.174.84", "port": 7709, "name": "通达信北京双线主站9"},
    # {"ip": "101.42.164.241", "port": 7709, "name": "通达信北京双线主站10"},
    # {"ip": "101.35.121.35", "port": 7709, "name": "通达信上海双线主站17"},
    # {"ip": "111.231.113.208", "port": 7709, "name": "通达信上海双线主站18"},
    # {"ip": "129.211.70.79", "port": 7709, "name": "上海双线主站16"},
    # {"ip": "159.75.55.232", "port": 7709, "name": "深圳双线主站9"},
]

future_ip = [
    {"ip": "116.205.135.205", "port": 7727, "name": "MAC 扩展行情主站1"},
    {"ip": "121.37.232.167", "port": 7727, "name": "MAC 扩展行情主站2"},
    {"ip": "150.158.20.127", "port": 7727, "name": "扩展市场上海双线2"},
    # 标准扩展协议服务器
    # {"ip": "112.74.214.43", "port": 7727, "name": "扩展市场深圳双线1"},
    # {"ip": "120.25.218.6", "port": 7727, "name": "扩展市场深圳双线2"},
    # {"ip": "43.139.173.246", "port": 7727, "name": "扩展市场深圳双线3"},
    # {"ip": "159.75.90.107", "port": 7727, "name": "扩展市场深圳双线4"},
    # {"ip": "106.52.170.195", "port": 7727, "name": "扩展市场深圳双线5"},
    # {"ip": "139.9.191.175", "port": 7727, "name": "扩展市场广州双线3"},
    # {"ip": "175.24.47.69", "port": 7727, "name": "扩展市场上海双线7"},
    # {"ip": "150.158.9.199", "port": 7727, "name": "扩展市场上海双线1"},
    # {"ip": "49.235.119.116", "port": 7727, "name": "扩展市场上海双线3"},
    # {"ip": "49.234.13.160", "port": 7727, "name": "扩展市场上海双线4"},
    # {"ip": "116.205.143.214", "port": 7727, "name": "扩展市场广州双线1"},
    # {"ip": "124.71.223.19", "port": 7727, "name": "扩展市场广州双线2"},
    # {"ip": "113.45.175.47", "port": 7727, "name": "扩展市场广州双线4"},
    # {"ip": "123.60.173.210", "port": 7727, "name": "扩展市场上海双线5"},
    # {"ip": "118.89.69.202", "port": 7727, "name": "扩展市场上海双线6"},
]


def ping(ip, port=7709, type_="stock"):
    started_at = datetime.datetime.now()
    try:
        if type_ == "stock":
            with MacClient(ip, port, timeout=3, heartbeat_interval=0) as client:
                klines = client.get_stock_kline(1, "600519", Period.DAILY, count=100)
        else:
            with EasyMacExClient(ip, port, timeout=3) as client:
                klines = client.goods_kline(74, "AAPL", Period.DAILY, count=100)
        if len(klines) >= 10:
            print(f"GOOD RESPONSE {ip}")
            return datetime.datetime.now() - started_at
        print(f"BAD RESPONSE {ip}")
    except Exception as e:  # noqa: BLE001
        print(f"BAD RESPONSE {ip}: {e}")
    return datetime.timedelta(9, 9, 0)


def select_best_ip(_type="stock"):
    ip_list = stock_ip if _type == "stock" else future_ip
    data = [ping(x["ip"], x["port"], _type) for x in ip_list]
    results = [
        (elapsed, ip_list[i])
        for i, elapsed in enumerate(data)
        if elapsed < datetime.timedelta(0, 9, 0)
    ]
    if not results:
        raise RuntimeError(f"没有可用的通达信 {_type} 服务器")
    return min(results, key=lambda x: x[0])[1]


if __name__ == "__main__":
    print(select_best_ip("stock"))
    print(select_best_ip("future"))
