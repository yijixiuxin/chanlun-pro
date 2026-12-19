### 第三方账户依赖

> 项目支持通过 easy_tdx 免费获取 沪深A股、港股、期货、美股 的行情数据；
>
> 如无特殊的数据需求，无需注册申请以下的数据服务账号。

---

**富途账号** （非必须，用于获取港股行情）；

项目地址：https://www.futunn.com/OpenAPI

> 不确定目前大陆是否还能够正常开户，如果不做港股，则不需要进行开户，将 `config.py` 中的 `FUTU_HOST` 留空即可


**天勤期货账号**（非必须，用于获取期货行情）；

官网地址：https://www.shinnytech.com/

文档地址：https://doc.shinnytech.com/tqsdk/latest/quickstart.html

> 不使用期货服务则无需申请

**美股行情** （非必须，用于获取美股行情）：

https://polygon.io/

https://alpaca.markets/

https://www.ibkr.com.cn/sso/Login

> 三选一即可
>
> 如果使用 盈透证券 的服务，需要单独执行一个脚本 （`chanlun-pro/script/crontab/script_bi_task.py`） 用来统一转发 API 请求
>
> 不使用美股服务则无需申请


**VPN 工具** （非必须，如果不调用数字货币行情，则不需要设置）

推荐工具：[V2free](https://w1.v2free.top/auth/register?code=RFb5)

> 如果使用数字货币行情服务，则需要有 VPN 加持才可正确调用 API 接口
>
> 如果是国外服务器部署，则不需要配置代理，将 `config.py` 中的 `PROXY_HOST` 留空即可

**硅基流动 大模型调用API** （非必需）

注册邀请链接：https://cloud.siliconflow.cn/i/HwLeeOjK   （送14元）

> 注册成功后，获取 Token，在 `config.py` 中配置即可    
> 并且选择适合的模型，推荐使用 `DeepSeek-R1`
