# Paperbot 美股模拟模块

从仓库首页的离线测试开始。美股核心使用 Python 3.10+ 标准库。行情扫描与研究按美东交易日历处理已收盘的 15 分钟 K 线。

| 入口 | 职责 |
| --- | --- |
| `python -m paperbot_us.runner` | 读取 IEX 行情，归档扫描结果 |
| `python -m paperbot_us.shadow` | 根据扫描结果生成影子观察记录 |
| `python -m paperbot_us.model_runner` | 生成独立的 DeepSeek 分析记录 |
| `python -m paperbot_us.pilot_runner` | 执行受策略、账户状态与风控约束的模拟周期 |

在 `work/us-equity` 目录运行 `python -B -m paperbot_us.runner --help` 可查看扫描器参数。扫描与观察所需的模拟账户凭据通过进程环境注入。执行配置、账本和状态文件各自有独立路径。Linux 服务和定时器示例位于 `deploy/`，使用前须核对账户、数据源、路径和文件权限。

- [模拟券商接口约定](docs/BROKER_CONTRACT.md)
- [订单与账户对账约定](docs/RECONCILIATION_CONTRACT.md)
- [研究路线](RESEARCH_ROADMAP.md)

## 个人看板

`/us` 是现有的状态页。新版提供独立的个人入口，用于查看连续 K 线和未结订单明细。个人入口只监听服务器的 `127.0.0.1:17808`，通过已授权的 SSH 本地转发访问。

部署文件位于 `deploy/paperbot-us-personal-dashboard.service`。使用单独的版本目录，将该版本的 `work/paperbot/dashboard.py` 放到服务配置指向的位置，并核对账户状态和归档路径。行情投影由量化观察服务的后置步骤生成，保存在该服务的私有状态目录。个人看板服务仅读取这些投影。

SSH 身份需要拥有到 `127.0.0.1:17808` 的转发许可。连接后，在浏览器打开 `http://127.0.0.1:17808/us`。

```text
ssh -N -L 127.0.0.1:17808:127.0.0.1:17808 <server-alias>
```
