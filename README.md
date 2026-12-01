# 宇宙万物观测站

第 2 题。系统接收官方 Flightgen 发出的分类树变更与批量观测对象，保存原始数据，并在同一个本地服务中提供观测台和回执核验。后端只用 Python 标准库和 SQLite，前端使用原生 HTML、CSS 和 JavaScript。

## 运行观测站

### Docker

在仓库根目录运行以下命令。Compose 默认构建 `linux/arm64` 应用，服务监听本机的 8000 端口。

~~~sh
docker compose up --build -d --wait app
curl -fsS http://127.0.0.1:8000/healthz
~~~

打开 [本地观测台](http://127.0.0.1:8000/)。应用可以独立启动，收到数据后显示观测结果。使用 `docker compose down` 停止服务，命名卷中的观测记录仍可供下次启动查询。

### 本机 Python

需要带 `sqlite3` 的 Python 3.12。无需安装额外包。

~~~sh
python -m observatory --host 127.0.0.1 --port 8000 --data-dir ./data --storage-bytes 20401094656
python -m unittest discover -s tests -v
~~~

## 接入官方生成器

从[官方候选人发题包](https://github.com/TD-ding/space/blob/main/%E5%AE%87%E5%AE%99%E4%B8%87%E7%89%A9%E8%A7%82%E6%B5%8B%E7%AB%99%E5%80%99%E9%80%89%E4%BA%BA%E5%8F%91%E9%A2%98%E5%8C%85.zip)解压镜像归档。将下面的路径替换为归档实际路径，加载后启动 Compose 的生成器 profile。

加载镜像前可在解压目录核对 `flightgen-image.tar` 的 SHA-256 为 `282dad9d5d847aac0b26de6aa8391da01aff9701b922e6510731a915833d87a5`。

~~~sh
docker image load --input "/path/to/宇宙万物观测站/flightgen-image.tar"
docker image inspect talkingdata/flightgen:exam-v4-f1
docker compose --profile generator up --build -d --wait
~~~

应用和生成器共用 Compose 网络。生成器容器使用 `http://app:8000/ingest` 投递，宿主机使用 9001 端口控制生成器。将下列内容保存为 `flightgen-demo.json`。每次重跑请换一个 `test_id`，以便单独查看该轮结果。

~~~json
{
  "workload": "objects",
  "target_url": "http://app:8000/ingest",
  "test_id": "demo-001",
  "seed": 42,
  "batch_size": 20,
  "workers": 4,
  "objects_per_second": 220,
  "rate_profile": "bursty",
  "ramp_seconds": 5,
  "duration_seconds": 45,
  "max_batches": 20000,
  "retries": 2,
  "objects": {"scenario": "evolving", "tree_every_batches": 10}
}
~~~

通过 `POST /start` 开始，查询 `GET /status` 直到运行结束，再下载回执。下列命令使用 Bash，Windows PowerShell 中将 `curl` 写为 `curl.exe`。

~~~sh
curl -fsS -X POST -H 'Content-Type: application/json' --data-binary '@flightgen-demo.json' http://127.0.0.1:9001/start
curl -fsS http://127.0.0.1:9001/status
# 等待状态响应的 state 为 finished
curl -fsS http://127.0.0.1:9001/receipt -o receipt.json
python scripts/verify.py receipt.json --base-url http://127.0.0.1:8000
~~~

回执核验默认使用严格模式。正常批次确认位图、持久化对象数和已确认的分类树版本应一致，故障注入应得到明确的 4xx 拒收。输出另列重复、拒收、重试和延迟，退出码 0 表示通过。

中断恢复测试可加 `--recovery`。它要求保留全部已确认记录，只允许额外持久化发生器发出但未收到响应确认的正常批次，并检查对象数和树版本是否落在回执所给的范围。可用 `--observed` 提供已保存的应用核验快照。

## 可重复压测

应用和生成器启动后，可用下面的命令运行 45 秒短测。工具为每次测试生成独立轮次 ID，定时并发查询概览、列表及无命中搜索，并下载官方回执进行核验。输出写到仓库外指定目录。

~~~sh
python scripts/benchmark.py --rate 220 --batch-size 20 --duration-seconds 45 --read-interval 2 --output-dir ../observatory-evidence
~~~

每轮输出 `report.json`、`receipt.json`、`verification.json`、`start.json` 和 `status.json`。`report.json` 分别记录配置发送速率、回执确认速率、写入请求延迟和读取采样。端口发生调整时，加上 `--app-url` 和 `--generator-url` 指定宿主机地址。Compose 内的投递地址默认仍为 `http://app:8000/ingest`。

## 浏览数据

- 用运行轮次筛选查看对象数、已入库消息、拒收和重复次数。图表展示截至该轮最近一次入库的 30 个分钟桶，并按当前分类树显示类型分布。
- 列表支持按名称或 ID 搜索、类型过滤和游标分页。行内时间取自源记录的观测时间。浏览器只加载当前页。
- 点击对象可查看属性、分类树版本、批次、观测序号及可选空间坐标。字段在浏览时按实际数据展示，可展开嵌套属性或查看完整的原始 JSON。坐标保留其坐标系和单位。
- `GET /api/summary?run=...` 返回轮次概览，`GET /api/objects` 支持 `run`、`q`、`type`、`limit`、`cursor`，`GET /api/object?id=...&run=...` 返回对象详情。搜索词最多 160 个字符。名称使用 SQLite 的基础大小写转换做子串匹配，标识按原文本匹配。

## 消息与分类

`POST /ingest` 接收 UTF-8 JSON。分类树消息是 `kind=types`，以 `revision` 连续推进，支持创建、改名和移动。观测消息是 `kind=objects`，包含 `batch_id`、`tree_revision` 和对象数组。对象通过所属轮次及稳定 ID 检索，关联的类型名称采用当前分类树，详情保留消息引用的树版本。未来版本依赖尚未到达时可以重试，符合当前约定的新类型和任意属性都能入库。

## 持久化与资源约束

每条消息按 `test_id`、消息种类和批次号或树版本定位。相同正文重放返回成功且不重复计入对象，同键异文返回冲突。分类树变更、对象索引、计数和压缩的原始正文在事务内提交，HTTP 成功响应发生在提交之后。

采用单进程和单台 SQLite，减少后台组件与常驻内存。WAL 让查询可在写入期间继续，`FULL` 提高成功确认的持久性，代价是事务提交受单写入路径和磁盘同步速度限制。默认限制 24 个 HTTP 工作线程、每个正文 8 MiB、在途正文总量 64 MiB。写入拥塞或磁盘到达高水位时返回可重试错误，回执可用来定位发送端已经确认的范围。

| 进程或存储 | Compose 配置 |
| --- | --- |
| 观测站 | 4 vCPU、4 GiB 内存，禁用额外 swap |
| 生成器 | 单独的 1 vCPU、256 MiB 内存，禁用额外 swap |
| 应用磁盘 | 评测预算 20 GiB。默认应用软高水位 19 GiB，给 SQLite 卷以外的容器开销留 1 GiB。超过写入预算时拒绝新写入，保留已确认数据。实际容器磁盘容量由运行环境限制。 |

应用运行在只读容器根文件系统，数据写入 `/data` 命名卷。测试前可通过 `OBS_HOST_PORT`、`OBS_GENERATOR_PORT` 调整宿主机端口。日常本机调试可以改 `OBS_PLATFORM`，评测使用默认 ARM64 配置。

## 取舍与已知限制

- 类型分布与分钟计数在写入事务内更新，查询时无需遍历整批原文。列表采用游标分页。按名称或 ID 的子串搜索在大轮次上可能扫描候选行，未提供任意属性全文索引。
- 原始消息压缩后按批保存，对象详情只解压对应批次。这样保留了 evolving 场景逐轮出现的未知属性，代价是读取详情的耗时受单批大小影响。
- 位置按源记录的坐标系和单位展示。跨坐标系比较需要另外定义坐标转换。
- 应用面向单机 Docker 验收，Compose 只将端口发布到宿主机回环地址。磁盘采用应用高水位和容器日志轮转，部署环境仍应为命名卷提供足够额度。

## 已验证结果

以下是不同运行路径的历史短测。生成器均配置 220 对象/秒。确认速率按回执的实际对象数与运行耗时计算。两次运行的路径和结束条件有所不同，数字用于描述各自观察结果。

| 环境 | 已确认批次 / 对象 / 树版本 | 耗时 | 确认速率 | 平均 / 最大生成器请求延迟 |
| --- | ---: | ---: | ---: | ---: |
| Windows 上模拟 Linux ARM64，应用和生成器通过 Compose | 145 / 2,900 / 15 | 21.685 秒 | 133.7 对象/秒 | 42.11 / 109.30 毫秒 |
| Windows 原生 Python 应用，容器内 ARM64 生成器 | 260 / 5,200 / 26 | 22.827 秒 | 227.8 对象/秒 | 6.11 / 22.00 毫秒 |

模拟 ARM64 的 Compose 运行核验了 4 次重复与 2 次拒收，正常请求零重试。应用重启后，核验接口响应逐字节一致。Windows 原生应用路径核验了 5 次重复与 4 次拒收。此前在 Windows 及 Linux 容器各通过 28 项单元测试。ARM64 容器验证使用 Windows 主机模拟，Apple Silicon 原生的吞吐和延迟尚待实测。

## 目录

| 路径 | 内容 |
| --- | --- |
| `observatory/` | HTTP、Flightgen 协议解析及 SQLite 存储 |
| `web/` | 浏览器观测台 |
| `scripts/verify.py`、`scripts/benchmark.py` | 官方回执核验与可重复压测 |
| `tests/` | 协议、存储、HTTP 和静态服务测试 |
| `Dockerfile`、`compose.yaml` | ARM64 默认构建、资源限制和可选生成器 |
