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

应用和生成器启动后，可用下面的命令运行 45 秒短测。工具为每次测试生成独立轮次 ID，定时并发查询概览、列表及无命中搜索，并下载官方回执进行核验。运行记录保存在 Git 已忽略的 `captures/`。

~~~sh
python scripts/benchmark.py --rate 220 --batch-size 20 --duration-seconds 45 --read-interval 2 --output-dir captures
~~~

每轮输出 `report.json`、`receipt.json`、`verification.json`、`start.json` 和 `status.json`。`report.json` 记录目标和确认速率、写入请求延迟、结束时中断的请求、读取采样及搜索分段响应数。严格核验失败时，报告附上恢复核验，进程仍保留严格失败退出码。端口发生调整时，加上 `--app-url` 和 `--generator-url` 指定宿主机地址。Compose 内的投递地址默认仍为 `http://app:8000/ingest`。


要复现批大小对比及持续加压，保持同一 Compose 资源配置，再依次运行以下命令。各档完成后从对应的 `report.json` 读取实际确认速率，运行中可用 `docker compose stats --no-stream app generator` 采集 CPU 和内存，通过 `GET /healthz` 采集 SQLite 文件大小。

~~~sh
python scripts/benchmark.py --rate 1000 --batch-size 20 --duration-seconds 45 --max-batches 20000 --output-dir captures
python scripts/benchmark.py --rate 1000 --batch-size 100 --duration-seconds 45 --max-batches 20000 --output-dir captures
python scripts/benchmark.py --rate 3000 --batch-size 100 --duration-seconds 180 --max-batches 20000 --output-dir captures
~~~

在独立测试项目中复现中断时，可加 `--test-id recovery-demo` 启动一轮。确认发生器已收到正常批次的回执后，从另一个终端运行 `docker compose kill -s SIGKILL app` 和 `docker compose start app`。保留原数据卷，用 `GET /healthz` 确认应用恢复健康，等待生成器 `GET /status` 的 `state` 为 `finished` 并确认压测脚本已保存回执，再用 `python scripts/verify.py captures/recovery-demo/receipt.json --recovery` 核对。重跑要换新的轮次 ID。

## 浏览数据

- 用运行轮次筛选查看对象数、已入库消息、拒收和重复次数。图表展示截至该轮最近一次入库的 30 个分钟桶，并按当前分类树显示类型分布。
- 列表支持按名称或 ID 搜索、类型过滤和游标分页。子串搜索可能分段返回，本段无匹配时也能通过「继续搜索」查看后续候选。行内时间是源记录的观测时间，浏览器只加载当前页。
- 点击对象可查看属性、分类树版本、批次、观测序号及可选空间坐标。字段在浏览时按实际数据展示，可展开嵌套属性或查看完整的原始 JSON。坐标保留其坐标系和单位。
- `GET /api/summary?run=...` 返回轮次概览，`GET /api/objects` 支持 `run`、`q`、`type`、`limit`、`cursor`，`GET /api/object?id=...&run=...` 返回对象详情。搜索词最多 160 个字符。名称使用 SQLite 的基础大小写转换做子串匹配，标识按原文本匹配。如果响应有 `scan_limited: true` 和 `next_cursor`，后续候选仍可查询，即使当前 `items` 为空。只有游标耗尽才表示搜索完成。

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

- **未知内容与未知协议。** 接收端只校验会影响归属、分类、索引和去重的关键字段。符合现有 `types` 和 `objects` 格式的新增类型和不熟悉的嵌套属性会随原文完整保存。无法识别的消息种类、分类动作或不合法的必填结构会收到 HTTP 422，当前没有未解码消息的归档入口。扩展其他协议时，可以增加版本化适配器和限额隔离区，并为新格式单独验证确认语义。
- **单机持久化与容量。** SQLite WAL 和 `synchronous=FULL` 让原文、对象索引和计数在同一事务提交，便于用回执对账与重启恢复。单写入路径的持续吞吐受到同步提交和批大小影响。实测累计 203,320 个对象占约 149.6 MiB，19 GiB 是应用写入高水位，实测尚未覆盖接近 20 GiB 的满载运行。若测得提交频率成为瓶颈，先比较合并提交，再评估持久接收日志或 PostgreSQL。更换存储后仍需复验已确认数据的恢复。
- **HTTP 并发与重试。** 单进程使用有界并发，默认最多 24 个工作线程、8 MiB 单请求体和 64 MiB 在途请求体。拥塞时返回 503，提交成功才确认。当前接收带 `Content-Length` 的 UTF-8 JSON。主动停机实验保住了已确认数据，发生器在故障窗口内用尽重试并结束该轮，恢复后需要发起新轮次。当前吞吐数据来自 Windows 上的 ARM64 仿真 Compose，Apple Silicon 原生吞吐及更长时间的稳定运行需要另测。
- **检索与展示。** 列表和类型筛选用索引与游标分页，精确 ID 用主键查询。名称和 ID 的子串搜索每次最多检查 4,096 个候选，返回继续搜索的游标，整个大轮次可能需要多次请求。详情按需读取原批次，读取成本随批大小增加。任意属性检索、跨坐标系可视化以及跨轮次的同一对象关联都需要额外的索引或明确的领域语义。

## 已验证结果

### ARM64 Compose 短测

应用与官方生成器均运行在 Windows Docker Desktop 模拟的 Linux ARM64 容器中，使用上表的 CPU、内存和磁盘配置。各轮使用种子 42、4 个发送工作线程、5 秒爬升、45 秒运行，每十个批次触发一次类型树演进。查询探针与写入并发运行。

| 配置速率 | 每批对象 | 确认批次 / 对象 | 确认对象/秒 | 生成器请求延迟平均 / 最大 | 核验 |
| ---: | ---: | ---: | ---: | ---: | --- |
| 220 对象/秒 | 20 | 307 / 6,140 | 136.44 | 39.06 / 103.10 ms | 严格通过，31 个树版本，6 次重复，4 次故障注入被拒 |
| 1,000 对象/秒 | 20 | 723 / 14,460 | 321.32 | 53.69 / 156.12 ms | 恢复模式通过，收尾时有 1 个批次已提交但未收到确认 |
| 1,000 对象/秒 | 100 | 239 / 23,900 | 531.09 | 105.06 / 288.98 ms | 严格通过，正常请求零重试、超时、429 或 5xx |

第二轮实际收到 724 个正常批次，数据库保存 724 批、14,480 个对象，包含全部 723 个已确认批次。严格核验报告一批回执差异，恢复核验通过。

| 配置速率 / 批大小 | 概览 p95 | 列表 p95 | 无命中搜索 p95 |
| --- | ---: | ---: | ---: |
| 220 / 20 | 172 ms | 204 ms | 156 ms |
| 1,000 / 20 | 219 ms | 172 ms | 265 ms |
| 1,000 / 100 | 218 ms | 172 ms | 391 ms |

各路由每轮采样 23 次，均无读错误。每批 100 对象一轮的确认吞吐是每批 20 对象一轮的约 1.65 倍。每十批更新树的配置保持相同，因此大批次同时减少了每个对象摊到的树变更次数。

### ARM64 Compose 持续加压

宿主机为 Windows，AMD Ryzen 9 8940HX，Docker Engine 29.10.1、Compose 5.8.1。应用和发生器均使用容器资源上限，使用 Linux ARM64 模拟运行。目标 3,000 对象/秒、每批 100 对象，运行 180.001 秒，实际确认 1,572 批和 157,200 个对象，确认吞吐 873.328 对象/秒。生成器请求平均 / 最大延迟为 137.34 / 405.72 ms，正常写入无重试、网络错误、超时、429 或 5xx。

数据库保存了发送的全部 1,576 个正常批次、157,600 个对象和 158 个树版本。结尾有 4 个请求在时限处中断，均已提交但发送端尚未记录确认。严格核验如实报告 4 个额外批次，恢复核验通过，已确认数据缺失为 0。33 次重复注入均确认，27 次故障注入均得到 4xx，故障批次未持久化。

这一轮测量的是优化前的子串查询。概览和第一页列表各 90 次均成功，p95 为 265 和 234 ms。无命中搜索 90 次中有 51 次成功，成功请求 p95 为 1,250 ms，其余 39 次返回 HTTP 503。它暴露了全范围子串扫描对大轮次的影响。

持续加压时采集了 51 次 Docker Stats。观测到的应用 CPU / 内存采样峰值为 229.56% / 172.4 MiB，生成器为 4.32% / 37.14 MiB。该组测试结束时各轮累计入库 203,320 个对象，SQLite 文件合计 156,866,856 字节，约 149.6 MiB。

### 同一数据卷的子串查询改进

持续加压轮次的 157,600 个对象全部留在同一数据卷。停写后，用相同的无命中搜索比较两版。原整段扫描的 12 次请求均返回 HTTP 503，耗时 1,261–1,286 ms。改为每次最多检查 4,096 个候选对象后，12 次首段请求全部返回 HTTP 200，首段耗时中位数 74.205 ms，最大 85.278 ms。

跟随游标遍历完整轮次，无命中查询的 39 段均返回 HTTP 200，逐段耗时 p95 为 93.369 ms，最终无匹配。搜索已知最早对象也遍历了 39 段，只返回唯一的预期对象，逐段 p95 为 94.829 ms。首段耗时、逐段耗时和全轮搜索总耗时是不同指标。这组同卷对比发生在停写后，前节结果来自同时接收数据的持续加压。

### 正在写入时强制终止并恢复

另一轮以目标 1,000 对象/秒、每批 100 对象运行。应用确认 12 批后只终止应用容器的进程，并用同一个容器和数据卷重启。从发出终止命令到健康接口恢复用时 5.719 秒。恢复后仍可查到所有 12 个已确认批次、1,200 个对象和 2 个已确认的树版本，恢复核验通过。重放批次的完整旧正文返回 HTTP 200 和重复标记，新增对象为 0。

发生器尝试发送 20 批，在中断期间记录 24 次网络错误、16 次重试，并在用尽重试后以 `tree_error` 结束该轮。这个结果反映了接收端重启后的持久化恢复，也记录了发生器在这一停机窗口内的续送限制。

搜索改进后的最终镜像重新启动真实发生器。该轮以目标 1,000 对象/秒、每批 100 条持续 45.001 秒，严格核对了 244 批、24,400 个对象，实际确认 542.21 对象/秒。正常写入无错误或重试，三个并发读探针各成功 23 次，其中无命中探针收到 18 次可继续的搜索分段。

### 历史复核和平台范围

此前一期同为 Windows 上模拟 ARM64 的 Compose 短测确认 145 批、2,900 个对象与 15 个树版本，耗时 21.685 秒，约 133.7 对象/秒。重启后核验响应逐字节一致。Windows 原生 Python 应用配合容器内 ARM64 生成器的短测确认 260 批、5,200 个对象与 26 个树版本，耗时 22.827 秒，约 227.8 对象/秒。两次运行的路径和结束条件不同。当前 Windows 和模拟 Linux ARM64 容器的全量 39 项测试均通过。

容器功能与吞吐验证使用 Windows 上的 ARM64 模拟，Apple Silicon 原生的吞吐和延迟尚待实测。

## 目录

| 路径 | 内容 |
| --- | --- |
| `observatory/` | HTTP、Flightgen 协议解析及 SQLite 存储 |
| `web/` | 浏览器观测台 |
| `scripts/verify.py`、`scripts/benchmark.py` | 官方回执核验与可重复压测 |
| `tests/` | 协议、存储、HTTP 和静态服务测试 |
| `Dockerfile`、`compose.yaml` | ARM64 默认构建、资源限制和可选生成器 |
