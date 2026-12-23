# PVM 部署指南

本目录包含 PVM 控制器（`agentpvm`）的全部生产部署物料。控制器有两种服务形态，共用一个二进制：

| 服务 | 命令 | 默认端口 | 说明 |
|---|---|---|---|
| API 服务器 | `agentpvm api` | 8080 | E2B 兼容 REST 控制面（`/api`），WebUI 后端 |
| WebUI 服务器 | `agentpvm webui` | 3000 | 嵌入式 Nuxt 3 仪表盘，与 api 同套路由 |
| envd 兼容面（可选） | 随 api 启动 | 49982 / 49983 | `PVM_ENVD_ENABLED=1` 时拉起，见下文"envd 暴露面" |

三种部署方式任选其一。

## 1. 裸机 + systemd（推荐）

```bash
sudo bash deploy/install.sh
```

安装器是幂等的：构建二进制装入 `/usr/local/bin`（可用 `PREFIX=/opt/pvm` 覆盖），安装
`deploy/systemd/agentpvm-{api,webui}.service`，并把 `deploy/pvm.env.example` 拷贝为
`/etc/pvm/pvm.env`（0600，root:pvm）。

**首次启动前必须编辑 `/etc/pvm/pvm.env`**：

```bash
sudo sed -i "s/__GENERATE_ME__/$(openssl rand -hex 32)/" /etc/pvm/pvm.env
sudo systemctl enable --now agentpvm-api agentpvm-webui
```

`API_SECRET` 未设置时 API 服务器拒绝启动。其余变量见 `pvm.env.example` 内注释。

源码安装和升级需要 Linux、Go 1.23+（`go.mod` 最低版本）及预生成的 WebUI 和 eBPF 产物。UML 内核由控制器自行管理。先在仓库根目录以普通用户运行以下命令，再执行安装或升级。WebUI 构建需要 Node.js 和 pnpm，eBPF 构建需要 clang、LLVM 和 libbpf 头文件。

```bash
(cd webui && pnpm install --frozen-lockfile && pnpm run generate)
go generate ./internal/network
```

其他子命令：

| 命令 | 作用 |
|---|---|
| `sudo ./deploy/install.sh --upgrade` | 构建新版二进制，备份旧版和配置，合并新增默认项并重启已启动服务。检查服务实际运行的二进制和 `/healthz`，失败时自动恢复备份 |
| `sudo ./deploy/install.sh --rollback /etc/pvm/upgrades/<备份>` | 恢复二进制、配置、服务文件和备份记录中的运行服务 |

| `./deploy/install.sh --uninstall` | 移除二进制与 systemd 单元（保留 `/etc/pvm/pvm.env` 与状态数据） |
| `./deploy/install.sh --docker` | 打印 Docker Compose 用法 |
| `./deploy/install.sh --help` | 帮助 |

自定义 `PREFIX` 或 `PVM_INSTALL_ENV_DIR` 时，升级前须让已加载的 systemd unit 指向同一套二进制和配置文件。自定义监听地址或启用 HTTPS 时，可通过 `PVM_INSTALL_API_HEALTH_URL` 和 `PVM_INSTALL_WEBUI_HEALTH_URL` 指定就绪探测地址。
若任务正在恢复、恢复盘仍待接收、正在采集在线 raw 磁盘，或快照的临时冻结仍待恢复，版本回滚会保留当前版本。待当前版本完成这些操作后，再降级二进制。

## 2. Docker Compose

```bash
# 必须在仓库根执行：compose 文件位于 deploy/，构建上下文指向仓库根
docker compose -f deploy/docker-compose.yml up -d
```

单镜像两个服务：`api`（:8080，带 healthcheck，`webui` 依赖其健康后启动）与
`webui`（:3000）。容器内 UML 内核需要 `NET_ADMIN` 与非限制 seccomp——沙箱隔离由
UML 自身提供，不依赖容器运行时。

CI 已把 WebUI 预生成到 `webui/.output` 时，设 `WEBUI_PREBUILT=1` 构建参数可跳过
Node/pnpm 阶段。

## 3. 手动

```bash
go build -o agentpvm ./cmd/agentpvm
go build -o bin/umlctl ./cmd/umlctl
API_SECRET=$(openssl rand -hex 32) ./agentpvm api -port 8080
```

## 环境变量

| 变量 | 必填 | 说明 |
|---|---|---|
| `API_SECRET` | ✅ | `/api` Bearer 与 E2B 兼容 `X-API-KEY` 的共享密钥；设置后 envd 面同样要求 Bearer |
| `PVM_STATE_ROOT` |  | 状态根（默认 `/var/lib/pvm/state`） |
| `PVM_AUDIT_ROOT` |  | 审计账本根（默认 `/var/lib/pvm/audit`） |
| `PVM_CGROUP_ROOT` |  | cgroup 根（默认 `/var/lib/pvm/cgroup`） |
| `PVM_ENVD_ENABLED` |  | `1` 时随 api 拉起 envd 兼容监听器 |
| `PVM_ENVD_ADDR` |  | envd 绑定地址，**默认 `127.0.0.1`**；仅在有认证的网络环境下改为 `0.0.0.0` |
| `PVM_ENVD_PORT` / `PVM_ENVD_WS_PORT` |  | envd Connect-JSON / WebSocket 端口（默认 49983 / 49982） |
| `PVM_METRICS_NOAUTH` |  | `1` 时 `/metrics` 免认证（仅供无头抓取器） |
| `PVM_PPROF` |  | `1` 时暴露 `/debug/pprof`（始终要求 Bearer） |
| `PVM_REGISTRY_INSECURE` |  | 允许 http 私有 registry 拉取镜像 |
| `PVM_NETWORK_POOL` |  | 子网分配池（默认 `10.64.0.0/12`） |
| `PVM_APPROVAL_WEBHOOK_URL` |  | 审批工单 webhook 通知地址 |

## 健康检查

```bash
curl -s http://127.0.0.1:8080/healthz          # 存活 + uptime
curl -s http://127.0.0.1:8080/version          # 版本
curl -s -H "Authorization: Bearer $API_SECRET" http://127.0.0.1:8080/metrics
```

## envd 暴露面（安全）

envd 兼容面可直接执行 guest 命令、读写任务工作区，因此：

- 默认只绑定 `127.0.0.1`（`PVM_ENVD_ADDR` 控制）；
- 只要设置了 `API_SECRET`，两个端口都要求 `Authorization: Bearer <API_SECRET>`。

远程 SDK 需要访问 envd 时：`PVM_ENVD_ADDR=<内网地址>` + 强 `API_SECRET`，且走 TLS
或受信网络（SDK 对非回环地址强制 https）。

## 目录内容

```
deploy/
├── install.sh              # 幂等裸机安装器（见上）
├── pvm.env.example         # 环境变量模板 → /etc/pvm/pvm.env
├── docker-compose.yml      # api + webui 双服务编排
├── Dockerfile              # 多阶段构建（可选 WebUI 预生成）
└── systemd/
    ├── agentpvm-api.service
    └── agentpvm-webui.service
```

## 生命周期、外部卷和诊断

- TaskSpec 可设置 `workspace.rootfs_size_mb`、`[runtime.io]` 中的 `read_bps`、`write_bps`、`read_iops`、`write_iops`，以及 `lifecycle.reclaim_memory_mb`、`lifecycle.reclaim_after`。扩容使用私有 ext4 副本，需要 `resize2fs`。I/O 限额使用本地块设备上的 UML ubd 和 cgroup v2。回收使用支持 `memory.reclaim` 的宿主内核。
- E2B 创建支持 `rootfsSize`、`restartPolicy=on-failure`、`restartLimit`、`postStart` 和 `preStop`。重启使用同一节点和可写盘，按退避消耗总重试预算。TaskSpec 的 `lifecycle.post_start` 和 `lifecycle.pre_stop` 同样经 guest 控制台执行，结果由 guest 报告。到期回收为 `pre_stop` 保留最多 30 秒。等待超时或钩子工作槽已满时，回收仍会继续。
- `network.require_policy_ready` 验证 TAP、相应策略链和已配置 DNS 学习代理就绪后再启动 guest。配置 `PVM_DNS_UPSTREAMS` 后，学习器只接受配置中的解析器。TAP 清理失败时会留在状态目录的 `.tap-leases` 隔离列表，清除残留网络规则后可移除对应的 `.quarantine` 或遗留 `.in-use` 文件。
- TaskSpec 启动时记录卷驱动、挂载路径和宿主设备及 inode。深度暂停要求卷在最后一次分离后仍保留宿主挂载。恢复和磁盘回滚会核对卷身份记录。已有历史快照若没有卷身份记录，沿用原来的恢复行为。
- 管理员可通过 `PUT /api/tasks/:id/live-volumes/:volume` 挂载已配置的 NFSv4 导出，默认只读，并用 `DELETE` 卸载。guest 需要网络连通性、NFSv4 内核支持和 `mount.nfs`。API 返回 guest 报告的挂载结果。管理员可通过 `GET /api/storage/s3/:volume?key=...` 获得配置桶及前缀下的五分钟 HTTPS 读取链接。宿主需要 AWS CLI 和该前缀的读取权限。
- 模板分页保留数组响应，并通过 `X-Total-Count`、`X-Next-Offset` 传回页信息。构建状态包含构建 ID、阶段和失败阶段。可用 `OTEL_EXPORTER_OTLP_ENDPOINT` 或 `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` 配置 HTTP/JSON 追踪，并用 `PVM_LIFECYCLE_WEBHOOK_URL` 启用带幂等键的生命周期通知。
- `POST /api/tasks/:id/mcp` 提供只读状态、快照和指标。用 `PVM_MCP_ENABLED=1` 全局启用，或在 E2B 创建请求中提供 `mcp` 配置。请求使用任务 API 的认证及租户约束。

## 共享存储和 Kubernetes 灰度

每个实例通过 `PVM_CLUSTER_ROOT` 使用同一受信任的共享目录。共享文件系统必须支持跨节点 `flock`、原子重命名与目录同步。目录对集群服务账户可写，权限设为 0700 或 0770。systemd 安装由 API 服务注册 worker，WebUI 提供相同的 HTTP 路由。每个 worker 需要唯一的 `PVM_CLUSTER_WORKER_ID`、并发运行槽位 `PVM_CLUSTER_SLOTS`、本机 UML 内核和可写 cgroup v2。所有参与同一任务的 worker 使用相同架构。

| 管理员 API | 用途 |
|---|---|
| `GET /api/cluster` | 查看节点、任务状态、运行节点和 sandbox ID |
| `POST /api/cluster/jobs` | 提交 `{"template":"…","cpu":1,"memoryMB":512}`，发布并校验模板磁盘制品 |
| `PUT /api/cluster/nodes/:id` | 用 `{"drain":true}` 停止新调度。故障时先隔离旧节点并确认其 guest 已停止，心跳过期后再提交 `{"fenced":true}` |
| `POST /api/cluster/jobs/:id/backup` | guest 关机且宿主确认 cgroup 已清空后生成可校验的磁盘恢复点 |
| `POST /api/cluster/jobs/:id/park` | guest 正常关机后生成磁盘恢复点并释放节点槽位 |
| `POST /api/cluster/jobs/:id/resume` | 重新调度已 park 的任务，优先选择其他节点 |
| `POST /api/cluster/jobs/:id/recover` | 从已隔离节点的最后一个磁盘恢复点重新调度 |
| `POST /api/cluster/jobs/:id/forget` | 移除已停放、待调度、已确认未启动或已隔离节点上的任务记录 |

跨节点恢复会返回新 worker 和新 sandbox ID。客户端在新 worker 的地址上重新连接。内存和外部卷随同节点恢复使用原运行时。共享磁盘按摘要保存，worker 首次读取后保留校验过的本地副本。

WebUI 的「集群」页提供节点心跳和调度状态、作业与恢复点查询、作业提交以及备份、停放和恢复入口，需要主 API 密钥。「任务」页的快照对话框可选择仅捕获文件系统、设置保留时长，并查看内存捕获结果和父快照。

`deploy/helm/picovm` 包含 API Deployment 和可选的 UML worker StatefulSet。安装时提供镜像、API Secret、控制面数据 PVC 和 `tls.existingSecret` 指定的 TLS Secret。启用 worker 时另外提供 RWX 共享 PVC、本机内核路径和 cgroup v2。证书须覆盖客户端使用的控制面 Service 和各 worker Pod DNS 名称，客户端须信任签发 CA。管理 API 和 envd RPC 使用 HTTPS，envd 版本端口使用 WSS。裸机可用 `PVM_TLS_CERT_FILE` 和 `PVM_TLS_KEY_FILE` 配置同样的传输保护。Go SDK 连接启用了 TLS 的本机 envd 时，可调用 `NewEnvdClient(host, task).WithHTTPS()`。

Helm worker 使用 Pod UID 作为逻辑名称，每次 worker 进程重启都会获得新的节点注册。`/api/cluster` 的节点记录通过 `worker` 给出逻辑名称，通过 `address` 给出 DNS 地址。处理故障任务时，用旧任务记录中的节点 ID 执行隔离和恢复。用 `workers.partition` 控制发布到哪些 ordinal。升级 worker 前通过 API 排空，停驻需要保留的任务后再降低 partition。
