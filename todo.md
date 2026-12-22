# CubeSandbox v0.5.0 → v0.8.0 借鉴实施清单

来源：腾讯 CubeSandbox `v0.5.0..v0.8.0`（769 提交）改动分析，筛选与 PVM 单机形态相关、可落地的数据面正确性 / egress 安全 / 生命周期语义 / 快照一致性经验。
分支：`feat/cubesandbox-lessons`（基于 `main`，含已推送的 `4b72197` console 退出码修复）。
日期：2026-11-27。

状态标记：`[x]` 已完成 / `[=]` 自查后确认 PVM 已具备，无需改动 / `[~]` 部分完成（余项见说明） / `[ ]` 后续专项。

## 一、高优先级：正确性与安全自查修复

### 1. [x] shell 脚本 SIGPIPE 幂等问题
- Cube 参考：`8ca7ed6e`（`ip rule show | grep -q` 在 `pipefail` 下生产者收到 SIGPIPE(141)，"已存在"被误判为缺失，周期任务重复添加）。
- 实施：存在性判定改为进程替换 `grep -q ... <(生产者)`（生产者退出码不再参与 pipefail 判定）；`find | head` 改为 `find -print -quit`；`curl | grep | head | awk` 改为不提前退出的 `awk 'NR == 1'`。
- 改动文件：`deploy/install.sh`、`deploy/collect-logs.sh`、`scripts/test_{integration,io_perf,pkg_install}.sh`、`tests/{29,30,32,35,37}_*.sh`（共 10 个脚本约 25 处）。`echo "$小变量" | grep -q` 断言与 `pgrep | head || true` 无实际风险，未做无关改写。
- 验证：全部脚本 `bash -n` 通过；大输出 + pipefail 下行为等价性实测通过。

### 2. [=] host-mount 白名单安全
- Cube 参考：`5c7025f3`。PVM 现状：`internal/volume/hostmount.go` 已全覆盖且更强（Clean、边界斜杠、回写规范化路径、拒绝根前缀、symlink 解析 + TOCTOU 防护、空白名单默认全禁）。**无需改动。**

### 3. [x] API 状态映射与生命周期语义
- 未知/终态状态映射 `unknown`，不再 fallback 到 running：`e2bSandboxState`（`internal/api/e2b_compat.go`），白名单 running/pending/provisioning/ready/resuming→running、suspended→paused、其余→unknown（Cube `28301e32`）。
- Connect 在 Resume 并重新 LoadState 之后统一做终态复查，拒绝"恢复过程中退出"的沙箱（Cube `cbaf1212`）。
- `/api/exec` 新增终态门禁：`taskUnusableForExec`（Terminal/Failed/Quarantined → 409）；suspended 任务的既有行为不变（Cube `28301e32` 的默认拒绝纪律）。
- 列表稳定排序：StartedAt 降序 + ID 升序平局键（Cube `b8a57318`）。
- Resume 幂等：`lifecycle.Manager.Resume` 对已 Running 任务返回 nil（基于最新状态），其余非 Suspended 仍 `ErrInvalidTransition`（Cube `cfb7f501`）；`/api/tasks/:id/resume` 随之对已运行任务返回 200。
- 删除不存在沙箱返回 404：自查确认原本已具备（`e2b_compat.go` 的 `os.ErrNotExist` 映射 + 既有测试）。

### 4. [~] TAP 复用清理门槛与 egress DNS/策略
- 已完成：DNS `learn_ttl` 增加 24h 硬上限（`dnslearn.MaxLearnTTL`，`SetLearnTTL` clamp + `dns_egress.go` REST 校验拒绝 >24h），对应 Cube `e22c54e8` 的 86400s 上限；300s 下限自查确认原本已具备。
- 自查确认已具备：显式策略更新的代际撤销（`egress/gateway.go` `SetPolicy` generation + 关闭旧隧道 + 竞态窗口拦截，对应 Cube `bbaa495c`）；DNS 学习配置更新与 Gateway 策略收紧是两条独立路径，语义已在代码中明确。
- **后续专项**：TAP/warm-pool 的 Active→Cleaning→Ready 清理门槛与三次失败隔离（Cube `26658175`/`e509b41a`）。PVM 现状：`container/manager.go detachNet` 清理失败仅告警即释放 IPAM、`pool/manager.go Release(id,true)` 直接置 Ready、`dnslearn.Close` 不清 whitelist map。需要引入池级资源清理生命周期接口与隔离队列，属较大重构，单独立项。

### 5. [x] pause/resume 后指标与元数据保留
- `state.ContainerState` 新增 `Template`/`CPUCount`/`MemoryMB` 持久化字段（含 `snapshotLocked` 快照拷贝），E2B create 写入原始 templateID 与规格；Info/List 经 `sandboxTemplateID` 回退读取——修复"暂停后 Info 把 sandbox 名当模板、规格恒为 0"（对应 Cube `#1861`、`#1801` 类问题）。
- `DeepResume` 成功后按 `IdleTimeout` 重新 `Arm`（此前 DeepPause Disarm 后无人恢复，深恢复任务永久豁免 auto-pause）。
- 指标 epoch 复合身份（Cube `7f0a2237`）：**不适用**。PVM 指标为 Prometheus 拉取模型、同步读 `/proc`，无异步样本缓存与 guest-internal generation 序列，不存在该 bug 的滋生条件。

## 二、中优先级：数据面与运行时

### 6. [=] console 背压与长行边界
- 自查结论：PVM console 为 ring buffer + 拉取模型（`Since`/`Tail`），无推送队列与独立日志 worker，Cube `bfc2108a` 的背压 worker 退出问题与 `29d7e92b` 的 datagram 截断问题在架构上不成立；超长行/跨 wrap 的字节精确性已有 `TestRingTwoSegmentReadCrossesWrap` 等覆盖。无代码改动。

### 7. [x] 三值 timeout 语义与运行时 set_timeout
- `parseSandboxTimeout`：`未设置`=服务端默认 5min、`0`=立即超时（此前 0 被并入默认值，丢失调用方意图）、`-1`=never、`N>0`=N 秒（Cube `4166d3ad`）；create/connect 共用同一解析。
- `/sandboxes/:id/refreshes` 支持 `duration=-1` 清除 Deadline（运行时 NEVER_TIMEOUT），普通 refresh 可重新武装（Cube `#743/#850`）。
- 创建 RPC 与 idle TTL 解耦、watchdog 对零 Deadline 不回收：自查确认原本已具备。

### 8. [-] 快照与 rootfs 一致性（评估记录）
- **FS-only 快照**（Cube `bd038dea`）：大特性（产物格式、FIFREEZE/FITHAW、冷启动恢复、挂载计划层），单独立项。
- **崩溃 rootfs fsck 到干净**（Cube `63f56984`）：PVM 根盘为 qcow2 CoW overlay，直接 `e2fsck` 需 qemu-nbd 挂载穿透，方案不同，暂缓。
- 挂载计划层：PVM TaskSpec Mounts 为声明式配置，冷启动/恢复共用 spec，无 Cube 的两条渲染路径漂移问题。

## 三、E2B 兼容性补强（后续专项）

### 9. [ ] 兼容性杂项
- `/v2/sandboxes` + `/v2/sandboxes/{id}/connect`（Cube #1800）。
- `Sandbox.fork` / `is_running`（#1649/#2159）。
- Connect 流 gzip 审查（#1083）；egress 凭据注入单条上限 2048 字节（#1606）；慢首包上游代理超时提升（#1655）。

## 验证记录（2026-11-27）

- `go test ./internal/api/ ./internal/lifecycle/ ./internal/state/ ./internal/network/dnslearn/ ./internal/console/ ./internal/policy/` 全部通过。
- 新增测试：`e2b_compat_state_test.go`（状态映射/列表排序/refresh -1/connect 终态/Info 模板规格）、`exec_terminal_test.go`（4 种不可用状态 409）、`resume_idempotent_test.go`、`ttl_cap_test.go`；更新 `TestParseSandboxTimeout` 的 0 语义。
- 环境限制说明：本环境无 clang/llvm，`internal/network` 的 bpf2go 生成物缺失；api/dnslearn 测试通过本地临时 stub 编译验证后已删除 stub（未提交）。shell 脚本改动仅做语法与行为等价验证，集成测试需 CI/真实内核环境。
- 本文件改动的 Go 文件 gofmt 干净（`e2b_server.go` 946 行附近的 gofmt 差异为仓库历史遗留，未触碰）。
