# 详细设计（第一版）

范围与《系统设计（第一版）》《模块接口（第一版）》一致。技术组件以《技术选型（第一版）》为准。本文给出可实现的对象、公式、调用和失败行为。

存储不在范围内。kube-scheduler 负责 Pod 放置。本系统不处理作业之间的依赖。用户不填写 request、limit、allocation，不上传 YAML。

## 1. 角色与输入

两类人，输入不同。

管理员配置租户。租户是一个 Namespace。管理员在该 Namespace 中创建 ResourceQuota，至少包含 CPU 与内存两项：

```text
quotaCpu    = ResourceQuota.spec.hard["requests.cpu"]
quotaMemory = ResourceQuota.spec.hard["requests.memory"]
```

缺少其中任意一项的 Namespace，不能作为作业的租户。quota 是该租户 CPU、内存的上限，也是系统计算作业 limit 的输入。用户不能在页面上修改 quota。

用户只提交作业。页面字段为引擎、租户、权重、脚本。

- 引擎：spark 或 flink。
- 租户：已有合格 ResourceQuota 的 Namespace。
- 权重：正数，缺省 1。只参与同一租户内的 fair share。
- 脚本：Spark 为 SQL 或 PySpark 文件，Flink 为作业 jar。

request、limit、allocation 都由系统计算。用户曾经可能把 request 和 limit 填得偏大，导致 allocation 无法降到真实 usage 附近。因此这两项不接受用户输入。request 固定为最小可运行规模，limit 由该租户的 quota 与集群 Capacity 推出。

## 2. 集群、租户与 Pod 规格

```text
capacityCpu、capacityMemory
```

来自节点 allocatable 之和。CPU 计算使用放大后的容量，内存不放大。

```text
α = 1.5
capacityCpuEffective = capacityCpu × α
Qcpu    = min(quotaCpu, capacityCpuEffective)
Qmemory = min(quotaMemory, capacityMemory)
```

Q 是该租户当前真正可参与分配的 CPU 或内存。租户 quota 大于集群容量时，以集群容量为准。集群容量大于 quota 时，以 quota 为准，避免一个租户占满集群。

单个 executor 或 TaskManager 的规格由管理员配置，启动后不改：

```text
podCpu
podMemory
```

作业的副本数与资源量换算：

```text
requestReplicas = 1
requestCpu      = podCpu
requestMemory   = podMemory

limitReplicas = min(
  floor(Qcpu / podCpu),
  floor(Qmemory / podMemory)
)
```

limitReplicas 小于 1 时，该租户连一个 Pod 都不满足，作业进入排队，phase = queued。

每个作业保持：

```text
requestReplicas ≤ allocationReplicas ≤ limitReplicas
```

租户内只有一个需要资源的作业时，其 allocation 可以升到 limitReplicas，也就是升到 Q。多个作业同时需要资源时，按权重分享 Q，任一作业的 allocation 仍不超过 limitReplicas，租户内 Σ allocation 不超过 Q。

## 3. 进程与类

一个 Spring Boot 进程，Java 21，Gradle 构建，Deployment 单副本。周期任务用 @Scheduled。

```text
web.PageController            GET /
web.SubmissionController      POST /api/jobs
web.StatusController          GET /api/status
submit.AdmissionService
submit.ResourceBuilder
loop.AllocationScheduler
loop.MetricsClient
loop.AllocationPolicy
loop.SparkAdapter
loop.FlinkAdapter
k8s.ClusterView               Fabric8 读取 quota、节点、作业资源
model.Job
model.TenantQuota
model.Observation
model.Decision
model.ApplyResult
```

Driver 插件是独立 jar，加载在 Spark Driver 进程中。插件的 Java 主版本与 Spark 镜像一致。控制面是 Java 21，两者不要求同一版本。

## 4. 页面与 HTTP

页面由本进程提供，HTML、CSS 和少量 JavaScript。

```text
GET  /             提交表单与作业表
GET  /api/status   租户 quota、作业、排队顺序
POST /api/jobs     multipart：engine、tenant、weight、script
```

POST 成功返回 HTTP 202：

```text
jobId
phase              running | queued
initialReplicas
limitReplicas
queuePosition      仅 queued 时有值
```

拒绝返回 HTTP 400：

- 权重小于 1
- 脚本为空
- 引擎不是 spark 或 flink
- tenant 没有 Namespace，或 ResourceQuota 缺少 requests.cpu / requests.memory

GET /api/status 包含：

```text
tenants[]
  name
  quotaCpu
  quotaMemory
  Qcpu
  Qmemory
jobs[]
  id, tenant, engine, weight
  requestReplicas, allocationReplicas, limitReplicas
  usageCpu, usageMemory
  phase, queuePosition
```

页面展示 quota 和 Q，使用户能看到 limit 来自管理员配置，而不是来自自己填写的资源值。

## 5. 提交与 admission

AdmissionService 在写入 SparkApplication 或 FlinkDeployment 之前执行。

1. ClusterView 读取该租户 ResourceQuota 和节点 allocatable，得到 quota、Capacity、Q、limitReplicas。
2. requestReplicas = 1。若租户内已运行作业的 Σ request + 本作业 request 大于 Q，或集群内 Σ request + 本作业 request 大于 Capacity，则排队。CPU 比较使用 capacityCpuEffective。
3. 计算初始副本数。默认规模来自系统配置，不是用户估计。

```text
initialReplicas = min(默认规模, fairShareReplicas, limitReplicas)
```

默认规模对应的一组 Pod 放不下、但 1 个 Pod 放得下时，initialReplicas = 1。1 个 Pod 也放不下时排队。

4. phase = running 时，ResourceBuilder 创建资源。
   - SparkApplication：主文件为上传的 SQL 或 PySpark。executor 数为 initialReplicas。每个 executor 的 CPU、内存 request 和 limit 都等于 podCpu、podMemory。关闭 Spark Dynamic Allocation 的自主扩缩，打开 decommission 和 shuffle tracking，加载 Driver 插件。
   - FlinkDeployment：作业制品为上传的 jar。并行度为 initialReplicas。每个 TaskManager 的 CPU、内存 request 和 limit 都等于 podCpu、podMemory。
5. annotation `allocation.weight` 写入权重。
6. phase = queued 时不创建集群资源。后续周期按提交顺序重试 admission。通过后才创建资源，并把 request 计入 Σ request。排队作业不计入 Σ allocation。

admission 不降低其他作业的 requestReplicas。其他作业高于自身目标的 allocation，由周期任务在新作业启动之后降低。

## 6. 周期任务

AllocationScheduler 固定延迟 15 秒。上一轮未结束则跳过本轮。只处理 phase = running 的作业。queued 作业只重试 admission，不进入扩缩计算。

对每个 running 作业：

1. MetricsClient 拉取，单次超时 3 秒。失败则该作业 action = none，不沿用上一轮指标。
2. 工作集样本保留最近 5 分钟。样本少于 3 个时不提高 allocation，可以保持或降低。
3. 读取本轮租户 quota。管理员若改了 ResourceQuota，本轮按新的 Q 重算 limitReplicas。limitReplicas 下降且当前 allocation 更高时，本轮目标降到新的 limitReplicas。
4. AllocationPolicy 计算目标。
5. 全部 running 作业的 predictedMemory 之和大于 capacityMemory 时，本轮所有 scaleUp 改为 none。
6. 任一节点 memory.pressure 升高时，禁止全部 scaleUp，scaleDown 仍可执行。
7. scaleUp 的目标不超过 allocationReplicas + schedulableReplicas。放不下的部分留到后续周期。
8. 冷却未到则 action = none。Spark 60 秒，Flink 180 秒。
9. 调用适配器。只有 ApplyResult.status = applied 时，allocationReplicas = appliedReplicas。skipped 或 failed 不修改。

## 7. 目标副本数

内存预测：

```text
predictedMemory = P95(工作集样本) × 1.2
```

CPU 不用预测峰值做硬截止，只受 α 和 fair share 约束。

同一租户、同一种资源：

```text
可分配容量 = Q − Σ request
```

本轮需要更多资源的作业：

- Spark：pendingTasks > 0
- Flink：backpressure 为 true，或 consumerLag 高于滞后阈值

只有这些作业进入 Σweight。不需要更多资源的作业，目标不超过 usage 对应的副本数，且不低于 requestReplicas。其未使用部分留在可分配容量中。

```text
fairShareReplicas = min(
  limitReplicas,
  requestReplicas + weight / Σweight × 可分配副本数
)
```

CPU 与内存各算一次，取较小值，再夹在 requestReplicas 与 limitReplicas 之间，得到 targetReplicas。

scaleUp 同时满足：

- targetReplicas > allocationReplicas
- 提高后 Σ predictedMemory ≤ capacityMemory
- 作业仍需要更多资源
- memory.pressure 未升高
- 提高后不超过 limitReplicas，租户 Σ allocation 不超过 Q

scaleDown 满足：

- allocationReplicas > requestReplicas
- 且 targetReplicas 更低，或 usage 连续低于 allocation 的一半并超过空闲窗口（默认 60 秒）
- Flink 还要求 consumerLag 低于缩容阈值
- CPU usage 偏低不单独产生 Flink 的 scaleDown
- 降低后不低于 requestReplicas

action = none 时 targetReplicas = allocationReplicas。

## 8. 指标读取

控制面主动拉取。

Prometheus `GET /api/v1/query`：

- container_memory_working_set_bytes，按作业的 Pod 求和。不用包含页缓存的 memory.current。
- container_cpu_usage_seconds_total，换算为核。
- 节点 memory.pressure。some 或 full 大于 0 则 memoryPressure = true。

Spark Driver REST：pendingTasks、runningExecutors。

Flink REST：是否存在反压；各 source 消费滞后的最大值；runningTaskManagers；最近一次 checkpoint 是否成功。checkpoint 成功与否不参与要不要扩缩，只决定本轮 rescale 能否执行。runningTaskManagers 与 allocationReplicas 不一致时，本周期 action = none，不把尚未生效的并行度当成当前数量。checkpoint 时长供页面和实验记录，不单独触发扩缩。

Fabric8 读取 ResourceQuota、节点 allocatable 与已请求资源、SparkApplication、FlinkDeployment。

## 9. 执行扩缩

控制面只下发目标副本数。单个 Pod 的 CPU、内存不变。新增的 CPU 和内存来自新增的 executor 或 TaskManager。

### Spark

SparkAdapter 将 targetReplicas 通知 Driver 插件。

- scaleUp：插件调用 requestTotalExecutors(targetReplicas)。已在执行的 task 继续。新 executor 注册后接收尚未执行的 task。作业不重启。
- scaleDown：插件对多出的 executor 执行 decommission。该 executor 停止接收新 task，shuffle 数据移交后退出。被中断的 task 可在其他 executor 上重算。作业不重新提交，不从源头重跑。
- 副本数不得低于 1。
- 控制面不删除 executor Pod。Driver 不可达或处于冷却时间时，结果为 skipped。

### Flink

FlinkAdapter 在 checkpointSucceeded 为 true 时，用 Fabric8 把 FlinkDeployment 的并行度改为 targetReplicas，由 Flink Kubernetes Operator 在该 checkpoint 之后 rescale。

处理短暂停住，状态按新并行度恢复，不从数据源重放。不删除仍持有未迁移状态的 TaskManager。并行度不得低于 1。consumerLag 未低于缩容阈值时不执行 scaleDown。checkpointSucceeded 为 false 时结果为 skipped，本轮不重试，下一周期再读。

流作业的资源需求随输入速率和消费滞后变化。不因为 CPU usage 低或批处理阶段结束而降低并行度。

两种引擎都允许 task 级重算或一次 rescale 停顿。不允许为了调整 allocation 使整次作业失败后重新提交。

## 10. 失败与重启

- quota 读取失败：该租户作业本轮不扩缩。新提交返回 HTTP 503，不把作业记为 queued。
- 指标超时或失败：该作业本轮 none。
- 适配器 failed：保留 allocationReplicas，下轮重算。
- 进程重启：从 SparkApplication 与 FlinkDeployment 读回当前副本数，作为 allocationReplicas。样本从空开始，样本不足时不提高 allocation。排队顺序按作业提交时间重建。

## 11. 实验记录

基线是固定副本数：同一脚本以固定 executor 数或并行度运行，运行中不改变。至少四组：

1. Spark 在 pendingTasks 变为 0 且 usage 下降后，allocation 降到 1。同租户排队作业能够启动。
2. Flink 在消费滞后上升时提高并行度。滞后低于缩容阈值才允许降低。CPU 偏低不降低并行度。
3. 同一租户、两个权重不同且都需要更多资源的作业，稳态 allocation 接近 fair share，且都不超过由 quota 算出的 limitReplicas。
4. 1 个 Pod 无法放入，或计入后 Σ request 超过 Q 时，新作业排队。已运行作业的 requestReplicas 保持为 1。

记录集群利用率、作业完成时间、OOM 次数、allocation 变更次数、排队时间、公平指数，以及当时的 quota、Q 和 limitReplicas。
