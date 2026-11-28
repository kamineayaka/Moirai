# 模块接口（第一版）

与《系统设计（第一版）》一致。用户在页面选择引擎、租户和权重，并上传脚本。控制面生成 SparkApplication 或 FlinkDeployment。request、limit、allocation 由系统计算。不接收作业依赖，不接收用户 YAML。kube-scheduler 负责 Pod 放置。

接口分为作业对象、控制面周期、Spark 适配器、Flink 适配器、admission。

## 1. 作业对象

```text
Job
  id
  tenant              Namespace
  engine              spark | flink
  weight              用户提交，缺省 1
  podCpu              单个 executor 或 TaskManager 的 CPU，启动时固定
  podMemory           单个 Pod 的内存，启动时固定
  requestReplicas     固定为 1
  allocationReplicas  当前 executor 数或并行度
  limitReplicas       由 Q 与 Pod 规格换算的上限
  phase               queued | running | succeeded | failed
```

CPU 与内存的 request、allocation、limit 由副本数乘以 podCpu、podMemory 得到，不单独存储另一套用户填写值。

```text
requestCpu    = requestReplicas × podCpu
requestMemory = requestReplicas × podMemory
allocationCpu    = allocationReplicas × podCpu
allocationMemory = allocationReplicas × podMemory
```

租户与集群：

```text
Tenant
  name
  quotaCpu
  quotaMemory     管理员配置

Cluster
  capacityCpu
  capacityMemory
  cpuOvercommit   默认 1.5
```

```text
Qcpu    = min(quotaCpu, capacityCpu × cpuOvercommit)
Qmemory = min(quotaMemory, capacityMemory)
limitReplicas = min(
  floor(Qcpu / podCpu),
  floor(Qmemory / podMemory)
)
```

## 2. 控制面周期

每个周期对所有 running 作业调用一次。不在此接口中创建或删除 Pod。

### 输入

```text
Observation
  jobId
  samples[]                 本周期之前的工作集与 CPU usage 序列
  memoryWorkingSetBytes     当前工作集
  cpuUsage
  memoryPressure            节点 memory.pressure，升高则为 true
  schedulableReplicas       当前还能放入的 Pod 数，只限制本周期升幅

SparkObservation
  pendingTasks
  runningExecutors

FlinkObservation
  backpressure              true | false
  consumerLag
  runningTaskManagers       当前实际运行的 TaskManager 数量
  checkpointSucceeded       最近一次 checkpoint 是否成功
```

`checkpointSucceeded` 不参与是否改变 allocation，只传给 Flink 适配器。`runningTaskManagers` 用来核对 allocationReplicas 是否已经生效，不单独产生 scaleUp 或 scaleDown。两者不一致时，本周期 action = none，等数量对齐后再计算。

### 输出

```text
Decision
  jobId
  targetReplicas            满足 requestReplicas ≤ targetReplicas ≤ limitReplicas
  action                    none | scaleUp | scaleDown
  reason                    pendingTasks | backpressure | consumerLag
                            | belowFairShare | idle | memoryPressure | atBound
```

### 计算

```text
predictedMemory = P95(samples.memoryWorkingSetBytes) × 1.2
```

同一租户、同一资源：

```text
allocatable = Q − Σ request
```

本轮需要更多资源的作业：

- Spark：pendingTasks > 0
- Flink：backpressure 为 true，或 consumerLag 高于滞后阈值

只对这些作业计算 fair share。Σweight 只含这些作业。

```text
fairShareReplicas = min(
  limitReplicas,
  requestReplicas + weight / Σweight × allocatableReplicas
)
```

CPU 与内存各算一次，targetReplicas 取更小值。

升：

- targetReplicas > allocationReplicas
- 升完后 Σ predictedMemory ≤ capacityMemory
- memoryPressure 为 false
- 本周期实际目标不超过 allocationReplicas + schedulableReplicas

降：

- allocationReplicas > requestReplicas
- 且（targetReplicas < allocationReplicas，或 usage 连续低于 allocation 的一半并超过冷却时间）
- Flink 还要求 consumerLag 低于缩容阈值
- CPU usage 偏低不产生 Flink 的 scaleDown
- memoryPressure 为 true 时，本周期禁止 scaleUp，仍可 scaleDown

action 为 none 时，targetReplicas = allocationReplicas。两次变更之间遵守冷却时间。Flink 的冷却时间长于 Spark。

## 3. Spark 适配器

关闭 Spark Dynamic Allocation 的自主扩缩。保留 decommission 与 shuffle tracking。

```text
applySpark(job, decision) → ApplyResult

ApplyResult
  appliedReplicas
  status          applied | skipped | failed
  detail
```

- scaleUp：调用 requestTotalExecutors(targetReplicas)。已在执行的 task 不中断。新 executor 注册后接收尚未执行的 task。
- scaleDown：对多出的 executor 执行 decommission。该 executor 停止接收新 task，shuffle 移交后退出。被中断的 task 可在其他 executor 上重算。不重新提交作业。
- targetReplicas 不得低于 1。
- skipped：处于冷却时间，或 Driver 不可达。

## 4. Flink 适配器

```text
applyFlink(job, decision, checkpointSucceeded) → ApplyResult
```

- checkpointSucceeded 为 false 时，status = skipped，不修改并行度。
- 为 true 时，通过 Flink Kubernetes Operator 把并行度设为 targetReplicas，在该 checkpoint 之后 rescale。
- 处理短暂停住，状态按新并行度恢复，不从数据源重放。
- 不删除仍持有未迁移状态的 TaskManager。
- targetReplicas 不得低于 1。
- 消费滞后未低于缩容阈值时，不执行 scaleDown。

## 5. admission

```text
admit(job, tenant, cluster, placement) → AdmitResult

AdmitResult
  accepted           true | false
  initialReplicas    1 ≤ initialReplicas ≤ limitReplicas
  queuePosition      accepted 为 false 时的队列位置
```

placement 表示 requestReplicas 与默认规模各自的一组 Pod 能否放入当前节点。

accepted 为 true 须同时满足：

1. 租户内 Σ request + 本作业 request ≤ Q。集群内 Σ request + 本作业 request ≤ Capacity。CPU 使用 capacityCpu × cpuOvercommit。
2. 默认规模的一组 Pod 能放入，则 initialReplicas = min(默认规模, fair share)。放不下而 1 个 Pod 能放入，则 initialReplicas = 1。
3. 不降低其他作业的 requestReplicas。

1 个 Pod 不能放入，或计入后超过 Q 或 Capacity 时，accepted 为 false，按提交顺序排队。排队作业不计入 Σ allocation。进入 running 后，request 才计入 Σ request。

不读取作业依赖，不改变队列以外的提交顺序。
