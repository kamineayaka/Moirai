# Moirai

Moirai 是 Kubernetes 上 Spark 与 Flink 的 CPU、内存分配控制面。进程是单副本：先按租户 quota 和集群容量对作业做 admission，然后每 15 秒根据 quota、usage 和 fair share 重算 request、allocation 和 limit。

设计文档是规格。几份文档不一致时，以 `docs/detailed-design.md` 为准。`docs/control-plane-spec.md` 列出本进程和 Spark Driver 插件实现的行为，以及锁定每项行为的测试。

真实集群联调还不在这棵代码树里。集群的读取和下发（Fabric8、Prometheus、Spark REST、Flink REST、Operator）是接口。随本仓库交付的 bean 会抛出异常，因为这一层不连接真实集群。测试使用替身。

## 术语

这些词用调度和 Kubernetes 里的原名：

- **request**：作业的最小可运行规模。Spark 为 1 个 executor，Flink 并行度为 1，再按单个 Pod 的规格换算成 CPU 与内存。
- **allocation**：控制面当前给出的资源量，体现为 executor 数或 Flink 并行度。
- **limit**：该作业允许达到的规模，由租户 quota 与集群容量算出。
- **usage**：采集到的实际使用量。内存用工作集 `container_memory_working_set_bytes`，CPU 用核。
- **quota**：租户 Namespace 上 ResourceQuota 的 `requests.cpu` 与 `requests.memory`。
- **overcommit**：只放大控制面使用的 CPU 容量，默认系数 1.5。内存不放大。
- **admission**：提交时按租户 quota 和集群容量决定作业启动还是排队。
- **fair share**：同一租户内，当前需要更多资源的作业按权重分享可分配容量。

始终保持 request ≤ allocation ≤ limit。

## 构建与运行

控制面和 Driver 插件使用 Java 21。构建用 Gradle Wrapper，应用框架是 Spring Boot。

```bash
./gradlew test
./gradlew bootRun
```

进程监听端口 8097。

- `GET /` 是提交页。
- `GET /api/status` 返回租户 quota、Q 和作业。
- `POST /api/jobs` 为 multipart：`engine`（`spark` 或 `flink`）、`tenant`、`weight`、`script`。

## 配置

规格里写明的默认值在 `src/main/resources/application.yaml`：CPU overcommit 1.5，调度间隔 15 秒，指标超时 3 秒，样本保留 5 分钟，扩容前至少 3 个样本，Spark 冷却 60 秒，Flink 冷却 180 秒，内存预测系数 1.2，空闲窗口 60 秒，默认权重 1。

下面几项规格里没有数字，保持未设置，直到你自己写上：

- `moirai.pod-cpu`
- `moirai.pod-memory-bytes`
- `moirai.default-replicas`
- `moirai.flink-lag-threshold`
- `moirai.flink-scale-down-lag-threshold`

`pod-cpu`、`pod-memory-bytes` 或 `default-replicas` 未设置时提交作业，返回 HTTP 503，并在响应里写出缺的键。该作业不会被保存。滞后阈值未设置时，消费滞后不算需求。缩容阈值未设置时，不允许 Flink 缩容。

## Spark Driver 插件

`spark-driver-plugin` 是单独的 jar。它的 class 文件目标版本是 Java 21，与控制面同一主版本。SparkApplication 的镜像是 `apache/spark:4.3.0`，该标签运行 Java 21。

`MoiraiDriverPlugin` 接收目标 executor 数。目标更高时调用 `requestTotalExecutors`。目标更低时对多出的 executor 做 decommission。插件不删除 executor Pod。Spark Dynamic Allocation 自己的策略开着时，或 decommission、shuffle tracking 没开时，插件拒绝该目标。

```bash
./gradlew :spark-driver-plugin:jar
```

jar 位于 `spark-driver-plugin/build/libs/spark-driver-plugin-0.1.0.jar`。`SparkJobSpec.driverPluginClass` 是 `moirai.spark.MoiraiDriverPlugin`。`SparkJobSpec.image` 是 `apache/spark:4.3.0`。

还有两处调用需要真实集群。`IncompleteSparkDriverGateway` 在控制面一侧：它不把目标送到 Driver Pod。`UnboundSparkExecutorAllocation` 在插件一侧：它不调用真实的 Spark Driver。这两处都停在 `ExecutorAllocation` 这个接口上。

## Flink 适配器

`FlinkAdapter.applyFlink` 只在 `checkpointSucceeded` 之后才写入新的 FlinkDeployment 并行度。checkpoint 失败则返回 `skipped`，这一轮不改并行度，也不改 allocation。缩容或扩容的决定本身不读取 checkpoint。

Flink 缩容要求 `consumerLag` 严格低于 `moirai.flink-scale-down-lag-threshold`，并且 usage 处于空闲，或者 allocation 高于 fair share。CPU 偏低本身不构成 Flink 缩容条件，也不挡住一次 fair share 缩容。缩容阈值未设置时，每一次 Flink 缩容都被挡住。需求阈值未设置时，滞后不算需求；反压仍然算。

`runningTaskManagers` 是 Flink REST 读到的数量。`allocationReplicas` 是从 FlinkDeployment 读回的并行度。两者不一致时，这一轮的动作为 none。

下发的内容是一次 `FlinkParallelismChange`：namespace、作业 id、并行度。控制面不删除 TaskManager Pod。`FlinkDeploymentEditor` 是用来修改 FlinkDeployment 的接口。`IncompleteFlinkDeploymentEditor` 会抛出异常，因为这次修改，以及 checkpoint 之后由 Operator 做的 rescale，都要等集群联调。`IncompleteMetricsClient` 是被挡住的 Flink REST 读取。
