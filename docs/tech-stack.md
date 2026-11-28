# 技术选型（第一版）

只记录组件和选用理由。类、调用顺序和失败行为放在详细设计。

| 组件 | 选用 | 理由 |
| --- | --- | --- |
| 语言与运行时 | Java 21 | 控制面使用 Java 21。示例 Spark 镜像是 `apache/spark:4.3.0`，其主流运行时是 Java 21，Driver 插件使用同一主版本 |
| 构建 | Gradle | 用户确定。Java 21 工程用 Gradle 管理依赖和构建 |
| 应用框架 | Spring Boot | 页面要上传脚本、提交作业并读取状态。Spring Boot 提供 HTTP、multipart 和定时任务。分配计算仍在同一进程的周期任务中 |
| 页面 | HTML、CSS 和少量 JavaScript，由 Spring Boot 提供 | 展示租户 quota、作业权重、request、allocation、limit、usage、phase 和排队顺序。提交时只选择引擎、租户、权重并上传脚本。页面不填写 request、limit、allocation，不上传 YAML。不使用 React 或 Vue |
| 控制面进程 | 一个 Deployment，单副本，Spring Boot 定时任务 | 分配计算有周期顺序，多副本会重复下发。不引入 Operator SDK |
| Kubernetes 访问 | Fabric8 Kubernetes Client | 用 Java 读取和修改 Namespaced 资源。官方 client-java 也可以，Fabric8 对 CRD 的生成代码更直接 |
| 集群 | Kubernetes | 租户隔离使用 Namespace 和 ResourceQuota。Pod 放置使用自带的 kube-scheduler |
| 批处理作业 | spark-operator 的 SparkApplication | 提交和查看 Spark 作业，不由控制面直接创建 executor Pod |
| 流处理作业 | Flink Kubernetes Operator 的 FlinkDeployment | 修改并行度并触发 rescale，不由控制面直接创建 TaskManager Pod |
| 资源与压力指标 | Prometheus | 已采集 container_memory_working_set_bytes、CPU usage 和节点 memory.pressure。控制面用 HTTP API 拉取 |
| Spark 作业指标 | Spark Driver REST | pendingTasks 和 executor 数不在 Prometheus 的默认指标里，向 Driver 拉取 |
| Flink 作业指标 | Flink REST | 反压、消费滞后、TaskManager 数量和 checkpoint 状态由 JobManager 提供，向其拉取 |
| Spark 执行 | Driver 插件 | 调用 requestTotalExecutors 和 decommission。控制面不删除 executor Pod |
| 指标方向 | 控制面拉取 | 不在 Driver 或 JobManager 中向控制面推送 |

不选用：

- 自研调度器或 Volcano、YuniKorn。放置不是本系统的工作。
- Kueue。它负责提交前的 quota，不按运行中的 usage 修改 executor 数或并行度。
- Spark Dynamic Allocation 的自主扩缩。它只看本作业的 pending task，不看租户 quota 和其他作业。
- 消息队列或作业侧推送。指标已经由 Prometheus 和两个 REST 提供。
