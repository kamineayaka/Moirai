# 系统设计（第一版）

面向 Kubernetes 的多租户 Spark / Flink 作业 CPU 与内存分配。存储不在范围内。调度使用 kube-scheduler，本系统不替换调度器。本系统不接收作业之间的依赖或先后关系。批处理的提交顺序由外部工作流负责，上游完成后再提交下游。

租户对应一个 Namespace。管理员为租户配置 CPU 与内存 quota（ResourceQuota）。用户在页面选择引擎、租户和权重，并上传脚本。Spark 为 SQL 或 PySpark 文件，Flink 为作业 jar。权重缺省为 1。用户不填写 request、limit 或 allocation，不上传 YAML。控制面生成 SparkApplication 或 FlinkDeployment 后执行 admission。

作业为 Spark 批处理（SparkApplication）或 Flink 流处理（FlinkDeployment）。每个 executor / TaskManager 的 CPU 与内存在 Pod 启动时确定，运行中不修改单个 Pod 的 request 与 limit。allocation 的变化体现为 executor 数量或 Flink 并行度。

## 1. 资源对象

每个作业、每种资源（CPU、内存）记录四项，并保持：

request ≤ allocation ≤ limit

- request：系统规定的最小可运行规模。Spark 为 1 个 executor，Flink 并行度为 1，再按单个 Pod 的规格换算成 CPU 与内存。缩容不得低于该值。
- allocation：系统当前给出的资源量，由控制面更新。
- limit：该作业允许使用的上限，由系统计算，不由用户填写。
- usage：采集到的实际使用量。内存使用工作集（container_memory_working_set_bytes），不用包含页缓存的 memory.current。

记集群容量为 Capacity。CPU 按 overcommit 系数 α（默认 1.5）参与计算，内存不放大，α = 1。

对租户 t、资源 r：

Q(t, r) = min(租户 quota_r, Capacity_r)

作业的 limit 取其所在租户的 Q。租户内只有一个作业时，该作业的 allocation 可以升到 Q。有多个作业时，按权重分享 Q。

运行中的作业汇总：

- Σ request：admission 使用。要求租户内 Σ request ≤ Q，且集群内 Σ request ≤ Capacity。
- Σ allocation：当前已给出的资源量。
- Σ usage：当前实际使用量。

提高 allocation 时，还要求各作业内存预测峰值之和 ≤ 内存 Capacity。

## 2. 分配闭环

控制面周期执行：采集、估计、计算目标 allocation、下发。两种引擎共用这一闭环，下发由各自适配器完成。

采集：

- 内存工作集、CPU usage。
- Spark：pending task 数、running executor 数。
- Flink：反压、消费滞后、checkpoint 时长。
- 节点 memory.pressure。pressure 升高时本周期只允许降低 allocation。

估计：内存预测峰值 = 近期工作集的 P95 × 1.2。CPU 不使用该峰值做硬截止，只受 α 与 fair share 约束。

目标 allocation，在同一租户内、按 CPU 与内存分别计算：

- 可分配容量 = Q − Σ request。
- 只对当前需要更多资源的作业分配：Spark 存在 pending task，或 Flink 存在反压或消费滞后。不需要更多资源的作业，其目标不超过当前 usage 对应的规模（且不低于 request），未用部分留在可分配容量中。
- 作业 i 的 fair share = min(limit_i, request_i + weight_i / Σweight × 可分配容量)。Σweight 只计入本轮需要更多资源的作业。
- CPU 与内存得到两个目标后，取更紧的一侧，换算成目标 executor 数或目标并行度。单个 Pod 规格固定。

初始 allocation = min(默认规模, 该作业当前 fair share)。默认规模由系统配置，不是用户估计。初始值不低于 request，不高于 limit。

提高 allocation 的条件（同时满足）：

- 目标高于当前 allocation。
- 提高后，各作业内存预测峰值之和 ≤ 内存 Capacity。
- Spark 仍有 pending task，或 Flink 存在反压或消费滞后。
- memory.pressure 未升高。
- 提高后的 allocation 不超过 limit，也不超过该租户 quota。

降低 allocation 的条件：

- 当前 allocation 高于 request，且高于 fair share，或 usage 持续低于 allocation 的一半并超过冷却时间。
- Flink 还要求消费滞后接近 0。CPU 偏低本身不作为 Flink 的缩容条件。
- 降低后的 allocation 不低于 request。

扩容阈值与缩容阈值分开，并设置冷却时间，避免 executor 数或并行度来回变化。

## 3. 执行接口

控制面只下发目标 executor 数或目标并行度。Pod 是否放入节点由 kube-scheduler 决定。

### Spark

关闭 Spark Dynamic Allocation 的自主扩缩，保留 decommission 与 shuffle tracking。Driver 插件接收目标 executor 数。

扩容：插件调用 requestTotalExecutors。新 executor 向 Driver 注册后，尚未执行的 task 被调度到新 executor。已在执行的 task 继续执行，作业不重启。新增的 CPU 与内存随新 executor 的 Pod 生效。

缩容：对超出目标数的 executor 执行 decommission。该 executor 停止接收新 task，shuffle 数据移交后退出。被中断的 task 在其他 executor 上重算。整个作业不重新提交，不从源头重跑。

缩容不得使 executor 数低于 request，即不得低于 1 个 executor。

### Flink

通过 Flink Kubernetes Operator 修改并行度。扩容与缩容都在一次成功的 checkpoint 之后执行 rescale。

处理短暂停住，状态按新并行度恢复，不从数据源重放。新并行度运行在相应数量的 TaskManager 上，CPU 与内存随这些 Pod 生效。不删除仍持有未迁移状态的 TaskManager。

并行度不得低于 request，即不得低于 1。rescale 次数受更长的冷却时间限制。流作业的资源需求随输入速率和消费滞后变化，不按批处理的阶段结束来缩容。

### 共同约束

允许 task 重算（Spark）或一次 rescale 停顿（Flink）。不允许为调整 allocation 使整次作业失败后重新提交。内存预测峰值之和已达到物理内存时不再提高 allocation。

## 4. 准入

本系统不判断作业依赖。新作业只要被提交，就按下列条件单独 admission。

同时满足才创建 Pod，否则按提交顺序进入队列：

1. 所属租户内 Σ request + 该作业 request ≤ Q。集群内 Σ request + 该作业 request ≤ Capacity。CPU 的 Capacity 按 α 放大。
2. 初始 allocation 对应的一组 Pod 能被当前节点容纳。Spark 为相应数量的 executor，Flink 为相应数量的 TaskManager。一组放不下而 request 对应的 1 个 Pod 放得下时，初始 allocation 降为 request。1 个 Pod 也放不下时排队。
3. 不降低其他作业的 request。其他作业 allocation 高于其目标的部分，在本作业启动之后由分配闭环降低。

排队中的作业不计入 Σ allocation。其 request 在通过 admission 后才计入 Σ request。

## 对比实验

基线为固定规模：作业以管理员配置的固定 executor 数或并行度运行，运行中不改变。至少四组：

1. Spark 在 pending task 清空且 usage 下降后，allocation 降到 1 个 executor，同租户排队作业能够启动。
2. Flink 在消费滞后上升时提高并行度；滞后接近 0 才允许降低。不以 CPU 偏低降低并行度。
3. 同一租户内两个作业权重不同，且都需要更多资源时，稳态 allocation 接近 fair share。租户 quota 不被超出。
4. 新作业的 1 个 Pod 无法放入当前节点，或计入后租户 Σ request 超过 Q 时，该作业排队。已运行作业的 request 保持为最小可运行规模。

记录集群利用率、作业完成时间、OOM 次数、allocation 变更次数、排队时间、公平指数。
