# Control plane slice

This slice is one Spring Boot process. `docs/detailed-design.md` is the authority when the four design documents differ. Each row is a behavior this slice implements and the test that locks it. Cluster calls stay behind interfaces; the tests use fakes.

## Process

| Behavior | Test |
| --- | --- |
| One Deployment replica | `DeploymentManifestTest.deploymentHasOneReplica` |
| Named defaults: α 1.5, scheduler delay 15s, metrics timeout 3s, sample retention 5 min, min samples to scale up 3, Spark cooldown 60s, Flink cooldown 180s, memory factor 1.2, idle window 60s, default weight 1 | `MoiraiPropertiesTest.defaultsMatchTheSpecifiedNumbers` |
| `@Scheduled` delay default is 15000 ms and scheduling is enabled | `MoiraiPropertiesTest.schedulerDelayDefaultIsFifteenSeconds` |

`podCpu`, `podMemory`, the default scale, the Flink lag threshold, and the Flink scale-down lag threshold have no number in the spec. They stay unset. A submit with `podCpu`, `podMemory`, or the default scale missing returns HTTP 503 and names the key (`MissingConfigTest.missingPodCpuIs503`). An unset lag threshold means lag is not demand (`AllocationPolicyTest.lagIsNotDemandWhenThresholdUnset`). Backpressure is still demand (`AllocationPolicyTest.backpressureIsDemandWhenLagThresholdUnset`). An unset scale-down threshold means Flink scale-down is not allowed (`AllocationPolicyTest.unsetScaleDownThresholdDoesNotScaleDownFlink`, `AllocationPolicyTest.unsetScaleDownThresholdBlocksFlinkLimitShrink`, `FlinkAdapterTest.unsetScaleDownThresholdSkipsScaleDown`).

## Formulas

| Behavior | Test |
| --- | --- |
| `capacityCpuEffective = capacityCpu × α` | `ResourceFormulaTest.effectiveCpuUsesOvercommit` |
| `Qcpu = min(quotaCpu, capacityCpuEffective)` | `ResourceFormulaTest.qCpuIsMinOfQuotaAndEffectiveCapacity` |
| Memory is not overcommitted: `Qmemory = min(quotaMemory, capacityMemory)` | `ResourceFormulaTest.qMemoryIgnoresOvercommit` |
| `limitReplicas = min(floor(Qcpu / podCpu), floor(Qmemory / podMemory))` | `ResourceFormulaTest.limitReplicasFloorsEachResourceAndTakesTheMin` |
| `limitReplicas < 1` when one pod does not fit | `ResourceFormulaTest.limitReplicasIsZeroWhenThePodDoesNotFit` |
| `requestReplicas` is 1 | `AdmissionServiceTest.doesNotChangeOtherJobs` |

## Admission

| Behavior | Test |
| --- | --- |
| Queue when `limitReplicas < 1` | `AdmissionServiceTest.queuesWhenLimitReplicasBelowOne` |
| Queue when tenant Σ request + this request is greater than Q | `AdmissionServiceTest.queuesWhenTenantRequestWouldExceedQ` |
| Equal to Q is accepted | `AdmissionServiceTest.acceptsWhenTenantRequestEqualsQ` |
| Queue when the request exceeds Q even if quota remains | `AdmissionServiceTest.queuesWhenRequestExceedsQEvenIfQuotaRemains` |
| CPU admission uses effective capacity; greater than that capacity queues | `AdmissionServiceTest.queuesWhenClusterCpuExceedsEffectiveCapacity` |
| Equal to effective CPU capacity is accepted | `AdmissionServiceTest.acceptsWhenClusterCpuEqualsEffectiveCapacity` |
| Other tenants filling cluster memory queue the new job | `AdmissionServiceTest.queuesWhenOtherTenantsFillClusterMemory` |
| Equal to cluster memory capacity is accepted | `AdmissionServiceTest.acceptsWhenClusterMemoryEqualsCapacity` |
| One pod does not fit → queue | `AdmissionServiceTest.queuesWhenOnePodDoesNotFit` |
| Default scale does not fit, one pod does → `initialReplicas = 1` | `AdmissionServiceTest.initialReplicasIsOneWhenDefaultScaleDoesNotFit` |
| `initialReplicas = min(default scale, fair share, limitReplicas)` | `AdmissionServiceTest.initialReplicasIsMinOfDefaultFairShareAndLimit` |
| A peer that does not need more resources is not in Σweight | `AdmissionServiceTest.idlePeerDoesNotConsumeFairShare` |
| Admission does not change another job's `requestReplicas` | `AdmissionServiceTest.doesNotChangeOtherJobs` |
| Queued work is not in Σ request | `AdmissionServiceTest.queuedWorkIsNotInTheRequestSum` |
| Spark spec: executor count is the replica count, pod request equals pod limit, dynamic allocation off, decommission and shuffle tracking on, driver plugin class `moirai.spark.MoiraiDriverPlugin`, image `apache/spark:4.3.0` | `ResourceBuilderTest.sparkSpecFixesPodSizeAndDisablesDynamicAllocation` |
| Flink spec: parallelism is the replica count, pod request equals pod limit | `ResourceBuilderTest.flinkSpecSetsParallelismAndMatchingPodSize` |
| Annotation key is `allocation.weight` | `ResourceBuilderTest.weightAnnotationName` |

## Fair share and demand

| Behavior | Test |
| --- | --- |
| Weights split allocatable replicas | `AllocationPolicyTest.weightsShareAllocatableFairly` |
| Fair share does not exceed `limitReplicas` | `AllocationPolicyTest.fairShareDoesNotExceedLimitReplicas`, `FairShareTest.clampsToLimit` |
| Two demanding jobs hold a fair-share steady state | `AllocationPolicyTest.steadyStateHoldsFairShare` |
| A job above its new share scales down; the other stays, because this round checks the other's current allocation | `AllocationPolicyTest.scalesDownTowardFairShareWhenShareShrinks` |
| Spark `pendingTasks > 0` scales up when below fair share | `AllocationPolicyTest.sparkScalesUpWhenPendingTasksAndBelowFairShare` |
| Spark with no pending tasks and falling usage scales down to `requestReplicas` | `AllocationPolicyTest.sparkScalesDownToRequestWhenPendingClearsAndUsageDrops` |
| Spark does not scale up without pending tasks | `AllocationPolicyTest.sparkDoesNotScaleUpWithoutPendingTasks` |
| Spark `runningExecutors` mismatch does not block the decision | `AllocationPolicyTest.sparkExecutorCountMismatchDoesNotBlockScale` |
| Flink backpressure is demand | `AllocationPolicyTest.flinkScalesUpOnBackpressure` |
| Flink `consumerLag` strictly above the lag threshold is demand | `AllocationPolicyTest.flinkScalesUpWhenConsumerLagAboveThreshold` |
| Flink scale-down requires lag strictly below the scale-down threshold | `AllocationPolicyTest.flinkScalesDownWhenLagBelowThresholdAndUsageDrops`, `AllocationPolicyTest.flinkDoesNotScaleDownWhenLagStaysHigh`, `AllocationPolicyTest.lagEqualToScaleDownThresholdDoesNotScaleDown` |
| Lag equal to the demand threshold is not demand | `AllocationPolicyTest.lagEqualToDemandThresholdIsNotDemand` |
| Lag between the two thresholds is neither demand nor scale-down | `AllocationPolicyTest.flinkInLagDeadZoneDoesNotScale` |
| Low CPU alone does not scale down Flink | `AllocationPolicyTest.lowCpuAloneDoesNotScaleDownFlink`, `AllocationSchedulerTest.lowCpuDoesNotApplyFlinkScaleDown` |
| Low CPU does not block a Flink scale-down toward fair share when lag is below the threshold | `AllocationPolicyTest.flinkScalesDownTowardFairShareDespiteLowCpu` |
| Flink above fair share does not scale down while lag stays high | `AllocationPolicyTest.flinkAboveFairShareDoesNotScaleDownWhenLagStaysHigh` |
| Flink idle plus lag below the threshold scales down; high lag does not | `AllocationPolicyTest.flinkScalesDownWhenIdleAndLagBelowThreshold`, `AllocationPolicyTest.flinkIdleDoesNotScaleDownWhenLagStaysHigh` |
| Fractional fair share is floored | `FairShareTest.floorsFractionalReplicas` |

## Scale rules

| Behavior | Test |
| --- | --- |
| Fewer than 3 samples in the window does not scale up | `AllocationPolicyTest.fewerThanThreeSamplesDoesNotScaleUp` |
| Fewer than 3 samples may still scale down | `AllocationPolicyTest.fewerThanThreeSamplesMayScaleDown` |
| A sample older than 5 minutes is dropped before the prediction | `AllocationPolicyTest.sampleOlderThanFiveMinutesIsExcluded` |
| Predicted sum greater than `capacityMemory` blocks every scale-up | `AllocationPolicyTest.predictedSumAboveCapacityBlocksScaleUp` |
| Predicted sum equal to `capacityMemory` allows scale-up | `AllocationPolicyTest.predictedSumEqualToCapacityAllowsScaleUp` |
| One running job with no prediction blocks every scale-up | `AllocationPolicyTest.missingPredictionBlocksEveryScaleUp` |
| `memory.pressure` blocks scale-up and still allows scale-down | `AllocationPolicyTest.memoryPressureBlocksScaleUpButNotScaleDown` |
| Scale-up is capped by `allocationReplicas + schedulableReplicas` | `AllocationPolicyTest.scaleUpCappedBySchedulableReplicas` |
| Unknown schedulable replicas block scale-up | `AllocationPolicyTest.unknownSchedulableReplicasBlocksScaleUp` |
| Spark cooldown blocks while elapsed is under 60s and allows at 60s | `AllocationPolicyTest.sparkCooldownBlocksUntilSixtySeconds` |
| Flink cooldown blocks while elapsed is under 180s and allows at 180s | `AllocationPolicyTest.flinkCooldownBlocksUntilOneHundredEightySeconds` |
| A null last change does not start cooldown | `AllocationPolicyTest.firstScaleIsNotCooling` |
| Quota shrink updates the stored limit immediately and waits out cooldown before the scale-down | `AllocationPolicyTest.quotaShrinkWaitsForCooldownThenScalesDown` |
| Limit shrink does not need a metrics sample | `AllocationPolicyTest.limitShrinkDoesNotNeedMetrics` |
| A new limit below 1 does not take the target below `requestReplicas` | `AllocationPolicyTest.limitBelowRequestDoesNotGoBelowOne` |
| Flink `runningTaskManagers` different from `allocationReplicas` is action none | `AllocationPolicyTest.flinkTaskManagerMismatchIsActionNone`, `AllocationPolicyTest.flinkTaskManagerMismatchBlocksLimitShrink` |
| Checkpoint success does not decide whether to scale | `AllocationPolicyTest.checkpointSuccessDoesNotDecideTheScale`, `AllocationPolicyTest.flinkLimitShrinkWaitsUntilLagIsBelowThreshold` |
| A Flink limit shrink waits until lag is strictly below the scale-down threshold, and for cooldown | `AllocationPolicyTest.flinkLimitShrinkWaitsUntilLagIsBelowThreshold`, `AllocationPolicyTest.flinkLimitShrinkWaitsForCooldown`, `AllocationPolicyTest.flinkLimitShrinkWithoutObservationIsActionNone` |
| Idle (both resources strictly below half, longer than the idle window) scales down to usage replicas when fair share is not lower | `AllocationPolicyTest.idleScalesDownWhenFairShareIsNotLower` |
| Exactly 60s of low usage does not fire idle | `AllocationPolicyTest.idleDoesNotFireAtExactlySixtySeconds` |
| Action none keeps `targetReplicas` at `allocationReplicas` | `AllocationPolicyTest.actionNoneKeepsTargetAtAllocation` |
| Already at `limitReplicas` while still needing more is `atBound` | `AllocationPolicyTest.atBoundWhenAlreadyAtLimit` |
| P95 is nearest rank, then multiplied by 1.2 | `MemoryPredictorTest.predictedMemoryIsNearestRankP95TimesFactor` |
| No samples means no prediction | `MemoryPredictorTest.emptySamplesHaveNoPrediction` |

## Scheduler, adapters, recovery

| Behavior | Test |
| --- | --- |
| Metrics client is called with the 3s timeout | `AllocationSchedulerTest.passesThreeSecondTimeout` |
| A failed pull is action none: no new sample, allocation unchanged | `AllocationSchedulerTest.metricFailureDoesNotAppendSampleOrChangeAllocation` |
| A previous round still running skips this tick | `AllocationSchedulerTest.skipsTickWhenPreviousRoundStillRunning` |
| Queued jobs are retried in submission order | `AllocationSchedulerTest.retriesQueuedAdmissionInSubmissionOrder` |
| A job admitted in this tick is not scaled in the same tick | `AllocationSchedulerTest.newlyAdmittedJobIsNotScaledInTheSameTick` |
| `skipped` does not change allocation | `AllocationSchedulerTest.skippedApplyDoesNotChangeAllocation` |
| `failed` does not change allocation | `AllocationSchedulerTest.failedApplyDoesNotChangeAllocation` |
| `applied` sets allocation and the cooldown clock | `AllocationSchedulerTest.appliedUpdatesAllocation` |
| A quota read failure skips that tenant and still scales another | `AllocationSchedulerTest.quotaReadFailureDoesNotScaleThatTenant` |
| The incomplete cluster view does not crash the tick | `AllocationSchedulerTest.tickSurvivesIncompleteClusterView` |
| `succeeded` is not scaled | `AllocationSchedulerTest.succeededJobIsNotScaled` |
| Spark scale-up calls `requestTotalExecutors` | `SparkAdapterTest.scaleUpCallsRequestTotalExecutors` |
| Spark scale-down decommissions the excess | `SparkAdapterTest.scaleDownDecommissionsExcess` |
| Unreachable driver is `skipped` | `SparkAdapterTest.unreachableDriverIsSkipped` |
| Driver cooldown is `skipped` | `SparkAdapterTest.cooldownIsSkipped` |
| Spark target below 1 is `failed` | `SparkAdapterTest.targetBelowOneIsFailed` |
| The adapter does not write `allocationReplicas`; only an `applied` result does, and the scheduler performs that write | `SparkAdapterTest.applyDoesNotWriteAllocation`, `AllocationSchedulerTest.appliedUpdatesAllocation`, `AllocationSchedulerTest.skippedApplyDoesNotChangeAllocation`, `AllocationSchedulerTest.failedApplyDoesNotChangeAllocation` |
| Delivering the target to the driver pod throws | `SparkAdapterTest.incompleteGatewayMethodsThrow` |
| An applied plugin scale-up calls `requestTotalExecutors` and stores that allocation | `AllocationSchedulerTest.appliedPluginScaleUpUpdatesAllocation` |
| An applied plugin scale-down decommissions the excess and stores that allocation | `AllocationSchedulerTest.appliedPluginScaleDownDecommissionsExcess` |
| A plugin rejection does not change allocation | `AllocationSchedulerTest.pluginRejectionDoesNotChangeAllocation` |
| Flink applies parallelism when the checkpoint succeeded | `FlinkAdapterTest.successSetsParallelism`, `AllocationSchedulerTest.checkpointSuccessAppliesParallelism` |
| The parallelism change names namespace, job id, and parallelism only | `FlinkAdapterTest.successSetsParallelism` |
| Flink checkpoint failure is `skipped` and does not edit | `FlinkAdapterTest.checkpointFailureIsSkipped`, `AllocationSchedulerTest.checkpointFailureDoesNotChangeParallelism` |
| An action of none does not edit | `FlinkAdapterTest.actionNoneDoesNotEdit` |
| `runningTaskManagers` different from parallelism does not edit | `FlinkAdapterTest.mismatchedTaskManagersDoNotEdit`, `AllocationSchedulerTest.runningTaskManagersMismatchDoesNotApply` |
| Flink scale-down while lag is not below the threshold is `skipped` | `FlinkAdapterTest.scaleDownSkippedWhenLagNotBelowThreshold`, `FlinkAdapterTest.scaleDownSkippedWhenLagEqualsThreshold`, `AllocationSchedulerTest.lagAboveScaleDownThresholdDoesNotApply` |
| Flink scale-down below the threshold sets the lower parallelism | `FlinkAdapterTest.scaleDownSetsParallelismWhenLagBelowThreshold`, `AllocationSchedulerTest.lagBelowThresholdAppliesLowerParallelism` |
| Flink target below 1 is `failed` | `FlinkAdapterTest.targetBelowOneIsFailed` |
| The incomplete Flink editor is `failed` and does not change allocation | `FlinkAdapterTest.incompleteEditorIsFailed`, `AllocationSchedulerTest.incompleteFlinkEditorDoesNotChangeAllocation` |
| A Flink limit shrink with no successful checkpoint does not edit; a successful checkpoint does | `AllocationSchedulerTest.flinkLimitShrinkWithoutCheckpointDoesNotEdit`, `AllocationSchedulerTest.flinkLimitShrinkAppliesParallelismAfterCheckpoint`, `AllocationSchedulerTest.flinkLimitShrinkWithoutObservationDoesNotEdit` |
| Recovery restores allocation and queue order by `submittedAt`, and recomputes limit | `JobRecoveryTest.restoresAllocationAndRebuildsQueueOrder` |
| Restored jobs start with an empty sample window and do not scale up | `JobRecoveryTest.restoredJobsDoNotScaleUpWithoutSamples` |
| An incomplete workload view leaves the store empty | `JobRecoveryTest.incompleteViewLeavesStoreEmpty` |
| A restored Flink job takes `allocationReplicas` from the FlinkDeployment parallelism | `JobRecoveryTest.restoredFlinkAllocationIsDeploymentParallelism` |

## HTTP

| Behavior | Test |
| --- | --- |
| `GET /` is the submit form and shows quota, fair share, request, allocation, limit, usage, overcommit | `JobHttpTest.rootPageShowsSubmitFormAndResourceTerms` |
| `GET /api/status` returns quota, Q, and jobs | `JobHttpTest.statusReturnsQuotaQAndJobs` |
| `POST /api/jobs` running returns 202 | `JobHttpTest.postRunningReturns202` |
| Queued returns 202 with `queuePosition` | `JobHttpTest.postQueuedReturns202WithQueuePosition` |
| Weight below 1 is 400 | `JobHttpTest.rejectsWeightBelowOne` |
| A fractional weight of at least 1 is accepted | `JobHttpTest.acceptsFractionalWeightAtLeastOne` |
| A missing weight defaults to 1 | `JobHttpTest.missingWeightDefaultsToOne` |
| An empty script is 400 | `JobHttpTest.rejectsEmptyScript` |
| An engine other than `spark` or `flink` is 400 | `JobHttpTest.rejectsUnknownEngine` |
| A tenant without a usable ResourceQuota is 400 | `JobHttpTest.rejectsTenantWithoutQuota` |
| A quota read failure is 503 and stores nothing | `JobHttpTest.quotaReadFailureIs503AndStoresNothing` |
| An incomplete cluster create is 500 and stores nothing | `JobHttpTest.incompleteApplyDoesNotStoreTheJob` |

## Spark driver plugin

The plugin is the `spark-driver-plugin` jar. Its class files target Java 21, the same major as the control plane. The SparkApplication image is `apache/spark:4.3.0`. The plugin receives a target executor count and calls `requestTotalExecutors` or `decommission`. It does not delete executor pods. Spark Dynamic Allocation's own policy must be off. Decommission and shuffle tracking must stay on.

| Behavior | Test |
| --- | --- |
| Class file major version is 65, Java 21 | `DriverAllocationTest.pluginClassTargetsJava21` |
| Required Spark conf: dynamic allocation off, decommission on, shuffle tracking on | `DriverAllocationTest.requiredConfDisablesDynamicAllocationAndKeepsDecommissionAndShuffleTracking` |
| A higher target calls `requestTotalExecutors` with that total | `DriverAllocationTest.scaleUpRequestsTheTargetTotal` |
| No current executors still requests the target total | `DriverAllocationTest.scaleUpFromNoExecutorsRequestsTheTarget` |
| A lower target decommissions only the lexicographically greater ids | `DriverAllocationTest.scaleDownDecommissionsLexicographicallyGreaterIds` |
| A target equal to the current executor count makes no Spark call | `DriverAllocationTest.targetAlreadyMetDoesNotCallSpark` |
| A target below 1 is rejected before any Spark call | `DriverAllocationTest.targetBelowOneIsRejected` |
| Dynamic allocation enabled is rejected | `DriverAllocationTest.dynamicAllocationEnabledIsRejected` |
| A missing dynamic-allocation key stays off | `DriverAllocationTest.missingDynamicAllocationKeyStaysOff` |
| Decommission off is rejected | `DriverAllocationTest.decommissionDisabledIsRejected` |
| Shuffle tracking off is rejected | `DriverAllocationTest.shuffleTrackingDisabledIsRejected` |
| A declined `requestTotalExecutors` is not applied | `DriverAllocationTest.declinedRequestIsNotApplied` |
| A declined decommission is not applied | `DriverAllocationTest.declinedDecommissionIsNotApplied` |
| Missing executor ids are rejected | `DriverAllocationTest.unavailableExecutorIdsAreRejected` |
| The live Spark binding throws | `DriverAllocationTest.unboundAllocationThrows` |

## Not in this slice

Fabric8, Prometheus, Spark REST, Flink REST, and the operators are interfaces plus stubs that throw `UnsupportedOperationException`. There is no live cluster apply. Phase transitions into `succeeded` or `failed` are not defined. The experiment harness in detailed design section 11 is not implemented.

Blocked on cluster integration:

- `IncompleteSparkDriverGateway` — delivering the target executor count to the driver pod. No driver address is specified.
- `UnboundSparkExecutorAllocation` — binding `requestTotalExecutors` and `decommission` to the Spark driver process. The plugin calls `ExecutorAllocation`; that interface is the stop point.
- Loading `spark-driver-plugin` onto the driver classpath and setting `spark.plugins` on a live SparkApplication.
- Confirming that a decommissioned executor is not replaced by the Kubernetes allocator, and that its pod exits after shuffle handoff without the control plane deleting it.
- `IncompleteMetricsClient` — pulling Flink REST: backpressure, the maximum source consumer lag, `runningTaskManagers`, and whether the latest checkpoint succeeded. Checkpoint duration is part of that read and does not by itself scale.
- `IncompleteFlinkDeploymentEditor` — patching FlinkDeployment parallelism through Fabric8. `FlinkDeploymentEditor` is the stop point. The control plane does not delete TaskManager pods. Observing that the operator rescales only after that checkpoint, restores state at the new parallelism, and leaves TaskManagers that still hold unmigrated state, needs a live cluster.

## Choices the spec does not state

These are recorded so they are not mistaken for spec text.

- P95 uses nearest rank: rank `ceil(0.95 × n)`, 1-based. `MemoryPredictorTest.predictedMemoryIsNearestRankP95TimesFactor`.
- Usage replicas are `ceil` of the larger of CPU and memory usage divided by the pod size, then clamped. Both at or below zero is 0 replicas before the clamp.
- Fair-share replicas are floored. `FairShareTest.floorsFractionalReplicas`.
- `queuePosition` is 1-based in submission order. Job ids are UUID strings.
- `Reason` is only the spec tokens (`pendingTasks`, `backpressure`, `consumerLag`, `belowFairShare`, `idle`, `memoryPressure`, `atBound`). Metric failure, cooldown, too few samples, unknown schedulable replicas, and a prediction sum that is not satisfied leave the reason null.
- If any running job has no prediction this round, the predicted-memory sum is not defined, so no job may scale up. `AllocationPolicyTest.missingPredictionBlocksEveryScaleUp`.
- Several jobs that all want a new share in one round are checked against the other jobs' allocations from the start of the round. `schedulableReplicas` is applied per job.
- Cooldown wins over an immediate scale-down when the limit shrinks: the stored `limitReplicas` changes this round, and the action stays none with `targetReplicas` still at the current allocation until cooldown elapses. Until then `allocation` can sit above the new limit. `AllocationPolicyTest.quotaShrinkWaitsForCooldownThenScalesDown`.
- Admission does not start the cooldown clock.
- Idle requires both CPU and memory strictly below half of the allocation, for longer than the idle window. When idle is the only reason, the destination is the usage replica count. When the fair-share target is also lower, the reason is `belowFairShare`.
- The adapter is not called when the action is none.
- A target below 1 is `failed`. A Flink scale-down blocked by lag is `skipped`. The spec requires both outcomes and does not name the status word.
- Status can still show the last successful usage after a failed pull. The decision does not reuse that observation.
- A queued job reports `allocationReplicas` 0.
- Status JSON uses CPU in cores and memory in bytes.
- Pod size is copied onto the job at submit.
- A ResourceQuota that disappears is a failed read for that round, not quota zero.
- A Flink limit shrink with no observation, an unset scale-down threshold, or lag not strictly below that threshold is action none. `targetReplicas` stays at the current allocation. The stored `limitReplicas` still changes when quota changes. A limit shrink whose lag is below the threshold still decides `scaleDown` when the checkpoint has not succeeded; the adapter then returns `skipped` and does not edit. `AllocationSchedulerTest.flinkLimitShrinkWithoutCheckpointDoesNotEdit`.
- `runningTaskManagers` is the Flink REST count. `allocationReplicas` for a running Flink job is the parallelism read back from FlinkDeployment. Recovery copies `ManagedWorkload.replicas` into `allocationReplicas`. The cycle compares those two numbers.
- The only Flink write is `FlinkParallelismChange`: namespace, job id, and parallelism. It does not name pods. Pod CPU and memory stay the values fixed at start.
- HTTP 500 is used when create throws the incomplete-client error. The spec names 503 for a quota read failure and 400 for the rejection cases, and does not name the create-failure status.
- Recovery reads only `ClusterView.listManagedWorkloads`. Queued jobs are not in those resources. Script bytes are not restored.
- The plugin keeps the lexicographically smallest executor ids and decommissions the rest. The spec does not say which excess executor is chosen.
- A target equal to the current executor count is applied and makes no Spark call.
- `requestTotalExecutors` returning false, or a decommission result that does not cover the excess ids, is not applied.
- A missing `spark.dynamicAllocation.enabled` counts as off. Decommission and shuffle tracking must be the string `true`.
- The three Spark keys are `spark.dynamicAllocation.enabled`, `spark.decommission.enabled`, and `spark.dynamicAllocation.shuffleTracking.enabled`. The SparkApplication image is `apache/spark:4.3.0`. The live driver binding stays unbound.
- `apache/spark:4.3.0` is the Java 21 image (the same tag family as `4.3.0-java21-python3`). The plugin toolchain and bytecode are Java 21.
- `decommission` must leave the desired total at the new target so those executors are not replaced. It must not delete pods. The live call that sets Spark's adjust-target flag is part of `UnboundSparkExecutorAllocation`.
- The page refreshes every 15 seconds. The listen port is 8097. Neither number is in the spec.
- One namespace returning more than one ResourceQuota is not specified. `ClusterView.quota` returns a single optional.
