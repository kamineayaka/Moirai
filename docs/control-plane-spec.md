# Control plane slice

This slice is one Spring Boot process. `docs/detailed-design.md` is the authority when the four design documents differ. Each row is a behavior this slice implements and the test that locks it. Cluster calls stay behind interfaces; the tests use fakes.

## Process

| Behavior | Test |
| --- | --- |
| One Deployment replica | `DeploymentManifestTest.deploymentHasOneReplica` |
| Named defaults: α 1.5, scheduler delay 15s, metrics timeout 3s, sample retention 5 min, min samples to scale up 3, Spark cooldown 60s, Flink cooldown 180s, memory factor 1.2, idle window 60s, default weight 1 | `MoiraiPropertiesTest.defaultsMatchTheSpecifiedNumbers` |
| `@Scheduled` delay default is 15000 ms and scheduling is enabled | `MoiraiPropertiesTest.schedulerDelayDefaultIsFifteenSeconds` |

`podCpu`, `podMemory`, the default scale, the Flink lag threshold, and the Flink scale-down lag threshold have no number in the spec. They stay unset. A submit with `podCpu`, `podMemory`, or the default scale missing returns HTTP 503 and names the key (`MissingConfigTest.missingPodCpuIs503`). An unset lag threshold means lag is not demand (`AllocationPolicyTest.lagIsNotDemandWhenThresholdUnset`). An unset scale-down threshold means Flink scale-down is not allowed (`FlinkAdapterTest.unsetScaleDownThresholdSkipsScaleDown`).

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
| Spark spec: executor count is the replica count, pod request equals pod limit, dynamic allocation off, decommission and shuffle tracking on, driver plugin requested | `ResourceBuilderTest.sparkSpecFixesPodSizeAndDisablesDynamicAllocation` |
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
| Flink scale-down requires lag strictly below the scale-down threshold | `AllocationPolicyTest.flinkScalesDownWhenLagBelowThresholdAndUsageDrops`, `AllocationPolicyTest.flinkDoesNotScaleDownWhenLagStaysHigh` |
| Lag between the two thresholds is neither demand nor scale-down | `AllocationPolicyTest.flinkInLagDeadZoneDoesNotScale` |
| Low CPU alone does not scale down Flink | `AllocationPolicyTest.lowCpuAloneDoesNotScaleDownFlink` |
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
| Flink `runningTaskManagers` different from `allocationReplicas` is action none | `AllocationPolicyTest.flinkTaskManagerMismatchIsActionNone` |
| Checkpoint success does not decide whether to scale | `AllocationPolicyTest.checkpointSuccessDoesNotDecideTheScale` |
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
| The incomplete Spark gateway throws | `SparkAdapterTest.incompleteGatewayMethodsThrow` |
| Flink applies parallelism when the checkpoint succeeded | `FlinkAdapterTest.successSetsParallelism` |
| Flink checkpoint failure is `skipped` | `FlinkAdapterTest.checkpointFailureIsSkipped` |
| Flink scale-down while lag is not below the threshold is `skipped` | `FlinkAdapterTest.scaleDownSkippedWhenLagNotBelowThreshold` |
| Flink target below 1 is `failed` | `FlinkAdapterTest.targetBelowOneIsFailed` |
| The incomplete Flink editor is `failed` | `FlinkAdapterTest.incompleteEditorIsFailed` |
| Recovery restores allocation and queue order by `submittedAt`, and recomputes limit | `JobRecoveryTest.restoresAllocationAndRebuildsQueueOrder` |
| Restored jobs start with an empty sample window and do not scale up | `JobRecoveryTest.restoredJobsDoNotScaleUpWithoutSamples` |
| An incomplete workload view leaves the store empty | `JobRecoveryTest.incompleteViewLeavesStoreEmpty` |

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

## Not in this slice

Fabric8, Prometheus, Spark REST, Flink REST, and the operators are interfaces plus stubs that throw `UnsupportedOperationException`. The Spark driver plugin jar is not built. There is no live cluster apply. Phase transitions into `succeeded` or `failed` are not defined. The experiment harness in detailed design section 11 is not implemented.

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
- A Flink limit shrink with no checkpoint observation does not call the editor.
- HTTP 500 is used when create throws the incomplete-client error. The spec names 503 for a quota read failure and 400 for the rejection cases, and does not name the create-failure status.
- Recovery reads only `ClusterView.listManagedWorkloads`. Queued jobs are not in those resources. Script bytes are not restored.
- The page refreshes every 15 seconds. The listen port is 8097. Neither number is in the spec.
- One namespace returning more than one ResourceQuota is not specified. `ClusterView.quota` returns a single optional.
