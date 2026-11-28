# Moirai

Moirai is a single-replica control plane for Spark and Flink. It admits a job against tenant quota and cluster capacity, then every 15 seconds recomputes request, allocation, and limit from quota, usage, and fair share.

The design documents are the spec. `docs/detailed-design.md` wins if they disagree. `docs/control-plane-spec.md` lists what this process and the Spark driver plugin implement, and the test for each behavior.

## Run

Java 21 and the Gradle wrapper.

```bash
./gradlew test
./gradlew bootRun
```

The process listens on port 8097.

- `GET /` is the submit page.
- `GET /api/status` returns tenant quota, Q, and jobs.
- `POST /api/jobs` is multipart: `engine` (`spark` or `flink`), `tenant`, `weight`, and `script`.

## Configuration

Specified defaults live in `src/main/resources/application.yaml`: CPU overcommit 1.5, scheduler delay 15 seconds, metrics timeout 3 seconds, sample retention 5 minutes, 3 samples before a scale-up, Spark cooldown 60 seconds, Flink cooldown 180 seconds, memory prediction factor 1.2, idle window 60 seconds, default weight 1.

These have no number in the spec and stay unset until you set them:

- `moirai.pod-cpu`
- `moirai.pod-memory-bytes`
- `moirai.default-replicas`
- `moirai.flink-lag-threshold`
- `moirai.flink-scale-down-lag-threshold`

A submit while `pod-cpu`, `pod-memory-bytes`, or `default-replicas` is unset returns HTTP 503 and names the missing key. The job is not stored. An unset lag threshold means consumer lag is not treated as demand. An unset scale-down threshold means a Flink scale-down is not allowed.

Cluster reads and applies (Fabric8, Prometheus, Spark REST, Flink REST, operators) are interfaces. The beans shipped here throw because this slice does not talk to a live cluster. Tests use fakes.

## Spark driver plugin

`spark-driver-plugin` is a separate jar. Its class files target Java 21, the same major as the control plane. The SparkApplication image is `apache/spark:4.3.0`, and that tag runs Java 21.

`MoiraiDriverPlugin` receives a target executor count. A higher count calls `requestTotalExecutors`. A lower count decommissions the excess executors. The plugin does not delete executor pods. It rejects the target when Spark Dynamic Allocation's own policy is enabled, or when decommission or shuffle tracking is off.

```bash
./gradlew :spark-driver-plugin:jar
```

The jar is `spark-driver-plugin/build/libs/spark-driver-plugin-0.1.0.jar`. `SparkJobSpec.driverPluginClass` is `moirai.spark.MoiraiDriverPlugin`. `SparkJobSpec.image` is `apache/spark:4.3.0`.

Two calls still need a live cluster. `IncompleteSparkDriverGateway` is the control-plane side: it does not deliver the target to a driver pod. `UnboundSparkExecutorAllocation` is the plugin side: it does not call a live Spark driver. `ExecutorAllocation` is the interface those calls stop at.
