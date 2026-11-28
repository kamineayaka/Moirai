# Moirai

Moirai is a single-replica control plane for Spark and Flink. It admits a job against tenant quota and cluster capacity, then every 15 seconds recomputes request, allocation, and limit from quota, usage, and fair share.

The design documents are the spec. `docs/detailed-design.md` wins if they disagree. `docs/control-plane-spec.md` lists what this process implements and the test for each behavior.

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
