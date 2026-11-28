package moirai.submit;

public sealed interface JobSpec permits SparkJobSpec, FlinkJobSpec {
}
