package moirai.loop;

import moirai.model.Job;
import moirai.model.Observation;

import java.time.Duration;

public final class IncompleteMetricsClient implements MetricsClient {
    public static final String MESSAGE = "Prometheus, Spark REST, and Flink REST reads are not implemented in this slice";

    @Override
    public Observation collect(Job job, Duration timeout) {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
