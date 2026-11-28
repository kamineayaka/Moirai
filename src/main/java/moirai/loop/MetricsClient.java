package moirai.loop;

import moirai.model.Job;
import moirai.model.Observation;

import java.time.Duration;

public interface MetricsClient {
    Observation collect(Job job, Duration timeout);
}
