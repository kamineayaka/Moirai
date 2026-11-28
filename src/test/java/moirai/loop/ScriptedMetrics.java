package moirai.loop;

import moirai.model.Job;
import moirai.model.Observation;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class ScriptedMetrics implements MetricsClient {
    final Map<String, Observation> byId = new LinkedHashMap<>();
    final List<Duration> timeouts = new ArrayList<>();
    final List<String> ids = new ArrayList<>();
    RuntimeException failure;
    Runnable onCollect;

    @Override
    public Observation collect(Job job, Duration timeout) {
        timeouts.add(timeout);
        ids.add(job.id());
        if (onCollect != null) {
            onCollect.run();
        }
        if (failure != null) {
            throw failure;
        }
        Observation observation = byId.get(job.id());
        if (observation == null) {
            throw new IllegalStateException("no metric for " + job.id());
        }
        return observation;
    }
}
