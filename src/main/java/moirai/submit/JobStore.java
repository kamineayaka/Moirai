package moirai.submit;

import moirai.model.Job;
import moirai.model.Phase;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class JobStore {
    private final Map<String, Job> jobs = new LinkedHashMap<>();

    public synchronized void add(Job job) {
        jobs.put(job.id(), job);
    }

    public synchronized Optional<Job> find(String id) {
        return Optional.ofNullable(jobs.get(id));
    }

    public synchronized List<Job> all() {
        return List.copyOf(jobs.values());
    }

    public synchronized List<Job> running() {
        return jobs.values().stream().filter(job -> job.phase() == Phase.running).toList();
    }

    public synchronized List<Job> queued() {
        List<Job> queued = new ArrayList<>();
        for (Job job : jobs.values()) {
            if (job.phase() == Phase.queued) {
                queued.add(job);
            }
        }
        queued.sort(Comparator.comparing(Job::submittedAt).thenComparing(Job::id));
        return List.copyOf(queued);
    }

    public synchronized int queuePosition(String jobId) {
        List<Job> queued = new ArrayList<>();
        for (Job job : jobs.values()) {
            if (job.phase() == Phase.queued) {
                queued.add(job);
            }
        }
        queued.sort(Comparator.comparing(Job::submittedAt).thenComparing(Job::id));
        for (int i = 0; i < queued.size(); i++) {
            if (queued.get(i).id().equals(jobId)) {
                return i + 1;
            }
        }
        return 0;
    }

    public synchronized void replaceAll(List<Job> next) {
        jobs.clear();
        for (Job job : next) {
            jobs.put(job.id(), job);
        }
    }

    public synchronized boolean isEmpty() {
        return jobs.isEmpty();
    }
}
