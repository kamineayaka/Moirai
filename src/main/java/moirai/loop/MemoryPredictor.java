package moirai.loop;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalDouble;

public final class MemoryPredictor {
    private MemoryPredictor() {
    }

    public static OptionalDouble predictedBytes(List<Long> workingSets, double factor) {
        if (workingSets.isEmpty()) {
            return OptionalDouble.empty();
        }
        return OptionalDouble.of(nearestRankP95(workingSets) * factor);
    }

    static long nearestRankP95(List<Long> workingSets) {
        List<Long> sorted = new ArrayList<>(workingSets);
        Collections.sort(sorted);
        int rank = (int) Math.ceil(0.95 * sorted.size());
        return sorted.get(rank - 1);
    }
}
