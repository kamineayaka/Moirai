package moirai.spark;

import java.util.List;

/**
 * The driver's executor total. A higher target uses {@code requestTotalExecutors}.
 * A lower target uses {@code decommission}: those executors stop taking tasks, hand off
 * shuffle, and exit. They are not replaced, and their pods are not deleted.
 */
public interface ExecutorAllocation {
    boolean requestTotalExecutors(int targetExecutors);

    List<String> executorIds();

    List<String> decommission(List<String> executorIds);
}
