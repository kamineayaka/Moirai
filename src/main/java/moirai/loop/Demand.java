package moirai.loop;

import moirai.model.Engine;
import moirai.model.FlinkObservation;
import moirai.model.Observation;
import moirai.model.SparkObservation;

public final class Demand {
    private Demand() {
    }

    public static boolean needsMore(Engine engine, Observation observation, Long flinkLagThreshold) {
        if (observation == null) {
            return false;
        }
        if (engine == Engine.spark) {
            SparkObservation spark = observation.spark();
            return spark != null && spark.pendingTasks() > 0;
        }
        FlinkObservation flink = observation.flink();
        if (flink == null) {
            return false;
        }
        if (flink.backpressure()) {
            return true;
        }
        if (flinkLagThreshold == null) {
            return false;
        }
        return flink.consumerLag() > flinkLagThreshold;
    }
}
