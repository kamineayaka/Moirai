package moirai.loop;

import moirai.model.Sample;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

public final class SampleWindow {
    private SampleWindow() {
    }

    public static List<Sample> within(List<Sample> samples, Instant now, Duration retention) {
        Instant cutoff = now.minus(retention);
        return samples.stream().filter(sample -> !sample.at().isBefore(cutoff)).toList();
    }
}
