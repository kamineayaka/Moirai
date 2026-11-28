package moirai.submit;

import java.util.ArrayList;
import java.util.List;

public final class RecordingClusterJobClient implements ClusterJobClient {
    public final List<JobSpec> created = new ArrayList<>();
    public boolean fail;

    @Override
    public void create(JobSpec spec) {
        if (fail) {
            throw new UnsupportedOperationException(IncompleteClusterJobClient.MESSAGE);
        }
        created.add(spec);
    }
}
