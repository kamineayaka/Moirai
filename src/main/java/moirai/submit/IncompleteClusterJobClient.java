package moirai.submit;

public final class IncompleteClusterJobClient implements ClusterJobClient {
    public static final String MESSAGE = "Cluster apply is not implemented in this slice";

    @Override
    public void create(JobSpec spec) {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
