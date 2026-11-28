package moirai.spark;

public final class MoiraiDriverPlugin {
    public static final String CLASS_NAME = MoiraiDriverPlugin.class.getName();

    private final DriverAllocation allocation;

    public MoiraiDriverPlugin(ExecutorAllocation executors, SparkConfView conf) {
        this.allocation = new DriverAllocation(executors, conf);
    }

    public PluginAcceptance receive(int targetExecutors) {
        return allocation.receive(targetExecutors);
    }
}
