package moirai.spark;

public record PluginAcceptance(boolean applied, int targetExecutors, String detail) {

    public static PluginAcceptance accepted(int targetExecutors, String detail) {
        return new PluginAcceptance(true, targetExecutors, detail);
    }

    public static PluginAcceptance rejected(int targetExecutors, String detail) {
        return new PluginAcceptance(false, targetExecutors, detail);
    }
}
