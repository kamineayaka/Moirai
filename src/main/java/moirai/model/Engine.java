package moirai.model;

public enum Engine {
    spark,
    flink;

    public static Engine parse(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.trim();
        for (Engine engine : values()) {
            if (engine.name().equals(value)) {
                return engine;
            }
        }
        return null;
    }
}
