package net.minestom.server;

public final class Git {
    private static final String COMMIT = "embedded";
    private static final String BRANCH = "embedded";

    private static final String GROUP = "net.minestom";
    private static final String ARTIFACT = "minestom";
    private static final String VERSION = "26.4.1";

    public static String commit() { return COMMIT; }
    public static String branch() { return BRANCH; }

    public static String group() { return GROUP; }
    public static String artifact() { return ARTIFACT; }
    public static String version() { return VERSION; }
}