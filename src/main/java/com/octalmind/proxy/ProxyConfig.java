package com.example.proxy;

import java.nio.file.Path;

public record ProxyConfig(
        int listenPort,
        String upstreamHost,
        int upstreamPort,
        Path queueRoot,
        long maxQueueBytesPerSession,
        int socketReadBufferBytes,
        int socketWriteBufferBytes,
        boolean deleteQueueOnClose
) {
    public static ProxyConfig fromArgs(String[] args) {
        int listenPort = intArg(args, "--listen", 9000);
        String upstreamHost = stringArg(args, "--upstream-host", "127.0.0.1");
        int upstreamPort = intArg(args, "--upstream-port", 9100);
        Path queueRoot = Path.of(stringArg(args, "--queue-root", "./queues"));
        long maxQueueBytes = longArg(args, "--max-queue-mb", 1024L) * 1024L * 1024L;
        int readBuffer = intArg(args, "--socket-read-buffer", 1 << 20);
        int writeBuffer = intArg(args, "--socket-write-buffer", 1 << 20);
        boolean deleteQueue = boolArg(args, "--delete-queue-on-close", true);
        return new ProxyConfig(listenPort, upstreamHost, upstreamPort, queueRoot, maxQueueBytes, readBuffer, writeBuffer, deleteQueue);
    }

    private static String stringArg(String[] args, String name, String def) {
        for (int i = 0; i < args.length - 1; i++) if (args[i].equals(name)) return args[i + 1];
        return def;
    }
    private static int intArg(String[] args, String name, int def) { return Integer.parseInt(stringArg(args, name, String.valueOf(def))); }
    private static long longArg(String[] args, String name, long def) { return Long.parseLong(stringArg(args, name, String.valueOf(def))); }
    private static boolean boolArg(String[] args, String name, boolean def) { return Boolean.parseBoolean(stringArg(args, name, String.valueOf(def))); }
}
