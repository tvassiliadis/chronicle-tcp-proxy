package com.example.proxy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public final class TcpProxyServer {
    private final ProxyConfig config;
    private final Set<ClientSession> sessions = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;
    private ServerSocketChannel server;

    public TcpProxyServer(ProxyConfig config) {
        this.config = config;
    }

    public void start() throws Exception {
        Files.createDirectories(config.queueRoot());
        server = ServerSocketChannel.open();
        server.bind(new InetSocketAddress(config.listenPort()));
        System.out.printf("Proxy listening on 0.0.0.0:%d -> %s:%d%n", config.listenPort(), config.upstreamHost(), config.upstreamPort());

        while (running) {
            SocketChannel client = server.accept();
            String id = UUID.randomUUID().toString();
            try {
                SocketChannel upstream = SocketChannel.open();
                upstream.connect(new InetSocketAddress(config.upstreamHost(), config.upstreamPort()));
                configure(client);
                configure(upstream);

                ClientSession session = new ClientSession(id, client, upstream, config, sessions::remove);
                sessions.add(session);
                session.start();
                System.out.printf("Session %s started from %s%n", id, client.getRemoteAddress());
            } catch (Exception e) {
                System.err.printf("Failed to start session %s: %s%n", id, e.getMessage());
                try { client.close(); } catch (IOException ignored) {}
            }
        }
    }

    private void configure(SocketChannel ch) throws IOException {
        ch.configureBlocking(true);
        ch.socket().setTcpNoDelay(true);
        ch.socket().setKeepAlive(true);
        ch.socket().setReceiveBufferSize(config.socketReadBufferBytes());
        ch.socket().setSendBufferSize(config.socketWriteBufferBytes());
    }

    public void stop() {
        running = false;
        try { if (server != null) server.close(); } catch (IOException ignored) {}
        for (ClientSession s : sessions) s.close("server shutdown");
    }
}
