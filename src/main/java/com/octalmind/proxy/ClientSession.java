package com.example.proxy;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.wire.DocumentContext;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Uma sessão é totalmente isolada:
 * - 1 cliente TCP
 * - 1 conexão TCP própria com o servidor upstream
 * - 1 Chronicle Queue própria
 * - 1 thread lendo servidor -> queue
 * - 1 thread lendo queue -> cliente
 *
 * IMPORTANTE: este exemplo assume que a unidade de mensagem é cada bloco lido do socket.
 * Para protocolos reais de market data, substitua readFromSocket() por um parser de framing
 * FIX/SBE/binário/etc., para gravar mensagens completas na queue.
 */
public final class ClientSession implements AutoCloseable {
    private final String id;
    private final SocketChannel client;
    private final SocketChannel upstream;
    private final ProxyConfig config;
    private final Consumer<ClientSession> onClose;
    private final Path queuePath;
    private final ChronicleQueue queue;
    private final ExcerptAppender appender;
    private final ExcerptTailer tailer;
    private final AtomicLong messagesWritten = new AtomicLong();
    private final AtomicLong messagesRead = new AtomicLong();
    private volatile boolean running = true;
    private Thread feedReaderThread;
    private Thread clientWriterThread;

    public ClientSession(String id, SocketChannel client, SocketChannel upstream, ProxyConfig config, Consumer<ClientSession> onClose) {
        this.id = id;
        this.client = client;
        this.upstream = upstream;
        this.config = config;
        this.onClose = onClose;
        this.queuePath = config.queueRoot().resolve("session-" + id);
        this.queue = SingleChronicleQueueBuilder.binary(queuePath).build();
        this.appender = queue.acquireAppender();
        this.tailer = queue.createTailer("client-" + id);
    }

    public void start() {
        feedReaderThread = new Thread(this::feedReaderLoop, "feed-reader-" + id);
        clientWriterThread = new Thread(this::clientWriterLoop, "client-writer-" + id);
        feedReaderThread.start();
        clientWriterThread.start();
    }

    private void feedReaderLoop() {
        ByteBuffer buffer = ByteBuffer.allocateDirect(64 * 1024);
        try {
            while (running) {
                byte[] payload = readFromSocket(upstream, buffer);
                if (payload == null) break;
                writeToQueue(payload);
                long size = directorySize(queuePath);
                if (size > config.maxQueueBytesPerSession()) {
                    close("queue limit exceeded: " + size + " bytes");
                    break;
                }
            }
        } catch (Exception e) {
            close("feed reader error: " + e.getMessage());
        }
    }

    private void clientWriterLoop() {
        try {
            while (running) {
                byte[] payload = readFromQueue();
                if (payload == null) {
                    Thread.sleep(1);
                    continue;
                }
                writeFully(client, ByteBuffer.wrap(payload));
                messagesRead.incrementAndGet();
            }
        } catch (Exception e) {
            close("client writer error: " + e.getMessage());
        }
    }

    private byte[] readFromSocket(SocketChannel ch, ByteBuffer buffer) throws IOException {
        buffer.clear();
        int n = ch.read(buffer);
        if (n < 0) return null;
        if (n == 0) return new byte[0];
        buffer.flip();
        byte[] out = new byte[n];
        buffer.get(out);
        return out;
    }

    private void writeToQueue(byte[] payload) {
        try (DocumentContext dc = appender.writingDocument()) {
            Bytes<?> bytes = dc.wire().bytes();
            bytes.writeInt(payload.length);
            bytes.write(payload);
        }
        messagesWritten.incrementAndGet();
    }

    private byte[] readFromQueue() {
        try (DocumentContext dc = tailer.readingDocument()) {
            if (!dc.isPresent()) return null;
            Bytes<?> bytes = dc.wire().bytes();
            int len = bytes.readInt();
            byte[] payload = new byte[len];
            bytes.read(payload);
            return payload;
        }
    }

    private void writeFully(SocketChannel ch, ByteBuffer src) throws IOException {
        while (src.hasRemaining() && running) {
            ch.write(src); // se o cliente for lento, só esta thread bloqueia; o feedReader continua gravando na queue.
        }
    }

    public void close(String reason) {
        if (!running) return;
        running = false;
        System.out.printf("Session %s closing: %s. written=%d read=%d%n", id, reason, messagesWritten.get(), messagesRead.get());
        try { client.close(); } catch (IOException ignored) {}
        try { upstream.close(); } catch (IOException ignored) {}
        try { queue.close(); } catch (Exception ignored) {}
        onClose.accept(this);
        if (config.deleteQueueOnClose()) deleteDirectoryQuietly(queuePath);
    }

    @Override public void close() { close("closed"); }

    private static long directorySize(Path path) throws IOException {
        if (!Files.exists(path)) return 0;
        try (var stream = Files.walk(path)) {
            return stream.filter(Files::isRegularFile).mapToLong(p -> {
                try { return Files.size(p); } catch (IOException e) { return 0L; }
            }).sum();
        }
    }

    private static void deleteDirectoryQuietly(Path path) {
        if (!Files.exists(path)) return;
        try (var stream = Files.walk(path)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}
