package io.github.pukarpuri17.redis;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The real server over real sockets: concurrency, pipelining, protocol errors, and AOF crash recovery. */
class ServerTest {
    @TempDir Path dir;
    private final List<Server> servers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();

    private int start(Path aof, Aof.Fsync fsync) throws Exception {
        Server s = new Server(new Server.Config("127.0.0.1", 0, aof, fsync));
        Thread t = new Thread(s, "test-loop");
        t.start();
        servers.add(s);
        threads.add(t);
        return s.awaitStarted();
    }

    private void stopAll() throws InterruptedException {
        for (Server s : servers) s.stop();
        for (Thread t : threads) t.join(5000);
        servers.clear();
        threads.clear();
    }

    @AfterEach
    void tearDown() throws InterruptedException { stopAll(); }

    @Test
    void fiftyClientsIncrementingConcurrentlyLoseNoUpdates() throws Exception {
        int port = start(null, Aof.Fsync.NO);
        int clients = 50, each = 1000;
        ExecutorService pool = Executors.newFixedThreadPool(clients);
        List<Future<?>> done = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            done.add(pool.submit(() -> {
                try (TestClient c = new TestClient(port)) {
                    for (int k = 0; k < each; k++) c.call("INCR", "counter");
                }
                return null;
            }));
        }
        for (Future<?> f : done) f.get(60, TimeUnit.SECONDS);
        pool.shutdown();
        try (TestClient c = new TestClient(port)) {
            assertEquals(String.valueOf(clients * each), c.call("GET", "counter"));
        }
    }

    @Test
    void tenThousandPipelinedCommandsAnswerInOrder() throws Exception {
        int port = start(null, Aof.Fsync.NO);
        try (TestClient c = new TestClient(port)) {
            StringBuilder batch = new StringBuilder();
            for (int i = 0; i < 10_000; i++) {
                batch.append(new String(TestClient.encode("RPUSH", "l", Integer.toString(i)), ISO_8859_1));
            }
            c.sendRaw(batch.toString().getBytes(ISO_8859_1));
            for (int i = 0; i < 10_000; i++) assertEquals((long) i + 1, c.read());
            assertEquals(List.of("9998", "9999"), c.call("LRANGE", "l", "-2", "-1"));
        }
    }

    @Test
    void inlineCommandsWorkLikeTelnet() throws Exception {
        int port = start(null, Aof.Fsync.NO);
        try (TestClient c = new TestClient(port)) {
            c.sendRaw("SET greeting hello\r\nGET greeting\r\n".getBytes(ISO_8859_1));
            assertEquals("OK", c.read());
            assertEquals("hello", c.read());
        }
    }

    @Test
    void protocolErrorRepliesThenCloses() throws Exception {
        int port = start(null, Aof.Fsync.NO);
        try (TestClient c = new TestClient(port)) {
            c.sendRaw("*1\r\n+bad\r\n".getBytes(ISO_8859_1));
            Object reply = c.read();
            assertTrue(reply instanceof TestClient.Err e && e.message().startsWith("ERR Protocol error"));
            assertTrue(c.closedByServer());
        }
        try (TestClient c = new TestClient(port)) {
            assertEquals("PONG", c.call("PING"), "one bad client does not hurt the server");
        }
    }

    @Test
    void dataSurvivesARestartThroughTheAof() throws Exception {
        Path aof = dir.resolve("appendonly.aof");
        int port = start(aof, Aof.Fsync.ALWAYS);
        try (TestClient c = new TestClient(port)) {
            c.call("SET", "name", "pukar");
            c.call("RPUSH", "jobs", "a", "b", "c");
            c.call("HSET", "user:1", "role", "swe");
            c.call("SADD", "tags", "java", "nio");
            c.call("INCRBY", "visits", "41");
            c.call("INCR", "visits");
            c.call("SET", "session", "x", "EX", "1000");
            c.call("SET", "gone", "x");
            c.call("DEL", "gone");
        }
        stopAll();

        port = start(aof, Aof.Fsync.ALWAYS);
        try (TestClient c = new TestClient(port)) {
            assertEquals("pukar", c.call("GET", "name"));
            assertEquals(List.of("a", "b", "c"), c.call("LRANGE", "jobs", "0", "-1"));
            assertEquals("swe", c.call("HGET", "user:1", "role"));
            assertEquals(1L, c.call("SISMEMBER", "tags", "nio"));
            assertEquals("42", c.call("GET", "visits"));
            long ttl = (Long) c.call("TTL", "session");
            assertTrue(ttl > 990 && ttl <= 1000, "TTL is absolute in the AOF, not restarted: " + ttl);
            assertEquals(0L, c.call("EXISTS", "gone"));
        }
    }

    @Test
    void aTornLastCommandIsDroppedAndTheRestLoads() throws Exception {
        Path aof = dir.resolve("torn.aof");
        byte[] good = TestClient.encode("SET", "a", "1");
        byte[] torn = "*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$5\r\nhal".getBytes(ISO_8859_1);   // crash mid-write
        Files.write(aof, good);
        Files.write(aof, torn, StandardOpenOption.APPEND);

        int port = start(aof, Aof.Fsync.ALWAYS);
        try (TestClient c = new TestClient(port)) {
            assertEquals("1", c.call("GET", "a"));
            assertNull(c.call("GET", "b"));
            c.call("SET", "c", "3");   // new writes append after the cut, not after the garbage
        }
        stopAll();
        assertEquals(good.length + TestClient.encode("SET", "c", "3").length, Files.size(aof));

        port = start(aof, Aof.Fsync.ALWAYS);
        try (TestClient c = new TestClient(port)) {
            assertEquals("3", c.call("GET", "c"));
        }
    }

    @Test
    void corruptionInTheMiddleRefusesToStart() throws IOException {
        Path aof = dir.resolve("bad.aof");
        Files.write(aof, "*1\r\n+oops\r\n".getBytes(ISO_8859_1));
        Files.write(aof, TestClient.encode("SET", "a", "1"), StandardOpenOption.APPEND);
        Exception e = assertThrows(Exception.class, () -> start(aof, Aof.Fsync.NO));
        assertTrue(e.getCause() instanceof IOException);
    }

    @Test
    void rewriteCompactsTheFileAndKeepsTheData() throws Exception {
        Path aof = dir.resolve("rewrite.aof");
        int port = start(aof, Aof.Fsync.NO);
        try (TestClient c = new TestClient(port)) {
            for (int i = 0; i < 2000; i++) c.call("INCR", "n");
            for (int i = 0; i < 300; i++) c.call("RPUSH", "l", "v" + i);
            c.call("SET", "t", "x", "PX", "500000");
            long before = Files.size(aof);
            assertTrue(((String) c.call("BGREWRITEAOF")).startsWith("AOF rewritten"));
            long after = Files.size(aof);
            assertTrue(after < before / 5, "rewrite should shrink " + before + " -> " + after);
            c.call("SET", "after", "rewrite");
        }
        stopAll();
        port = start(aof, Aof.Fsync.NO);
        try (TestClient c = new TestClient(port)) {
            assertEquals("2000", c.call("GET", "n"));
            assertEquals(300L, c.call("LLEN", "l"));
            assertEquals("v299", c.call("LINDEX", "l", "-1"));
            assertTrue((Long) c.call("PTTL", "t") > 0);
            assertEquals("rewrite", c.call("GET", "after"));
        }
    }
}
