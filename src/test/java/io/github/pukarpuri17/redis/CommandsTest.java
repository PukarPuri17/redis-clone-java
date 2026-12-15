package io.github.pukarpuri17.redis;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Commands run directly against a Database with a fake clock, so expiry is tested without sleeping. */
class CommandsTest {
    private final AtomicLong clock = new AtomicLong(1_000_000);
    private Database db;
    private final Commands commands = new Commands();
    private final List<String> aof = new ArrayList<>();

    @BeforeEach
    void setUp() {
        db = new Database(clock::get, 42);
        aof.clear();
    }

    private Object run(String... args) {
        List<byte[]> cmd = new ArrayList<>();
        for (String a : args) cmd.add(a.getBytes(ISO_8859_1));
        RespWriter out = new RespWriter();
        commands.execute(db, cmd, out, Commands.NO_HOOKS,
                c -> aof.add(String.join(" ", c.stream().map(x -> new String(x, ISO_8859_1)).toList())));
        return decode(new ByteArrayInputStream(out.toByteArray()));
    }

    private static String err(Object reply) {
        assertTrue(reply instanceof TestClient.Err, "expected an error, got " + reply);
        return ((TestClient.Err) reply).message();
    }

    @Test
    void setAndGet() {
        assertEquals("OK", run("SET", "k", "v"));
        assertEquals("v", run("get", "k"));
        assertNull(run("GET", "missing"));
    }

    @Test
    void setNxXxAndGetOption() {
        assertNull(run("SET", "k", "v", "XX"), "XX on a missing key does nothing");
        assertEquals("OK", run("SET", "k", "v", "NX"));
        assertNull(run("SET", "k", "w", "NX"), "NX on an existing key does nothing");
        assertEquals("v", run("SET", "k", "w", "GET"), "GET returns the old value");
        assertEquals("w", run("GET", "k"));
        assertEquals("ERR syntax error", err(run("SET", "k", "v", "NX", "XX")));
    }

    @Test
    void setWithExpiryExpiresAndClearsOnOverwrite() {
        run("SET", "k", "v", "EX", "10");
        assertEquals(10L, run("TTL", "k"));
        clock.addAndGet(9_999);
        assertEquals("v", run("GET", "k"));
        clock.addAndGet(1);
        assertNull(run("GET", "k"), "expired at exactly 10 s");
        assertEquals(-2L, run("TTL", "k"));

        run("SET", "k", "v", "PX", "500");
        run("SET", "k", "v2");
        assertEquals(-1L, run("TTL", "k"), "a plain SET drops the old TTL");
        run("EXPIRE", "k", "100");
        run("SET", "k", "v3", "KEEPTTL");
        assertEquals(100_000L, run("PTTL", "k"));
        assertEquals("ERR invalid expire time in 'set' command", err(run("SET", "k", "v", "EX", "0")));
    }

    @Test
    void relativeExpiryIsLoggedAsAbsoluteSoReplayDoesNotExtendIt() {
        run("SET", "k", "v", "EX", "10");
        run("EXPIRE", "k", "60");
        assertEquals(List.of("SET k v", "PEXPIREAT k 1010000", "PEXPIREAT k 1060000"), aof);
    }

    @Test
    void expireInThePastDeletesAndLogsADelete() {
        run("SET", "k", "v");
        assertEquals(1L, run("EXPIRE", "k", "-1"));
        assertEquals(0L, run("EXISTS", "k"));
        assertEquals("DEL k", aof.get(aof.size() - 1));
    }

    @Test
    void persistAndTtlCodes() {
        assertEquals(-2L, run("TTL", "nope"));
        run("SET", "k", "v");
        assertEquals(-1L, run("TTL", "k"));
        run("PEXPIRE", "k", "1500");
        assertEquals(2L, run("TTL", "k"), "TTL rounds to the nearest second");
        assertEquals(1L, run("PERSIST", "k"));
        assertEquals(0L, run("PERSIST", "k"));
        assertEquals(-1L, run("TTL", "k"));
    }

    @Test
    void failedCommandsAreNotLogged() {
        run("SET", "n", "notanumber");
        aof.clear();
        assertEquals(Commands.NOT_INTEGER, err(run("INCR", "n")));
        assertEquals(Commands.WRONGTYPE, err(run("LPUSH", "n", "x")));
        assertTrue(aof.isEmpty());
        assertEquals("notanumber", run("GET", "n"));
    }

    @Test
    void incrementsAndOverflow() {
        assertEquals(1L, run("INCR", "c"));
        assertEquals(11L, run("INCRBY", "c", "10"));
        assertEquals(6L, run("DECRBY", "c", "5"));
        assertEquals(5L, run("DECR", "c"));
        run("SET", "big", Long.toString(Long.MAX_VALUE));
        assertEquals("ERR increment or decrement would overflow", err(run("INCR", "big")));
        assertEquals(Commands.NOT_INTEGER, err(run("INCRBY", "c", "+1")));
        assertEquals(Commands.NOT_INTEGER, err(run("INCRBY", "c", "01")));
    }

    @Test
    void wrongTypeAcrossFamilies() {
        run("LPUSH", "l", "a");
        assertEquals(Commands.WRONGTYPE, err(run("GET", "l")));
        assertEquals(Commands.WRONGTYPE, err(run("HSET", "l", "f", "v")));
        assertEquals(Commands.WRONGTYPE, err(run("SADD", "l", "m")));
        assertEquals("list", run("TYPE", "l"));
    }

    @Test
    void listsPushPopRange() {
        assertEquals(3L, run("RPUSH", "l", "a", "b", "c"));
        assertEquals(4L, run("LPUSH", "l", "z"));
        assertEquals(List.of("z", "a", "b", "c"), run("LRANGE", "l", "0", "-1"));
        assertEquals(List.of("b", "c"), run("LRANGE", "l", "-2", "100"));
        assertEquals(List.of(), run("LRANGE", "l", "5", "10"));
        assertEquals("c", run("LINDEX", "l", "-1"));
        assertEquals("z", run("LPOP", "l"));
        assertEquals(List.of("c", "b"), run("RPOP", "l", "2"));
        assertEquals(1L, run("LLEN", "l"));
        run("LPOP", "l");
        assertEquals(0L, run("EXISTS", "l"), "an emptied list is deleted");
        assertNull(run("LPOP", "l"));
    }

    @Test
    void hashes() {
        assertEquals(2L, run("HSET", "h", "a", "1", "b", "2"));
        assertEquals(0L, run("HSET", "h", "a", "9"), "updating a field adds none");
        assertEquals("9", run("HGET", "h", "a"));
        assertEquals(12L, run("HINCRBY", "h", "a", "3"));
        assertEquals(2L, run("HLEN", "h"));
        assertEquals(1L, run("HEXISTS", "h", "b"));
        assertEquals(2L, run("HDEL", "h", "a", "b", "nope"));
        assertEquals(0L, run("EXISTS", "h"));
        assertEquals("ERR wrong number of arguments for 'hset' command", err(run("HSET", "h", "a", "1", "b")));
    }

    @Test
    void sets() {
        assertEquals(2L, run("SADD", "s", "x", "y", "x"));
        assertEquals(1L, run("SISMEMBER", "s", "x"));
        assertEquals(2L, run("SCARD", "s"));
        assertEquals(new HashSet<>(List.of("x", "y")), new HashSet<>((List<?>) run("SMEMBERS", "s")));
        assertEquals(2L, run("SREM", "s", "x", "y"));
        assertEquals("none", run("TYPE", "s"));
    }

    @Test
    void keysDelExistsRename() {
        run("MSET", "user:1", "a", "user:2", "b", "order:1", "c");
        assertEquals(new HashSet<>(List.of("user:1", "user:2")), new HashSet<>((List<?>) run("KEYS", "user:*")));
        assertEquals(java.util.Arrays.asList("a", null, "c"), run("MGET", "user:1", "nope", "order:1"));
        assertEquals(2L, run("EXISTS", "user:1", "user:1"), "EXISTS counts repeats, like Redis");
        run("PEXPIRE", "user:1", "5000");
        assertEquals("OK", run("RENAME", "user:1", "user:9"));
        assertEquals(5000L, run("PTTL", "user:9"), "RENAME keeps the TTL");
        assertEquals("ERR no such key", err(run("RENAME", "nope", "x")));
        assertEquals(2L, run("DEL", "user:9", "user:2", "nope"));
        assertEquals(1L, run("DBSIZE"));
    }

    @Test
    void keysSkipsExpiredKeysNotYetSwept() {
        run("SET", "a", "1", "PX", "10");
        run("SET", "b", "2");
        clock.addAndGet(20);
        assertEquals(List.of("b"), run("KEYS", "*"));
    }

    @Test
    void argumentErrorsAndUnknownCommands() {
        assertEquals("ERR wrong number of arguments for 'get' command", err(run("GET")));
        assertTrue(err(run("NOSUCH", "x")).startsWith("ERR unknown command 'NOSUCH'"));
        assertEquals("PONG", run("PING"));
        assertEquals("hi", run("PING", "hi"));
    }

    @Test
    void activeExpiryFreesKeysNobodyReads() {
        for (int i = 0; i < 1000; i++) run("SET", "tmp:" + i, "v", "PX", "100");
        for (int i = 0; i < 10; i++) run("SET", "keep:" + i, "v");
        clock.addAndGet(200);
        int deleted = 0;
        for (int round = 0; round < 50 && db.keysWithTtl() > 0; round++) deleted += db.activeExpireCycle(25);
        assertEquals(1000, deleted);
        assertEquals(10, db.size());
    }

    /** Decode one RESP reply (same shapes as TestClient). */
    static Object decode(ByteArrayInputStream in) {
        int type = in.read();
        String line = line(in);
        return switch (type) {
            case '+' -> line;
            case '-' -> new TestClient.Err(line);
            case ':' -> Long.parseLong(line);
            case '$' -> {
                int n = Integer.parseInt(line);
                if (n < 0) yield null;
                byte[] data = new byte[n];
                in.read(data, 0, n);
                String s = new String(data, ISO_8859_1);
                in.skip(2);
                yield s;
            }
            case '*' -> {
                int n = Integer.parseInt(line);
                if (n < 0) yield null;
                List<Object> items = new ArrayList<>();
                for (int i = 0; i < n; i++) items.add(decode(in));
                yield items;
            }
            default -> throw new IllegalStateException("bad reply type " + type);
        };
    }

    private static String line(ByteArrayInputStream in) {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) != '\r') sb.append((char) c);
        in.read();
        return sb.toString();
    }
}
