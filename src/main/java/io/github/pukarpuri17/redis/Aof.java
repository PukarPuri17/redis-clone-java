package io.github.pukarpuri17.redis;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.TRUNCATE_EXISTING;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Append-only file persistence, the Redis AOF model: every write command is appended in RESP form, and on
 * startup the file is replayed to rebuild the keyspace.
 *
 * Durability is a trade-off set by the fsync policy:
 *   always   - fsync before the reply leaves; a crash loses nothing acknowledged, at the cost of throughput
 *   everysec - fsync once a second; a crash loses at most about one second of writes (the Redis default)
 *   no       - leave flushing to the OS
 */
final class Aof implements Closeable {
    enum Fsync { ALWAYS, EVERYSEC, NO }

    private final Path path;
    private final Fsync policy;
    private final RespWriter pending = new RespWriter();
    private FileChannel channel;
    private long size;

    Aof(Path path, Fsync policy) throws IOException {
        this.path = path;
        this.policy = policy;
        this.channel = FileChannel.open(path, CREATE, WRITE, APPEND);
        this.size = channel.size();
    }

    Fsync policy() { return policy; }

    long size() { return size; }

    Path path() { return path; }

    /** Buffer a write; it reaches the file on the next {@link #flush()}. */
    void append(List<byte[]> command) { pending.command(command); }

    /** Write buffered commands to the file; under ALWAYS also fsync. Called before replies are sent. */
    void flush() throws IOException {
        if (pending.isEmpty()) return;
        ByteBuffer b = pending.unsent();
        int n = b.remaining();
        while (b.hasRemaining()) channel.write(b);
        pending.consumed(n);
        size += n;
        if (policy == Fsync.ALWAYS) channel.force(false);
    }

    void fsync() throws IOException { channel.force(false); }

    record LoadResult(long commands, long truncatedBytes) { }

    /**
     * Replay the file into db. A crash in the middle of a write leaves a torn last command: like Redis with
     * aof-load-truncated, that tail is cut off and everything before it is kept. A malformed command in the
     * middle of the file is an error, since silently skipping it would load a wrong dataset.
     */
    static LoadResult load(Path path, Database db, Commands commands) throws IOException {
        if (!Files.exists(path)) return new LoadResult(0, 0);
        RespParser parser = new RespParser();
        RespWriter sink = new RespWriter();
        long loaded = 0;
        try (FileChannel in = FileChannel.open(path, READ)) {
            ByteBuffer chunk = ByteBuffer.allocate(64 * 1024);
            while (in.read(chunk) > 0) {
                chunk.flip();
                parser.feed(chunk);
                chunk.clear();
                for (List<byte[]> cmd; (cmd = parser.next()) != null; ) {
                    commands.execute(db, cmd, sink, Commands.NO_HOOKS, c -> { });
                    if (sink.size() > 0 && sink.toByteArray()[0] == '-') {
                        throw new IOException("AOF command " + (loaded + 1) + " failed on replay: "
                                + new String(sink.toByteArray(), ISO_8859_1).trim());
                    }
                    sink.consumed(sink.size());
                    loaded++;
                }
            }
        } catch (RespParser.ProtocolException e) {
            throw new IOException("AOF is corrupt after " + loaded + " commands: " + e.getMessage(), e);
        }
        long good = parser.consumed();
        long fileSize = Files.size(path);
        if (good < fileSize) {
            try (FileChannel out = FileChannel.open(path, WRITE)) {
                out.truncate(good);
                out.force(true);
            }
        }
        return new LoadResult(loaded, fileSize - good);
    }

    /**
     * Compact the file: write the smallest command set that rebuilds the current keyspace to a temp file, fsync
     * it, then atomically replace the old file. Real Redis forks a child to do this in the background; the JVM
     * cannot fork, so this runs on the event loop and blocks clients while it writes (the README measures it).
     */
    void rewrite(Database db) throws IOException {
        flush();
        Path tmp = path.resolveSibling(path.getFileName() + ".rewrite.tmp");
        long written = 0;
        long now = db.now();
        try (FileChannel out = FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING)) {
            RespWriter w = new RespWriter();
            for (Map.Entry<String, Object> e : db.entries().entrySet()) {
                String key = e.getKey();
                long at = db.expiresAt(key);
                if (at != -1 && at <= now) continue;
                snapshot(w, key, e.getValue());
                if (at != -1) w.command(cmd("PEXPIREAT", key, Long.toString(at)));
                if (w.size() > 1 << 20) written += drain(w, out);
            }
            written += drain(w, out);
            out.force(true);
        }
        channel.close();
        Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        channel = FileChannel.open(path, CREATE, WRITE, APPEND);
        size = written;
    }

    @SuppressWarnings("unchecked")
    private static void snapshot(RespWriter w, String key, Object v) {
        if (v instanceof String s) {
            w.command(cmd("SET", key, s));
        } else if (v instanceof ArrayDeque<?> l) {
            batched(w, "RPUSH", key, new ArrayList<>((ArrayDeque<String>) l));
        } else if (v instanceof HashMap<?, ?> h) {
            List<String> flat = new ArrayList<>();
            for (Map.Entry<String, String> f : ((HashMap<String, String>) h).entrySet()) {
                flat.add(f.getKey());
                flat.add(f.getValue());
            }
            batched(w, "HSET", key, flat);
        } else if (v instanceof HashSet<?> s) {
            batched(w, "SADD", key, new ArrayList<>((HashSet<String>) s));
        }
    }

    /** One command per 128 items keeps a huge collection from becoming one giant command. */
    private static void batched(RespWriter w, String name, String key, List<String> items) {
        int step = name.equals("HSET") ? 256 : 128;   // HSET items come in field/value pairs
        for (int i = 0; i < items.size(); i += step) {
            List<String> part = items.subList(i, Math.min(items.size(), i + step));
            List<byte[]> c = new ArrayList<>(part.size() + 2);
            c.add(name.getBytes(ISO_8859_1));
            c.add(key.getBytes(ISO_8859_1));
            for (String s : part) c.add(s.getBytes(ISO_8859_1));
            w.command(c);
        }
    }

    private static List<byte[]> cmd(String... parts) {
        List<byte[]> c = new ArrayList<>(parts.length);
        for (String p : parts) c.add(p.getBytes(ISO_8859_1));
        return c;
    }

    private static long drain(RespWriter w, FileChannel out) throws IOException {
        ByteBuffer b = w.unsent();
        int n = b.remaining();
        while (b.hasRemaining()) out.write(b);
        w.consumed(n);
        return n;
    }

    @Override
    public void close() throws IOException {
        try {
            flush();
            channel.force(false);
        } finally {
            channel.close();
        }
    }
}
