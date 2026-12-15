package io.github.pukarpuri17.redis;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Logger;

/**
 * A single-threaded event loop on java.nio, the same shape as Redis: one thread multiplexes every client with a
 * Selector, reads whatever bytes are ready, runs each complete command to the end, and queues the reply.
 *
 * Why one thread: every command runs alone, so INCR, LPUSH or a multi-key MSET is atomic with no locks and no
 * contention. The cost is that one slow command (KEYS * on a big keyspace) delays everyone, as in Redis.
 *
 * Each loop iteration: (1) accept and read, running commands into per-client reply buffers; (2) write the
 * iteration's AOF records, fsyncing under "always"; (3) only then send replies, so a client is never told OK
 * for a write the AOF has not received; (4) cron: active expiry every 100 ms, AOF fsync every second.
 */
final class Server implements Runnable {
    private static final Logger LOG = Logger.getLogger(Server.class.getName());
    private static final int READ_CHUNK = 64 * 1024;
    private static final long CRON_MS = 100;
    static final int MAX_REPLY_BUFFER = 256 * 1024 * 1024;   // a client that stops reading is cut off here

    private final Config config;
    private final Database db = new Database(System::currentTimeMillis, System.nanoTime());
    private final Commands commands = new Commands();
    private final ByteBuffer readBuf = ByteBuffer.allocateDirect(READ_CHUNK);
    private final List<Client> pendingWrites = new ArrayList<>();
    private final CountDownLatch started = new CountDownLatch(1);
    private final Hooks hooks = new Hooks();

    private Selector selector;
    private ServerSocketChannel listener;
    private Aof aof;
    private volatile boolean running = true;
    private volatile int boundPort;
    private volatile Throwable startupError;
    private boolean aofBroken;
    private long lastFsync = System.currentTimeMillis();
    private long lastCron = System.currentTimeMillis();
    private long totalCommands;
    private long totalConnections;
    private final long startedAt = System.currentTimeMillis();

    record Config(String host, int port, Path aofPath, Aof.Fsync fsync) { }

    Server(Config config) { this.config = config; }

    /** One connected client: its parser, its pending replies, and whether to close once they are sent. */
    private static final class Client {
        final SocketChannel channel;
        final RespParser parser = new RespParser();
        final RespWriter out = new RespWriter();
        boolean closeAfterWrite;
        boolean queued;

        Client(SocketChannel channel) { this.channel = channel; }
    }

    @Override
    public void run() {
        try {
            open();
        } catch (Throwable t) {
            startupError = t;
            started.countDown();
            return;
        }
        started.countDown();
        try {
            loop();
        } catch (IOException e) {
            LOG.severe("event loop stopped: " + e);
        } finally {
            closeAll();
        }
    }

    /** Block until the server is listening (or failed to start). Returns the bound port. */
    int awaitStarted() throws Exception {
        started.await();
        if (startupError != null) throw new IllegalStateException("server failed to start", startupError);
        return boundPort;
    }

    void stop() {
        running = false;
        Selector s = selector;
        if (s != null) s.wakeup();
    }

    private void open() throws IOException {
        if (config.aofPath() != null) {
            long t0 = System.nanoTime();
            Aof.LoadResult r = Aof.load(config.aofPath(), db, commands);
            if (r.truncatedBytes() > 0) {
                LOG.warning("AOF ended in a torn command; dropped its last " + r.truncatedBytes() + " bytes");
            }
            LOG.info(String.format("loaded %d commands from %s in %d ms (%d keys)", r.commands(), config.aofPath(),
                    (System.nanoTime() - t0) / 1_000_000, db.size()));
            aof = new Aof(config.aofPath(), config.fsync());
        }
        selector = Selector.open();
        listener = ServerSocketChannel.open();
        listener.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        listener.bind(new InetSocketAddress(config.host(), config.port()), 511);
        listener.configureBlocking(false);
        listener.register(selector, SelectionKey.OP_ACCEPT);
        boundPort = ((InetSocketAddress) listener.getLocalAddress()).getPort();
        LOG.info("listening on " + config.host() + ":" + boundPort);
    }

    private void loop() throws IOException {
        while (running) {
            long wait = Math.max(1, CRON_MS - (System.currentTimeMillis() - lastCron));
            selector.select(wait);
            Iterator<SelectionKey> it = selector.selectedKeys().iterator();
            while (it.hasNext()) {
                SelectionKey key = it.next();
                it.remove();
                if (!key.isValid()) continue;
                if (key.isAcceptable()) accept();
                else {
                    Client c = (Client) key.attachment();
                    if (key.isReadable()) read(key, c);
                    // not write() here: replies made this iteration must wait for the AOF flush below
                    if (key.isValid() && key.isWritable()) queue(c);
                }
            }
            flushAof();
            sendReplies();
            cron();
        }
    }

    private void accept() throws IOException {
        SocketChannel ch;
        while ((ch = listener.accept()) != null) {
            ch.configureBlocking(false);
            ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
            ch.register(selector, SelectionKey.OP_READ, new Client(ch));
            totalConnections++;
        }
    }

    private void read(SelectionKey key, Client c) {
        int n;
        try {
            readBuf.clear();
            n = c.channel.read(readBuf);
        } catch (IOException e) {
            close(key, c);
            return;
        }
        if (n < 0) {
            close(key, c);
            return;
        }
        readBuf.flip();
        c.parser.feed(readBuf);
        try {
            for (List<byte[]> cmd; !c.closeAfterWrite && (cmd = c.parser.next()) != null; ) {
                dispatch(c, cmd);
            }
        } catch (RespParser.ProtocolException e) {
            c.out.error("ERR Protocol error: " + e.getMessage());
            c.closeAfterWrite = true;
        }
        if (c.out.size() > MAX_REPLY_BUFFER) {
            LOG.warning("closing a client whose unread replies passed " + MAX_REPLY_BUFFER + " bytes");
            close(key, c);
            return;
        }
        queue(c);
    }

    private void dispatch(Client c, List<byte[]> cmd) {
        totalCommands++;
        if (aofBroken && commands.isWrite(cmd.get(0))) {
            c.out.error("MISCONF Errors writing to the AOF file; writes are disabled until the server restarts");
            return;
        }
        Commands.Ctx ctx = commands.execute(db, cmd, c.out, hooks, aof == null ? x -> { } : aof::append);
        if (ctx.closeAfterReply) c.closeAfterWrite = true;
    }

    private void flushAof() {
        if (aof == null || aofBroken) return;
        try {
            aof.flush();
        } catch (IOException e) {
            // stop acknowledging writes we cannot persist, as Redis does
            aofBroken = true;
            LOG.severe("AOF write failed, refusing writes from now on: " + e);
        }
    }

    private void queue(Client c) {
        if (!c.queued && (!c.out.isEmpty() || c.closeAfterWrite)) {
            c.queued = true;
            pendingWrites.add(c);
        }
    }

    /** Try to send each pending reply now; whatever the socket will not take waits for OP_WRITE. */
    private void sendReplies() {
        for (Client c : pendingWrites) {
            c.queued = false;
            SelectionKey key = c.channel.keyFor(selector);
            if (key == null || !key.isValid()) continue;
            write(key, c);
        }
        pendingWrites.clear();
    }

    private void write(SelectionKey key, Client c) {
        try {
            while (!c.out.isEmpty()) {
                ByteBuffer b = c.out.unsent();
                int n = c.channel.write(b);
                if (n == 0) break;
                c.out.consumed(n);
            }
        } catch (IOException e) {
            close(key, c);
            return;
        }
        if (c.out.isEmpty()) {
            if (c.closeAfterWrite) {
                close(key, c);
                return;
            }
            key.interestOps(SelectionKey.OP_READ);
        } else {
            key.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
        }
    }

    private void cron() {
        long now = System.currentTimeMillis();
        if (now - lastCron < CRON_MS) return;
        lastCron = now;
        db.activeExpireCycle(25);
        if (aof != null && !aofBroken && aof.policy() == Aof.Fsync.EVERYSEC && now - lastFsync >= 1000) {
            lastFsync = now;
            try {
                aof.fsync();
            } catch (IOException e) {
                aofBroken = true;
                LOG.severe("AOF fsync failed, refusing writes from now on: " + e);
            }
        }
    }

    private void close(SelectionKey key, Client c) {
        key.cancel();
        try {
            c.channel.close();
        } catch (IOException ignored) {
            // already gone
        }
    }

    private void closeAll() {
        try {
            if (aof != null) aof.close();
        } catch (IOException e) {
            LOG.severe("AOF close failed: " + e);
        }
        try {
            if (selector != null) {
                for (SelectionKey k : selector.keys()) k.channel().close();
                selector.close();
            }
        } catch (IOException ignored) {
            // shutting down
        }
    }

    private final class Hooks implements Commands.ServerHooks {
        @Override public void shutdown() { stop(); }

        @Override public boolean aofEnabled() { return aof != null; }

        @Override public String rewriteAof() {
            if (aof == null) throw new Commands.CommandError("ERR AOF is disabled; start with --aof");
            long t0 = System.nanoTime();
            try {
                aof.rewrite(db);
            } catch (IOException e) {
                throw new Commands.CommandError("ERR AOF rewrite failed: " + e.getMessage());
            }
            return "AOF rewritten in " + (System.nanoTime() - t0) / 1_000_000 + " ms";
        }

        @Override public String info() {
            Runtime rt = Runtime.getRuntime();
            return "# Server\r\n"
                    + "redis_version:7.0.0\r\n"
                    + "server_name:redis-clone-java\r\n"
                    + "tcp_port:" + boundPort + "\r\n"
                    + "uptime_in_seconds:" + (System.currentTimeMillis() - startedAt) / 1000 + "\r\n"
                    + "\r\n# Clients\r\n"
                    + "connected_clients:" + Math.max(0, selector.keys().size() - 1) + "\r\n"
                    + "\r\n# Memory\r\n"
                    + "used_memory:" + (rt.totalMemory() - rt.freeMemory()) + "\r\n"
                    + "\r\n# Persistence\r\n"
                    + "aof_enabled:" + (aof != null ? 1 : 0) + "\r\n"
                    + "aof_current_size:" + (aof != null ? aof.size() : 0) + "\r\n"
                    + "aof_last_write_status:" + (aofBroken ? "err" : "ok") + "\r\n"
                    + "\r\n# Stats\r\n"
                    + "total_connections_received:" + totalConnections + "\r\n"
                    + "total_commands_processed:" + totalCommands + "\r\n"
                    + "\r\n# Keyspace\r\n"
                    + (db.size() > 0 ? "db0:keys=" + db.size() + ",expires=" + db.keysWithTtl() + "\r\n" : "");
        }
    }
}
