package io.github.pukarpuri17.redis;

import java.nio.file.Path;
import java.util.Locale;

/**
 * java -jar redis-clone.jar [--port 6379] [--bind 127.0.0.1] [--aof appendonly.aof] [--appendfsync everysec]
 */
public final class Main {
    private Main() { }

    public static void main(String[] args) throws Exception {
        int port = 6379;
        String host = "127.0.0.1";
        Path aof = null;
        Aof.Fsync fsync = Aof.Fsync.EVERYSEC;
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            String v = i + 1 < args.length ? args[i + 1] : null;
            switch (a) {
                case "--port" -> { port = Integer.parseInt(require(a, v)); i++; }
                case "--bind" -> { host = require(a, v); i++; }
                case "--aof" -> { aof = Path.of(require(a, v)); i++; }
                case "--appendfsync" -> { fsync = Aof.Fsync.valueOf(require(a, v).toUpperCase(Locale.ROOT)); i++; }
                case "--help", "-h" -> { usage(); return; }
                default -> { System.err.println("unknown option: " + a); usage(); System.exit(2); }
            }
        }
        Server server = new Server(new Server.Config(host, port, aof, fsync));
        Thread loop = new Thread(server, "event-loop");
        loop.start();
        server.awaitStarted();
        // Ctrl+C: stop the loop so the AOF is flushed and fsynced before exit
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop();
            try {
                loop.join(5000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));
        loop.join();
    }

    private static String require(String opt, String v) {
        if (v == null) throw new IllegalArgumentException(opt + " needs a value");
        return v;
    }

    private static void usage() {
        System.out.println("usage: java -jar redis-clone.jar [--port 6379] [--bind 127.0.0.1] "
                + "[--aof appendonly.aof] [--appendfsync always|everysec|no]");
    }
}
