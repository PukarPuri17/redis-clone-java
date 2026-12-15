package io.github.pukarpuri17.redis;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

/**
 * The command table and every command's implementation.
 *
 * A handler either finishes or throws {@link CommandError} before changing any data, so a failed command never
 * leaves a half-applied write. Write commands record what to append to the AOF through {@link Ctx#propagate};
 * relative expiry (SET EX, EXPIRE) is rewritten to an absolute PEXPIREAT so replaying the file later does not
 * restart the countdown.
 */
final class Commands {

    /** What a command may ask of the server beyond the keyspace. */
    interface ServerHooks {
        void shutdown();
        String rewriteAof();
        String info();
        boolean aofEnabled();
    }

    static final ServerHooks NO_HOOKS = new ServerHooks() {
        public void shutdown() { }
        public String rewriteAof() { return "AOF is disabled"; }
        public String info() { return ""; }
        public boolean aofEnabled() { return false; }
    };

    static final class CommandError extends RuntimeException {
        CommandError(String message) { super(message, null, false, false); }
    }

    static final String WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value";
    static final String NOT_INTEGER = "ERR value is not an integer or out of range";
    static final String SYNTAX = "ERR syntax error";

    @FunctionalInterface
    interface Handler { void run(Ctx c); }

    /** arity as in Redis: positive = exact argument count (name included), negative = at least that many. */
    record Spec(String name, int arity, boolean write, Handler handler) { }

    static final class Ctx {
        final Database db;
        final List<byte[]> args;
        final RespWriter out;
        final ServerHooks hooks;
        final List<List<byte[]>> propagated = new ArrayList<>(1);
        boolean closeAfterReply;

        Ctx(Database db, List<byte[]> args, RespWriter out, ServerHooks hooks) {
            this.db = db;
            this.args = args;
            this.out = out;
            this.hooks = hooks;
        }

        String arg(int i) { return new String(args.get(i), ISO_8859_1); }

        int argc() { return args.size(); }

        void propagate() { propagated.add(args); }

        void propagate(String... parts) {
            List<byte[]> cmd = new ArrayList<>(parts.length);
            for (String p : parts) cmd.add(p.getBytes(ISO_8859_1));
            propagated.add(cmd);
        }
    }

    private final Map<String, Spec> table = new HashMap<>();

    Commands() {
        // connection and server
        add("ping", -1, false, Commands::ping);
        add("echo", 2, false, c -> c.out.bulk(c.args.get(1)));
        add("quit", 1, false, c -> { c.out.ok(); c.closeAfterReply = true; });
        add("select", 2, false, c -> {
            if (!c.arg(1).equals("0")) throw new CommandError("ERR DB index is out of range");
            c.out.ok();
        });
        add("command", -1, false, c -> c.out.array(0));   // clients probe COMMAND DOCS; an empty answer is valid
        add("client", -2, false, c -> c.out.ok());       // CLIENT SETNAME / SETINFO from client libraries
        add("config", -2, false, Commands::config);
        add("info", -1, false, c -> c.out.bulk(c.hooks.info()));
        add("time", 1, false, c -> {
            long micros = System.currentTimeMillis() * 1000;
            c.out.array(2);
            c.out.bulk(Long.toString(micros / 1_000_000));
            c.out.bulk(Long.toString(micros % 1_000_000));
        });
        add("dbsize", 1, false, c -> c.out.integer(c.db.size()));
        add("flushall", -1, true, Commands::flush);
        add("flushdb", -1, true, Commands::flush);
        add("bgrewriteaof", 1, false, c -> c.out.simple(c.hooks.rewriteAof()));
        add("shutdown", -1, false, c -> { c.hooks.shutdown(); c.out.ok(); c.closeAfterReply = true; });

        // keys
        add("del", -2, true, Commands::del);
        add("unlink", -2, true, Commands::del);
        add("exists", -2, false, c -> {
            int n = 0;
            for (int i = 1; i < c.argc(); i++) if (c.db.exists(c.arg(i))) n++;
            c.out.integer(n);
        });
        add("type", 2, false, c -> c.out.simple(typeName(c.db.get(c.arg(1)))));
        add("keys", 2, false, Commands::keys);
        add("rename", 3, true, Commands::rename);
        add("expire", 3, true, c -> expire(c, 1000, false));
        add("pexpire", 3, true, c -> expire(c, 1, false));
        add("expireat", 3, true, c -> expire(c, 1000, true));
        add("pexpireat", 3, true, c -> expire(c, 1, true));
        add("ttl", 2, false, c -> {
            long ms = c.db.ttlMillis(c.arg(1));
            c.out.integer(ms < 0 ? ms : (ms + 500) / 1000);
        });
        add("pttl", 2, false, c -> c.out.integer(c.db.ttlMillis(c.arg(1))));
        add("persist", 2, true, c -> {
            boolean had = c.db.exists(c.arg(1)) && c.db.persist(c.arg(1));
            if (had) c.propagate();
            c.out.integer(had ? 1 : 0);
        });

        // strings
        add("set", -3, true, Commands::set);
        add("setnx", 3, true, c -> {
            String k = c.arg(1);
            if (c.db.exists(k)) { c.out.integer(0); return; }
            c.db.put(k, c.arg(2));
            c.propagate("SET", k, c.arg(2));
            c.out.integer(1);
        });
        add("get", 2, false, c -> c.out.bulk(string(c.db, c.arg(1))));
        add("getdel", 2, true, c -> {
            String v = string(c.db, c.arg(1));
            if (v != null) { c.db.remove(c.arg(1)); c.propagate("DEL", c.arg(1)); }
            c.out.bulk(v);
        });
        add("mset", -3, true, c -> {
            if (c.argc() % 2 == 0) throw new CommandError("ERR wrong number of arguments for 'mset' command");
            for (int i = 1; i < c.argc(); i += 2) {
                c.db.put(c.arg(i), c.arg(i + 1));
                c.db.persist(c.arg(i));
            }
            c.propagate();
            c.out.ok();
        });
        add("mget", -2, false, c -> {
            c.out.array(c.argc() - 1);
            for (int i = 1; i < c.argc(); i++) {
                Object v = c.db.get(c.arg(i));
                c.out.bulk(v instanceof String s ? s : null);
            }
        });
        add("append", 3, true, c -> {
            String k = c.arg(1);
            String old = string(c.db, k);
            String v = old == null ? c.arg(2) : old + c.arg(2);
            c.db.put(k, v);
            c.propagate();
            c.out.integer(v.length());
        });
        add("strlen", 2, false, c -> {
            String v = string(c.db, c.arg(1));
            c.out.integer(v == null ? 0 : v.length());
        });
        add("incr", 2, true, c -> incrBy(c, 1));
        add("decr", 2, true, c -> incrBy(c, -1));
        add("incrby", 3, true, c -> incrBy(c, parseLong(c.arg(2))));
        add("decrby", 3, true, c -> {
            long by = parseLong(c.arg(2));
            if (by == Long.MIN_VALUE) throw new CommandError("ERR decrement would overflow");
            incrBy(c, -by);
        });

        // lists
        add("lpush", -3, true, c -> push(c, true));
        add("rpush", -3, true, c -> push(c, false));
        add("lpop", -2, true, c -> pop(c, true));
        add("rpop", -2, true, c -> pop(c, false));
        add("llen", 2, false, c -> {
            ArrayDeque<String> l = list(c.db, c.arg(1), false);
            c.out.integer(l == null ? 0 : l.size());
        });
        add("lrange", 4, false, Commands::lrange);
        add("lindex", 3, false, c -> {
            ArrayDeque<String> l = list(c.db, c.arg(1), false);
            long i = parseLong(c.arg(2));
            if (l == null) { c.out.nullBulk(); return; }
            if (i < 0) i += l.size();
            if (i < 0 || i >= l.size()) { c.out.nullBulk(); return; }
            Iterator<String> it = l.iterator();
            for (long k = 0; k < i; k++) it.next();
            c.out.bulk(it.next());
        });

        // hashes
        add("hset", -4, true, c -> {
            if (c.argc() % 2 != 0) throw new CommandError("ERR wrong number of arguments for 'hset' command");
            HashMap<String, String> h = hash(c.db, c.arg(1), true);
            int added = 0;
            for (int i = 2; i < c.argc(); i += 2) if (h.put(c.arg(i), c.arg(i + 1)) == null) added++;
            c.propagate();
            c.out.integer(added);
        });
        add("hget", 3, false, c -> {
            HashMap<String, String> h = hash(c.db, c.arg(1), false);
            c.out.bulk(h == null ? null : h.get(c.arg(2)));
        });
        add("hdel", -3, true, c -> {
            HashMap<String, String> h = hash(c.db, c.arg(1), false);
            int removed = 0;
            if (h != null) {
                for (int i = 2; i < c.argc(); i++) if (h.remove(c.arg(i)) != null) removed++;
                if (h.isEmpty()) c.db.remove(c.arg(1));
            }
            if (removed > 0) c.propagate();
            c.out.integer(removed);
        });
        add("hgetall", 2, false, c -> {
            HashMap<String, String> h = hash(c.db, c.arg(1), false);
            if (h == null) { c.out.array(0); return; }
            c.out.array(h.size() * 2);
            for (Map.Entry<String, String> e : h.entrySet()) {
                c.out.bulk(e.getKey());
                c.out.bulk(e.getValue());
            }
        });
        add("hlen", 2, false, c -> {
            HashMap<String, String> h = hash(c.db, c.arg(1), false);
            c.out.integer(h == null ? 0 : h.size());
        });
        add("hexists", 3, false, c -> {
            HashMap<String, String> h = hash(c.db, c.arg(1), false);
            c.out.integer(h != null && h.containsKey(c.arg(2)) ? 1 : 0);
        });
        add("hincrby", 4, true, c -> {
            long by = parseLong(c.arg(3));
            HashMap<String, String> h = hash(c.db, c.arg(1), false);
            String old = h == null ? null : h.get(c.arg(2));
            long cur = old == null ? 0 : parseLong(old, "ERR hash value is not an integer");
            long next;
            try {
                next = Math.addExact(cur, by);
            } catch (ArithmeticException e) {
                throw new CommandError("ERR increment or decrement would overflow");
            }
            hash(c.db, c.arg(1), true).put(c.arg(2), Long.toString(next));
            c.propagate();
            c.out.integer(next);
        });

        // sets
        add("sadd", -3, true, c -> {
            HashSet<String> s = set(c.db, c.arg(1), true);
            int added = 0;
            for (int i = 2; i < c.argc(); i++) if (s.add(c.arg(i))) added++;
            if (added > 0) c.propagate();
            c.out.integer(added);
        });
        add("srem", -3, true, c -> {
            HashSet<String> s = set(c.db, c.arg(1), false);
            int removed = 0;
            if (s != null) {
                for (int i = 2; i < c.argc(); i++) if (s.remove(c.arg(i))) removed++;
                if (s.isEmpty()) c.db.remove(c.arg(1));
            }
            if (removed > 0) c.propagate();
            c.out.integer(removed);
        });
        add("smembers", 2, false, c -> {
            HashSet<String> s = set(c.db, c.arg(1), false);
            if (s == null) { c.out.array(0); return; }
            c.out.array(s.size());
            for (String m : s) c.out.bulk(m);
        });
        add("sismember", 3, false, c -> {
            HashSet<String> s = set(c.db, c.arg(1), false);
            c.out.integer(s != null && s.contains(c.arg(2)) ? 1 : 0);
        });
        add("scard", 2, false, c -> {
            HashSet<String> s = set(c.db, c.arg(1), false);
            c.out.integer(s == null ? 0 : s.size());
        });
    }

    private void add(String name, int arity, boolean write, Handler h) {
        table.put(name, new Spec(name, arity, write, h));
    }

    Spec lookup(byte[] name) {
        return table.get(new String(name, ISO_8859_1).toLowerCase(Locale.ROOT));
    }

    /**
     * Run one command. Replies go to out; on success, writes the command made are handed to aof.
     * @return the context, so the caller can see closeAfterReply
     */
    Ctx execute(Database db, List<byte[]> args, RespWriter out, ServerHooks hooks, Consumer<List<byte[]>> aof) {
        Ctx c = new Ctx(db, args, out, hooks);
        Spec spec = lookup(args.get(0));
        if (spec == null) {
            out.error("ERR unknown command '" + c.arg(0) + "', with args beginning with: " + describeArgs(c));
            return c;
        }
        int n = args.size();
        if ((spec.arity() > 0 && n != spec.arity()) || (spec.arity() < 0 && n < -spec.arity())) {
            out.error("ERR wrong number of arguments for '" + spec.name() + "' command");
            return c;
        }
        try {
            spec.handler().run(c);
        } catch (CommandError e) {
            out.error(e.getMessage());
            return c;
        }
        for (List<byte[]> p : c.propagated) aof.accept(p);
        return c;
    }

    boolean isWrite(byte[] name) {
        Spec s = lookup(name);
        return s != null && s.write();
    }

    private static String describeArgs(Ctx c) {
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i < Math.min(c.argc(), 4); i++) sb.append('\'').append(c.arg(i)).append("' ");
        return sb.toString();
    }

    // ---- connection and server

    private static void ping(Ctx c) {
        if (c.argc() > 2) throw new CommandError("ERR wrong number of arguments for 'ping' command");
        if (c.argc() == 2) c.out.bulk(c.args.get(1));
        else c.out.simple("PONG");
    }

    private static void config(Ctx c) {
        String sub = c.arg(1).toLowerCase(Locale.ROOT);
        if (!sub.equals("get") || c.argc() != 3) throw new CommandError("ERR only CONFIG GET <pattern> is supported");
        Map<String, String> known = Map.of("save", "", "appendonly", c.hooks.aofEnabled() ? "yes" : "no",
                "databases", "1");
        List<String> hits = new ArrayList<>();
        for (Map.Entry<String, String> e : known.entrySet()) {
            if (Glob.matches(c.arg(2).toLowerCase(Locale.ROOT), e.getKey())) {
                hits.add(e.getKey());
                hits.add(e.getValue());
            }
        }
        c.out.array(hits.size());
        for (String h : hits) c.out.bulk(h);
    }

    private static void flush(Ctx c) {
        if (c.argc() > 2) throw new CommandError(SYNTAX);
        c.db.clear();
        c.propagate("FLUSHALL");
        c.out.ok();
    }

    // ---- keys

    private static void del(Ctx c) {
        int n = 0;
        for (int i = 1; i < c.argc(); i++) {
            String k = c.arg(i);
            if (c.db.exists(k) && c.db.remove(k)) n++;
        }
        if (n > 0) c.propagate();
        c.out.integer(n);
    }

    private static void keys(Ctx c) {
        String pattern = c.arg(1);
        long now = c.db.now();
        List<String> hits = new ArrayList<>();
        for (String k : c.db.entries().keySet()) {
            long at = c.db.expiresAt(k);
            if (at != -1 && at <= now) continue;   // expired but not swept yet
            if (Glob.matches(pattern, k)) hits.add(k);
        }
        c.out.array(hits.size());
        for (String k : hits) c.out.bulk(k);
    }

    private static void rename(Ctx c) {
        String from = c.arg(1), to = c.arg(2);
        Object v = c.db.get(from);
        if (v == null) throw new CommandError("ERR no such key");
        long at = c.db.expiresAt(from);
        c.db.remove(from);
        c.db.remove(to);
        c.db.put(to, v);
        if (at != -1) c.db.expireAt(to, at);
        c.propagate();
        c.out.ok();
    }

    private static void expire(Ctx c, long unitMillis, boolean absolute) {
        String k = c.arg(1);
        long t = parseLong(c.arg(2));
        long at;
        try {
            at = absolute ? Math.multiplyExact(t, unitMillis)
                          : Math.addExact(c.db.now(), Math.multiplyExact(t, unitMillis));
        } catch (ArithmeticException e) {
            throw new CommandError("ERR invalid expire time in '" + c.arg(0).toLowerCase(Locale.ROOT) + "' command");
        }
        if (!c.db.exists(k)) { c.out.integer(0); return; }
        c.db.expireAt(k, at);
        if (c.db.exists(k)) c.propagate("PEXPIREAT", k, Long.toString(at));
        else c.propagate("DEL", k);
        c.out.integer(1);
    }

    // ---- strings

    private static void set(Ctx c) {
        String k = c.arg(1), v = c.arg(2);
        boolean nx = false, xx = false, get = false, keepTtl = false;
        long at = -1;
        for (int i = 3; i < c.argc(); i++) {
            String opt = c.arg(i).toUpperCase(Locale.ROOT);
            boolean hasNext = i + 1 < c.argc();
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "GET" -> get = true;
                case "KEEPTTL" -> keepTtl = true;
                case "EX", "PX", "EXAT", "PXAT" -> {
                    if (!hasNext || at != -1) throw new CommandError(SYNTAX);
                    long t = parseLong(c.arg(++i));
                    if (t <= 0) throw new CommandError("ERR invalid expire time in 'set' command");
                    try {
                        at = switch (opt) {
                            case "EX" -> Math.addExact(c.db.now(), Math.multiplyExact(t, 1000));
                            case "PX" -> Math.addExact(c.db.now(), t);
                            case "EXAT" -> Math.multiplyExact(t, 1000);
                            default -> t;
                        };
                    } catch (ArithmeticException e) {
                        throw new CommandError("ERR invalid expire time in 'set' command");
                    }
                }
                default -> throw new CommandError(SYNTAX);
            }
        }
        if ((nx && xx) || (keepTtl && at != -1)) throw new CommandError(SYNTAX);
        Object old = c.db.get(k);
        if (get && old != null && !(old instanceof String)) throw new CommandError(WRONGTYPE);
        boolean apply = !(nx && old != null) && !(xx && old == null);
        if (apply) {
            c.db.put(k, v);
            if (!keepTtl) c.db.persist(k);
            if (at != -1) c.db.expireAt(k, at);
            if (keepTtl) c.propagate("SET", k, v, "KEEPTTL");
            else c.propagate("SET", k, v);
            if (at != -1) {
                if (c.db.exists(k)) c.propagate("PEXPIREAT", k, Long.toString(at));
                else c.propagate("DEL", k);
            }
        }
        if (get) c.out.bulk((String) old);
        else if (apply) c.out.ok();
        else c.out.nullBulk();
    }

    private static void incrBy(Ctx c, long by) {
        String k = c.arg(1);
        String old = string(c.db, k);
        long cur = old == null ? 0 : parseLong(old);
        long next;
        try {
            next = Math.addExact(cur, by);
        } catch (ArithmeticException e) {
            throw new CommandError("ERR increment or decrement would overflow");
        }
        c.db.put(k, Long.toString(next));
        c.propagate();
        c.out.integer(next);
    }

    // ---- lists

    private static void push(Ctx c, boolean left) {
        ArrayDeque<String> l = list(c.db, c.arg(1), true);
        for (int i = 2; i < c.argc(); i++) {
            if (left) l.addFirst(c.arg(i));
            else l.addLast(c.arg(i));
        }
        c.propagate();
        c.out.integer(l.size());
    }

    private static void pop(Ctx c, boolean left) {
        if (c.argc() > 3) throw new CommandError(SYNTAX);
        long count = -1;
        if (c.argc() == 3) {
            count = parseLong(c.arg(2));
            if (count < 0) throw new CommandError("ERR value is out of range, must be positive");
        }
        ArrayDeque<String> l = list(c.db, c.arg(1), false);
        if (l == null) {
            if (count == -1) c.out.nullBulk();
            else c.out.nullArray();
            return;
        }
        int n = (int) Math.min(count == -1 ? 1 : count, l.size());
        List<String> popped = new ArrayList<>(n);
        for (int i = 0; i < n; i++) popped.add(left ? l.pollFirst() : l.pollLast());
        if (l.isEmpty()) c.db.remove(c.arg(1));
        if (n > 0) c.propagate();
        if (count == -1) {
            c.out.bulk(popped.get(0));
        } else {
            c.out.array(popped.size());
            for (String s : popped) c.out.bulk(s);
        }
    }

    private static void lrange(Ctx c) {
        ArrayDeque<String> l = list(c.db, c.arg(1), false);
        long start = parseLong(c.arg(2)), stop = parseLong(c.arg(3));
        if (l == null) { c.out.array(0); return; }
        int size = l.size();
        if (start < 0) start = Math.max(0, start + size);
        if (stop < 0) stop += size;
        if (stop >= size) stop = size - 1;
        if (start > stop || start >= size) { c.out.array(0); return; }
        c.out.array((int) (stop - start + 1));
        Iterator<String> it = l.iterator();
        for (long i = 0; i <= stop; i++) {
            String s = it.next();
            if (i >= start) c.out.bulk(s);
        }
    }

    // ---- typed access

    static String string(Database db, String key) {
        Object v = db.get(key);
        if (v == null) return null;
        if (v instanceof String s) return s;
        throw new CommandError(WRONGTYPE);
    }

    @SuppressWarnings("unchecked")
    static ArrayDeque<String> list(Database db, String key, boolean create) {
        Object v = db.get(key);
        if (v == null) {
            if (!create) return null;
            ArrayDeque<String> l = new ArrayDeque<>();
            db.put(key, l);
            return l;
        }
        if (v instanceof ArrayDeque<?> l) return (ArrayDeque<String>) l;
        throw new CommandError(WRONGTYPE);
    }

    @SuppressWarnings("unchecked")
    static HashMap<String, String> hash(Database db, String key, boolean create) {
        Object v = db.get(key);
        if (v == null) {
            if (!create) return null;
            HashMap<String, String> h = new HashMap<>();
            db.put(key, h);
            return h;
        }
        if (v instanceof HashMap<?, ?> h) return (HashMap<String, String>) h;
        throw new CommandError(WRONGTYPE);
    }

    @SuppressWarnings("unchecked")
    static HashSet<String> set(Database db, String key, boolean create) {
        Object v = db.get(key);
        if (v == null) {
            if (!create) return null;
            HashSet<String> s = new HashSet<>();
            db.put(key, s);
            return s;
        }
        if (v instanceof HashSet<?> s) return (HashSet<String>) s;
        throw new CommandError(WRONGTYPE);
    }

    static String typeName(Object v) {
        if (v == null) return "none";
        if (v instanceof String) return "string";
        if (v instanceof ArrayDeque) return "list";
        if (v instanceof HashMap) return "hash";
        return "set";
    }

    static long parseLong(String s) { return parseLong(s, NOT_INTEGER); }

    /** Strict like Redis: no sign '+', no spaces, no leading zeros. */
    static long parseLong(String s, String error) {
        int n = s.length();
        if (n == 0 || n > 20 || s.charAt(0) == '+') throw new CommandError(error);
        if (n > 1 && (s.charAt(0) == '0' || (s.charAt(0) == '-' && s.charAt(1) == '0'))) throw new CommandError(error);
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new CommandError(error);
        }
    }
}
