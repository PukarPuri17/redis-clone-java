package io.github.pukarpuri17.redis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.function.LongSupplier;

/**
 * The keyspace. Keys and string values are ISO-8859-1 Strings (one char per byte), so any bytes round-trip.
 * Values are String, ArrayDeque&lt;String&gt; (list), HashMap&lt;String,String&gt; (hash) or HashSet&lt;String&gt; (set).
 *
 * Not thread-safe by design: the server runs every command on its single event-loop thread, so commands are
 * atomic without locks, the same model Redis uses.
 *
 * Expiry works like Redis: an expired key is deleted when it is next touched (lazy), and a cron samples random
 * keys that have a TTL and deletes the expired ones (active), so keys nobody reads still free their memory.
 */
final class Database {
    private final HashMap<String, Object> data = new HashMap<>();
    private final ExpireIndex expires = new ExpireIndex();
    private final LongSupplier clock;
    private final SplittableRandom random;

    Database(LongSupplier clockMillis, long seed) {
        this.clock = clockMillis;
        this.random = new SplittableRandom(seed);
    }

    long now() { return clock.getAsLong(); }

    /** The live value, or null if the key is missing or expired (and then deleted). */
    Object get(String key) {
        expireIfNeeded(key);
        return data.get(key);
    }

    /** Store a value. Keeps an existing TTL; callers that must clear it (SET) call {@link #persist}. */
    void put(String key, Object value) {
        data.put(key, value);
    }

    boolean remove(String key) {
        expires.remove(key);
        return data.remove(key) != null;
    }

    boolean exists(String key) { return get(key) != null; }

    int size() { return data.size(); }

    void clear() {
        data.clear();
        expires.clear();
    }

    Map<String, Object> entries() { return data; }

    /** Set an absolute expiry in ms. A time already past deletes the key now, as Redis does. */
    void expireAt(String key, long atMillis) {
        if (!data.containsKey(key)) return;
        if (atMillis <= now()) {
            remove(key);
        } else {
            expires.put(key, atMillis);
        }
    }

    boolean persist(String key) { return expires.remove(key); }

    /** Absolute expiry in ms, or -1 when the key has none. */
    long expiresAt(String key) {
        Long at = expires.get(key);
        return at == null ? -1 : at;
    }

    /** Remaining TTL in ms; -2 if the key does not exist, -1 if it has no TTL. */
    long ttlMillis(String key) {
        if (get(key) == null) return -2;
        Long at = expires.get(key);
        return at == null ? -1 : Math.max(0, at - now());
    }

    private void expireIfNeeded(String key) {
        Long at = expires.get(key);
        if (at != null && at <= now()) remove(key);
    }

    /**
     * Active expiry, the Redis algorithm: sample 20 random keys that have a TTL and delete the expired ones;
     * if more than a quarter were expired, the keyspace likely holds many more, so sample again, within a
     * time budget so a burst of expiring keys cannot stall the event loop.
     *
     * @return keys deleted
     */
    int activeExpireCycle(long budgetMillis) {
        int deleted = 0;
        long deadline = System.nanoTime() + budgetMillis * 1_000_000;
        while (expires.size() > 0) {
            int sample = Math.min(20, expires.size());
            int expiredInSample = 0;
            long now = now();
            for (int i = 0; i < sample && expires.size() > 0; i++) {
                String key = expires.randomKey(random);
                if (expires.get(key) <= now) {
                    remove(key);
                    expiredInSample++;
                }
            }
            deleted += expiredInSample;
            if (expiredInSample * 4 <= sample || System.nanoTime() > deadline) break;
        }
        return deleted;
    }

    int keysWithTtl() { return expires.size(); }

    /** Key to expiry time, plus an array of the same keys so a random one can be picked in O(1). */
    private static final class ExpireIndex {
        private final HashMap<String, Long> at = new HashMap<>();
        private final HashMap<String, Integer> slot = new HashMap<>();
        private final ArrayList<String> keys = new ArrayList<>();

        Long get(String key) { return at.get(key); }

        void put(String key, long when) {
            if (at.put(key, when) == null) {
                slot.put(key, keys.size());
                keys.add(key);
            }
        }

        boolean remove(String key) {
            if (at.remove(key) == null) return false;
            int i = slot.remove(key);
            String last = keys.remove(keys.size() - 1);
            if (i < keys.size()) {   // move the last key into the hole
                keys.set(i, last);
                slot.put(last, i);
            }
            return true;
        }

        String randomKey(SplittableRandom r) { return keys.get(r.nextInt(keys.size())); }

        int size() { return keys.size(); }

        void clear() {
            at.clear();
            slot.clear();
            keys.clear();
        }
    }
}
