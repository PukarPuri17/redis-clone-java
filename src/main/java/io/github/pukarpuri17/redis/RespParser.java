package io.github.pukarpuri17.redis;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Incremental parser for client commands in RESP2: arrays of bulk strings ("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"),
 * plus inline commands ("PING\r\n") as typed in telnet.
 *
 * Bytes arrive in arbitrary chunks: one TCP read can hold half a command or a hundred pipelined ones.
 * {@link #next()} returns a command only once all of its bytes are buffered and never consumes a partial one,
 * so the caller just feeds what it read and drains commands until next() returns null.
 */
final class RespParser {
    static final int MAX_BULK = 64 * 1024 * 1024;    // one argument
    static final int MAX_ARGS = 1024 * 1024;         // arguments in one command
    static final int MAX_INLINE = 64 * 1024;         // an inline command line

    private byte[] buf = new byte[16 * 1024];
    private int start;   // first unconsumed byte
    private int end;     // one past the last buffered byte
    private long consumed;

    static final class ProtocolException extends RuntimeException {
        ProtocolException(String message) { super(message); }
    }

    void feed(ByteBuffer src) {
        int n = src.remaining();
        ensureSpace(n);
        src.get(buf, end, n);
        end += n;
    }

    void feed(byte[] src, int off, int len) {
        ensureSpace(len);
        System.arraycopy(src, off, buf, end, len);
        end += len;
    }

    /** Bytes consumed by complete commands so far (the AOF loader uses it to find a torn tail). */
    long consumed() { return consumed; }

    boolean hasBufferedBytes() { return end > start; }

    /** The next complete command, or null when more bytes are needed. Throws on malformed input. */
    List<byte[]> next() {
        while (start < end) {
            List<byte[]> cmd = buf[start] == '*' ? multibulk() : inline();
            if (cmd == null) return null;
            if (!cmd.isEmpty()) return cmd;   // empty inline line or "*0": skip, like Redis
        }
        return null;
    }

    private List<byte[]> multibulk() {
        int p = start;
        int lineEnd = findCrlf(p + 1);
        if (lineEnd < 0) return waitForLine(p, 32, "multibulk length");
        long n = parseLength(p + 1, lineEnd, "multibulk length");
        if (n > MAX_ARGS) throw new ProtocolException("invalid multibulk length");
        p = lineEnd + 2;
        List<byte[]> args = new ArrayList<>((int) Math.max(n, 0));
        for (long i = 0; i < n; i++) {
            if (p >= end) return null;
            if (buf[p] != '$') throw new ProtocolException("expected '$', got '" + (char) buf[p] + "'");
            int le = findCrlf(p + 1);
            if (le < 0) return waitForLine(p, 32, "bulk length");
            long len = parseLength(p + 1, le, "bulk length");
            if (len < 0 || len > MAX_BULK) throw new ProtocolException("invalid bulk length");
            int dataStart = le + 2;
            long dataEnd = dataStart + len;
            if (dataEnd + 2 > end) {
                reserve(dataEnd + 2 - start);
                return null;
            }
            if (buf[(int) dataEnd] != '\r' || buf[(int) dataEnd + 1] != '\n') {
                throw new ProtocolException("bulk string not terminated by CRLF");
            }
            args.add(Arrays.copyOfRange(buf, dataStart, (int) dataEnd));
            p = (int) dataEnd + 2;
        }
        advance(p);
        return args;
    }

    private List<byte[]> inline() {
        int nl = -1;
        for (int i = start; i < end; i++) {
            if (buf[i] == '\n') { nl = i; break; }
        }
        if (nl < 0) return waitForLine(start, MAX_INLINE, "inline command");
        int lineEnd = (nl > start && buf[nl - 1] == '\r') ? nl - 1 : nl;
        List<byte[]> args = new ArrayList<>();
        int i = start;
        while (i < lineEnd) {
            while (i < lineEnd && (buf[i] == ' ' || buf[i] == '\t')) i++;
            int s = i;
            while (i < lineEnd && buf[i] != ' ' && buf[i] != '\t') i++;
            if (i > s) args.add(Arrays.copyOfRange(buf, s, i));
        }
        advance(nl + 1);
        return args;
    }

    /** A line with no terminator yet: wait for it, unless it is already longer than any valid line could be. */
    private List<byte[]> waitForLine(int lineStart, int limit, String what) {
        if (end - lineStart > limit) throw new ProtocolException("too big " + what);
        return null;
    }

    private long parseLength(int from, int to, String what) {
        boolean negative = from < to && buf[from] == '-';
        int i = negative ? from + 1 : from;
        if (i == to) throw new ProtocolException("invalid " + what);
        long v = 0;
        for (; i < to; i++) {
            byte b = buf[i];
            if (b < '0' || b > '9') throw new ProtocolException("invalid " + what);
            v = v * 10 + (b - '0');
            if (v > Integer.MAX_VALUE) throw new ProtocolException("invalid " + what);
        }
        return negative ? -v : v;
    }

    private int findCrlf(int from) {
        for (int i = from; i + 1 < end; i++) {
            if (buf[i] == '\r' && buf[i + 1] == '\n') return i;
        }
        return -1;
    }

    private void advance(int p) {
        consumed += p - start;
        start = p;
        if (start == end) start = end = 0;
    }

    /** A large bulk is still arriving: make room for all of it at once instead of doubling on every read. */
    private void reserve(long bytesFromStart) {
        if (bytesFromStart <= buf.length - start) return;
        byte[] bigger = new byte[(int) Math.max(bytesFromStart, buf.length)];
        System.arraycopy(buf, start, bigger, 0, end - start);
        end -= start;
        start = 0;
        buf = bigger;
    }

    private void ensureSpace(int n) {
        if (end + n <= buf.length) return;
        int live = end - start;
        if (live + n <= buf.length) {
            System.arraycopy(buf, start, buf, 0, live);
        } else {
            byte[] bigger = new byte[Math.max(buf.length * 2, live + n)];
            System.arraycopy(buf, start, bigger, 0, live);
            buf = bigger;
        }
        start = 0;
        end = live;
    }
}
