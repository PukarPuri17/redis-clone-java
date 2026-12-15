package io.github.pukarpuri17.redis;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

/** A growable byte buffer of RESP2 replies (or, for the AOF, encoded commands). */
final class RespWriter {
    private static final byte[] CRLF = {'\r', '\n'};
    private static final byte[] NULL_BULK = "$-1\r\n".getBytes(ISO_8859_1);
    private static final byte[] NULL_ARRAY = "*-1\r\n".getBytes(ISO_8859_1);
    private static final byte[] OK = "+OK\r\n".getBytes(ISO_8859_1);

    private byte[] buf = new byte[4096];
    private int len;
    private int readPos;   // bytes already sent to the socket

    void ok() { put(OK); }

    void simple(String s) { put((byte) '+'); ascii(s); put(CRLF); }

    void error(String s) { put((byte) '-'); ascii(s); put(CRLF); }

    void integer(long n) { put((byte) ':'); ascii(Long.toString(n)); put(CRLF); }

    /** Values are stored as ISO-8859-1 strings (one char per byte), so this is binary-safe. */
    void bulk(String s) {
        if (s == null) { put(NULL_BULK); return; }
        bulk(s.getBytes(ISO_8859_1));
    }

    void bulk(byte[] b) {
        put((byte) '$');
        ascii(Integer.toString(b.length));
        put(CRLF);
        put(b);
        put(CRLF);
    }

    void nullBulk() { put(NULL_BULK); }

    void nullArray() { put(NULL_ARRAY); }

    void array(int n) { put((byte) '*'); ascii(Integer.toString(n)); put(CRLF); }

    /** A command as a client would send it: the AOF format. */
    void command(List<byte[]> args) {
        array(args.size());
        for (byte[] a : args) bulk(a);
    }

    int size() { return len - readPos; }

    boolean isEmpty() { return len == readPos; }

    /** The unsent bytes, for a socket or file write; follow with {@link #consumed(int)}. */
    ByteBuffer unsent() { return ByteBuffer.wrap(buf, readPos, len - readPos); }

    void consumed(int n) {
        readPos += n;
        if (readPos == len) {
            readPos = len = 0;
            if (buf.length > 1 << 20) buf = new byte[4096];   // drop a buffer a huge reply grew
        }
    }

    byte[] toByteArray() { return Arrays.copyOfRange(buf, readPos, len); }

    private void ascii(String s) {
        ensure(s.length());
        for (int i = 0; i < s.length(); i++) buf[len++] = (byte) s.charAt(i);
    }

    private void put(byte b) {
        ensure(1);
        buf[len++] = b;
    }

    private void put(byte[] b) {
        ensure(b.length);
        System.arraycopy(b, 0, buf, len, b.length);
        len += b.length;
    }

    private void ensure(int n) {
        if (len + n <= buf.length) return;
        buf = Arrays.copyOf(buf, Math.max(buf.length * 2, len + n));
    }
}
