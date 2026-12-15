package io.github.pukarpuri17.redis;

import org.junit.jupiter.api.Test;

import java.util.List;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RespParserTest {

    private static byte[] b(String s) { return s.getBytes(ISO_8859_1); }

    private static List<String> strings(List<byte[]> cmd) {
        return cmd.stream().map(x -> new String(x, ISO_8859_1)).toList();
    }

    @Test
    void parsesAWholeCommand() {
        RespParser p = new RespParser();
        byte[] in = b("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");
        p.feed(in, 0, in.length);
        assertEquals(List.of("GET", "key"), strings(p.next()));
        assertNull(p.next());
        assertEquals(in.length, p.consumed());
    }

    @Test
    void waitsForBytesFedOneAtATime() {
        RespParser p = new RespParser();
        byte[] in = b("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n");
        for (int i = 0; i < in.length - 1; i++) {
            p.feed(in, i, 1);
            assertNull(p.next(), "a partial command must not be returned (byte " + i + ")");
        }
        p.feed(in, in.length - 1, 1);
        assertEquals(List.of("SET", "k", "hello"), strings(p.next()));
    }

    @Test
    void splitsPipelinedCommands() {
        RespParser p = new RespParser();
        byte[] in = b("*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\nPING\r\n");
        p.feed(in, 0, in.length);
        assertEquals(List.of("PING"), strings(p.next()));
        assertEquals(List.of("ECHO", "hi"), strings(p.next()));
        assertEquals(List.of("PING"), strings(p.next()));
        assertNull(p.next());
        assertFalse(p.hasBufferedBytes());
    }

    @Test
    void parsesInlineCommandsWithExtraSpaces() {
        RespParser p = new RespParser();
        byte[] in = b("  SET   k  v \r\n\r\nGET k\n");
        p.feed(in, 0, in.length);
        assertEquals(List.of("SET", "k", "v"), strings(p.next()));
        assertEquals(List.of("GET", "k"), strings(p.next()), "blank lines are skipped");
    }

    @Test
    void bulkStringsAreBinarySafe() {
        RespParser p = new RespParser();
        byte[] value = {0, '\r', '\n', (byte) 0xff, '*', '$'};
        byte[] head = b("*2\r\n$3\r\nSET\r\n$6\r\n");
        byte[] in = new byte[head.length + value.length + 2];
        System.arraycopy(head, 0, in, 0, head.length);
        System.arraycopy(value, 0, in, head.length, value.length);
        in[in.length - 2] = '\r';
        in[in.length - 1] = '\n';
        p.feed(in, 0, in.length);
        assertArrayEquals(value, p.next().get(1));
    }

    @Test
    void largeBulkArrivingInPiecesIsAssembled() {
        RespParser p = new RespParser();
        byte[] value = new byte[3 * 1024 * 1024];
        for (int i = 0; i < value.length; i++) value[i] = (byte) ('a' + i % 26);
        byte[] head = b("*2\r\n$3\r\nSET\r\n$" + value.length + "\r\n");
        p.feed(head, 0, head.length);
        for (int off = 0; off < value.length; off += 50_000) {
            p.feed(value, off, Math.min(50_000, value.length - off));
            assertNull(p.next());
        }
        p.feed(b("\r\n"), 0, 2);
        assertArrayEquals(value, p.next().get(1));
    }

    @Test
    void rejectsMalformedInput() {
        assertThrows(RespParser.ProtocolException.class, () -> parse("*1\r\n+PING\r\n"));
        assertThrows(RespParser.ProtocolException.class, () -> parse("*x\r\n"));
        assertThrows(RespParser.ProtocolException.class, () -> parse("*1\r\n$4\r\nPINGXX"));
        assertThrows(RespParser.ProtocolException.class, () -> parse("*1\r\n$999999999999\r\n"));
        assertThrows(RespParser.ProtocolException.class, () -> parse("*1\r\n$" + (RespParser.MAX_BULK + 1) + "\r\n"));
    }

    @Test
    void rejectsAHeaderThatNeverEnds() {
        RespParser p = new RespParser();
        byte[] junk = b("*" + "1".repeat(100));
        p.feed(junk, 0, junk.length);
        assertThrows(RespParser.ProtocolException.class, p::next);
    }

    private static void parse(String s) {
        RespParser p = new RespParser();
        byte[] in = b(s);
        p.feed(in, 0, in.length);
        p.next();
    }
}
