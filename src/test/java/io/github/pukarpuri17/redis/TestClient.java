package io.github.pukarpuri17.redis;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

/** A minimal blocking RESP client for the tests. Errors come back as {@link Err}, nulls as null. */
final class TestClient implements Closeable {
    record Err(String message) { }

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;

    TestClient(int port) throws IOException {
        socket = new Socket("127.0.0.1", port);
        socket.setSoTimeout(10_000);
        socket.setTcpNoDelay(true);
        in = new BufferedInputStream(socket.getInputStream());
        out = socket.getOutputStream();
    }

    Object call(String... args) throws IOException {
        send(args);
        return read();
    }

    void send(String... args) throws IOException { out.write(encode(args)); }

    void sendRaw(byte[] bytes) throws IOException { out.write(bytes); }

    static byte[] encode(String... args) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        b.writeBytes(("*" + args.length + "\r\n").getBytes(ISO_8859_1));
        for (String a : args) {
            byte[] v = a.getBytes(ISO_8859_1);
            b.writeBytes(("$" + v.length + "\r\n").getBytes(ISO_8859_1));
            b.writeBytes(v);
            b.writeBytes("\r\n".getBytes(ISO_8859_1));
        }
        return b.toByteArray();
    }

    Object read() throws IOException {
        int type = in.read();
        if (type < 0) throw new EOFException("server closed the connection");
        String line = line();
        return switch (type) {
            case '+' -> line;
            case '-' -> new Err(line);
            case ':' -> Long.parseLong(line);
            case '$' -> {
                int n = Integer.parseInt(line);
                if (n < 0) yield null;
                byte[] data = in.readNBytes(n);
                in.readNBytes(2);
                yield new String(data, ISO_8859_1);
            }
            case '*' -> {
                int n = Integer.parseInt(line);
                if (n < 0) yield null;
                List<Object> items = new ArrayList<>(n);
                for (int i = 0; i < n; i++) items.add(read());
                yield items;
            }
            default -> throw new IOException("bad reply type " + (char) type);
        };
    }

    /** True once the server has closed this connection. */
    boolean closedByServer() throws IOException {
        return in.read() == -1;
    }

    private String line() throws IOException {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) != '\r') {
            if (c < 0) throw new EOFException();
            sb.append((char) c);
        }
        in.read();
        return sb.toString();
    }

    @Override
    public void close() throws IOException { socket.close(); }
}
