package silt;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// speaks enough of the redis protocol (RESP2) that redis-cli and most redis client libraries work
public final class Server {
    private static final byte[] CRLF = {'\r', '\n'};

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 6380;
        Path dir = Path.of(args.length > 1 ? args[1] : "data");
        Silt db = Silt.open(dir);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                db.close();
            } catch (IOException ignored) {
            }
        }));
        try (ServerSocket ss = new ServerSocket(port)) {
            System.out.println("silt on :" + ss.getLocalPort() + ", data in " + dir.toAbsolutePath());
            serve(db, ss);
        }
    }

    static void serve(Silt db, ServerSocket ss) {
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            while (!ss.isClosed()) {
                Socket s;
                try {
                    s = ss.accept();
                } catch (IOException e) {
                    break;
                }
                pool.submit(() -> handle(db, s));
            }
        }
    }

    private static void handle(Silt db, Socket s) {
        try (s; InputStream in = new BufferedInputStream(s.getInputStream());
             OutputStream out = new BufferedOutputStream(s.getOutputStream())) {
            while (true) {
                List<byte[]> cmd;
                try {
                    cmd = read(in);
                } catch (IOException e) {
                    error(out, "protocol error: " + e.getMessage());
                    out.flush();
                    return;
                }
                if (cmd == null) return;
                if (cmd.isEmpty()) continue;
                boolean keepGoing = run(db, cmd, out);
                // only flush once the client stops sending, so pipelined commands share one write
                if (in.available() == 0 || !keepGoing) out.flush();
                if (!keepGoing) return;
            }
        } catch (IOException ignored) {
        }
    }

    static List<byte[]> read(InputStream in) throws IOException {
        int first = in.read();
        if (first < 0) return null;
        if (first != '*') {
            String line = (char) first + line(in);
            List<byte[]> parts = new ArrayList<>();
            for (String p : line.trim().split("\\s+")) {
                if (!p.isEmpty()) parts.add(p.getBytes(StandardCharsets.UTF_8));
            }
            return parts;
        }
        int n = Integer.parseInt(line(in));
        if (n < 0 || n > 1 << 20) throw new IOException("bad array length");
        List<byte[]> parts = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            if (in.read() != '$') throw new IOException("expected bulk string");
            int len = Integer.parseInt(line(in));
            if (len < 0 || len > 512 << 20) throw new IOException("bad bulk length");
            byte[] b = in.readNBytes(len);
            if (b.length != len) throw new IOException("connection closed mid-command");
            in.read();
            in.read();
            parts.add(b);
        }
        return parts;
    }

    private static String line(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) != '\n') {
            if (c < 0) throw new IOException("connection closed mid-line");
            if (c != '\r') sb.append((char) c);
        }
        return sb.toString();
    }

    private static boolean run(Silt db, List<byte[]> cmd, OutputStream out) throws IOException {
        String name = new String(cmd.get(0), StandardCharsets.UTF_8).toUpperCase(Locale.ROOT);
        int argc = cmd.size() - 1;
        try {
            switch (name) {
                case "PING" -> {
                    if (argc == 0) simple(out, "PONG");
                    else bulk(out, cmd.get(1));
                }
                case "ECHO" -> {
                    if (argc != 1) arity(out, name);
                    else bulk(out, cmd.get(1));
                }
                case "SET" -> {
                    if (argc != 2) {
                        error(out, argc > 2 ? "SET options aren't supported" : "wrong number of arguments for 'set'");
                    } else {
                        db.put(cmd.get(1), cmd.get(2));
                        simple(out, "OK");
                    }
                }
                case "GET" -> {
                    if (argc != 1) arity(out, name);
                    else bulk(out, db.get(cmd.get(1)));
                }
                case "MGET" -> {
                    out.write(("*" + argc + "\r\n").getBytes(StandardCharsets.US_ASCII));
                    for (int i = 1; i <= argc; i++) bulk(out, db.get(cmd.get(i)));
                }
                case "DEL", "EXISTS" -> {
                    long n = 0;
                    for (int i = 1; i <= argc; i++) {
                        if (db.get(cmd.get(i)) != null) {
                            n++;
                            if (name.equals("DEL")) db.delete(cmd.get(i));
                        }
                    }
                    integer(out, n);
                }
                case "SCAN" -> scan(db, cmd, out);
                case "INFO" -> bulk(out, db.info().getBytes(StandardCharsets.UTF_8));
                case "COMMAND" -> out.write("*0\r\n".getBytes(StandardCharsets.US_ASCII));
                case "QUIT" -> {
                    simple(out, "OK");
                    return false;
                }
                default -> error(out, "unknown command '" + name.toLowerCase(Locale.ROOT) + "'");
            }
        } catch (IllegalArgumentException e) {
            error(out, e.getMessage());
        }
        return true;
    }

    // the cursor is the hex of the next key to read, "0" at both ends. clients treat it as opaque
    private static void scan(Silt db, List<byte[]> cmd, OutputStream out) throws IOException {
        if (cmd.size() < 2) {
            arity(out, "SCAN");
            return;
        }
        String cursor = new String(cmd.get(1), StandardCharsets.UTF_8);
        byte[] prefix = Bytes.EMPTY;
        int count = 10;
        for (int i = 2; i + 1 < cmd.size(); i += 2) {
            String opt = new String(cmd.get(i), StandardCharsets.UTF_8).toUpperCase(Locale.ROOT);
            String val = new String(cmd.get(i + 1), StandardCharsets.UTF_8);
            if (opt.equals("COUNT")) {
                count = Math.max(1, Integer.parseInt(val));
            } else if (opt.equals("MATCH")) {
                if (val.indexOf('*') != val.length() - 1 || val.contains("?") || val.contains("[")) {
                    error(out, "MATCH only supports a prefix followed by *");
                    return;
                }
                prefix = val.substring(0, val.length() - 1).getBytes(StandardCharsets.UTF_8);
            }
        }

        byte[] from = cursor.equals("0") ? prefix : Bytes.unhex(cursor);
        List<Entry> page = db.scan(from, prefix.length > 0 ? Bytes.prefixEnd(prefix) : null, count + 1);
        String next = "0";
        if (page.size() > count) {
            next = Bytes.hex(page.get(count).key());
            page = page.subList(0, count);
        }
        out.write("*2\r\n".getBytes(StandardCharsets.US_ASCII));
        bulk(out, next.getBytes(StandardCharsets.US_ASCII));
        out.write(("*" + page.size() + "\r\n").getBytes(StandardCharsets.US_ASCII));
        for (Entry e : page) bulk(out, e.key());
    }

    private static void simple(OutputStream out, String s) throws IOException {
        out.write(('+' + s + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void error(OutputStream out, String s) throws IOException {
        out.write(("-ERR " + s + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void arity(OutputStream out, String name) throws IOException {
        error(out, "wrong number of arguments for '" + name.toLowerCase(Locale.ROOT) + "'");
    }

    private static void integer(OutputStream out, long n) throws IOException {
        out.write((":" + n + "\r\n").getBytes(StandardCharsets.US_ASCII));
    }

    private static void bulk(OutputStream out, byte[] b) throws IOException {
        if (b == null) {
            out.write("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
            return;
        }
        out.write(("$" + b.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        out.write(b);
        out.write(CRLF);
    }
}
