package silt;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;

public final class SiltTest {
    interface Body {
        void run(Path dir) throws Exception;
    }

    private static int passed, failed;

    public static void main(String[] args) throws Exception {
        test("matches a TreeMap through random puts, deletes, flushes, compactions and reopens", SiltTest::randomized);
        test("a torn write at the end of the log loses only that write", SiltTest::tornWrite);
        test("a corrupt record stops replay there, everything before it survives", SiltTest::corruptMiddle);
        test("deletes shadow older tables and disappear after compaction", SiltTest::deletes);
        test("scan respects bounds and limit across memtable and tables", SiltTest::scanBounds);
        test("a flipped byte in a table block is caught by its checksum", SiltTest::blockChecksum);
        test("bloom filter false positives stay under 2% at 10 bits per key", SiltTest::bloom);
        test("varints round trip", SiltTest::varints);
        test("speaks enough RESP for redis clients, pipelining included", SiltTest::server);
        System.out.printf("%n%d passed, %d failed%n", passed, failed);
        if (failed > 0) System.exit(1);
    }

    private static void test(String name, Body body) throws IOException {
        Path dir = Files.createTempDirectory("silt-test");
        try {
            body.run(dir);
            passed++;
            System.out.println("ok    " + name);
        } catch (Throwable t) {
            failed++;
            System.out.println("FAIL  " + name);
            t.printStackTrace(System.out);
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static void check(boolean ok, String msg) {
        if (!ok) throw new AssertionError(msg);
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    private static final Silt.Options SMALL = new Silt.Options(8 << 10, 3, false);

    static void randomized(Path dir) throws Exception {
        Random rnd = new Random(7);
        TreeMap<String, String> model = new TreeMap<>();
        Silt db = Silt.open(dir, SMALL);
        for (int op = 0; op < 30_000; op++) {
            String k = "k" + rnd.nextInt(3000);
            int r = rnd.nextInt(10);
            if (r < 6) {
                String v = "v" + op + "x".repeat(rnd.nextInt(40));
                db.put(b(k), b(v));
                model.put(k, v);
            } else if (r < 8) {
                db.delete(b(k));
                model.remove(k);
            } else {
                check(java.util.Objects.equals(s(db.get(b(k))), model.get(k)), "get " + k + " at op " + op);
            }
            if (op % 4000 == 3999) {
                db.close();
                db = Silt.open(dir, SMALL);
            }
        }
        check(db.stats.flushes.sum() > 5, "expected several flushes, got " + db.stats.flushes.sum());
        for (Map.Entry<String, String> e : model.entrySet()) check(e.getValue().equals(s(db.get(b(e.getKey())))), "final " + e.getKey());

        List<String> scanned = new ArrayList<>();
        for (Entry e : db.scan(Bytes.EMPTY, null, Integer.MAX_VALUE)) scanned.add(s(e.key()));
        check(scanned.equals(new ArrayList<>(model.keySet())), "full scan doesn't match the model");

        db.compact();
        check(db.tableCount() <= 1, "compaction should leave one table");
        for (Map.Entry<String, String> e : model.entrySet()) check(e.getValue().equals(s(db.get(b(e.getKey())))), "after compact " + e.getKey());
        db.close();
    }

    private static Path wal(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().startsWith("wal-")).findFirst().orElseThrow();
        }
    }

    static void tornWrite(Path dir) throws Exception {
        Silt db = Silt.open(dir);
        for (int i = 0; i < 500; i++) db.put(b("key" + i), b("value" + i));
        db.close();

        // header says 100 bytes follow, only 20 do: what a crash halfway through append leaves behind
        try (FileChannel ch = FileChannel.open(wal(dir), StandardOpenOption.APPEND)) {
            ByteBuffer junk = ByteBuffer.allocate(28).putInt(100).putInt(12345);
            ch.write(junk.position(0));
        }

        db = Silt.open(dir);
        for (int i = 0; i < 500; i++) check(("value" + i).equals(s(db.get(b("key" + i)))), "lost key" + i);
        db.put(b("after"), b("crash"));
        db.close();
        db = Silt.open(dir);
        check("crash".equals(s(db.get(b("after")))), "write after recovery lost");
        db.close();
    }

    static void corruptMiddle(Path dir) throws Exception {
        Silt db = Silt.open(dir);
        for (int i = 0; i < 100; i++) db.put(b(String.format("k%03d", i)), b("v"));
        db.close();

        Path log = wal(dir);
        long recordSize = Files.size(log) / 100;
        try (FileChannel ch = FileChannel.open(log, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[] {(byte) 0xEE}), recordSize * 60 + 12);
        }

        db = Silt.open(dir);
        for (int i = 0; i < 60; i++) check(db.get(b(String.format("k%03d", i))) != null, "record " + i + " should survive");
        check(db.get(b("k060")) == null, "the corrupt record must not come back");
        db.close();
    }

    static void deletes(Path dir) throws Exception {
        Silt db = Silt.open(dir, new Silt.Options(1 << 20, 100, false));
        db.put(b("a"), b("1"));
        db.put(b("b"), b("2"));
        db.flush();
        db.delete(b("a"));
        db.flush();
        check(db.tableCount() == 2, "two tables expected");
        check(db.get(b("a")) == null, "delete in the newer table must hide the older value");
        check("2".equals(s(db.get(b("b")))), "b untouched");

        db.compact();
        check(db.tableCount() == 1, "one table after compaction");
        check(db.scan(Bytes.EMPTY, null, 10).size() == 1, "only b is left");
        db.close();
        db = Silt.open(dir);
        check(db.get(b("a")) == null && "2".equals(s(db.get(b("b")))), "state after reopen");
        db.close();
    }

    static void scanBounds(Path dir) throws Exception {
        Silt db = Silt.open(dir, new Silt.Options(1 << 20, 100, false));
        for (int i = 0; i < 50; i += 2) db.put(b(String.format("k%02d", i)), b("old"));
        db.flush();
        for (int i = 1; i < 50; i += 2) db.put(b(String.format("k%02d", i)), b("new"));
        db.put(b("k10"), b("newer"));

        List<Entry> got = db.scan(b("k05"), b("k12"), 100);
        List<String> keys = new ArrayList<>();
        for (Entry e : got) keys.add(s(e.key()));
        check(keys.equals(List.of("k05", "k06", "k07", "k08", "k09", "k10", "k11")), "range: " + keys);
        check("newer".equals(s(got.get(5).value())), "newest value wins in a scan");
        check(db.scan(Bytes.EMPTY, null, 3).size() == 3, "limit");
        check(db.scan(b("z"), null, 10).isEmpty(), "past the end");
        db.close();
    }

    static void blockChecksum(Path dir) throws Exception {
        Silt db = Silt.open(dir);
        for (int i = 0; i < 2000; i++) db.put(b(String.format("key%05d", i)), b("value" + i));
        db.flush();
        db.close();

        Path sst;
        try (Stream<Path> files = Files.list(dir)) {
            sst = files.filter(p -> p.toString().endsWith(".sst")).findFirst().orElseThrow();
        }
        try (FileChannel ch = FileChannel.open(sst, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[] {'#'}), 100);
        }

        db = Silt.open(dir);
        try {
            db.get(b("key00000"));
            throw new AssertionError("expected a checksum error");
        } catch (IOException e) {
            check(e.getMessage().contains("checksum"), "wrong error: " + e.getMessage());
        } finally {
            db.close();
        }
    }

    static void bloom(Path dir) {
        Bloom f = new Bloom(10_000, 10);
        for (int i = 0; i < 10_000; i++) f.add(b("in" + i));
        for (int i = 0; i < 10_000; i++) check(f.mightContain(b("in" + i)), "false negative");
        int fp = 0;
        for (int i = 0; i < 100_000; i++) if (f.mightContain(b("out" + i))) fp++;
        check(fp < 2000, "false positive rate " + fp / 1000.0 + "%");
    }

    static void varints(Path dir) {
        ByteBuffer buf = ByteBuffer.allocate(64);
        int[] vals = {0, 1, 127, 128, 300, 16383, 16384, Integer.MAX_VALUE};
        for (int v : vals) Bytes.putVarint(buf, v);
        buf.flip();
        for (int v : vals) check(Bytes.getVarint(buf) == v, "varint " + v);
        check(Bytes.varintSize(127) == 1 && Bytes.varintSize(128) == 2, "varint size");
        check(Bytes.prefixEnd(new byte[] {'a', (byte) 0xFF})[0] == 'b', "prefix end");
    }

    private static String cmd(String... parts) {
        StringBuilder sb = new StringBuilder("*" + parts.length + "\r\n");
        for (String p : parts) sb.append('$').append(p.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(p).append("\r\n");
        return sb.toString();
    }

    private static String readReply(InputStream in, int bytes) throws IOException {
        return new String(in.readNBytes(bytes), StandardCharsets.UTF_8);
    }

    static void server(Path dir) throws Exception {
        Silt db = Silt.open(dir);
        ServerSocket ss = new ServerSocket(0);
        Thread t = Thread.ofVirtual().start(() -> Server.serve(db, ss));
        try (Socket s = new Socket("127.0.0.1", ss.getLocalPort())) {
            OutputStream out = s.getOutputStream();
            InputStream in = s.getInputStream();

            out.write(b(cmd("SET", "name", "silt") + cmd("GET", "name") + cmd("GET", "nope")));
            check(readReply(in, 5 + 10 + 5).equals("+OK\r\n$4\r\nsilt\r\n$-1\r\n"), "set/get");

            StringBuilder many = new StringBuilder();
            for (int i = 0; i < 200; i++) many.append(cmd("SET", "k" + i, "v" + i));
            out.write(b(many.toString()));
            check(readReply(in, 200 * 5).equals("+OK\r\n".repeat(200)), "pipelined sets");

            out.write(b(cmd("DEL", "k1", "k2", "missing") + "PING\r\n"));
            check(readReply(in, 4 + 7).equals(":2\r\n+PONG\r\n"), "del + inline ping");

            out.write(b(cmd("SCAN", "0", "MATCH", "k19*", "COUNT", "100")));
            String scan = readReply(in, 60);
            check(scan.startsWith("*2\r\n$1\r\n0\r\n*11\r\n$3\r\nk19\r\n"), "scan reply: " + scan);
        } finally {
            ss.close();
            t.join();
            db.close();
        }
    }
}
