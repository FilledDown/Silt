package silt;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

public final class Bench {
    public static void main(String[] args) throws Exception {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 500_000;
        Path dir = Files.createTempDirectory("silt-bench");
        Random rnd = new Random(42);
        byte[][] keys = new byte[n][];
        for (int i = 0; i < n; i++) keys[i] = String.format("user:%010d", rnd.nextInt(Integer.MAX_VALUE)).getBytes(StandardCharsets.UTF_8);
        byte[] value = new byte[100];
        rnd.nextBytes(value);

        try (Silt db = Silt.open(dir)) {
            long t = System.nanoTime();
            for (byte[] k : keys) db.put(k, value);
            report("sequential puts", n, t);

            t = System.nanoTime();
            for (int i = 0; i < n; i++) db.get(keys[rnd.nextInt(n)]);
            report("random gets", n, t);

            t = System.nanoTime();
            for (int i = 0; i < n; i++) db.get(("missing:" + i).getBytes(StandardCharsets.UTF_8));
            report("gets for missing keys", n, t);

            int threads = 8;
            AtomicLong done = new AtomicLong();
            t = System.nanoTime();
            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                for (int w = 0; w < threads; w++) {
                    int seed = w;
                    pool.submit(() -> {
                        Random r = new Random(seed);
                        for (int i = 0; i < n / threads; i++) {
                            try {
                                db.get(keys[r.nextInt(n)]);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                            done.incrementAndGet();
                        }
                    });
                }
            }
            report("random gets, " + threads + " threads", done.get(), t);

            t = System.nanoTime();
            int seen = db.scan(Bytes.EMPTY, null, Integer.MAX_VALUE).size();
            report("full scan", seen, t);

            System.out.println();
            System.out.print(db.info().replace("\r", ""));
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static void report(String what, long ops, long start) {
        double secs = (System.nanoTime() - start) / 1e9;
        System.out.printf("%-28s %,10d ops  %7.2f s  %,12.0f ops/s%n", what, ops, secs, ops / secs);
    }
}
