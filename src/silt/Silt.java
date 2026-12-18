package silt;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;

public final class Silt implements Closeable {
    public record Options(long memtableBytes, int compactAt, boolean sync, long cacheBytes) {
        public static final Options DEFAULT = new Options(4 << 20, 4, false, 64L << 20);

        public Options(long memtableBytes, int compactAt, boolean sync) {
            this(memtableBytes, compactAt, sync, 64L << 20);
        }
    }

    static final class Stats {
        final LongAdder flushes = new LongAdder();
        final LongAdder compactions = new LongAdder();
        final LongAdder bloomSkips = new LongAdder();
        final LongAdder blockReads = new LongAdder();
        final LongAdder cacheHits = new LongAdder();
        BlockCache cache;
    }

    // deleted keys live in the memtable as this exact array, compared by identity
    private static final byte[] TOMB = new byte[0];

    private static final class Mem {
        final ConcurrentSkipListMap<byte[], byte[]> map = new ConcurrentSkipListMap<>(Bytes.ORDER);
        final AtomicLong size = new AtomicLong();

        void put(byte[] k, byte[] v) {
            map.put(k, v);
            size.addAndGet(k.length + v.length + 48);
        }

        Iterator<Entry> from(byte[] start) {
            Iterator<Map.Entry<byte[], byte[]>> it = map.tailMap(start, true).entrySet().iterator();
            return new Iterator<>() {
                public boolean hasNext() {
                    return it.hasNext();
                }

                public Entry next() {
                    var e = it.next();
                    return new Entry(e.getKey(), e.getValue() == TOMB ? null : e.getValue());
                }
            };
        }
    }

    final Stats stats = new Stats();
    private final Path dir;
    private final Options opts;
    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    private final Object walLock = new Object();
    private final Object flushLock = new Object();

    private volatile Mem mem = new Mem();
    private volatile Mem imm;
    private volatile List<SSTable> tables = List.of();
    private Wal wal;
    private long nextId = 1;

    private Silt(Path dir, Options opts) {
        this.dir = dir;
        this.opts = opts;
        stats.cache = new BlockCache(opts.cacheBytes());
    }

    public static Silt open(Path dir) throws IOException {
        return open(dir, Options.DEFAULT);
    }

    public static Silt open(Path dir, Options opts) throws IOException {
        Files.createDirectories(dir);
        Silt db = new Silt(dir, opts);
        db.recover();
        return db;
    }

    private void recover() throws IOException {
        List<Long> live = new ArrayList<>();
        Path manifest = dir.resolve("MANIFEST");
        if (Files.exists(manifest)) {
            for (String line : Files.readAllLines(manifest)) {
                String[] p = line.split(" ");
                if (p[0].equals("next")) nextId = Long.parseLong(p[1]);
                if (p[0].equals("table")) live.add(Long.parseLong(p[1]));
            }
        }

        List<Long> wals = new ArrayList<>();
        try (Stream<Path> files = Files.list(dir)) {
            for (Path f : (Iterable<Path>) files::iterator) {
                String name = f.getFileName().toString();
                if (name.endsWith(".tmp")) {
                    Files.delete(f);
                } else if (name.endsWith(".sst") && !live.contains(idOf(name))) {
                    Files.delete(f);
                } else if (name.startsWith("wal-")) {
                    wals.add(idOf(name.substring(4)));
                }
            }
        }

        List<SSTable> open = new ArrayList<>();
        for (long id : live) open.add(SSTable.open(dir.resolve(id + ".sst"), id, stats));
        tables = List.copyOf(open);

        wals.sort(null);
        for (long id : wals) {
            Wal.replay(dir.resolve(walName(id)), (type, k, v) -> mem.put(k, type == Wal.DEL ? TOMB : v));
            nextId = Math.max(nextId, id + 1);
        }

        wal = new Wal(dir.resolve(walName(nextId++)), opts.sync());
        if (!mem.map.isEmpty()) {
            Mem recovered = mem;
            mem = new Mem();
            writeTable(recovered);
        }
        for (long id : wals) Files.deleteIfExists(dir.resolve(walName(id)));
        writeManifest();
    }

    private static long idOf(String name) {
        return Long.parseLong(name.substring(0, name.indexOf('.')));
    }

    private static String walName(long id) {
        return "wal-" + id + ".log";
    }

    public void put(byte[] key, byte[] value) throws IOException {
        if (key.length == 0) throw new IllegalArgumentException("empty key");
        write(Wal.PUT, key, value);
    }

    public void delete(byte[] key) throws IOException {
        write(Wal.DEL, key, null);
    }

    private void write(byte type, byte[] key, byte[] value) throws IOException {
        Mem m;
        rw.readLock().lock();
        try {
            m = mem;
            // the log and the memtable have to agree on order for the same key, so both happen under one lock
            synchronized (walLock) {
                wal.append(type, key, value);
                m.put(key, type == Wal.DEL ? TOMB : value);
            }
        } finally {
            rw.readLock().unlock();
        }
        if (m.size.get() >= opts.memtableBytes()) flush(false);
    }

    public byte[] get(byte[] key) throws IOException {
        rw.readLock().lock();
        try {
            byte[] v = mem.map.get(key);
            if (v != null) return v == TOMB ? null : v;
            Mem i = imm;
            if (i != null && (v = i.map.get(key)) != null) return v == TOMB ? null : v;
            for (SSTable t : tables) {
                Entry e = t.get(key);
                if (e != null) return e.value();
            }
            return null;
        } finally {
            rw.readLock().unlock();
        }
    }

    // keys in [from, to), newest value of each, deletes hidden. to == null means no upper bound
    public List<Entry> scan(byte[] from, byte[] to, int limit) throws IOException {
        rw.readLock().lock();
        try {
            List<Iterator<Entry>> sources = new ArrayList<>();
            sources.add(mem.from(from));
            Mem i = imm;
            if (i != null) sources.add(i.from(from));
            for (SSTable t : tables) sources.add(t.from(from));

            List<Entry> out = new ArrayList<>();
            Merge m = new Merge(sources, true);
            while (m.hasNext() && out.size() < limit) {
                Entry e = m.next();
                if (to != null && Bytes.ORDER.compare(e.key(), to) >= 0) break;
                out.add(e);
            }
            return out;
        } catch (UncheckedIOException e) {
            throw e.getCause();
        } finally {
            rw.readLock().unlock();
        }
    }

    public void flush() throws IOException {
        flush(true);
    }

    private void flush(boolean force) throws IOException {
        synchronized (flushLock) {
            Mem frozen;
            Wal oldWal;
            rw.writeLock().lock();
            try {
                // another writer may have flushed while this one waited for the lock
                if (mem.map.isEmpty() || (!force && mem.size.get() < opts.memtableBytes())) return;
                frozen = mem;
                oldWal = wal;
                imm = frozen;
                mem = new Mem();
                wal = new Wal(dir.resolve(walName(nextId++)), opts.sync());
            } finally {
                rw.writeLock().unlock();
            }

            writeTable(frozen);
            oldWal.close();
            Files.deleteIfExists(oldWal.path);
            if (tables.size() >= opts.compactAt()) compact();
        }
    }

    private void writeTable(Mem m) throws IOException {
        long id = nextId++;
        SSTable t = SSTable.write(dir.resolve(id + ".sst"), id, m.from(Bytes.EMPTY), m.map.size(), stats);
        rw.writeLock().lock();
        try {
            List<SSTable> next = new ArrayList<>(tables.size() + 1);
            next.add(t);
            next.addAll(tables);
            tables = List.copyOf(next);
            imm = null;
            writeManifest();
        } finally {
            rw.writeLock().unlock();
        }
        stats.flushes.increment();
    }

    // merges every table into one. since nothing older than the oldest table exists, deletes can be
    // dropped for good here instead of carried forward
    public void compact() throws IOException {
        synchronized (flushLock) {
            List<SSTable> inputs = tables;
            if (inputs.size() < 2) return;
            List<Iterator<Entry>> sources = new ArrayList<>();
            long expected = 0;
            for (SSTable t : inputs) {
                sources.add(t.from(Bytes.EMPTY));
                expected += t.entries;
            }

            long id = nextId++;
            SSTable out;
            try {
                out = SSTable.write(dir.resolve(id + ".sst"), id, new Merge(sources, true), expected, stats);
            } catch (UncheckedIOException e) {
                throw e.getCause();
            }

            rw.writeLock().lock();
            try {
                tables = out.entries > 0 ? List.of(out) : List.of();
                writeManifest();
                for (SSTable t : inputs) {
                    t.close();
                    Files.deleteIfExists(t.path);
                }
                if (out.entries == 0) {
                    out.close();
                    Files.deleteIfExists(out.path);
                }
            } finally {
                rw.writeLock().unlock();
            }
            stats.compactions.increment();
        }
    }

    // write the new list next to the old one and rename over it, so a crash leaves one or the other
    private void writeManifest() throws IOException {
        StringBuilder sb = new StringBuilder("next " + nextId + "\n");
        for (SSTable t : tables) sb.append("table ").append(t.id).append('\n');
        Path tmp = dir.resolve("MANIFEST.tmp");
        Files.writeString(tmp, sb);
        Files.move(tmp, dir.resolve("MANIFEST"), ATOMIC_MOVE, REPLACE_EXISTING);
    }

    public String info() {
        List<SSTable> ts = tables;
        long disk = 0, entries = 0;
        for (SSTable t : ts) {
            disk += t.bytes;
            entries += t.entries;
        }
        return "tables:" + ts.size() + "\r\n"
                + "table_entries:" + entries + "\r\n"
                + "disk_bytes:" + disk + "\r\n"
                + "memtable_keys:" + mem.map.size() + "\r\n"
                + "memtable_bytes:" + mem.size.get() + "\r\n"
                + "flushes:" + stats.flushes.sum() + "\r\n"
                + "compactions:" + stats.compactions.sum() + "\r\n"
                + "bloom_skips:" + stats.bloomSkips.sum() + "\r\n"
                + "block_reads:" + stats.blockReads.sum() + "\r\n"
                + "cache_hits:" + stats.cacheHits.sum() + "\r\n";
    }

    int tableCount() {
        return tables.size();
    }

    @Override
    public void close() throws IOException {
        synchronized (flushLock) {
            rw.writeLock().lock();
            try {
                wal.close();
                for (SSTable t : tables) t.close();
            } finally {
                rw.writeLock().unlock();
            }
        }
    }
}
