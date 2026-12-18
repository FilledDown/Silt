package silt;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.zip.CRC32C;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.TRUNCATE_EXISTING;
import static java.nio.file.StandardOpenOption.WRITE;

/*
 * [block]* [index] [bloom] [footer]
 *   block   entries of (varint key len)(varint value len + 1, 0 = deleted)(key)(value), ~4 KB
 *   index   per block: first key, offset, length, crc32c
 *   footer  index offset/len, bloom offset/len, entry count, magic
 */
final class SSTable implements Closeable {
    static final int MAGIC = 0x53494C54;
    static final int BLOCK = 4096;
    private static final int FOOTER = 8 + 4 + 8 + 4 + 8 + 4;

    final long id;
    final Path path;
    final long entries;
    final long bytes;

    private final FileChannel ch;
    private final byte[][] firstKeys;
    private final long[] offsets;
    private final int[] lengths;
    private final int[] crcs;
    private final Bloom bloom;
    private final Silt.Stats stats;

    private SSTable(long id, Path path, FileChannel ch, Silt.Stats stats) throws IOException {
        this.id = id;
        this.path = path;
        this.ch = ch;
        this.stats = stats;
        bytes = ch.size();
        if (bytes < FOOTER) throw new IOException(path + ": too short to be a table");

        ByteBuffer foot = read(bytes - FOOTER, FOOTER);
        long indexOff = foot.getLong();
        int indexLen = foot.getInt();
        long bloomOff = foot.getLong();
        int bloomLen = foot.getInt();
        entries = foot.getLong();
        if (foot.getInt() != MAGIC) throw new IOException(path + ": bad magic");

        ByteBuffer idx = read(indexOff, indexLen);
        int n = Bytes.getVarint(idx);
        firstKeys = new byte[n][];
        offsets = new long[n];
        lengths = new int[n];
        crcs = new int[n];
        for (int i = 0; i < n; i++) {
            firstKeys[i] = new byte[Bytes.getVarint(idx)];
            idx.get(firstKeys[i]);
            offsets[i] = idx.getLong();
            lengths[i] = idx.getInt();
            crcs[i] = idx.getInt();
        }
        bloom = Bloom.read(read(bloomOff, bloomLen));
    }

    static SSTable open(Path path, long id, Silt.Stats stats) throws IOException {
        return new SSTable(id, path, FileChannel.open(path, READ), stats);
    }

    static SSTable write(Path path, long id, Iterator<Entry> it, long expected, Silt.Stats stats) throws IOException {
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        try (FileChannel out = FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING)) {
            Bloom bloom = new Bloom((int) Math.max(1, Math.min(expected, Integer.MAX_VALUE / 16)), 10);
            List<byte[]> firsts = new ArrayList<>();
            List<long[]> spots = new ArrayList<>();
            ByteBuffer block = ByteBuffer.allocate(BLOCK * 2);
            long pos = 0, count = 0;

            while (it.hasNext()) {
                Entry e = it.next();
                byte[] k = e.key(), v = e.value();
                int vlen = v == null ? 0 : v.length;
                int need = Bytes.varintSize(k.length) + Bytes.varintSize(vlen + 1) + k.length + vlen;

                if (block.position() > 0 && block.position() + need > BLOCK) {
                    pos = flushBlock(out, block, pos, spots);
                }
                if (block.remaining() < need) {
                    block = ByteBuffer.allocate(need + BLOCK);
                }
                if (block.position() == 0) firsts.add(k);

                Bytes.putVarint(block, k.length);
                Bytes.putVarint(block, v == null ? 0 : vlen + 1);
                block.put(k);
                if (v != null) block.put(v);
                bloom.add(k);
                count++;
            }
            if (block.position() > 0) pos = flushBlock(out, block, pos, spots);

            int indexLen = Bytes.varintSize(firsts.size());
            for (byte[] k : firsts) indexLen += Bytes.varintSize(k.length) + k.length + 16;
            ByteBuffer idx = ByteBuffer.allocate(indexLen);
            Bytes.putVarint(idx, firsts.size());
            for (int i = 0; i < firsts.size(); i++) {
                Bytes.putVarint(idx, firsts.get(i).length);
                idx.put(firsts.get(i));
                long[] s = spots.get(i);
                idx.putLong(s[0]).putInt((int) s[1]).putInt((int) s[2]);
            }
            idx.flip();
            long indexOff = pos;
            pos += writeAll(out, idx, pos);

            ByteBuffer bl = ByteBuffer.allocate(bloom.size());
            bloom.writeTo(bl);
            bl.flip();
            long bloomOff = pos;
            pos += writeAll(out, bl, pos);

            ByteBuffer foot = ByteBuffer.allocate(FOOTER);
            foot.putLong(indexOff).putInt(indexLen).putLong(bloomOff).putInt(bloom.size()).putLong(count).putInt(MAGIC);
            foot.flip();
            writeAll(out, foot, pos);
            out.force(true);
        }
        Files.move(tmp, path, ATOMIC_MOVE, REPLACE_EXISTING);
        return open(path, id, stats);
    }

    private static long flushBlock(FileChannel out, ByteBuffer block, long pos, List<long[]> spots) throws IOException {
        block.flip();
        CRC32C crc = new CRC32C();
        crc.update(block.duplicate());
        int len = block.remaining();
        spots.add(new long[] {pos, len, (int) crc.getValue()});
        writeAll(out, block, pos);
        block.clear();
        return pos + len;
    }

    private static int writeAll(FileChannel out, ByteBuffer b, long pos) throws IOException {
        int n = b.remaining();
        while (b.hasRemaining()) pos += out.write(b, pos);
        return n;
    }

    private ByteBuffer read(long off, int len) throws IOException {
        ByteBuffer b = ByteBuffer.allocate(len);
        while (b.hasRemaining()) {
            if (ch.read(b, off + b.position()) < 0) throw new IOException(path + ": unexpected end of file");
        }
        return b.flip();
    }

    private ByteBuffer block(int i) throws IOException {
        long key = BlockCache.key(id, i);
        ByteBuffer hit = stats.cache.get(key);
        if (hit != null) {
            stats.cacheHits.increment();
            return hit;
        }
        ByteBuffer b = read(offsets[i], lengths[i]);
        CRC32C crc = new CRC32C();
        crc.update(b.duplicate());
        if ((int) crc.getValue() != crcs[i]) throw new IOException(path + ": block " + i + " failed its checksum");
        stats.blockReads.increment();
        stats.cache.put(key, b);
        return b.duplicate();
    }

    // last block whose first key is <= key, or -1
    private int blockFor(byte[] key) {
        int lo = 0, hi = firstKeys.length - 1, ans = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (Bytes.ORDER.compare(firstKeys[mid], key) <= 0) {
                ans = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return ans;
    }

    Entry get(byte[] key) throws IOException {
        if (!bloom.mightContain(key)) {
            stats.bloomSkips.increment();
            return null;
        }
        int i = blockFor(key);
        if (i < 0) return null;
        ByteBuffer b = block(i);
        while (b.hasRemaining()) {
            byte[] k = new byte[Bytes.getVarint(b)];
            int vlen = Bytes.getVarint(b);
            b.get(k);
            int c = Bytes.ORDER.compare(k, key);
            if (c > 0) return null;
            if (c == 0) {
                if (vlen == 0) return new Entry(k, null);
                byte[] v = new byte[vlen - 1];
                b.get(v);
                return new Entry(k, v);
            }
            if (vlen > 0) b.position(b.position() + vlen - 1);
        }
        return null;
    }

    Iterator<Entry> from(byte[] start) {
        return new Iterator<>() {
            int blk = Math.max(0, blockFor(start));
            ByteBuffer cur;
            Entry next = advance();

            private Entry advance() {
                try {
                    while (true) {
                        if (cur == null || !cur.hasRemaining()) {
                            if (blk >= firstKeys.length) return null;
                            cur = block(blk++);
                        }
                        byte[] k = new byte[Bytes.getVarint(cur)];
                        int vlen = Bytes.getVarint(cur);
                        cur.get(k);
                        byte[] v = null;
                        if (vlen > 0) {
                            v = new byte[vlen - 1];
                            cur.get(v);
                        }
                        if (Bytes.ORDER.compare(k, start) >= 0) return new Entry(k, v);
                    }
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }

            public boolean hasNext() {
                return next != null;
            }

            public Entry next() {
                if (next == null) throw new NoSuchElementException();
                Entry e = next;
                next = advance();
                return e;
            }
        };
    }

    @Override
    public void close() throws IOException {
        ch.close();
    }
}
