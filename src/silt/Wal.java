package silt;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

// record: [len int][crc32c int][type byte][key len int][key][value len int][value]
final class Wal implements Closeable {
    static final byte PUT = 1, DEL = 2;
    private static final int MAX_RECORD = 64 << 20;

    final Path path;
    private final FileChannel ch;
    private final boolean sync;

    Wal(Path path, boolean sync) throws IOException {
        this.path = path;
        this.sync = sync;
        ch = FileChannel.open(path, CREATE, WRITE);
        ch.position(ch.size());
    }

    void append(byte type, byte[] key, byte[] val) throws IOException {
        int vlen = val == null ? 0 : val.length;
        int len = 1 + 4 + key.length + 4 + vlen;
        ByteBuffer rec = ByteBuffer.allocate(8 + len);
        rec.position(8);
        rec.put(type).putInt(key.length).put(key).putInt(vlen);
        if (val != null) rec.put(val);

        CRC32C crc = new CRC32C();
        crc.update(rec.array(), 8, len);
        rec.putInt(0, len).putInt(4, (int) crc.getValue());
        rec.flip();
        while (rec.hasRemaining()) ch.write(rec);
        if (sync) ch.force(false);
    }

    interface Visitor {
        void apply(byte type, byte[] key, byte[] val);
    }

    // a crash in the middle of append leaves a short or bad record at the tail. replay stops at the
    // first one of those, cuts the file back to the last good byte, and returns how many records made it
    static int replay(Path path, Visitor v) throws IOException {
        if (!Files.exists(path)) return 0;
        int count = 0;
        long good = 0;
        try (FileChannel in = FileChannel.open(path, READ, WRITE)) {
            long size = in.size();
            ByteBuffer head = ByteBuffer.allocate(8);
            while (good + 8 <= size) {
                head.clear();
                in.read(head, good);
                int len = head.getInt(0), crc = head.getInt(4);
                if (len < 9 || len > MAX_RECORD || good + 8 + len > size) break;

                ByteBuffer body = ByteBuffer.allocate(len);
                while (body.hasRemaining() && in.read(body, good + 8 + body.position()) > 0) {}
                CRC32C c = new CRC32C();
                c.update(body.array());
                if ((int) c.getValue() != crc) break;

                body.flip();
                byte type = body.get();
                byte[] key = new byte[body.getInt()];
                body.get(key);
                byte[] val = new byte[body.getInt()];
                body.get(val);
                v.apply(type, key, type == DEL ? null : val);
                good += 8 + len;
                count++;
            }
            if (good < size) in.truncate(good);
        }
        return count;
    }

    @Override
    public void close() throws IOException {
        ch.close();
    }
}
