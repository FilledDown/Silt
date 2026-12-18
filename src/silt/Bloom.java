package silt;

import java.nio.ByteBuffer;

final class Bloom {
    final int bits;
    final int hashes;
    private final long[] words;

    Bloom(int keys, int bitsPerKey) {
        bits = Math.max(64, keys * bitsPerKey);
        words = new long[(bits + 63) >>> 6];
        hashes = Math.max(1, Math.min(30, (int) Math.round(bitsPerKey * 0.69)));
    }

    private Bloom(int bits, int hashes, long[] words) {
        this.bits = bits;
        this.hashes = hashes;
        this.words = words;
    }

    // kirsch-mitzenmacher: two halves of one 64 bit hash stand in for k independent ones
    void add(byte[] key) {
        long h = hash(key);
        int a = (int) h, b = (int) (h >>> 32);
        for (int i = 0; i < hashes; i++) {
            int bit = Math.floorMod(a + i * b, bits);
            words[bit >>> 6] |= 1L << bit;
        }
    }

    boolean mightContain(byte[] key) {
        long h = hash(key);
        int a = (int) h, b = (int) (h >>> 32);
        for (int i = 0; i < hashes; i++) {
            int bit = Math.floorMod(a + i * b, bits);
            if ((words[bit >>> 6] & (1L << bit)) == 0) return false;
        }
        return true;
    }

    static long hash(byte[] key) {
        long h = 0xcbf29ce484222325L;
        for (byte x : key) {
            h ^= x & 0xFF;
            h *= 0x100000001b3L;
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        h *= 0xc4ceb9fe1a85ec53L;
        return h ^ (h >>> 33);
    }

    int size() {
        return 8 + words.length * 8;
    }

    void writeTo(ByteBuffer b) {
        b.putInt(bits).putInt(hashes);
        for (long w : words) b.putLong(w);
    }

    static Bloom read(ByteBuffer b) {
        int bits = b.getInt(), hashes = b.getInt();
        long[] words = new long[(bits + 63) >>> 6];
        for (int i = 0; i < words.length; i++) words[i] = b.getLong();
        return new Bloom(bits, hashes, words);
    }
}
