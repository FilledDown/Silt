package silt;

import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

// FIFO, not LRU. it's lock free and for point reads on a big keyspace the difference is small
final class BlockCache {
    private final ConcurrentHashMap<Long, ByteBuffer> map = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<Long> order = new ConcurrentLinkedQueue<>();
    private final AtomicLong used = new AtomicLong();
    private final long capacity;

    BlockCache(long capacity) {
        this.capacity = capacity;
    }

    static long key(long table, int block) {
        return table << 24 | block;
    }

    ByteBuffer get(long key) {
        ByteBuffer b = map.get(key);
        return b == null ? null : b.duplicate();
    }

    void put(long key, ByteBuffer b) {
        if (capacity <= 0 || map.putIfAbsent(key, b) != null) return;
        order.add(key);
        used.addAndGet(b.capacity());
        while (used.get() > capacity) {
            Long old = order.poll();
            if (old == null) break;
            ByteBuffer gone = map.remove(old);
            if (gone != null) used.addAndGet(-gone.capacity());
        }
    }
}
