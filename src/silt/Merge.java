package silt;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

// k-way merge of sorted sources. sources come newest first, so when two of them hold the same key
// the lower rank wins and the older copies get skipped
final class Merge implements Iterator<Entry> {
    private record Head(Entry e, int rank, Iterator<Entry> it) {}

    private final PriorityQueue<Head> heap = new PriorityQueue<>((a, b) -> {
        int c = Bytes.ORDER.compare(a.e.key(), b.e.key());
        return c != 0 ? c : Integer.compare(a.rank, b.rank);
    });
    private final boolean dropDeletes;
    private Entry next;

    Merge(List<Iterator<Entry>> sources, boolean dropDeletes) {
        this.dropDeletes = dropDeletes;
        for (int i = 0; i < sources.size(); i++) push(sources.get(i), i);
        next = advance();
    }

    private void push(Iterator<Entry> it, int rank) {
        if (it.hasNext()) heap.add(new Head(it.next(), rank, it));
    }

    private Entry advance() {
        while (!heap.isEmpty()) {
            Head top = heap.poll();
            while (!heap.isEmpty() && Bytes.ORDER.compare(heap.peek().e.key(), top.e.key()) == 0) {
                Head old = heap.poll();
                push(old.it, old.rank);
            }
            push(top.it, top.rank);
            if (top.e.deleted() && dropDeletes) continue;
            return top.e;
        }
        return null;
    }

    @Override
    public boolean hasNext() {
        return next != null;
    }

    @Override
    public Entry next() {
        if (next == null) throw new NoSuchElementException();
        Entry e = next;
        next = advance();
        return e;
    }
}
