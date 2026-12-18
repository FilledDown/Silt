# silt

A key-value storage engine in Java, built the way LevelDB and RocksDB are: a write-ahead log, an in-memory memtable, and immutable sorted tables on disk that get merged in the background. It ships with a server that speaks the Redis protocol, so `redis-cli` and normal Redis client libraries can talk to it.

No dependencies. Java 21.

## Run it

```
javac -d out src/silt/*.java
java -cp out silt.Server 6380 data
```

then from another terminal:

```
redis-cli -p 6380
127.0.0.1:6380> SET name silt
OK
127.0.0.1:6380> GET name
"silt"
127.0.0.1:6380> SCAN 0 MATCH na* COUNT 10
```

Supported: `GET SET DEL EXISTS MGET SCAN PING ECHO INFO QUIT`. `SCAN` only takes prefix patterns (`user:*`).

Tests and the benchmark:

```
javac -d out src/silt/*.java test/silt/*.java
java -cp out silt.SiltTest
java -cp out silt.Bench 500000
```

## How a write gets to disk

1. It's appended to the log (`wal-N.log`) as `[len][crc32c][type][key][value]`. With `sync` on, every append is fsynced.
2. It goes into the memtable, a `ConcurrentSkipListMap`.
3. Once the memtable passes 4 MB, it's frozen, a fresh log starts, and the frozen one gets written out as a sorted table (`N.sst`). Reads keep checking the frozen memtable until the table is in place.
4. After 4 tables, they're all merged into one. Deletes are stored as tombstones until that merge. They can only be dropped there, because by then nothing older is left for them to hide.

The table list lives in `MANIFEST`. It's always written to a temp file and renamed over the old one, so a crash leaves either the old list or the new one, never half of each.

## Table format

```
[data block]...[index][bloom][footer]
```

- Data blocks are about 4 KB of `(varint keylen)(varint vallen+1)(key)(value)`. A value length of 0 marks a delete.
- The index keeps each block's first key, offset, length and CRC32C. A lookup is a binary search over the index, then one block read.
- The bloom filter uses 10 bits per key with double hashing, so about 1% false positives. Most lookups for keys that don't exist never touch the disk.
- Blocks are checked against their CRC on every read, and a bad one throws instead of returning garbage.
- A shared 64 MB block cache sits in front of the reads.

## Crash recovery

On startup every log left over gets replayed into a memtable, which is flushed to a table right away. Replay stops at the first record that's cut short or fails its checksum, and the file is truncated there. That's exactly what a crash in the middle of an append leaves behind, so you lose that one write and nothing else.

The ordering makes the other crash windows safe too:
- A table written but not yet in the manifest gets deleted on startup, and its data comes back from the log.
- A log not yet deleted after a flush just replays values that are already in a table.

## Concurrency

Reads and writes share a read lock, so neither blocks the other. Only swapping the memtable or the table list takes the write lock, and that holds for microseconds. A write appends to the log and the memtable under one small lock, because two writers racing on the same key must land in the same order in both. The server runs every connection on its own virtual thread. Replies only get flushed when a client stops sending, so pipelined commands share one write.

## Numbers

500k keys, 100 byte values, on a laptop (`java -cp out silt.Bench 500000`):

```
sequential puts                 158,679 ops/s
random gets                     712,195 ops/s
gets for missing keys         5,250,099 ops/s
random gets, 8 threads        2,913,824 ops/s
full scan                     8,315,918 keys/s
```

## Tests

`SiltTest` runs 30,000 random puts, deletes and gets against a `TreeMap`, with small memtables so it flushes and compacts constantly, and reopens the database every 4,000 operations. It also covers:
- a torn write at the end of the log
- a corrupted record in the middle of the log
- a flipped byte in a table block
- tombstones across tables and compaction
- scan bounds
- bloom filter false positive rate
- the RESP server over a real socket, pipelining included

## Not done

Compaction is all-tables-into-one and runs on the writer's thread, so a big compaction stalls writes. A real engine would use levels and a background thread. There are no snapshots and no TTLs.
