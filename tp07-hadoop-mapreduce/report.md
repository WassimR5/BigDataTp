cat > report.md <<'EOF'
# TP07 — Technical Report

**Module:** Big Data Analytics  
**Programme:** Master 2 — IA & Data Science, University of Eloued (2026/2027)  
**Author:** Wassim  
**Date:** 2026-12-01  

---

## Results Table

| Job | Input file | Input rows | Mappers | Reducers | Runtime (s) | Notes |
|-----|-----------|-----------|---------|----------|------------|-------|
| WordCount | wordcount.txt | 5 | 2 | 1 | 15.2 | `Map output records=27`, `Reduce output=21` |
| Department counts (1 reducer) | campus_events.csv | 12 | 2 | 1 | 14.8 | `CS=3, Math=3, Physics=3` (total 9 check-ins) |
| Department counts (2 reducers) | campus_events.csv | 12 | 2 | 2 | 17.5 | Produced 2 `part-r-*` files; same total counts |
| Department counts + combiner | campus_events.csv | 12 | 2 | 1 | 14.5 | Local pre-aggregation via `campus_reducer.py` |
| Late check-ins (map-only) | campus_events.csv | 12 | 2 | 0 | 11.4 | 4 late records (> 08:15 UTC); no shuffle phase |
| Department counts (large) | campus_events_large.csv | 10 000 | 2 | 1 | 16.4 | `Reduce input=5951`, `CPU time=3.76s` |

---

## Question 1 — HDFS, YARN, and MapReduce

**HDFS (Hadoop Distributed File System)** stores data. It splits files into
blocks (default 128 MB) distributed across DataNodes. The NameNode holds
filesystem metadata (file–block mapping, permissions). HDFS provides fault
tolerance through block replication (default factor 3).

**YARN (Yet Another Resource Negotiator)** schedules resources. The
ResourceManager arbitrates cluster resources; each node runs a NodeManager
that launches and supervises containers. When a MapReduce job is submitted,
YARN allocates containers for the ApplicationMaster, mappers, and reducers.

**MapReduce** executes the computation. It is a programming model in which
user-supplied Mapper and Reducer functions run inside YARN containers,
reading input from HDFS and writing results back to HDFS.

Summary: HDFS stores → YARN schedules → MapReduce computes.

---

## Question 2 — Data flow from HDFS input to MapReduce output

1. **InputFormat / RecordReader** divides the input file into input splits
   (one per mapper, by default one split per HDFS block) and presents each
   line as a (byte-offset, text) key-value pair to the mapper.
2. **Mapper** transforms each input record into zero or more intermediate
   key-value pairs (e.g. `(word, 1)` in WordCount).
3. **In-memory buffer / spill** — mapper output is buffered in memory
   (default 100 MB). When the buffer fills, it is spilled to disk sorted by
   key. Multiple spills are merged.
4. **Shuffle** — the framework transfers each key's values to the reducer
   responsible for that key. Partitioning (default: `hash(key) % numReducers`)
   determines the target reducer.
5. **Sort** — each reducer receives its data already sorted by key, so all
   values for the same key are consecutive.
6. **Reducer** processes each key and its value list, emitting final
   key-value pairs that are written to HDFS as `part-r-xxxxx` files.

---

## Question 3 — Streaming mapper input types and WordCount intermediate pairs

Hadoop Streaming sends each input line as plain text to the mapper's
**stdin**. The key is the byte offset within the split (but Streaming
discards it and passes only the raw text line to the script). The value
is the UTF-8 string of the line.

For **WordCount**, the mapper emits `(word, "1")` as a tab-separated pair
on stdout for every token found on the line. The reducer then receives
`(word, ["1", "1", …])` and sums the counts.

---

## Question 4 — Shuffle and Sort

After all mappers finish, the framework **transfers** (shuffles) each
intermediate key-value pair to the reducer that owns that key. Within each
reducer, all pairs are **sorted by key** before the reduce function is called.

Sorting is required because the reducer uses a streaming aggregation pattern:
it tracks the *current key* and accumulates values as long as the key does
not change. If two occurrences of the same key reached a reducer in a
non-consecutive order, the reducer would emit a partial (wrong) count for
the first occurrence and start a new counter for the second, producing
incorrect results. The sort guarantee means every group of values for a key
is delivered as one uninterrupted block.

---

## Question 5 — Partitioner

The **Partitioner** decides which reducer receives each intermediate key.
The default implementation is `hash(key) % numReducers`.

If a custom partitioner incorrectly sent the same key to *multiple* reducers,
each reducer would see only a subset of the values for that key and would
emit a partial count. The final output would contain the same key appearing
in multiple `part-r-*` files with different partial sums rather than a
single correct total.

---

## Question 6 — Combiner and when it is safe

A **combiner** is an optional mini-reducer that runs on the mapper node
immediately after the mapper, before the data is shuffled. It pre-aggregates
intermediate values locally, reducing the volume of data that must be
transferred across the network.

A combiner is safe when the reduction function `f` is **associative** and
**commutative**, i.e. `f(f(a,b), c) == f(a, f(b,c))` and `f(a,b) == f(b,a)`.
Integer summation satisfies both conditions: `(1+1)+2 == 1+(1+2)`. A simple
average does **not**: `avg(avg(3,5), 7) = avg(4,7) = 5.5 ≠ avg(3,5,7) = 5`.
To use a combiner for an average, emit `(sum, count)` as intermediate values;
the final reducer computes `total_sum / total_count`.

Hadoop may run the combiner **zero, one, or multiple times** per mapper
output — it is an optimisation hint, not a guarantee. Correctness must hold
whether the combiner runs or not.

---

## Question 7 — One reducer vs. two reducers vs. map-only

| Configuration | Part files | Observations |
|---------------|-----------|-------------|
| 1 reducer | 1 `part-r-00000` | All keys in one file, fully sorted. |
| 2 reducers | 2 `part-r-*` files | Keys split by hash; each file is sorted internally but files are not sorted relative to each other. Combined output is correct (same totals). |
| Map-only (0 reducers) | `part-m-*` files | No grouping or sorting. Output rows are in mapper emission order. Useful for filtering/projection with no aggregation. |

For this small dataset (12 rows), two reducers showed no speedup because task
startup and shuffle overhead dominated. Performance gains from parallelising
reducers only appear with large volumes of intermediate data.

---

## Question 8 — Why Hadoop rejects an existing output directory

If Hadoop wrote into an existing directory, results from multiple runs could
be intermixed (old and new `part-*` files co-existing), making it impossible
to tell which files belong to which run. By refusing to write into an existing
path, Hadoop guarantees that every output directory contains exactly one
complete, consistent set of results.

---

## Question 9 — Input splits and mapper tasks

By default, **one input split ≈ one HDFS block** (128 MB). One mapper task
is launched per split. A single small file well under one block produces one
split and therefore one mapper — even if it is only a few kilobytes.

Exceptions:
- Very small files may be combined into one split if
  `CombineFileInputFormat` is used.
- A file larger than one block produces multiple splits and therefore multiple
  mappers.
- The `-D mapreduce.input.fileinputformat.split.maxsize` property can be used
  to force smaller (more) splits.

One mapper is **not** always created for each file; the split is the unit of
parallelism, not the file.

---

## Question 10 — TP06 Spark Streaming vs TP07 Hadoop MapReduce

| Dimension | TP06 — Spark Structured Streaming | TP07 — Hadoop MapReduce |
|-----------|----------------------------------|------------------------|
| Processing model | Micro-batch / continuous streaming | Batch |
| Input source | Kafka topic (live stream) | HDFS file (at rest) |
| Latency | Seconds to sub-second | Minutes (startup + shuffle) |
| State management | Watermarks, windows, checkpointing | None (stateless per job) |
| Fault tolerance | Kafka offsets + HDFS checkpoints | HDFS input immutability + task re-execution |
| API | DataFrame / SQL transformations | Mapper/Reducer key-value pairs |
| Use case | Real-time alerts, dashboards | Nightly large-scale batch analytics |

---

## Question 11 — Which system for which use case?

**(a) Continuous campus alerts** (e.g. notify security if a student checks in
to a room beyond capacity): **Spark Structured Streaming (TP06)**. Data
arrives continuously from Kafka; decisions must be made in near-real time
(seconds). Hadoop MapReduce would add minutes of latency per batch cycle, far
too slow for time-sensitive alerts.

**(b) Nightly analysis of a very large historical dataset** (e.g. compute
semester-level attendance statistics over millions of records stored in HDFS):
**Hadoop MapReduce (TP07)**. The batch job has hours to run, benefits from
Hadoop's mature HDFS integration and fault-tolerant task re-execution, and
does not need sub-second response times. For even higher throughput, Spark in
batch mode on YARN would be an alternative, but MapReduce remains appropriate
for this scale and latency requirement.

---

## Question 12 — Problems encountered and solutions

### Problem 1

**Symptom:** Running `hdfs dfs -mkdir` failed with an unknown command error instead of creating the HDFS directory.

**Evidence:** The error message in the terminal:
