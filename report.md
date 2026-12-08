# TP07 - Practical Data Processing with Apache Hadoop MapReduce

## 1. Introduction

The objective of this practical work was to explore Apache Hadoop MapReduce for distributed batch processing. The work covered HDFS storage, Python-based Hadoop Streaming applications, campus event analytics, and performance/optimization experiments on a single-node pseudo-distributed Hadoop cluster.

## 2. Environment

- **Operating System:** Omarchy Linux (Arch Linux)
- **Hadoop Version:** 3.5.0
- **Java Version:** OpenJDK 17
- **Python:** Python 3
- **Execution Mode:** Pseudo-distributed single-node cluster

## 3. Architecture

Hadoop consists of three main components:

- **HDFS:** Distributed storage system responsible for storing data blocks across the cluster.
- **YARN:** Resource management and job scheduling layer (ResourceManager + NodeManager).
- **MapReduce:** Distributed data-processing programming model (map, shuffle/sort, reduce).

## 4. Implementation

### 4.1 WordCount

- **Mapper (`src/wc_mapper.py`):** Reads lines from `stdin`, lowercases text, extracts words with regex, and emits `(word, 1)`.
- **Reducer (`src/wc_reducer.py`):** Receives sorted key-value pairs and sums counts for each word.

### 4.2 Campus Analytics

Three objectives were implemented using `data/campus_events.csv`:

- **A - Check-ins by department (`src/campus_mapper.py`, `src/campus_reducer.py`):** Filters `event_type == check-in` and emits `(department, 1)`.
- **B - Events by type (`src/event_type_mapper.py`, `src/campus_reducer.py`):** Emits `(event_type, 1)` for all valid events.
- **C - Late check-ins after 08:15 UTC (`src/campus_late_mapper.py`, `src/identity_reducer.py`):** Filters check-ins with event time strictly after `08:15:00 UTC` and emits the matching records.

### 4.3 Results (Small Dataset)

**Department check-in counts:**

| Department | Count |
|---|---:|
| Computer Science | 3 |
| Mathematics | 3 |
| Physics | 3 |

> Note: The supplied CSV contains three Mathematics check-ins (events 2, 6, 12), so Mathematics = 3.

**Event type counts:**

| Event type | Count |
|---|---:|
| check-in | 9 |
| library-entry | 1 |
| open-course | 2 |

**Late check-ins (after 08:15 UTC):** 4 records  
`S204 Mathematics 2026-11-10T08:20:00Z`, `S411 Computer Science 2026-11-10T08:22:00Z`, `S204 Mathematics 2026-11-10T08:30:00Z`, `S204 Mathematics 2026-11-10T08:40:00Z`.

## 5. Optimization Experiments

### Experiment A - One vs Two Reducers

The department aggregation was executed with `-D mapreduce.job.reduces=1` and `-D mapreduce.job.reduces=2`.

- **Observation:** Both executions produced identical combined results.
- **Output files:** One reducer produced `part-00000`; two reducers produced `part-00000` and `part-00001`.
- **Interpretation:** More reducers do not necessarily improve performance on small datasets due to task scheduling overhead.

### Experiment B - Combiner

The same reducer logic was used as a combiner for the department aggregation (`-combiner "python3 campus_reducer.py"`).

- **Observation:** Final output was identical to the non-combiner run.
- **Measured counters:** Combine input records = 9, combine output records = 6, reduce input records = 6 (the non-combiner run had 9 reduce input records).
- **Interpretation:** A combiner performs local aggregation before shuffle, reducing intermediate data transfer. It is safe here because addition is associative and commutative. Hadoop may run combiners zero, one, or multiple times.

### Experiment C - Map-only Job

The late-check-in mapper was executed with `-D mapreduce.job.reduces=0`.

- **Observation:** Mapper output was written directly as `part-*` files (`part-00000`, `part-00001`); no reducer-side grouping/aggregation occurred.
- **Interpretation:** Map-only jobs are appropriate when filtering/transforming records without aggregation.

### Experiment D - Larger Dataset (10,000 records)

A synthetic dataset was generated with `src/generate_large_dataset.py` (10,000 check-in records distributed cyclically across three departments).

**Expected aggregation:**

| Department | Count |
|---|---:|
| Computer Science | 3334 |
| Mathematics | 3333 |
| Physics | 3333 |

## 6. Experimental Results

Measured on this machine (single-node pseudo-distributed cluster, 8 vCPU, 7.5 GB RAM).

| Experiment | Input | Mappers (actual) | Reducers | Runtime (actual) | Output |
|---|---|---:|---:|---:|---|
| WordCount | 5 lines / 278 B | 2 | 1 | ~61 s | 21 unique words |
| Department aggregation | 12 records | 2 | 1 | ~55 s | 3 departments |
| One reducer | 12 records | 2 | 1 | ~54 s | Same combined counts, 1 part file |
| Two reducers | 12 records | 2 | 2 | ~55 s | Same combined counts, 2 part files |
| Combiner | 12 records | 2 | 1 | ~58 s | Same counts; reduce input 9 -> 6 |
| Map-only late check-ins | 12 records | 2 | 0 | ~47 s | 4 records, `part-*` |
| Large dataset | 10,000 records | 2 | 1 | ~61 s | 3334/3333/3333 |

> Hadoop 3.5 defaults `mapreduce.job.maps` to `2`, so every job launches two map tasks,
> including the 12-record CSV. Mapper count is a scheduling decision, not row count.

## 7. Report Questions

### Q1. Explain the difference between HDFS, YARN and MapReduce.

**HDFS** stores distributed data across the cluster. **YARN** manages cluster resources and schedules applications (ResourceManager allocates, NodeManagers run containers). **MapReduce** is the programming model/runtime for parallel batch processing using map and reduce tasks.

### Q2. Describe the complete data flow.

Input files are read from HDFS and split into input splits. Mapper tasks process records and emit intermediate key-value pairs. The partitioner assigns keys to reducers. During shuffle and sort, intermediate data is transferred and grouped by key. Reducers aggregate values and write final output to HDFS.

### Q3. What are the input and intermediate key-value types?

With default `TextInputFormat`, Hadoop reads each line as a `Text` value with a `LongWritable` byte offset key. In Hadoop Streaming, the offset is discarded and line content is sent to mapper `stdin`. For WordCount, the mapper emits intermediate `(word, 1)` as tab-separated text; the reducer receives `(word, [1,1,...])` after grouping.

### Q4. Explain Shuffle and Sort.

**Shuffle** transfers mapper output to the appropriate reducers over the network. **Sort** orders/group intermediate records by key so all values for the same key arrive together at the same reducer. This guarantees correct aggregation per key.

### Q5. What is the role of a partitioner?

The partitioner determines which reducer receives each intermediate key (typically by hashing the key modulo number of reducers). If the same key went to different reducers, global aggregation for that key would be split and incorrect.

### Q6. Why can a combiner reduce network traffic?

A combiner performs local aggregation on mapper output before shuffle, reducing the number/size of records sent over the network. It is safe for summation because addition is associative and commutative. It is not safe for operations like averaging averages (unless using sum/count pairs).

### Q7. Compare one reducer, two reducers and map-only jobs.

- **One reducer:** All keys aggregated by one task; single output file; simple but can be a bottleneck.
- **Two reducers:** Keys partitioned across two tasks; two output files; parallel reduction but overhead on small inputs.
- **Map-only:** No reduce phase (`reducers=0`); mapper output written directly (`part-m-*`); best for filtering/transformation without aggregation.

### Q8. Why does Hadoop reject an existing output directory?

Hadoop rejects an existing output directory to prevent accidental overwriting or mixing results from different runs. This protects data integrity; users must explicitly remove the old output before rerunning.

### Q9. Explain input splits and mapper tasks.

An input split is a logical chunk of input processed by one mapper task. Large files can be divided into multiple splits (multiple mappers), while small files may produce one split. Mapper count depends on splits/input format, not simply on file count or row count.

### Q10. Compare TP06 Spark Structured Streaming and TP07 Hadoop MapReduce.

| Aspect | Spark Structured Streaming (TP06) | Hadoop MapReduce (TP07) |
|---|---|---|
| Processing model | Continuous/micro-batch stream processing | Batch processing of stored data |
| Data source | Streams (e.g., Kafka) | Files in HDFS |
| Latency | Low/near real-time | Higher, job-based |
| State/time | Windows, watermarking, checkpointing | Typically stateless batch per job |
| Best for | Continuous monitoring and alerts | Large historical batch analysis |

### Q11. Which solution would you choose?

For **continuous campus alerts**, I would choose **Spark Structured Streaming** because it supports ongoing processing with low latency and windowed/stateful operations. For **nightly analysis of a large historical dataset**, I would choose **Hadoop MapReduce** because it is efficient and reliable for large-scale batch processing over stored HDFS data.

### Q12. List two problems encountered and their solutions.

1. **Hadoop installed but not usable from the shell:** `hadoop`, `hdfs` and `yarn` were not on `PATH`, and the site configuration files were still empty, so HDFS had no `fs.defaultFS` and the NameNode storage directories were not configured. **Solution:** Added the `JAVA_HOME`/`HADOOP_HOME` environment exports, configured `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml` and `yarn-site.xml`, formatted the NameNode once, and started HDFS and YARN.
2. **Streaming JAR not found by `find`:** `$HADOOP_HOME` is a symlink (`~/apps/hadoop -> hadoop-3.5.0`), and `find` does not follow symlinks by default, so `STREAMING_JAR` was empty and the job printed `Usage: hadoop jar <jar>`. **Solution:** Used `find -L "$HADOOP_HOME" -name 'hadoop-streaming-*.jar' -print -quit` (the `-L` follows the symlink).

## 8. Conclusion

This practical work demonstrated how Hadoop stores and processes data using HDFS, YARN, and MapReduce. Python Hadoop Streaming scripts were implemented for WordCount and campus analytics. Experiments with reducers, combiners, and map-only jobs illustrated key MapReduce execution behaviors, and the 10,000-record dataset showed how the same pipeline scales to larger batch inputs.
