# TP07 Technical Report

## Scope and execution status

This report accompanies a reproducible implementation of the TP07 jobs and the handout's synthetic input. The Python Streaming programs and the documented Hadoop commands are prepared. No Hadoop/HDFS/YARN cluster was available in the authoring environment, so cluster execution, screenshots, runtime measurements, and job counters have not been collected. Those observations must be captured from the configured lab environment; no results are presented as measured when they were not run.

## Results from the supplied sample data

Counts below are calculated directly from the 12 CSV data rows in `data/campus_events.csv`.

| Job | Result from supplied input | Notes |
| --- | --- | --- |
| WordCount | `data=3`; `hadoop=2`; `mapreduce=2`; `in=1`; `hdfs=1`; `processes=1`; `parallel=1`; `stores=1`; `uses=1`; `mapper=1`; `reducer=1`; `tasks=1`; `and=1`; `makes=1`; `big=1`; `processing=1`; `scalable=1`; `locality=1`; `reduces=1`; `network=1`; `transfer=1` | Lowercased tokens. The handout's expected list incorrectly says `data=4`; the supplied text has three `data` tokens. |
| Check-ins by department | Computer Science = 3; Mathematics = 3; Physics = 3 | Nine check-in rows in total. The handout's expected Mathematics = 2 conflicts with rows 2, 6, and 12, all of which are Mathematics check-ins. |
| Events by type | check-in = 9; open-course = 2; library-entry = 1 | All 12 data rows included. |
| Check-ins strictly after 08:15 UTC | S204 at 08:20, 08:30, and 08:40; S411 at 08:22 | Four records; timestamps are UTC and the threshold is exclusive. |

## Report questions

### 1. HDFS, YARN, and MapReduce

HDFS stores files as replicated blocks across DataNodes; the NameNode manages namespace and block metadata. YARN manages cluster resources and schedules application containers through its ResourceManager and NodeManagers. MapReduce is the batch computation model and runtime that executes map and reduce tasks over input splits and writes output. In short: HDFS stores data, YARN allocates resources, and MapReduce executes this computation.

### 2. Data flow from HDFS input to output

The client places an input file in HDFS. Hadoop's InputFormat divides it into input splits and a RecordReader supplies each mapper with key/value records. Streaming launches the Python mapper and connects records through standard input. Mapper output is tab-separated key/value text. The framework partitions intermediate keys, transfers mapper output, sorts and groups equal keys, and streams each key with its values to a reducer. The reducer writes tab-separated output, which Hadoop stores in a new HDFS output directory as one or more `part-*` files. The output path must not already exist.

### 3. Streaming input and WordCount intermediate pairs

With the default TextInputFormat, a Streaming mapper receives a byte offset as its input key and one input line as its input value, serialized by the Streaming launcher as tab-separated text. The WordCount mapper lowercases each line, extracts `[A-Za-z0-9']+` tokens, and emits `(word, 1)` for every token. The reducer receives each word with its grouped counts and sums them.

### 4. Shuffle and Sort

Shuffle transfers mapper output to reducers according to partition, and sort groups/orders records by key. All values for a key must reach one reducer so the reducer can compute one complete aggregate for that key. Framework sorting is by key; it does not preserve source-file order.

### 5. Partitioner

A partitioner maps each intermediate key to one reducer, commonly with a hash of the key modulo reducer count. It must route the same key consistently to exactly one reducer. If one key is split across reducers, each reducer sees only a partial group, so the output may contain duplicate keys and incomplete aggregates.

### 6. Combiner safety

A combiner performs optional local aggregation near each mapper, reducing intermediate records and network shuffle. It is safe when the operation can be reapplied to partial results without changing the final answer; sum is associative and commutative, so summing partial counts is safe. Hadoop may run a combiner zero, one, or multiple times, so the reducer must still handle original mapper values correctly. Averaging local averages is not safe; carry sum and count instead.

### 7. One reducer, two reducers, and map-only

One reducer produces one reduce output part file and handles all groups; two reducers can process partitions in parallel and usually produce up to two reduce part files, with identical combined department counts. For this tiny sample, startup/shuffle costs can outweigh parallelism. A map-only job writes mapper records directly, without reducer grouping or reduce-side sorting. The code and commands for all three cases are in `README.md`. Actual task counts, runtime, and observed file counts remain unmeasured until run in Hadoop.

### 8. Existing output directory

Hadoop expects a new output path so a successful job cannot silently mix new records with stale output. This protects results from accidental overwrite and preserves clear job outputs. Remove only the specific previous lab output or use a fresh path before rerunning.

### 9. Input splits and mapper tasks

InputFormat creates splits; normally one map task is launched per split, subject to the format and execution setup. A file is not necessarily one mapper: a large splittable file can create several splits, while a small file may fit in one. Some compressed formats are not splittable. Actual counts depend on file size, block size, format, and configuration.

### 10. TP06 streaming versus TP07 batch

TP06 uses Spark Structured Streaming with continuously arriving Kafka events, DataFrame transformations/windows, checkpointed state, and near-real-time latency. TP07 reads bounded files in HDFS and processes them with MapReduce mapper/reducer tasks as a batch; it has job-level execution and task re-execution rather than a continuously maintained streaming query. Streaming is suited to ongoing alerts; batch MapReduce is suited to large historical scans and nightly aggregation.

### 11. Choice of workflow

(a) For continuous campus alerts, choose a streaming workflow such as TP06 Spark Structured Streaming, because it continuously consumes new events and can produce low-latency results. (b) For nightly analysis of a very large historical dataset, choose TP07 MapReduce when the data is already in HDFS and a robust, scalable batch aggregation is appropriate. The best choice still depends on operational latency, ecosystem, and maintenance needs.

### 12. Problems, evidence, and resolution

1. **Handout expected WordCount disagrees with its own text.** Evidence: counting tokens in the five supplied lines gives `data=3` (not 4); `and=1` is present once in “mapper and reducer tasks.” Resolution: keep the mapper aligned with the specified tokenizer and report counts from the actual input rather than encoding the incorrect expected value.
2. **Handout expected department totals disagree with its own CSV.** Evidence: rows 2, 6, and 12 are all Mathematics check-ins, making the sample's department counts 3/3/3. Resolution: preserve the supplied data and the general mapper/reducer logic; document the discrepancy and use counts derived from the CSV.

These are data/handout inconsistencies found by inspection, not Hadoop runtime errors. No cluster failure was observed because Hadoop was not available for this authoring run.

## Optimization and scale results to capture

| Experiment | Input size | Map tasks | Reduce tasks | Runtime | Result / observation |
| --- | --- | --- | --- | --- | --- |
| Department count, default | 12 data rows; exact bytes to record with `wc -c` | Not measured | Default configuration; record actual count | Not measured | Expected aggregate: 3 per department |
| Department count, two reducers | Same sample input | Not measured | 2 configured | Not measured | Combined counts should match; inspect number of `part-r-*` files |
| Department count with combiner | Same sample input | Not measured | Default configuration | Not measured | Compare map output and reduce input counters; combiner execution is optional |
| Late check-ins, map-only | Same sample input | Not measured | 0 | Not measured | Four records expected, with no reducer grouping |
| Department count, generated scale data | 10,000 data rows; record exact bytes | Record from job counters | Record from job counters | Record from YARN/job history | Discuss split/block size, hardware, and task overhead; one run is not a performance claim |

Fill in measured values and observations after running the commands in `README.md`. Save the required HDFS, job output, YARN, and optimization screenshots in `screenshots/`.
