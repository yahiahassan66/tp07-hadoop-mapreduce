# TP07 - Practical Data Processing with Apache Hadoop MapReduce

This project implements the WordCount and smart-campus batch analytics tasks from TP07 using Hadoop Streaming and Python 3. The campus records are synthetic and contain no real attendance data.

## Contents

- `data/wordcount.txt` and `data/campus_events.csv`: the handout's sample inputs.
- `src/`: WordCount, department count, event-type count, late check-in mapper, and identity reducer.
- `scripts/generate_synthetic.py`: reproducible generator for the 10,000-row scale experiment. Generated data is intentionally not committed.
- `report.md`: answers to the report questions and the observed-versus-unmeasured results.
- `screenshots/`: destination for evidence captured from a real Hadoop/YARN run.
- `output/`: destination for optional small local copies of actual Hadoop outputs.

## Requirements

- Linux, WSL2, or the configured university Hadoop environment.
- Apache Hadoop 3.x with HDFS and YARN available; Java compatible with that distribution.
- Python 3.8+ on every machine that may execute a task.
- The Hadoop Streaming JAR that matches the installed Hadoop distribution.

Check your environment first:

```bash
hadoop version
java -version
python3 --version
hdfs dfs -ls /
yarn node -list
find "$HADOOP_HOME" -name 'hadoop-streaming*.jar'
```

Set the exact JAR path found above; do not copy a version-specific example blindly:

```bash
export STREAMING_JAR="/path/to/the-matching-hadoop-streaming.jar"
chmod +x src/*.py scripts/generate_synthetic.py
```

## 1. Prepare HDFS and inspect inputs

```bash
hdfs dfs -mkdir -p "/user/$USER/tp07/input"
hdfs dfs -mkdir -p "/user/$USER/tp07/reference"
hdfs dfs -ls "/user/$USER"
hdfs dfs -df -h /
hdfs dfs -put -f data/wordcount.txt "/user/$USER/tp07/input/"
hdfs dfs -put -f data/campus_events.csv "/user/$USER/tp07/input/"
hdfs dfs -ls "/user/$USER/tp07/input"
hdfs dfs -cat "/user/$USER/tp07/input/wordcount.txt"
hdfs dfs -du -h "/user/$USER/tp07/input"
```

Capture the HDFS listing and displayed WordCount input for the first required screenshot.

## 2. WordCount

```bash
hadoop jar "$STREAMING_JAR" \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input "/user/$USER/tp07/input/wordcount.txt" \
  -output "/user/$USER/tp07/wordcount-output"

hdfs dfs -cat "/user/$USER/tp07/wordcount-output/part-*"
hdfs dfs -get "/user/$USER/tp07/wordcount-output" output/wordcount-output
```

Hadoop refuses an existing output path. For a deliberate rerun, remove only this job's prior output before submitting again:

```bash
hdfs dfs -rm -r "/user/$USER/tp07/wordcount-output"
```

The handout's listed WordCount expected counts contain an error: from the five supplied lines, `data` occurs three times (not four). The token `and` occurs once in “mapper and reducer tasks.” See `report.md` for the reconciliation.

## 3. Campus analytics

### Check-ins by department

```bash
hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv" \
  -output "/user/$USER/tp07/department-counts"
hdfs dfs -cat "/user/$USER/tp07/department-counts/part-*"
```

The sample has three check-in rows for each of Computer Science, Mathematics, and Physics. The handout says Mathematics has two, which conflicts with its own CSV rows; the report records the actual count and evidence.

### All events by event type

```bash
hadoop jar "$STREAMING_JAR" \
  -files src/event_type_mapper.py,src/campus_reducer.py \
  -mapper "python3 event_type_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv" \
  -output "/user/$USER/tp07/event-type-counts"
hdfs dfs -cat "/user/$USER/tp07/event-type-counts/part-*"
```

Expected counts: `check-in = 9`, `open-course = 2`, `library-entry = 1`.

### Check-ins strictly later than 08:15:00 UTC

```bash
hadoop jar "$STREAMING_JAR" \
  -files src/late_checkin_mapper.py,src/identity_reducer.py \
  -mapper "python3 late_checkin_mapper.py" \
  -reducer "python3 identity_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv" \
  -output "/user/$USER/tp07/late-checkins"
hdfs dfs -cat "/user/$USER/tp07/late-checkins/part-*"
```

The expected records are students `S204` (08:20, 08:30, 08:40) and `S411` (08:22). The mapper accepts UTC timestamps ending in `Z` (or an explicit zero offset); its comparison is strict, so a record exactly at 08:15:00 is not late.

## 4. Shuffle, reducers, combiner, and map-only experiments

Use new output locations for each run. The following compares the department aggregation with two reducers and with a combiner:

```bash
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=2 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv" \
  -output "/user/$USER/tp07/department-counts-r2"

hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" \
  -combiner "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv" \
  -output "/user/$USER/tp07/department-counts-combined"
```

Compare part-file counts and the job counters for map output records and reduce input records. A combiner may run zero, one, or multiple times; never rely on it for correctness. Summation is associative and commutative, so the reducer is safe as a combiner for these counts.

Run the late-record extraction as a map-only job by omitting the reducer and setting zero reducers:

```bash
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=0 \
  -files src/late_checkin_mapper.py \
  -mapper "python3 late_checkin_mapper.py" \
  -input "/user/$USER/tp07/input/campus_events.csv" \
  -output "/user/$USER/tp07/late-checkins-map-only"
```

Map-only output goes directly from mapper tasks to output files; there is no reducer-side grouping or sorting. The output file order is not an event-order guarantee.

## 5. Scale experiment (10,000 synthetic rows)

Generate the file locally (it is not checked into this repository):

```bash
python3 scripts/generate_synthetic.py /tmp/campus_events_10000.csv --rows 10000
wc -c /tmp/campus_events_10000.csv
hdfs dfs -mkdir -p "/user/$USER/tp07/scale-input"
hdfs dfs -put -f /tmp/campus_events_10000.csv "/user/$USER/tp07/scale-input/"
hdfs dfs -du -h "/user/$USER/tp07/scale-input"
```

Submit the department job to a fresh output path and record input bytes, map task count, reducer count, elapsed time, and output. Use Hadoop counters or the YARN UI/job history rather than estimating mapper count from row count. A single small run is not evidence of a performance improvement; include block size, hardware, split count, and task startup overhead in the discussion.

## 6. Monitoring and troubleshooting

```bash
yarn application -list
yarn application -status APPLICATION_ID
hdfs dfs -ls "/user/$USER/tp07"
```

When available, inspect the ResourceManager UI at `http://localhost:8088`. Diagnose a missing Streaming JAR by locating the matching distribution JAR; a missing script by checking `-files` and the localized mapper/reducer names; empty output by checking the HDFS input path, header handling, and CSV columns; and a stuck job by checking YARN NodeManagers/resources and application diagnostics. Do not format an existing NameNode.

## Evidence and cleanup

Capture actual screenshots from your configured environment for: HDFS input and file contents, WordCount output, department counts, late-check-in output, YARN application status, and at least two optimization experiments. Save them under `screenshots/` using the filenames listed in `screenshots/README.md`. Do not fabricate screenshots or measurements.

After saving evidence and any output you need, remove only this lab's HDFS directory:

```bash
hdfs dfs -rm -r "/user/$USER/tp07"
```

Never use `hdfs namenode -format` as cleanup. Do not commit Hadoop logs, credentials, virtual environments, temporary files, or generated large datasets.

