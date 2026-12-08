#!/usr/bin/env bash
# TP07 - one-command demo for the pseudo-distributed Hadoop cluster.
# Usage: ./run_demo.sh
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
export HADOOP_HOME="$HOME/apps/hadoop"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export HADOOP_COMMON_HOME="$HADOOP_HOME"
export HADOOP_HDFS_HOME="$HADOOP_HOME"
export HADOOP_MAPRED_HOME="$HADOOP_HOME"
export HADOOP_YARN_HOME="$HADOOP_HOME"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"

cd "$(dirname "$0")"
mkdir -p output

# Format the NameNode only on a completely fresh install.
if [ ! -f "$HOME/hadoop-data/hdfs/namenode/current/VERSION" ]; then
  echo ">>> Formatting a fresh NameNode"
  mkdir -p "$HOME"/hadoop-data/{tmp,hdfs/namenode,hdfs/datanode}
  hdfs namenode -format -nonInteractive
fi

# Start the cluster only if it is not already running.
if ! jps | grep -qw NameNode; then
  echo ">>> Starting HDFS"
  start-dfs.sh
fi
if ! jps | grep -qw ResourceManager; then
  echo ">>> Starting YARN"
  start-yarn.sh
fi

# Wait until HDFS has left safe mode.
for _ in $(seq 1 30); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'Safe mode is OFF'; then
    break
  fi
  sleep 2
done

STREAMING_JAR="$(find -L "$HADOOP_HOME" -name 'hadoop-streaming-*.jar' -print -quit)"
if [ -z "$STREAMING_JAR" ]; then
  echo "ERROR: hadoop-streaming jar not found" >&2
  exit 1
fi

# Prepare HDFS input.
hdfs dfs -mkdir -p "/user/$USER/tp07/input" "/user/$USER/tp07/reference" "/user/$USER/tp07/large-input"
hdfs dfs -put -f data/wordcount.txt data/campus_events.csv "/user/$USER/tp07/input/"

if [ ! -f data/campus_events_10000.csv ]; then
  python3 src/generate_large_dataset.py
fi
hdfs dfs -put -f data/campus_events_10000.csv "/user/$USER/tp07/large-input/"

run_job() {
  local name="$1"
  shift
  hdfs dfs -rm -r -f "/user/$USER/tp07/$name" >/dev/null 2>&1 || true
  echo ">>> Running $name"
  local start end
  start=$(date +%s)
  hadoop jar "$STREAMING_JAR" "$@" -output "/user/$USER/tp07/$name" >"output/$name.log" 2>&1
  end=$(date +%s)
  hdfs dfs -cat "/user/$USER/tp07/$name/part-*" >"output/$name.tsv"
  echo "    finished in $((end - start))s"
}

# Task 2 - WordCount
run_job wordcount \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input "/user/$USER/tp07/input/wordcount.txt"

# Task 3A - check-ins by department
run_job department-counts \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

# Task 3B - events by type
run_job event-type-counts \
  -files src/event_type_mapper.py,src/campus_reducer.py \
  -mapper "python3 event_type_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

# Task 3C - late check-ins after 08:15 UTC
run_job late-checkins \
  -files src/campus_late_mapper.py,src/identity_reducer.py \
  -mapper "python3 campus_late_mapper.py" \
  -reducer "python3 identity_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

# Task 4A - one reducer vs two reducers
run_job department-counts-r1 \
  -D mapreduce.job.reduces=1 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

run_job department-counts-r2 \
  -D mapreduce.job.reduces=2 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

# Task 4B - combiner
run_job department-counts-combiner \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -combiner "python3 campus_reducer.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

# Task 4C - map-only job
run_job late-checkins-map-only \
  -D mapreduce.job.reduces=0 \
  -files src/campus_late_mapper.py \
  -mapper "python3 campus_late_mapper.py" \
  -input "/user/$USER/tp07/input/campus_events.csv"

# Task 4D - 10,000-record dataset
run_job large-results \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "/user/$USER/tp07/large-input/campus_events_10000.csv"

echo
echo "=== RESULTS ==="
for f in output/wordcount.tsv \
         output/department-counts.tsv \
         output/event-type-counts.tsv \
         output/late-checkins.tsv \
         output/department-counts-r1.tsv \
         output/department-counts-r2.tsv \
         output/department-counts-combiner.tsv \
         output/late-checkins-map-only.tsv \
         output/large-results.tsv; do
  echo "--- $f"
  cat "$f"
done
