# TP07 - Practical Data Processing with Apache Hadoop MapReduce

Complete TP07 project for processing data with **Apache Hadoop MapReduce** using **Python Hadoop Streaming** on a single-node pseudo-distributed cluster (Omarchy / Arch Linux).

This repository includes:
- HDFS-ready input datasets
- WordCount mapper/reducer
- Campus analytics mappers/reducers (3 objectives)
- Optimization experiments (reducers, combiner, map-only)
- 10,000-record synthetic dataset generator
- Technical report template with analysis questions

## Quick Start (this machine is already configured)

Open a new terminal (or run `source ~/.bashrc`), then from the project root:

```bash
cd ~/Projects/tp07-hadoop-mapreduce
./run_demo.sh
```

The script starts HDFS/YARN if needed, loads the input files into HDFS, runs **every
TP07 job** (WordCount, campus analytics, reducer/combiner/map-only experiments and
the 10,000-record job), and saves each result in `output/`. A full run takes about
8-10 minutes on this machine. If the cluster is already running, it reuses it.

Useful web UIs while the demo runs:

- HDFS NameNode: http://localhost:9870
- YARN ResourceManager: http://localhost:8088

## Project Structure

```text
tp07-hadoop-mapreduce/
├── data/
│   ├── wordcount.txt
│   └── campus_events.csv
├── src/
│   ├── wc_mapper.py
│   ├── wc_reducer.py
│   ├── campus_mapper.py
│   ├── campus_reducer.py
│   ├── event_type_mapper.py
│   ├── campus_late_mapper.py
│   ├── identity_reducer.py
│   └── generate_large_dataset.py
├── output/
│   └── .gitkeep
├── screenshots/
│   └── .gitkeep
├── run_demo.sh
├── .gitignore
├── README.md
└── report.md
```

## Environment

| Component | Recommended version / value |
|---|---|
| OS | Omarchy Linux (Arch Linux) |
| Hadoop | 3.5.0 |
| Java | OpenJDK 17 |
| Python | 3.8+ (system Python is fine) |
| Mode | Single-node pseudo-distributed cluster |

## 1) Install Dependencies (Arch / Omarchy)

```bash
sudo pacman -Syu
sudo pacman -S --needed jdk17-openjdk openssh rsync git curl tree

sudo archlinux-java set java-17-openjdk
java -version
python3 --version
git --version
```

## 2) Install Hadoop 3.5.0

```bash
mkdir -p ~/apps ~/Downloads
cd ~/Downloads

curl -fLO https://downloads.apache.org/hadoop/common/stable/hadoop-3.5.0.tar.gz
curl -fLO https://downloads.apache.org/hadoop/common/stable/hadoop-3.5.0.tar.gz.sha512
sha512sum -c hadoop-3.5.0.tar.gz.sha512

tar -xzf hadoop-3.5.0.tar.gz -C ~/apps
ln -sfn ~/apps/hadoop-3.5.0 ~/apps/hadoop
```

Add environment variables to your shell RC (`~/.zshrc` or `~/.bashrc`):

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
export HADOOP_HOME="$HOME/apps/hadoop"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export HADOOP_COMMON_HOME="$HADOOP_HOME"
export HADOOP_HDFS_HOME="$HADOOP_HOME"
export HADOOP_MAPRED_HOME="$HADOOP_HOME"
export HADOOP_YARN_HOME="$HADOOP_HOME"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
```

Reload and configure Hadoop Java:

```bash
source ~/.zshrc   # or: source ~/.bashrc
echo 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk' >> "$HADOOP_HOME/etc/hadoop/hadoop-env.sh"
hadoop version
```

## 3) Configure Passwordless SSH

```bash
sudo systemctl enable --now sshd
mkdir -p ~/.ssh && chmod 700 ~/.ssh
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
ssh localhost   # accept host key, then exit
```

## 4) Configure Hadoop (Pseudo-distributed)

Create HDFS data dirs:

```bash
mkdir -p ~/hadoop-data/hdfs/namenode ~/hadoop-data/hdfs/datanode
```

Edit `$HADOOP_HOME/etc/hadoop/core-site.xml`:

```xml
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://localhost:9000</value>
  </property>
</configuration>
```

Edit `$HADOOP_HOME/etc/hadoop/hdfs-site.xml` (replace `YOUR_USERNAME`):

```xml
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>file:///home/YOUR_USERNAME/hadoop-data/hdfs/namenode</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>file:///home/YOUR_USERNAME/hadoop-data/hdfs/datanode</value>
  </property>
</configuration>
```

Edit `$HADOOP_HOME/etc/hadoop/mapred-site.xml` (replace `YOUR_USERNAME`):

```xml
<configuration>
  <property>
    <name>mapreduce.framework.name</name>
    <value>yarn</value>
  </property>
  <property>
    <name>mapreduce.application.classpath</name>
    <value>/home/YOUR_USERNAME/apps/hadoop/share/hadoop/mapreduce/*:/home/YOUR_USERNAME/apps/hadoop/share/hadoop/mapreduce/lib/*</value>
  </property>
</configuration>
```

Edit `$HADOOP_HOME/etc/hadoop/yarn-site.xml`:

```xml
<configuration>
  <property>
    <name>yarn.nodemanager.aux-services</name>
    <value>mapreduce_shuffle</value>
  </property>
  <property>
    <name>yarn.nodemanager.env-whitelist</name>
    <value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_HOME,PATH,LANG,TZ,HADOOP_MAPRED_HOME</value>
  </property>
</configuration>
```

Format NameNode (**once only**, on a fresh setup):

```bash
hdfs namenode -format
```

Start services:

```bash
start-dfs.sh
start-yarn.sh
jps
```

Expected `jps` processes: `NameNode`, `DataNode`, `SecondaryNameNode`, `ResourceManager`, `NodeManager`, `Jps`.

Web UIs:
- HDFS NameNode: http://localhost:9870
- YARN ResourceManager: http://localhost:8088

## 5) Prepare HDFS Input

From the project root:

```bash
hdfs dfs -mkdir -p /user/$USER/tp07/input
hdfs dfs -mkdir -p /user/$USER/tp07/reference

hdfs dfs -put -f data/wordcount.txt /user/$USER/tp07/input/
hdfs dfs -put -f data/campus_events.csv /user/$USER/tp07/input/

hdfs dfs -ls /user/$USER/tp07/input
hdfs dfs -cat /user/$USER/tp07/input/wordcount.txt
```

Set the Streaming JAR path:

```bash
export STREAMING_JAR="$(find -L "$HADOOP_HOME" -name 'hadoop-streaming-*.jar' -print -quit)"
echo "$STREAMING_JAR"
```

> If a job fails because the output directory exists, remove it first: `hdfs dfs -rm -r /user/$USER/tp07/<output-dir>`

## 6) Run the Jobs

### Task 2 - WordCount

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/wordcount-output

hadoop jar "$STREAMING_JAR" \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input /user/$USER/tp07/input/wordcount.txt \
  -output /user/$USER/tp07/wordcount-output

hdfs dfs -cat /user/$USER/tp07/wordcount-output/part-*
```

### Task 3A - Check-ins by Department

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/department-counts

hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts

hdfs dfs -cat /user/$USER/tp07/department-counts/part-*
```

### Task 3B - Count Events by Type

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/event-type-counts

hadoop jar "$STREAMING_JAR" \
  -files src/event_type_mapper.py,src/campus_reducer.py \
  -mapper "python3 event_type_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/event-type-counts

hdfs dfs -cat /user/$USER/tp07/event-type-counts/part-*
```

### Task 3C - Late Check-ins After 08:15 UTC (Map-only style with identity reducer)

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/late-checkins

hadoop jar "$STREAMING_JAR" \
  -files src/campus_late_mapper.py,src/identity_reducer.py \
  -mapper "python3 campus_late_mapper.py" \
  -reducer "python3 identity_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/late-checkins

hdfs dfs -cat /user/$USER/tp07/late-checkins/part-*
```

### Task 4A - One Reducer vs Two Reducers

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/department-counts-r1 /user/$USER/tp07/department-counts-r2

hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=1 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts-r1

hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=2 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts-r2

hdfs dfs -ls /user/$USER/tp07/department-counts-r1
hdfs dfs -ls /user/$USER/tp07/department-counts-r2
hdfs dfs -cat /user/$USER/tp07/department-counts-r2/part-* | sort
```

### Task 4B - Combiner

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/department-counts-combiner

hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -combiner "python3 campus_reducer.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts-combiner

hdfs dfs -cat /user/$USER/tp07/department-counts-combiner/part-*
```

### Task 4C - Map-only Job

```bash
hdfs dfs -rm -r -f /user/$USER/tp07/late-checkins-map-only

hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=0 \
  -files src/campus_late_mapper.py \
  -mapper "python3 campus_late_mapper.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/late-checkins-map-only

hdfs dfs -ls /user/$USER/tp07/late-checkins-map-only
hdfs dfs -cat /user/$USER/tp07/late-checkins-map-only/part-*
```

### Task 4D - 10,000-record Dataset

```bash
python3 src/generate_large_dataset.py
wc -l data/campus_events_10000.csv

hdfs dfs -mkdir -p /user/$USER/tp07/large-input
hdfs dfs -put -f data/campus_events_10000.csv /user/$USER/tp07/large-input/

hdfs dfs -rm -r -f /user/$USER/tp07/large-results
SECONDS=0
hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/large-input/campus_events_10000.csv \
  -output /user/$USER/tp07/large-results
echo "Elapsed time: $SECONDS seconds"

hdfs dfs -cat /user/$USER/tp07/large-results/part-*
```

## 7) Showcase / Expected Results

### WordCount (`data/wordcount.txt`)

```text
and	1
big	1
data	4
hadoop	2
hdfs	1
in	2
locality	1
makes	1
mapper	1
mapreduce	2
network	1
parallel	1
processes	1
processing	1
reducer	1
reduces	1
scalable	1
stores	1
tasks	1
transfer	1
uses	1
```

### Campus Analytics - Department Check-ins (Objective A)

```text
Computer Science	3
Mathematics	3
Physics	3
```

> Note: The supplied CSV contains 3 Mathematics check-ins (events 2, 6, 12), so Mathematics = 3.

### Campus Analytics - Event Type Counts (Objective B)

```text
check-in	9
library-entry	1
open-course	2
```

### Campus Analytics - Late Check-ins After 08:15 UTC (Objective C)

```text
S204	Mathematics	2026-11-10T08:20:00Z
S411	Computer Science	2026-11-10T08:22:00Z
S204	Mathematics	2026-11-10T08:30:00Z
S204	Mathematics	2026-11-10T08:40:00Z
```

### Reducers / Combiner / Map-only

| Experiment | Expected observation |
|---|---|
| 1 reducer | Single output file: `part-00000` |
| 2 reducers | Two output files: `part-00000`, `part-00001`; combined counts identical |
| Combiner | Same final counts; combine input 9 records -> 6 combine output records, reduce input 6 (vs 9) |
| Map-only (`-D mapreduce.job.reduces=0`) | Mapper output written directly; no reducer-side aggregation |

### Large Dataset (10,000 records)

```text
Computer Science	3334
Mathematics	3333
Physics	3333
```

> Hadoop 3.5 defaults `mapreduce.job.maps` to `2`, so jobs show **2 map tasks** even
> for the 12-record CSV. Mapper count is a scheduling decision, not the number of rows.

## 8) Monitoring & Troubleshooting

```bash
# YARN applications
yarn application -list -appStates ALL

# Application status
yarn application -status <application_id>

# YARN logs
yarn logs -applicationId <application_id>

# HDFS checks
hdfs dfs -ls /user/$USER/tp07
jps
```

Common issues:

| Problem | Fix |
|---|---|
| Output directory already exists | `hdfs dfs -rm -r /user/$USER/tp07/<output>` |
| Streaming JAR not found | Re-run `find -L "$HADOOP_HOME" -name 'hadoop-streaming-*.jar'` |
| Permission denied / script not found | `chmod +x src/*.py` and confirm `-files` paths |
| YARN shows no NodeManager | Check `jps`, review YARN config, restart with `stop-yarn.sh && start-yarn.sh` |
| Wrong results | Check CSV header handling, event type filter, and timestamp comparison |

## 9) Screenshots to Capture

Save screenshots in `screenshots/`:

- `01-hdfs.png` - HDFS input listing / file content
- `02-wordcount.png` - WordCount output
- `03-department-counts.png` - Department aggregation output
- `04-late-checkins.png` - Late check-ins output
- `05-yarn-status.png` - YARN application list/status
- `06-reducers.png` - 1 reducer vs 2 reducers comparison
- `07-combiner.png` - Combiner counters/output

## 10) Cleanup

```bash
stop-yarn.sh
stop-dfs.sh

# Optional: remove TP07 HDFS data after saving evidence
hdfs dfs -rm -r /user/$USER/tp07
```

> Never run `hdfs namenode -format` as cleanup.

## Deliverables Checklist

- [ ] Python mapper/reducer source files (`src/`)
- [ ] Input data files (`data/wordcount.txt`, `data/campus_events.csv`)
- [ ] `README.md` with environment and execution instructions
- [ ] Screenshots in `screenshots/`
- [ ] `report.md` with answers and experimental results
- [ ] Project pushed to GitHub (without generated large CSV/logs)

## References

- [Hadoop Single Node Cluster](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/SingleCluster.html)
- [Hadoop Streaming](https://hadoop.apache.org/docs/current/hadoop-streaming/HadoopStreaming.html)
- [Hadoop Commands Reference](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/CommandsManual.html)
