# OpenGemini Flink Connector Benchmark Guide

This guide explains how to set up and run performance benchmarks for the OpenGemini Flink Connector.

## Prerequisites

- Java 8+ with JDK (not just JRE) - `jps` command is required
- Maven 3.6+
- Apache Flink 1.17.2 (running cluster)
- OpenGemini database (running and accessible)
- Linux environment (for async-profiler CPU flame graphs)

## Setup Instructions

### 1. Clone the Benchmark Repository

```bash
git clone https://github.com/PeterZh6/opengemini-flink-connector-benchmark
cd opengemini-flink-connector-benchmark
```

### 2. Clone and Install the Connector

```bash
# Clone the main connector repository
git clone https://github.com/openGemini/openGemini-Flink-Connector
cd openGemini-Flink-Connector

# Install the connector to local Maven repository
mvn clean install -DskipTests

# Return to benchmark directory
cd ../opengemini-flink-connector-benchmark
```

### 3. Build the Benchmark JAR

```bash
mvn clean package
```

This will create `target/connector-benchmark-1.0.0.jar` (or similar version).

### 4. Configure the Benchmark Script

Edit the `run_benchmark.sh` file and update the following paths:

```bash
# Update these paths according to your setup
FLINK_HOME="/path/to/your/flink-1.17.2"
BENCHMARK_JAR="/path/to/benchmark/target/connector-benchmark-1.0.0.jar" 
RESULTS_DIR="/path/to/store/benchmark-results-$(date +%Y%m%d-%H%M%S)"
```

### 5. Make the Script Executable

```bash
chmod +x run_benchmark.sh
```

## Running the Benchmark

### Start Required Services

Ensure both Flink and OpenGemini are running:

```bash
# Start Flink cluster
$FLINK_HOME/bin/start-cluster.sh

# Verify Flink is running
curl http://localhost:8081

# Verify OpenGemini is running  
curl http://localhost:8086/ping
```

### Execute the Benchmark

```bash
./run_benchmark.sh
```

The benchmark will:
- Run multiple test configurations automatically
- Generate CPU flame graphs for performance analysis
- Monitor throughput in real-time
- Create detailed reports with metrics

## Benchmark Output

The benchmark creates a timestamped results directory containing:

- **`report.md`** - Comprehensive benchmark report with performance summary
- **`flamegraph-*.html`** - Interactive CPU flame graphs for each test configuration
- **`metrics-*-realtime.jsonl`** - Real-time throughput data during tests
- **`metrics-*-final.json`** - Final summary statistics for each configuration
- **`benchmark.log`** - Detailed execution log

## Customizing the Benchmark

### Modifying Test Parameters

Edit `run_benchmark.sh` to adjust test configurations:

```bash
# Test configurations
declare -a RPS_VALUES=(100000 500000)      # Records per second targets
declare -a BATCH_SIZES=(5000 10000)        # Batch sizes to test
declare -a FLUSH_INTERVALS=(300)           # Flush intervals in milliseconds  
declare -a PARALLELISMS=(4 8)              # Parallelism levels

# Test duration
TEST_DURATION=30  # Duration per test in seconds
```

### Using Different Flink Jobs

The benchmark supports multiple job types. Modify `pom.xml` in the `<build><plugins>` section:

```xml
<transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
    <mainClass>org.opengemini.benchmark.BenchmarkJobLineProtocol</mainClass>
    <!-- Alternative job classes: -->
    <!-- <mainClass>org.opengemini.benchmark.BenchmarkJobPoint</mainClass> -->
    <!-- <mainClass>org.opengemini.benchmark.DataGeneratorSpeedTest</mainClass> -->
</transformer>
```

After changing the main class, rebuild with `mvn clean package`.

## Understanding the Test Logic

### Data Generator

The `DataGenerator` class creates synthetic IoT sensor data:

- **Multi-threaded**: Each Flink source subtask generates data independently
- **Realistic data**: Temperature, humidity, and pressure values with random variations
- **Geographic distribution**: Rotates through 4 regions (us-east, us-west, eu-central, asia-pacific)
- **Sensor naming**: Uses format `sensor_{taskIndex}_{counter}` for unique identification
- **Progress monitoring**: Prints generation statistics every 100,000 records

### Test Data Structure

The `TestData` class represents a single sensor reading:

```java
// Fields
long timestamp;      // Current timestamp in milliseconds
String sensorId;     // Unique sensor identifier  
String region;       // Geographic region
double temperature;  // Temperature (20-30°C range)
double humidity;     // Humidity (40-60% range) 
double pressure;     // Atmospheric pressure (1000-1050 hPa range)
```

**Record size**: Approximately 132 bytes per record (used for MB/s calculations)

### Benchmark Job Flow

1. **Data Generation**: Creates continuous stream of sensor readings
2. **Data Conversion**: Transforms data to OpenGemini LineProtocol format
3. **Batching**: Accumulates records based on batch size and flush interval
4. **Writing**: Sends batches to OpenGemini via HTTP API
5. **Monitoring**: Tracks throughput and latency metrics

## Important Notes

- **RPS Parameter**: The `--rps` parameter in the job arguments is not actively used - the data generator runs at maximum speed
- **CPU Profiling**: Requires async-profiler and generates flame graphs automatically
- **Database Cleanup**: The script automatically clears previous test data between runs
- **Checkpointing**: Configured for at-least-once processing with 60-second checkpoint intervals

## Troubleshooting

**Job submission fails**: 
- Verify Flink cluster is running and accessible
- Check that the benchmark JAR path is correct
- Ensure sufficient TaskManager slots are available

**OpenGemini connection issues**:
- Confirm OpenGemini is running on localhost:8086
- Check that the benchmark database exists and is accessible
- Verify network connectivity and firewall settings

**Profiling fails**:
- Ensure async-profiler is compatible with your system
- Check that the TaskManager process is running and accessible
- Verify sufficient permissions for process profiling