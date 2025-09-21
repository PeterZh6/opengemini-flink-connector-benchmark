#!/bin/bash

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Configuration
FLINK_HOME="${FLINK_HOME:-/home/peterzh/osp/playground/flink-1.17.2}"
BENCHMARK_JAR="/home/peterzh/osp/playground/benchmark/target/connector-benchmark-1.0.0.jar"
RESULTS_DIR="/home/peterzh/osp/playground/benchmark-results-$(date +%Y%m%d-%H%M%S)"
LOG_FILE="$RESULTS_DIR/benchmark.log"

# Async-profiler path
ASYNC_PROFILER_HOME="${ASYNC_PROFILER_HOME:-./async-profiler-2.9-linux-x64}"

# Global variables for cleanup
CURRENT_JOB_ID=""
PROFILER_PID=""

# Test configurations - REDUCED FOR FASTER TESTING
# Total: 2×2×1×2 = 8 tests (under 10 as requested)
declare -a RPS_VALUES=(100000 500000)
declare -a BATCH_SIZES=(5000 10000)
declare -a FLUSH_INTERVALS=(300)  # Only one value to reduce tests
declare -a PARALLELISMS=(4 8)

# Reduced test duration for faster results
TEST_DURATION=${TEST_DURATION:-30}  # Reduced from 120 to 30 seconds

# Functions
log() {
    echo -e "${GREEN}[$(date +'%Y-%m-%d %H:%M:%S')]${NC} $1" | tee -a "$LOG_FILE"
}

error() {
    echo -e "${RED}[ERROR]${NC} $1" | tee -a "$LOG_FILE"
}

warn() {
    echo -e "${YELLOW}[WARN]${NC} $1" | tee -a "$LOG_FILE"
}

info() {
    echo -e "${BLUE}[INFO]${NC} $1" | tee -a "$LOG_FILE"
}

success() {
    echo -e "${CYAN}[SUCCESS]${NC} $1" | tee -a "$LOG_FILE"
}

# Enhanced cleanup function with profiler handling
cleanup() {
    warn "Received interrupt signal, cleaning up..."
    
    # Wait for profiler to finish if running
    if [ -n "$PROFILER_PID" ] && kill -0 $PROFILER_PID 2>/dev/null; then
        info "Waiting for profiler to complete (max 10 seconds)..."
        local wait_count=0
        while kill -0 $PROFILER_PID 2>/dev/null && [ $wait_count -lt 10 ]; do
            sleep 1
            wait_count=$((wait_count + 1))
        done
        
        if kill -0 $PROFILER_PID 2>/dev/null; then
            warn "Stopping profiler..."
            kill -TERM $PROFILER_PID 2>/dev/null || true
            sleep 2
        fi
    fi
    
    # Cancel current running job
    if [ -n "$CURRENT_JOB_ID" ]; then
        info "Cancelling current job: $CURRENT_JOB_ID"
        $FLINK_HOME/bin/flink cancel "$CURRENT_JOB_ID" 2>/dev/null || true
    fi
    
    # Cancel all other running jobs
    local all_jobs=$(curl -s "http://localhost:8081/jobs" | jq -r '.jobs[] | select(.status == "RUNNING") | .id')
    
    if [ -n "$all_jobs" ]; then
        for job_id in $all_jobs; do
            info "Cancelling job $job_id"
            $FLINK_HOME/bin/flink cancel $job_id 2>/dev/null || true
        done
        sleep 5
    fi
    
    # Generate partial report if we have results
    if [ -d "$RESULTS_DIR" ] && ls "$RESULTS_DIR"/metrics-*-final.json 1> /dev/null 2>&1; then
        info "Generating partial report with completed tests..."
        generate_report
    fi
    
    exit 130
}

# Set up signal handlers
trap cleanup SIGINT SIGTERM

# Check prerequisites (enhanced with async-profiler check)
check_prerequisites() {
    log "Checking prerequisites..."
    
    # Check Flink
    if [ ! -d "$FLINK_HOME" ]; then
        error "Flink not found at $FLINK_HOME"
        exit 1
    fi
    
    # Check JAR
    if [ ! -f "$BENCHMARK_JAR" ]; then
        error "Benchmark JAR not found at $BENCHMARK_JAR"
        error "Please run: mvn clean package"
        exit 1
    fi
    
    # Check async-profiler
    if [ ! -f "$ASYNC_PROFILER_HOME/profiler.sh" ]; then
        warn "async-profiler not found at $ASYNC_PROFILER_HOME"
        warn "Downloading async-profiler..."
        wget -q https://github.com/async-profiler/async-profiler/releases/download/v2.9/async-profiler-2.9-linux-x64.tar.gz
        tar -xzf async-profiler-2.9-linux-x64.tar.gz
        rm async-profiler-2.9-linux-x64.tar.gz
        success "async-profiler downloaded and extracted"
    fi
    
    # Check if Flink is running
    if ! curl -s http://localhost:8081 > /dev/null; then
        warn "Flink not running, starting..."
        $FLINK_HOME/bin/start-cluster.sh
        sleep 5
    fi
    
    # Check OpenGemini
    if ! curl -s http://localhost:8086/ping > /dev/null; then
        error "OpenGemini not running. Please start it first."
        exit 1
    fi
    
    # Check jps for finding Java processes
    if ! command -v jps &> /dev/null; then
        error "jps not found. Please ensure JDK is installed and in PATH"
        exit 1
    fi
    
    # Create/verify benchmark database
    curl -s -X POST "http://localhost:8086/query" \
        --data-urlencode "q=CREATE DATABASE IF NOT EXISTS benchmark" > /dev/null
    
    # Clear previous data
    info "Clearing previous benchmark data..."
    curl -s -X POST "http://localhost:8086/query" \
        --data-urlencode "db=benchmark" \
        --data-urlencode "q=DROP MEASUREMENT sensor_data" > /dev/null 2>&1
    
    log "Prerequisites check completed"
}

# Get OpenGemini count
get_record_count() {
    local response=$(curl -s -G "http://localhost:8086/query" \
        --data-urlencode "db=benchmark" \
        --data-urlencode "q=SELECT count(*) FROM sensor_data" 2>/dev/null)
    
    if [ $? -eq 0 ]; then
        echo "$response" | jq -r '.results[0].series[0].values[0][1] // 0' 2>/dev/null || echo "0"
    else
        echo "0"
    fi
}

# Monitor job using OpenGemini queries
monitor_job() {
    local job_id=$1
    local duration=$2
    local config_name=$3
    
    log "Monitoring job $job_id for $duration seconds..."
    
    local start_time=$(date +%s)
    local metrics_file="$RESULTS_DIR/metrics-$config_name-realtime.jsonl"
    
    # Get initial count
    local init_count=$(get_record_count)
    local prev_count=$init_count
    local prev_time=$start_time
    
    # Initialize stats
    local max_throughput=0
    local min_throughput=999999999
    local total_throughput=0
    local sample_count=0
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $duration ]; then
            break
        fi
        
        # Get current count
        local current_count=$(get_record_count)
        
        # Calculate throughput
        local time_diff=$((current_time - prev_time))
        local count_diff=$((current_count - prev_count))
        local instant_throughput=0
        
        if [ $time_diff -gt 0 ]; then
            instant_throughput=$((count_diff / time_diff))
        fi
        
        # Calculate overall throughput
        local total_written=$((current_count - init_count))
        local overall_throughput=0
        if [ $elapsed -gt 0 ]; then
            overall_throughput=$((total_written / elapsed))
        fi
        
        # Update statistics
        if [ $instant_throughput -gt $max_throughput ]; then
            max_throughput=$instant_throughput
        fi
        if [ $instant_throughput -lt $min_throughput ] && [ $instant_throughput -gt 0 ]; then
            min_throughput=$instant_throughput
        fi
        total_throughput=$((total_throughput + instant_throughput))
        sample_count=$((sample_count + 1))
        
        # Calculate MB/s (assuming 132 bytes per record)
        local mbps=$(echo "scale=2; $overall_throughput * 132 / 1048576" | bc 2>/dev/null || echo "0")
        
        # Display progress
        printf "\r[%3d/%3d sec] Written: %'d | Avg: %'d rps (%.2f MB/s) | Current: %'d rps | Max: %'d rps" \
            $elapsed $duration $total_written $overall_throughput $mbps $instant_throughput $max_throughput
        
        # Save to file
        echo "{\"timestamp\": $current_time, \"elapsed\": $elapsed, \"total_written\": $total_written, \"instant_throughput\": $instant_throughput, \"overall_throughput\": $overall_throughput}" >> "$metrics_file"
        
        # Update previous values
        prev_count=$current_count
        prev_time=$current_time
        
        sleep 3  # Reduced from 5 to 3 for more responsive monitoring
    done
    
    echo "" # New line after progress
    
    # Calculate final statistics
    local final_count=$(get_record_count)
    local total_written=$((final_count - init_count))
    local avg_throughput=$((total_written / duration))
    local avg_mbps=$(echo "scale=2; $avg_throughput * 132 / 1048576" | bc 2>/dev/null || echo "0")
    
    # Save final metrics
    local final_metrics_file="$RESULTS_DIR/metrics-$config_name-final.json"
    cat > "$final_metrics_file" << EOF
{
    "config": "$config_name",
    "duration": $duration,
    "total_written": $total_written,
    "avg_throughput": $avg_throughput,
    "avg_mbps": $avg_mbps,
    "max_throughput": $max_throughput,
    "min_throughput": $min_throughput,
    "final_count": $final_count
}
EOF
    
    success "Test completed: $config_name - ${avg_throughput} rps (${avg_mbps} MB/s)"
}

# Run single test (with flame graph support)
run_test() {
    local rps=$1
    local batch_size=$2
    local flush_interval=$3
    local parallelism=$4
    
    local config_name="rps${rps}-batch${batch_size}-flush${flush_interval}-p${parallelism}"
    log "Starting test: $config_name"
    
    # Clear previous data
    info "Clearing previous test data..."
    curl -s -X POST "http://localhost:8086/query" \
        --data-urlencode "db=benchmark" \
        --data-urlencode "q=DROP MEASUREMENT sensor_data" > /dev/null 2>&1
    sleep 2
    
    # Submit job
    info "Submitting Flink job..."
    local job_output=$($FLINK_HOME/bin/flink run -d -p $parallelism "$BENCHMARK_JAR" \
        --rps $rps \
        --source.parallelism $parallelism \
        --sink.parallelism $parallelism \
        --batch.size $batch_size \
        --flush.interval $flush_interval \
        2>&1)
    
    # Extract job ID and set global variable
    CURRENT_JOB_ID=$(echo "$job_output" | grep -oP 'JobID \K[a-f0-9]+' || true)
    
    if [ -z "$CURRENT_JOB_ID" ]; then
        error "Failed to submit job. Output: $job_output"
        return 1
    fi
    
    log "Job submitted with ID: $CURRENT_JOB_ID"
    
    # Wait for job to start processing
    info "Waiting for job to initialize..."
    sleep 5
    
    # Verify job is running
    local job_state=$(curl -s "http://localhost:8081/jobs/$CURRENT_JOB_ID" | jq -r '.state' 2>/dev/null || echo "UNKNOWN")
    if [ "$job_state" != "RUNNING" ]; then
        error "Job is not running. State: $job_state"
        CURRENT_JOB_ID=""
        return 1
    fi
    
    # Start CPU profiling with async-profiler
    local tm_pid=$(jps | grep TaskManagerRunner | head -1 | awk '{print $1}')
    
    if [ -n "$tm_pid" ]; then
        info "Starting CPU profiling for TaskManager PID: $tm_pid"
        
        # Calculate profiling duration (5 seconds less than test duration, minimum 15 seconds)
        local profile_duration=$((TEST_DURATION - 5))
        if [ $profile_duration -lt 15 ]; then
            profile_duration=15
        fi
        
        # Start async-profiler in background
        $ASYNC_PROFILER_HOME/profiler.sh \
            -d $profile_duration \
            -f "$RESULTS_DIR/flamegraph-$config_name.html" \
            -e cpu \
            -i 1ms \
            --title "CPU Profile: $config_name" \
            $tm_pid &
        PROFILER_PID=$!
        
        success "Profiler started (PID: $PROFILER_PID, Duration: ${profile_duration}s)"
    else
        warn "Could not find TaskManager process for profiling"
    fi
    
    # Monitor job
    monitor_job $CURRENT_JOB_ID $TEST_DURATION $config_name
    
    # Wait for profiler to complete if still running
    if [ -n "$PROFILER_PID" ] && kill -0 $PROFILER_PID 2>/dev/null; then
        info "Waiting for profiler to finish..."
        wait $PROFILER_PID || true
        
        # Check if flame graph was generated
        if [ -f "$RESULTS_DIR/flamegraph-$config_name.html" ]; then
            success "Flame graph generated: flamegraph-$config_name.html"
        else
            warn "Flame graph generation may have failed"
        fi
    fi
    
    # Clear profiler PID
    PROFILER_PID=""
    
    # Cancel job
    info "Cancelling job..."
    $FLINK_HOME/bin/flink cancel $CURRENT_JOB_ID > /dev/null 2>&1
    
    # Clear job ID
    CURRENT_JOB_ID=""
    
    # Wait for cleanup
    sleep 3
    
    log "Test completed: $config_name"
    echo "---"
}

# Generate report (enhanced with flame graph info)
generate_report() {
    log "Generating benchmark report..."
    
    cat > "$RESULTS_DIR/report.md" << EOF
# OpenGemini Connector Benchmark Report

**Date**: $(date)  
**Flink Version**: 1.17.2  
**Test Duration**: ${TEST_DURATION}s per configuration  

## Test Environment
- Flink TaskManager Slots: $(curl -s "http://localhost:8081/overview" | jq -r '."slots-total"' 2>/dev/null || echo "N/A")
- Database: OpenGemini
- Measurement: sensor_data
- Record Size: ~132 bytes

## Test Configurations
- **RPS Values**: ${RPS_VALUES[@]}
- **Batch Sizes**: ${BATCH_SIZES[@]}
- **Flush Intervals**: ${FLUSH_INTERVALS[@]}ms
- **Parallelisms**: ${PARALLELISMS[@]}

## Results Summary

| RPS Target | Batch Size | Flush Interval (ms) | Parallelism | Total Written | Avg Throughput (rps) | Throughput (MB/s) | Max Throughput (rps) |
|------------|------------|---------------------|-------------|---------------|---------------------|-------------------|---------------------|
EOF

    # Parse results and add to report
    for result in "$RESULTS_DIR"/metrics-*-final.json; do
        if [ -f "$result" ]; then
            # Extract values from JSON
            local config=$(jq -r '.config' "$result")
            local rps=$(echo "$config" | grep -oP 'rps\K\d+')
            local batch=$(echo "$config" | grep -oP 'batch\K\d+')
            local flush=$(echo "$config" | grep -oP 'flush\K\d+')
            local p=$(echo "$config" | grep -oP 'p\K\d+')
            
            local total_written=$(jq -r '.total_written' "$result")
            local avg_throughput=$(jq -r '.avg_throughput' "$result")
            local avg_mbps=$(jq -r '.avg_mbps' "$result")
            local max_throughput=$(jq -r '.max_throughput' "$result")
            
            printf "| %'d | %'d | %d | %d | %'d | %'d | %.2f | %'d |\n" \
                $rps $batch $flush $p $total_written $avg_throughput $avg_mbps $max_throughput >> "$RESULTS_DIR/report.md"
        fi
    done

    # Add flame graphs section
    cat >> "$RESULTS_DIR/report.md" << 'EOF'

## CPU Flame Graphs

The following flame graphs were generated during the benchmark tests:

EOF

    # List flame graphs
    for flamegraph in "$RESULTS_DIR"/flamegraph-*.html; do
        if [ -f "$flamegraph" ]; then
            local filename=$(basename "$flamegraph")
            echo "- [$filename]($filename)" >> "$RESULTS_DIR/report.md"
        fi
    done

    # Add analysis section
    cat >> "$RESULTS_DIR/report.md" << 'EOF'

## Performance Analysis

### Best Configurations

EOF
    
    # Find best throughput configuration
    if ls "$RESULTS_DIR"/metrics-*-final.json 1> /dev/null 2>&1; then
        local best_result=$(jq -s 'max_by(.avg_throughput)' "$RESULTS_DIR"/metrics-*-final.json 2>/dev/null)
        if [ -n "$best_result" ] && [ "$best_result" != "null" ]; then
            local best_config=$(echo "$best_result" | jq -r '.config')
            local best_throughput=$(echo "$best_result" | jq -r '.avg_throughput')
            local best_mbps=$(echo "$best_result" | jq -r '.avg_mbps')
            
            cat >> "$RESULTS_DIR/report.md" << EOF
**Highest Throughput**: Configuration \`$best_config\` achieved:
- **Records/sec**: $best_throughput
- **Throughput**: $best_mbps MB/s

EOF
        fi
    fi

    cat >> "$RESULTS_DIR/report.md" << 'EOF'
### Flame Graph Analysis

The CPU flame graphs show the call stack and time spent in each method. Key areas to examine:

1. **OpenGeminiSink.invoke()** - Time spent in the sink operator
2. **HTTP Client calls** - Network I/O overhead
3. **Serialization** - Data conversion costs
4. **Batching logic** - Efficiency of batch processing
5. **GC overhead** - Garbage collection impact

### Recommendations

Based on the test results:

1. **For Maximum Throughput**: Use larger batch sizes with appropriate flush intervals
2. **For Lower Latency**: Use smaller batch sizes with shorter flush intervals
3. **Parallelism**: Scale based on available TaskManager slots and CPU cores
4. **CPU Optimization**: Review flame graphs to identify bottlenecks

### Test Artifacts

All test artifacts are stored in the results directory:
- **Flame Graphs**: `flamegraph-*.html` - Interactive CPU profiling visualizations
- **Real-time metrics**: `metrics-*-realtime.jsonl` - Per-second throughput data
- **Final metrics**: `metrics-*-final.json` - Summary statistics for each test
- **Test log**: `benchmark.log` - Detailed execution log
- **This report**: `report.md`

EOF

    success "Report generated: $RESULTS_DIR/report.md"
}

# Main execution
main() {
    # Create results directory
    mkdir -p "$RESULTS_DIR"
    
    log "Starting OpenGemini Connector Benchmark Suite"
    log "Results will be saved to: $RESULTS_DIR"
    
    # Check prerequisites
    check_prerequisites
    
    # Calculate total tests
    local total_tests=$((${#RPS_VALUES[@]} * ${#BATCH_SIZES[@]} * ${#FLUSH_INTERVALS[@]} * ${#PARALLELISMS[@]}))
    local current_test=0
    
    log "Total tests to run: $total_tests"
    log "Estimated time: $((total_tests * (TEST_DURATION + 15) / 60)) minutes"
    
    info "Test configuration:"
    info "  RPS values: ${RPS_VALUES[@]}"
    info "  Batch sizes: ${BATCH_SIZES[@]}"
    info "  Flush intervals: ${FLUSH_INTERVALS[@]}ms"
    info "  Parallelisms: ${PARALLELISMS[@]}"
    info "  Duration per test: ${TEST_DURATION}s"
    echo ""
    
    # Run tests
    for rps in "${RPS_VALUES[@]}"; do
        for batch in "${BATCH_SIZES[@]}"; do
            for flush in "${FLUSH_INTERVALS[@]}"; do
                for p in "${PARALLELISMS[@]}"; do
                    current_test=$((current_test + 1))
                    log "===== Test $current_test of $total_tests ====="
                    
                    if ! run_test $rps $batch $flush $p; then
                        warn "Test failed, continuing with next configuration..."
                    fi
                    
                    # Short pause between tests
                    if [ $current_test -lt $total_tests ]; then
                        info "Pausing before next test..."
                        sleep 5
                    fi
                done
            done
        done
    done
    
    # Generate report
    generate_report
    
    success "Benchmark suite completed!"
    success "Results saved to: $RESULTS_DIR/"
    
    # Display summary
    echo ""
    echo "=== Quick Summary ==="
    if [ -f "$RESULTS_DIR/report.md" ]; then
        cat "$RESULTS_DIR/report.md" | grep -A 20 "Results Summary" || true
    fi
    
    echo ""
    echo "=== Flame Graphs Generated ==="
    ls -lh "$RESULTS_DIR"/flamegraph-*.html 2>/dev/null || echo "No flame graphs found"
}

# Run main
main "$@"
