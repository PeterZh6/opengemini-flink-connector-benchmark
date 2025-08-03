#!/bin/bash

# OpenGemini Flink Connector Benchmark Script
# This script benchmarks the Flink-OpenGemini connector performance
# Repository: https://github.com/YOUR_ORG/flink-connector-opengemini

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Script metadata
SCRIPT_VERSION="1.0.0"
SCRIPT_NAME=$(basename "$0")

# Default Configuration
FLINK_HOME="${FLINK_HOME:-}"
OPENGEMINI_URL="${OPENGEMINI_URL:-http://localhost:8086}"
BENCHMARK_JAR="${BENCHMARK_JAR:-benchmark/target/connector-benchmark-1.0.0.jar}"
RESULTS_DIR="${RESULTS_DIR:-benchmark-results-$(date +%Y%m%d-%H%M%S)}"

# Test parameters (can be overridden via environment variables)
RPS_VALUES="${RPS_VALUES:-10000,50000,100000,500000}"
BATCH_SIZES="${BATCH_SIZES:-1000,5000,10000}"
FLUSH_INTERVALS="${FLUSH_INTERVALS:-100,300,500}"
PARALLELISMS="${PARALLELISMS:-1,2,4,8}"
TEST_DURATION="${TEST_DURATION:-60}"

# Convert comma-separated strings to arrays
IFS=',' read -ra RPS_ARRAY <<< "$RPS_VALUES"
IFS=',' read -ra BATCH_ARRAY <<< "$BATCH_SIZES"
IFS=',' read -ra FLUSH_ARRAY <<< "$FLUSH_INTERVALS"
IFS=',' read -ra PARALLEL_ARRAY <<< "$PARALLELISMS"

# Logging functions
log() {
    echo -e "${GREEN}[$(date +'%Y-%m-%d %H:%M:%S')]${NC} $1" | tee -a "$LOG_FILE"
}

error() {
    echo -e "${RED}[ERROR]${NC} $1" | tee -a "$LOG_FILE" >&2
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

# Display usage information
usage() {
    cat << EOF
${CYAN}OpenGemini Flink Connector Benchmark${NC}
Version: $SCRIPT_VERSION

${GREEN}Usage:${NC}
    $SCRIPT_NAME [OPTIONS]

${GREEN}Options:${NC}
    -h, --help              Show this help message
    -f, --flink-home PATH   Path to Flink installation (default: \$FLINK_HOME)
    -j, --jar PATH          Path to benchmark JAR (default: $BENCHMARK_JAR)
    -d, --duration SECONDS  Test duration per configuration (default: $TEST_DURATION)
    -o, --output DIR        Results directory (default: benchmark-results-TIMESTAMP)
    --quick                 Run quick test with minimal configurations
    --clean                 Clean up any running Flink jobs before starting

${GREEN}Environment Variables:${NC}
    FLINK_HOME          Flink installation directory
    OPENGEMINI_URL      OpenGemini endpoint (default: http://localhost:8086)
    RPS_VALUES          Comma-separated RPS values (default: $RPS_VALUES)
    BATCH_SIZES         Comma-separated batch sizes (default: $BATCH_SIZES)
    FLUSH_INTERVALS     Comma-separated flush intervals in ms (default: $FLUSH_INTERVALS)
    PARALLELISMS        Comma-separated parallelism values (default: $PARALLELISMS)
    TEST_DURATION       Test duration in seconds (default: $TEST_DURATION)

${GREEN}Examples:${NC}
    # Run with default settings
    $SCRIPT_NAME

    # Quick test with single configuration
    $SCRIPT_NAME --quick

    # Custom test parameters
    RPS_VALUES="100000,500000" BATCH_SIZES="5000" $SCRIPT_NAME

    # Specify Flink home
    $SCRIPT_NAME --flink-home /opt/flink-1.17.2

${GREEN}Prerequisites:${NC}
    1. Flink cluster running (standalone or session mode)
    2. OpenGemini instance accessible at $OPENGEMINI_URL
    3. Benchmark JAR built (mvn clean package)
    4. Sufficient TaskManager slots for desired parallelism

EOF
}

# Parse command line arguments
parse_args() {
    while [[ $# -gt 0 ]]; do
        case $1 in
            -h|--help)
                usage
                exit 0
                ;;
            -f|--flink-home)
                FLINK_HOME="$2"
                shift 2
                ;;
            -j|--jar)
                BENCHMARK_JAR="$2"
                shift 2
                ;;
            -d|--duration)
                TEST_DURATION="$2"
                shift 2
                ;;
            -o|--output)
                RESULTS_DIR="$2"
                shift 2
                ;;
            --quick)
                # Quick test configuration
                RPS_VALUES="100000"
                BATCH_SIZES="5000"
                FLUSH_INTERVALS="300"
                PARALLELISMS="4"
                TEST_DURATION="30"
                IFS=',' read -ra RPS_ARRAY <<< "$RPS_VALUES"
                IFS=',' read -ra BATCH_ARRAY <<< "$BATCH_SIZES"
                IFS=',' read -ra FLUSH_ARRAY <<< "$FLUSH_INTERVALS"
                IFS=',' read -ra PARALLEL_ARRAY <<< "$PARALLELISMS"
                shift
                ;;
            --clean)
                CLEAN_BEFORE_START=true
                shift
                ;;
            *)
                error "Unknown option: $1"
                usage
                exit 1
                ;;
        esac
    done
}

# Check prerequisites
check_prerequisites() {
    log "Checking prerequisites..."
    
    # Check if Flink home is set and valid
    if [ -z "$FLINK_HOME" ]; then
        error "FLINK_HOME not set. Please set it or use --flink-home option"
        error "Example: export FLINK_HOME=/path/to/flink-1.17.2"
        exit 1
    fi
    
    if [ ! -d "$FLINK_HOME" ]; then
        error "Flink not found at $FLINK_HOME"
        exit 1
    fi
    
    # Check if Flink binaries exist
    if [ ! -f "$FLINK_HOME/bin/flink" ]; then
        error "Flink binary not found at $FLINK_HOME/bin/flink"
        exit 1
    fi
    
    # Check JAR
    if [ ! -f "$BENCHMARK_JAR" ]; then
        error "Benchmark JAR not found at $BENCHMARK_JAR"
        error "Please build the project first: mvn clean package"
        exit 1
    fi
    
    # Check if Flink is running
    if ! curl -s http://localhost:8081 > /dev/null 2>&1; then
        warn "Flink cluster not running at localhost:8081"
        read -p "Start Flink cluster? (y/n) " -n 1 -r
        echo
        if [[ $REPLY =~ ^[Yy]$ ]]; then
            info "Starting Flink cluster..."
            $FLINK_HOME/bin/start-cluster.sh
            sleep 5
            if ! curl -s http://localhost:8081 > /dev/null 2>&1; then
                error "Failed to start Flink cluster"
                exit 1
            fi
        else
            error "Flink cluster must be running to continue"
            exit 1
        fi
    fi
    
    # Check OpenGemini
    if ! curl -s "$OPENGEMINI_URL/ping" > /dev/null 2>&1; then
        error "OpenGemini not accessible at $OPENGEMINI_URL"
        error "Please ensure OpenGemini is running and accessible"
        exit 1
    fi
    
    # Check jq availability
    if ! command -v jq &> /dev/null; then
        error "jq is required but not installed. Please install jq first."
        error "Ubuntu/Debian: sudo apt-get install jq"
        error "RHEL/CentOS: sudo yum install jq"
        exit 1
    fi
    
    # Check available TaskManager slots
    local total_slots=$(curl -s "http://localhost:8081/overview" | jq -r '."slots-total"')
    local available_slots=$(curl -s "http://localhost:8081/overview" | jq -r '."slots-available"')
    
    info "Flink cluster status:"
    info "  Total slots: $total_slots"
    info "  Available slots: $available_slots"
    
    # Check if we have enough slots for max parallelism
    local max_parallelism=$(printf '%s\n' "${PARALLEL_ARRAY[@]}" | sort -nr | head -1)
    if [ "$total_slots" -lt "$max_parallelism" ]; then
        warn "Maximum parallelism ($max_parallelism) exceeds total slots ($total_slots)"
        warn "Some tests may fail or queue. Consider adjusting PARALLELISMS or adding more TaskManagers."
    fi
    
    # Create benchmark database
    info "Setting up benchmark database..."
    curl -s -X POST "$OPENGEMINI_URL/query" \
        --data-urlencode "q=CREATE DATABASE IF NOT EXISTS benchmark" > /dev/null
    
    success "Prerequisites check completed"
}

# Clean up running jobs
cleanup_running_jobs() {
    info "Cleaning up any running benchmark jobs..."
    
    local running_jobs=$(curl -s "http://localhost:8081/jobs" | \
        jq -r '.jobs[] | select(.status == "RUNNING") | .id')
    
    if [ -n "$running_jobs" ]; then
        for job_id in $running_jobs; do
            info "Cancelling job: $job_id"
            $FLINK_HOME/bin/flink cancel "$job_id" 2>/dev/null || true
        done
        sleep 5
    fi
}

# Get OpenGemini record count
get_record_count() {
    local response=$(curl -s -G "$OPENGEMINI_URL/query" \
        --data-urlencode "db=benchmark" \
        --data-urlencode "q=SELECT count(*) FROM sensor_data" 2>/dev/null)
    
    if [ $? -eq 0 ]; then
        echo "$response" | jq -r '.results[0].series[0].values[0][1] // 0' 2>/dev/null || echo "0"
    else
        echo "0"
    fi
}

# Monitor job performance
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
    
    # Initialize statistics
    local max_throughput=0
    local total_samples=0
    local sum_throughput=0
    
    # Monitoring loop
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
        
        if [ $time_diff -gt 0 ] && [ $count_diff -ge 0 ]; then
            instant_throughput=$((count_diff / time_diff))
        fi
        
        # Calculate overall metrics
        local total_written=$((current_count - init_count))
        local overall_throughput=0
        if [ $elapsed -gt 0 ]; then
            overall_throughput=$((total_written / elapsed))
        fi
        
        # Update statistics
        if [ $instant_throughput -gt $max_throughput ]; then
            max_throughput=$instant_throughput
        fi
        
        # Calculate throughput in MB/s (assuming 132 bytes per record)
        local mbps=$(echo "scale=2; $overall_throughput * 132 / 1048576" | bc 2>/dev/null || echo "0")
        
        # Display progress
        printf "\r[%3d/%3d sec] Records: %'d | Avg: %'d rps (%.2f MB/s) | Current: %'d rps | Peak: %'d rps" \
            $elapsed $duration $total_written $overall_throughput $mbps $instant_throughput $max_throughput
        
        # Save metrics
        echo "{\"timestamp\": $current_time, \"elapsed\": $elapsed, \"total_written\": $total_written, \"instant_throughput\": $instant_throughput, \"overall_throughput\": $overall_throughput, \"mbps\": $mbps}" >> "$metrics_file"
        
        # Update for next iteration
        prev_count=$current_count
        prev_time=$current_time
        total_samples=$((total_samples + 1))
        sum_throughput=$((sum_throughput + instant_throughput))
        
        sleep 5
    done
    
    echo "" # New line after progress
    
    # Final statistics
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
    "samples": $total_samples
}
EOF
    
    success "Test completed: $config_name - ${avg_throughput} rps (${avg_mbps} MB/s)"
}

# Run single test configuration
run_test() {
    local rps=$1
    local batch_size=$2
    local flush_interval=$3
    local parallelism=$4
    
    local config_name="rps${rps}-batch${batch_size}-flush${flush_interval}-p${parallelism}"
    log "Starting test: $config_name"
    
    # Check available slots
    local available_slots=$(curl -s "http://localhost:8081/overview" | jq -r '."slots-available"')
    if [ "$available_slots" -lt "$parallelism" ]; then
        warn "Not enough slots available ($available_slots < $parallelism). Waiting..."
        local wait_time=0
        while [ "$available_slots" -lt "$parallelism" ] && [ $wait_time -lt 30 ]; do
            sleep 5
            wait_time=$((wait_time + 5))
            available_slots=$(curl -s "http://localhost:8081/overview" | jq -r '."slots-available"')
        done
        
        if [ "$available_slots" -lt "$parallelism" ]; then
            error "Insufficient slots after waiting. Skipping test."
            return 1
        fi
    fi
    
    # Clear previous data
    info "Preparing test environment..."
    curl -s -X POST "$OPENGEMINI_URL/query" \
        --data-urlencode "db=benchmark" \
        --data-urlencode "q=DROP MEASUREMENT sensor_data" > /dev/null 2>&1
    sleep 2
    
    # Submit job
    info "Submitting Flink job..."
    local job_output=$($FLINK_HOME/bin/flink run -d \
        -p $parallelism \
        "$BENCHMARK_JAR" \
        --rps $rps \
        --source.parallelism $parallelism \
        --sink.parallelism $parallelism \
        --batch.size $batch_size \
        --flush.interval $flush_interval \
        2>&1)
    
    # Extract job ID
    local job_id=$(echo "$job_output" | grep -oP 'JobID \K[a-f0-9]+' || true)
    
    if [ -z "$job_id" ]; then
        error "Failed to submit job. Output:"
        error "$job_output"
        return 1
    fi
    
    info "Job submitted with ID: $job_id"
    
    # Wait for job to start
    local retry=0
    while [ $retry -lt 10 ]; do
        local job_state=$(curl -s "http://localhost:8081/jobs/$job_id" | jq -r '.state' 2>/dev/null || echo "UNKNOWN")
        
        if [ "$job_state" == "RUNNING" ]; then
            break
        elif [ "$job_state" == "FAILED" ] || [ "$job_state" == "FAILING" ]; then
            error "Job failed to start"
            return 1
        fi
        
        sleep 2
        retry=$((retry + 1))
    done
    
    if [ "$job_state" != "RUNNING" ]; then
        error "Job did not reach RUNNING state (current: $job_state)"
        return 1
    fi
    
    # Monitor job
    monitor_job "$job_id" "$TEST_DURATION" "$config_name"
    
    # Cancel job
    info "Stopping test job..."
    $FLINK_HOME/bin/flink cancel "$job_id" > /dev/null 2>&1
    
    # Wait for job to terminate
    local wait_time=0
    while [ $wait_time -lt 20 ]; do
        local state=$(curl -s "http://localhost:8081/jobs/$job_id" 2>/dev/null | jq -r '.state' || echo "UNKNOWN")
        if [ "$state" == "CANCELED" ] || [ "$state" == "FAILED" ] || [ "$state" == "FINISHED" ] || [ "$state" == "UNKNOWN" ]; then
            break
        fi
        sleep 1
        wait_time=$((wait_time + 1))
    done
    
    return 0
}

# Generate final report
generate_report() {
    log "Generating benchmark report..."
    
    local report_file="$RESULTS_DIR/report.md"
    
    cat > "$report_file" << EOF
# OpenGemini Connector Benchmark Report

**Generated**: $(date)  
**Flink Version**: $($FLINK_HOME/bin/flink --version 2>/dev/null | head -1 || echo "Unknown")  
**Test Duration**: ${TEST_DURATION}s per configuration  
**OpenGemini URL**: $OPENGEMINI_URL

## Test Environment

- **Total TaskManager Slots**: $(curl -s "http://localhost:8081/overview" | jq -r '."slots-total"')
- **TaskManagers**: $(curl -s "http://localhost:8081/overview" | jq -r '.taskmanagers')
- **Database**: benchmark
- **Measurement**: sensor_data
- **Record Size**: ~132 bytes

## Test Configurations

- **RPS Values**: ${RPS_VALUES}
- **Batch Sizes**: ${BATCH_SIZES}
- **Flush Intervals**: ${FLUSH_INTERVALS}ms
- **Parallelisms**: ${PARALLELISMS}

## Results Summary

| Config | RPS Target | Batch Size | Flush Interval (ms) | Parallelism | Records Written | Avg Throughput (rps) | Throughput (MB/s) | Peak Throughput (rps) |
|--------|------------|------------|---------------------|-------------|-----------------|---------------------|-------------------|---------------------|
EOF

    # Parse and add results
    local test_num=1
    for result in "$RESULTS_DIR"/metrics-*-final.json; do
        if [ -f "$result" ]; then
            local config=$(jq -r '.config' "$result")
            local rps=$(echo "$config" | grep -oP 'rps\K\d+')
            local batch=$(echo "$config" | grep -oP 'batch\K\d+')
            local flush=$(echo "$config" | grep -oP 'flush\K\d+')
            local p=$(echo "$config" | grep -oP 'p\K\d+')
            
            local total_written=$(jq -r '.total_written' "$result")
            local avg_throughput=$(jq -r '.avg_throughput' "$result")
            local avg_mbps=$(jq -r '.avg_mbps' "$result")
            local max_throughput=$(jq -r '.max_throughput' "$result")
            
            printf "| %d | %'d | %'d | %d | %d | %'d | %'d | %.2f | %'d |\n" \
                $test_num $rps $batch $flush $p $total_written $avg_throughput $avg_mbps $max_throughput >> "$report_file"
            
            test_num=$((test_num + 1))
        fi
    done

    # Add analysis section
    cat >> "$report_file" << 'EOF'

## Performance Analysis

### Best Configuration

EOF
    
    # Find best throughput configuration
    if ls "$RESULTS_DIR"/metrics-*-final.json 1> /dev/null 2>&1; then
        local best_result=$(jq -s 'max_by(.avg_throughput)' "$RESULTS_DIR"/metrics-*-final.json 2>/dev/null)
        if [ -n "$best_result" ] && [ "$best_result" != "null" ]; then
            local best_config=$(echo "$best_result" | jq -r '.config')
            local best_throughput=$(echo "$best_result" | jq -r '.avg_throughput')
            local best_mbps=$(echo "$best_result" | jq -r '.avg_mbps')
            
            cat >> "$report_file" << EOF
**Highest Throughput**: Configuration \`$best_config\` achieved:
- **Records/sec**: $best_throughput
- **Throughput**: $best_mbps MB/s

EOF
        fi
    fi

    cat >> "$report_file" << 'EOF'
### Test Artifacts

All test artifacts are stored in the results directory:
- `metrics-*-realtime.jsonl`: Real-time metrics collected during tests
- `metrics-*-final.json`: Final summary for each test configuration
- `benchmark.log`: Detailed execution log
- `report.md`: This report

### Reproducing Results

To reproduce these results:

1. Ensure Flink cluster is running with sufficient TaskManager slots
2. Start OpenGemini instance
3. Build the benchmark JAR: `mvn clean package`
4. Run the benchmark: `./run_benchmark.sh`

For custom configurations, set environment variables:
```bash
RPS_VALUES="100000,500000" BATCH_SIZES="5000" ./run_benchmark.sh