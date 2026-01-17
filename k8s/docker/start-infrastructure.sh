#!/bin/bash

# ========================================
# USC SOCIAL PLATFORM - START INFRASTRUCTURE ONLY
# Infrastructure Layer Startup Script
# Docker Compose: usc-platform/k8s/docker/docker-compose.yml
# ========================================

# Check for --skip-health-check and --clean-data flags
SKIP_HEALTH_CHECKS=false
CLEAN_DATA=false
INTEGRATION_MODE=false
for arg in "$@"; do
    if [[ "$arg" == "--skip-health-check" ]]; then
        SKIP_HEALTH_CHECKS=true
    fi
    if [[ "$arg" == "--clean-data" ]]; then
        CLEAN_DATA=true
    fi
    if [[ "$arg" == "--integration" ]]; then
        INTEGRATION_MODE=true
    fi
done

echo "🚀 Starting USC Platform Infrastructure Services..."
echo "=================================================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[$(date +'%Y-%m-%d %H:%M:%S')]${NC} $1"
}

print_success() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

print_group() {
    echo -e "${PURPLE}📦 $1${NC}"
}

print_group_success() {
    echo -e "${CYAN}🎯 $1${NC}"
}

# Detect docker compose command (docker-compose or docker compose)
detect_docker_compose() {
    if command -v docker-compose >/dev/null 2>&1; then
        echo "docker-compose"
    elif docker compose version >/dev/null 2>&1; then
        echo "docker compose"
    else
        return 1
    fi
}

# Set DOCKER_COMPOSE_CMD variable
DOCKER_COMPOSE_CMD=$(detect_docker_compose)
if [ $? -ne 0 ]; then
    print_error "docker-compose or 'docker compose' not found. Please install Docker Compose."
    exit 1
fi

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Check if we're in the right directory
if [ ! -f "$SCRIPT_DIR/docker-compose.yml" ]; then
    print_error "docker-compose.yml not found at $SCRIPT_DIR/docker-compose.yml"
    exit 1
fi

# Change to script directory
cd "$SCRIPT_DIR"

# Quick path for integration mode: start minimal infra and exit
if [ "$INTEGRATION_MODE" = true ]; then
    print_status "Starting lightweight ML infra (triton-server + ml-trainer)..."

    if [ "$CLEAN_DATA" = true ]; then
        print_status "Cleaning ML integration volumes..."
        $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" down -v triton-server ml-trainer 2>/dev/null || true
    fi

    # Start only triton-server and ml-trainer
    $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" up -d triton-server ml-trainer

    # Wait for core ML services
    services=( "triton-server" "ml-trainer" )
    for svc in "${services[@]}"; do
        attempts=0
        max=30
        echo -n "Waiting for $svc"
        while [ $attempts -lt $max ]; do
            if $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" ps "$svc" 2>/dev/null | grep -q "healthy"; then
                echo " - healthy"
                break
            fi
            sleep 2
            attempts=$((attempts+1))
            echo -n "."
        done
        if [ $attempts -ge $max ]; then
            echo ""
            print_warning "$svc did not become healthy within timeout"
        fi
    done

    print_success "ML infra started (triton-server + ml-trainer)."
    exit 0
fi

# Fix permissions for Prometheus config files
print_status "Fixing Prometheus config permissions..."
if [ -f "monitoring/prometheus.yml" ]; then
    chmod 644 monitoring/prometheus.yml
fi
if [ -d "monitoring/rules" ]; then
    chmod 755 monitoring/rules
    find monitoring/rules -type f -name "*.yml" -exec chmod 644 {} \; 2>/dev/null || true
fi
if [ -d "monitoring/alerts" ]; then
    chmod 755 monitoring/alerts
    find monitoring/alerts -type f -name "*.yml" -exec chmod 644 {} \; 2>/dev/null || true
fi
print_success "Prometheus config permissions fixed."

# Check and increase system AIO limits for ScyllaDB
print_status "Checking system AIO limits..."
CURRENT_AIO=$(cat /proc/sys/fs/aio-max-nr 2>/dev/null || echo "0")
REQUIRED_AIO=1048576
if [ "$CURRENT_AIO" -lt "$REQUIRED_AIO" ]; then
    print_warning "Current AIO limit ($CURRENT_AIO) is too low for ScyllaDB."
    print_status "Attempting to increase AIO limit to $REQUIRED_AIO..."
    if sudo sysctl -w fs.aio-max-nr=$REQUIRED_AIO 2>/dev/null; then
        print_success "AIO limit increased to $REQUIRED_AIO"
        # Make it persistent
        if [ -w /etc/sysctl.conf ] || sudo -n true 2>/dev/null; then
            echo "fs.aio-max-nr=$REQUIRED_AIO" | sudo tee -a /etc/sysctl.conf >/dev/null 2>&1 || true
        fi
    else
        print_warning "Could not increase AIO limit (need sudo). ScyllaDB Node 3 may fail."
        print_warning "Run manually: sudo sysctl -w fs.aio-max-nr=$REQUIRED_AIO"
    fi
else
    print_success "AIO limit is sufficient ($CURRENT_AIO >= $REQUIRED_AIO)"
fi

# Clean all infrastructure data volumes if requested
if [ "$CLEAN_DATA" = true ]; then
    print_warning "Cleaning all infrastructure data volumes before startup..."
    $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" down -v
    VOLUMES_TO_REMOVE=$(docker volume ls -q | grep '^usc-' || true)
    if [ -n "$VOLUMES_TO_REMOVE" ]; then
        echo "$VOLUMES_TO_REMOVE" | xargs -r docker volume rm
        print_success "All usc-* Docker volumes removed."
    fi
    print_success "All infrastructure data volumes removed."
fi

# Display skip health checks status
if [ "$SKIP_HEALTH_CHECKS" = true ]; then
    print_warning "HEALTH CHECKS DISABLED - Fast startup mode enabled"
    echo ""
fi

print_status "Script directory: $SCRIPT_DIR"
print_status "Docker compose file: $SCRIPT_DIR/docker-compose.yml"

# Function to reset Kafka if cluster ID mismatch
reset_kafka() {
    print_warning "Kafka cluster ID mismatch detected. Resetting Kafka..."
    $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" stop kafka-broker-1 kafka-broker-2 kafka-broker-3 kafka 2>/dev/null || true
    $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" rm -f kafka-broker-1 kafka-broker-2 kafka-broker-3 kafka 2>/dev/null || true
    docker volume rm k8s_docker_kafka_broker_1_data k8s_docker_kafka_broker_2_data k8s_docker_kafka_broker_3_data 2>/dev/null || true
    print_success "Kafka reset completed."
    $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" up -d kafka-broker-1 kafka-broker-2 kafka-broker-3
    return $?
}

# Function to wait for service to be healthy
wait_for_health() {
    local service_name=$1
    local max_attempts=30
    local attempt=1

    print_status "Waiting for $service_name to be healthy..."

    while [ $attempt -le $max_attempts ]; do
        if $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" ps "$service_name" 2>/dev/null | grep -q "healthy"; then
            print_success "$service_name is healthy!"
            return 0
        fi

        # For services without health check, just check if running
        if [ "$service_name" = "prometheus" ] || [ "$service_name" = "grafana" ] || [ "$service_name" = "scylladb" ] || [ "$service_name" = "kafka" ]; then
            if $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" ps "$service_name" 2>/dev/null | grep -q "Up"; then
                print_success "$service_name is running..."
                return 0
            fi
        fi

        # Check for Kafka cluster ID error
        if [[ "$service_name" == kafka-broker-* ]]; then
            local kafka_logs=$($DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" logs "$service_name" --tail 5 2>/dev/null)
            if echo "$kafka_logs" | grep -q "InconsistentClusterIdException"; then
                if reset_kafka; then
                    attempt=1
                    continue
                fi
            fi
        fi

        echo -n "."
        sleep 2
        ((attempt++))
    done

    print_warning "$service_name did not become healthy - continuing anyway"
    return 1
}

# Function to start a service
start_service() {
    local service_name=$1
    local service_display_name=$2
    local wait_for_health_check=${3:-false}

    print_status "Starting $service_display_name..."

    if $DOCKER_COMPOSE_CMD -f "$SCRIPT_DIR/docker-compose.yml" up -d "$service_name" 2>&1; then
        print_success "$service_display_name started!"

        if [ "$wait_for_health_check" = true ] && [ "$SKIP_HEALTH_CHECKS" = false ]; then
            wait_for_health "$service_name"
        else
            if [ "$SKIP_HEALTH_CHECKS" = true ]; then
                sleep 0.5
            else
                sleep 1
            fi
        fi
        return 0
    else
        print_error "Failed to start $service_display_name"
        return 1
    fi
}

# Function to start a group of services
start_service_group() {
    local group_name=$1
    shift
    local services=("$@")

    print_group "Starting Group: $group_name"
    echo "=================================================="

    local group_failed=0

    for service_info in "${services[@]}"; do
        IFS=':' read -r service_name service_display_name wait_health <<< "$service_info"
        if ! start_service "$service_name" "$service_display_name" "$wait_health"; then
            ((group_failed++))
        fi
        if [ "$SKIP_HEALTH_CHECKS" = true ]; then
            sleep 0.3
        else
            sleep 1
        fi
    done

    echo ""
    if [ $group_failed -eq 0 ]; then
        print_group_success "Group '$group_name' completed successfully!"
    else
        print_warning "Group '$group_name' completed with $group_failed failures"
    fi
    echo ""
    return $group_failed
}

# Stop existing infrastructure services
print_status "Stopping existing infrastructure services..."
$DOCKER_COMPOSE_CMD -f docker-compose.yml stop \
    redis-master-1 redis-master-2 redis-master-3 \
    redis-replica-1 redis-replica-2 redis-replica-3 \
    redis-cluster-init \
    scylladb-node1 scylladb-node2 scylladb-node3 scylladb \
    kafka-broker-1 kafka-broker-2 kafka-broker-3 kafka \
    schema-registry \
    clickhouse influxdb quickwit qdrant minio \
    prometheus grafana \
    2>/dev/null || true

print_success "Cleanup completed."
echo ""
print_status "Starting Infrastructure Layer Services..."
echo "=================================================="

# GROUP 1: ScyllaDB Cluster
scylladb_layer=(
    "scylladb-node1:ScyllaDB Node 1 (Seed):true"
    "scylladb-node2:ScyllaDB Node 2:true"
    "scylladb-node3:ScyllaDB Node 3:true"
    "scylladb:ScyllaDB Alias:false"
)
start_service_group "ScyllaDB Cluster (3 Nodes)" "${scylladb_layer[@]}"
scylladb_result=$?

# GROUP 2: Redis Cluster
redis_layer=(
    "redis-master-1:Redis Master 1:true"
    "redis-master-2:Redis Master 2:true"
    "redis-master-3:Redis Master 3:true"
    "redis-replica-1:Redis Replica 1:true"
    "redis-replica-2:Redis Replica 2:true"
    "redis-replica-3:Redis Replica 3:true"
    "redis-cluster-init:Redis Cluster Init:false"
)
start_service_group "Redis Cluster (3 Masters + 3 Replicas)" "${redis_layer[@]}"
redis_result=$?

# GROUP 3: Kafka Cluster
kafka_layer=(
    "kafka-broker-1:Kafka Broker 1:true"
    "kafka-broker-2:Kafka Broker 2:true"
    "kafka-broker-3:Kafka Broker 3:true"
    "kafka:Kafka Alias:false"
    "schema-registry:Schema Registry:true"
)
start_service_group "Kafka Cluster (3 Brokers + Schema Registry)" "${kafka_layer[@]}"
kafka_result=$?

# GROUP 4: Analytics & Storage
analytics_layer=(
    "clickhouse:ClickHouse Analytics:true"
    "influxdb:InfluxDB Time-Series:true"
    "quickwit:Quickwit Search Engine:true"
    "qdrant:Qdrant Vector Database:true"
    "minio:MinIO Object Storage:true"
)
start_service_group "Analytics & Storage" "${analytics_layer[@]}"
analytics_result=$?

# GROUP 5: Monitoring
monitoring_layer=(
    "prometheus:Prometheus:true"
    "grafana:Grafana:true"
)
start_service_group "Monitoring" "${monitoring_layer[@]}"
monitoring_result=$?

# GROUP 6: ML Infrastructure (Optional - with profiles)
print_group "ML Infrastructure (Optional)"
echo "=================================================="
print_status "Checking if ML services should be started..."

# Check if --ml flag is provided
START_ML=false
for arg in "$@"; do
    if [[ "$arg" == "--ml" ]]; then
        START_ML=true
    fi
done

if [ "$START_ML" = true ]; then
    ml_layer=(
        "triton-server:Triton Inference Server:true"
        "ml-trainer:ML Training Container:true"
    )
    start_service_group "ML Infrastructure" "${ml_layer[@]}"
    ml_result=$?
    print_success "ML Infrastructure started (use --ml flag to enable)"
else
    print_warning "ML Infrastructure skipped (use --ml flag to enable)"
    ml_result=0
fi
echo ""

total_result=$((scylladb_result + redis_result + kafka_result + analytics_result + monitoring_result + ml_result))

echo ""
echo "=================================================="
print_status "Infrastructure Startup Completed!"
echo "=================================================="

if [ $total_result -eq 0 ]; then
    print_success "All infrastructure services started successfully!"
else
    print_warning "Some services had issues. Check logs for details."
fi

echo ""
print_status "Checking final service status..."
$DOCKER_COMPOSE_CMD -f docker-compose.yml ps \
    scylladb-node1 scylladb-node2 scylladb-node3 \
    redis-master-1 redis-master-2 redis-master-3 \
    redis-replica-1 redis-replica-2 redis-replica-3 \
    kafka-broker-1 kafka-broker-2 kafka-broker-3 \
    schema-registry \
    clickhouse influxdb quickwit qdrant minio \
    prometheus grafana

echo ""
echo "=================================================="
print_status "🌐 Infrastructure Access Information:ScyllaDB → Redis → Kafka → Analytics → Monitoring"
echo "=================================================="
echo "  📦 ScyllaDB Cluster:"
echo "     Node 1 (Seed):       localhost:9042"
echo "     Node 2:              localhost:9043"
echo "     Node 3:              localhost:9044"
echo ""
echo "  🔴 Redis Cluster:"
echo "     Master 1:            localhost:6379"
echo "     Master 2:            localhost:6380"
echo "     Master 3:            localhost:6381"
echo "     Replica 1:           localhost:6382"
echo "     Replica 2:           localhost:6383"
echo "     Replica 3:           localhost:6384"
echo ""
echo "  📨 Kafka Cluster (KRaft):"
echo "     Broker 1:            localhost:9092 (external: 29092)"
echo "     Broker 2:            localhost:9093 (external: 29093)"
echo "     Broker 3:            localhost:9094 (external: 29094)"
echo "     Schema Registry:     http://localhost:8081"
echo ""
echo "  📊 Analytics & Storage:"
echo "     ClickHouse:          http://localhost:8123"
echo "     InfluxDB:            http://localhost:8086"
echo "     Quickwit:            http://localhost:7280"
echo "     Qdrant Vector DB:    http://localhost:6333"
echo "     MinIO Console:       http://localhost:9031"
echo "     MinIO API:           http://localhost:9030"
echo ""
echo "  📈 Monitoring:"
echo "     Prometheus:          http://localhost:9091"
echo "     Grafana:             http://localhost:3000"
echo ""
echo "  🤖 ML Infrastructure (Optional):"
echo "     Triton Server HTTP:  http://localhost:8000"
echo "     Triton Server gRPC:  localhost:8001"
echo "     Triton Metrics:      http://localhost:8002"
echo "     ML Trainer:          (Kafka consumer)"
echo ""
echo "  🚀 Usage:"
echo "     ./start-infrastructure.sh                      # Normal startup"
echo "     ./start-infrastructure.sh --skip-health-check  # Fast startup"
echo "     ./start-infrastructure.sh --clean-data         # Clean volumes first"
echo "     ./start-infrastructure.sh --ml                 # Include ML infrastructure"
echo "     ./start-infrastructure.sh --integration        # ML only (lightweight)"
echo ""

if [ $total_result -eq 0 ]; then
    print_success "🎉 All infrastructure services started successfully!"
    exit 0
else
    print_warning "⚠️  Some services had issues. Check logs for details."
    exit 1
fi
