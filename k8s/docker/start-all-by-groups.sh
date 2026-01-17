#!/bin/bash

# ========================================
# USC PLATFORM - START ALL SERVICES BY GROUPS
# Based on .kiro/specs organization
# ========================================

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

print_header() {
    echo -e "${CYAN}$1${NC}"
}

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Check if we're in the right directory
if [ ! -f "$SCRIPT_DIR/docker-compose.yml" ]; then
    print_error "docker-compose.yml not found at $SCRIPT_DIR/docker-compose.yml"
    exit 1
fi

cd "$SCRIPT_DIR"

print_header "🚀 USC PLATFORM - GROUPED SERVICE STARTUP"
print_header "=========================================="
print_status "Starting services according to .kiro/specs organization"
print_status "Order: Infrastructure → Foundation → Core → Business → Intelligence → System"
echo ""

# Step 1: Infrastructure Layer
print_group "Step 1: Infrastructure Layer (Databases & Infrastructure)"
echo "=================================================="
print_status "Starting infrastructure services..."
docker compose -f docker-compose.yml up -d \
    scylladb-node1 scylladb-node2 scylladb-node3 \
    redis-master-1 redis-master-2 redis-master-3 \
    redis-replica-1 redis-replica-2 redis-replica-3 \
    kafka-broker-1 kafka-broker-2 kafka-broker-3 \
    schema-registry \
    clickhouse influxdb qdrant minio \
    quickwit prometheus grafana

if [ $? -eq 0 ]; then
    print_success "Infrastructure Layer started successfully"
else
    print_error "Infrastructure Layer had issues"
fi

echo ""
sleep 5

# Step 2: Foundation Infrastructure Services
print_group "Step 2: Foundation Infrastructure Services"
echo "=================================================="
print_status "Starting foundation services..."
./start-foundation-infrastructure.sh

echo ""
sleep 3

# Step 3: Core Platform Services
print_group "Step 3: Core Platform Services"
echo "=================================================="
print_status "Starting core platform services..."
./start-core-platform.sh

echo ""
sleep 3

# Step 4: Business Services
print_group "Step 4: Business Services"
echo "=================================================="
print_status "Starting business services..."
./start-business-services.sh

echo ""
sleep 3

# Step 5: Intelligence Services
print_group "Step 5: Intelligence Services"
echo "=================================================="
print_status "Starting intelligence services..."
./start-intelligence-services.sh

echo ""
sleep 3

# Step 6: System Services
print_group "Step 6: System Services"
echo "=================================================="
print_status "Starting system services..."
./start-system-services.sh

echo ""

# Final Status
print_header "🎉 USC PLATFORM STARTUP COMPLETED!"
print_header "=================================="

print_status "📊 Final Service Status:"
docker compose -f docker-compose.yml ps

echo ""
print_status "🌐 Complete Access Information:"
echo "=================================================="
echo "  🚪 Gateway (gRPC):       http://localhost:8001"
echo ""
echo "  📊 Infrastructure:"
echo "    📊 Grafana:            http://localhost:3000"
echo "    📈 Prometheus:         http://localhost:9091"
echo "    🔍 Quickwit:           http://localhost:7280"
echo "    📊 ClickHouse:         http://localhost:8123"
echo "    📈 InfluxDB:           http://localhost:8086"
echo "    🧠 Qdrant Vector DB:   http://localhost:6333"
echo "    📦 MinIO Console:      http://localhost:9031"
echo "    📦 ScyllaDB:           localhost:9042"
echo "    🔴 Redis:              localhost:6379"
echo "    📨 Kafka:             localhost:9092"
echo ""
echo "  🏗️  Foundation Services:"
echo "    🔐 Auth:               http://localhost:8002"
echo "    🛡️  Security:           http://localhost:8006"
echo "    🗄️  Caching:            http://localhost:8007"
echo "    📊 Monitoring:         http://localhost:8008"
echo "    📨 Kafka Messaging:   http://localhost:8022"
echo ""
echo "  🧠 Core Platform:"
echo "    👤 User:               http://localhost:8003"
echo "    ⛓️  Blockchain:         http://localhost:8004"
echo "    🧠 AI:                 http://localhost:8013"
echo "    📢 Notification:       http://localhost:8015"
echo "    📊 Analytics:          http://localhost:8017"
echo ""
echo "  💼 Business Services:"
echo "    💰 Wallet:             http://localhost:8005"
echo "    👥 Social:             http://localhost:8009"
echo "    🎁 Rewards:            http://localhost:8010"
echo "    📄 Content:            http://localhost:8011"
echo "    🎬 Video:              http://localhost:8012"
echo "    🛒 Commerce:           http://localhost:8014"
echo "    💼 Jobs-Grab:          http://localhost:8023"
echo ""
echo "  🔍 Intelligence:"
echo "    🔍 Search:             http://localhost:8016"
echo "    🎯 Recommendation:     http://localhost:8019"
echo ""
echo "  ⚙️  System Services:"
echo "    🛡️  Moderation:        http://localhost:8018"
echo "    📢 Advertising:        http://localhost:8020"
echo "    ⚙️  Admin:             http://localhost:8021"

echo ""
print_status "🛠️  Management Commands:"
echo "  📋 Service Status:       docker compose -f docker-compose.yml ps"
echo "  📝 View Logs:           docker compose -f docker-compose.yml logs [service-name]"
echo "  🛑 Stop All:            docker compose -f docker-compose.yml down"
echo ""
echo "  🔧 Group Scripts:"
echo "    ./start-foundation-infrastructure.sh"
echo "    ./start-core-platform.sh"
echo "    ./start-business-services.sh"
echo "    ./start-intelligence-services.sh"
echo "    ./start-system-services.sh"

print_success "🎉 All service groups started according to specs organization!"