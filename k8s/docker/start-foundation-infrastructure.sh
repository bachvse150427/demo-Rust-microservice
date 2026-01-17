#!/bin/bash

# ========================================
# USC FOUNDATION INFRASTRUCTURE SERVICES
# Based on .kiro/specs/usc-foundation-infrastructure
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

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Check if we're in the right directory
if [ ! -f "$SCRIPT_DIR/docker-compose.yml" ]; then
    print_error "docker-compose.yml not found at $SCRIPT_DIR/docker-compose.yml"
    exit 1
fi

cd "$SCRIPT_DIR"

print_group "🚀 Starting USC Foundation Infrastructure Services"
echo "=================================================="
print_status "Services: Gateway, Auth, Security, Caching, Monitoring, Kafka Messaging"
echo ""

# Start services in dependency order
SERVICES=(
    "service-07-caching:Service-07 Caching"
    "service-22-kafka-messaging:Service-22 Kafka Messaging"
    "service-08-monitoring:Service-08 Monitoring"
    "service-02-auth:Service-02 Auth"
    "service-06-security:Service-06 Security"
    "service-01-gateway:Service-01 Gateway"
)

START_SUCCESS=0
START_FAILED=0

for service_info in "${SERVICES[@]}"; do
    IFS=':' read -r service_name service_display_name <<< "$service_info"
    
    print_status "Starting $service_display_name..."
    
    if docker compose -f docker-compose.yml up -d "$service_name" 2>&1; then
        print_success "$service_display_name started successfully"
        ((START_SUCCESS++))
    else
        print_error "Failed to start $service_display_name"
        ((START_FAILED++))
    fi
    
    echo ""
done

echo "=================================================="
if [ $START_FAILED -eq 0 ]; then
    print_success "🎉 All Foundation Infrastructure Services started successfully!"
    print_status "✅ Successfully started: $START_SUCCESS services"
else
    print_warning "⚠️ Foundation Infrastructure startup completed with issues"
    print_status "✅ Successfully started: $START_SUCCESS services"
    print_status "❌ Failed to start: $START_FAILED services"
fi

# Show service status
print_status "Foundation Infrastructure Service Status:"
docker compose -f docker-compose.yml ps | grep -E "(gateway|auth|security|caching|monitoring|kafka-messaging)"

echo ""
print_status "🌐 Foundation Infrastructure Access Points:"
echo "  🚪 Gateway (gRPC):       http://localhost:8001"
echo "  🔐 Auth Service:         http://localhost:8002"
echo "  🛡️  Security Service:     http://localhost:8006"
echo "  🗄️  Caching Service:      http://localhost:8007"
echo "  📊 Monitoring Service:   http://localhost:8008"
echo "  📨 Kafka Messaging:     http://localhost:8022"