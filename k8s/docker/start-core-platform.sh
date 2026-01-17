#!/bin/bash

# ========================================
# USC CORE PLATFORM SERVICES
# Based on .kiro/specs/usc-core-platform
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

print_group "🚀 Starting USC Core Platform Services"
echo "=================================================="
print_status "Services: User, Blockchain Core, AI, Notification, Analytics"
echo ""

# Start services in dependency order
SERVICES=(
    "service-03-user:Service-03 User"
    "service-04-usc-blockchain-core:Service-04 USC Blockchain Core"
    "service-13-ai:Service-13 AI"
    "service-17-analytics:Service-17 Analytics"
    "service-15-notification:Service-15 Notification"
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
    print_success "🎉 All Core Platform Services started successfully!"
    print_status "✅ Successfully started: $START_SUCCESS services"
else
    print_warning "⚠️ Core Platform startup completed with issues"
    print_status "✅ Successfully started: $START_SUCCESS services"
    print_status "❌ Failed to start: $START_FAILED services"
fi

# Show service status
print_status "Core Platform Service Status:"
docker compose -f docker-compose.yml ps | grep -E "(user|blockchain|ai|notification|analytics)"

echo ""
print_status "🌐 Core Platform Access Points:"
echo "  👤 User Service:         http://localhost:8003"
echo "  ⛓️  Blockchain Core:      http://localhost:8004"
echo "  🧠 AI Service:           http://localhost:8013"
echo "  📢 Notification:         http://localhost:8015"
echo "  📊 Analytics:            http://localhost:8017"