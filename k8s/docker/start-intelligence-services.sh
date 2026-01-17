#!/bin/bash

# ========================================
# USC INTELLIGENCE SERVICES
# Based on .kiro/specs/usc-intelligence-services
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

print_group "🚀 Starting USC Intelligence Services"
echo "=================================================="
print_status "Services: Search, Recommendation"
print_status "Note: AI and Analytics are in Core Platform Services"
echo ""

# Start intelligence services
SERVICES=(
    "service-16-search:Service-16 Search"
    "service-19-recommendation:Service-19 Recommendation"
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
    
    sleep 2
done

echo ""
echo "=================================================="
if [ $START_FAILED -eq 0 ]; then
    print_success "🎉 All Intelligence Services started successfully!"
    print_status "✅ Successfully started: $START_SUCCESS services"
else
    print_warning "⚠️ Intelligence Services startup completed with issues"
    print_status "✅ Successfully started: $START_SUCCESS services"
    print_status "❌ Failed to start: $START_FAILED services"
fi

# Show service status
print_status "Intelligence Services Status:"
docker compose -f docker-compose.yml ps | grep -E "(search|recommendation)"

echo ""
print_status "🌐 Intelligence Services Access Points:"
echo "  🔍 Search Service:       http://localhost:8016"
echo "  🎯 Recommendation:       http://localhost:8019"
echo ""
print_status "📝 Note: Core AI services are available at:"
echo "  🧠 AI Service:           http://localhost:8013 (Core Platform)"
echo "  📊 Analytics:            http://localhost:8017 (Core Platform)"