#!/bin/bash

# ========================================
# USC BUSINESS SERVICES
# Based on .kiro/specs/usc-business-services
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

print_group "🚀 Starting USC Business Services"
echo "=================================================="
print_status "Services: Content, Wallet, Social, Rewards, Video, Commerce, Jobs-Grab, World"
echo ""

# Start services in sequential implementation order
SERVICES=(
    "service-11-content-management:Service-11 Content Management"
    "service-05-usc-wallet:Service-05 USC Wallet"
    "service-09-social:Service-09 Social"
    "service-10-usc-bilateral-rewards:Service-10 USC Bilateral Rewards"
    "service-12-video:Service-12 Video"
    "service-14-commerce:Service-14 Commerce"
    "service-23-jobs-grab:Service-23 Jobs-Grab"
    "service-24-world:Service-24 World (Metaverse)"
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
    print_success "🎉 All Business Services started successfully!"
    print_status "✅ Successfully started: $START_SUCCESS services"
else
    print_warning "⚠️ Business Services startup completed with issues"
    print_status "✅ Successfully started: $START_SUCCESS services"
    print_status "❌ Failed to start: $START_FAILED services"
fi

# Show service status
print_status "Business Services Status:"
docker compose -f docker-compose.yml ps | grep -E "(content|wallet|social|rewards|video|commerce|jobs|world)"

echo ""
print_status "🌐 Business Services Access Points:"
echo "  💰 USC Wallet:           http://localhost:8005"
echo "  👥 Social:               http://localhost:8009"
echo "  🎁 Bilateral Rewards:    http://localhost:8010"
echo "  📄 Content Management:   http://localhost:8011"
echo "  🎬 Video:                http://localhost:8012"
echo "  🛒 Commerce:             http://localhost:8014"
echo "  💼 Jobs-Grab:            http://localhost:8023"
echo "  🌍 World (Metaverse):    http://localhost:8024"