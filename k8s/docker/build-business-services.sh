#!/bin/bash

# ========================================
# USC BUSINESS SERVICES - BUILD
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

print_group "🔨 Building USC Business Services"
echo "=================================================="
print_status "Services: Content, Wallet, Social, Rewards, Video, Commerce, Jobs-Grab, World"
echo ""

# Build services in sequential implementation order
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

BUILD_SUCCESS=0
BUILD_FAILED=0

for service_info in "${SERVICES[@]}"; do
    IFS=':' read -r service_name service_display_name <<< "$service_info"
    
    print_status "Building $service_display_name..."
    
    if docker compose -f docker-compose.yml build "$service_name" 2>&1; then
        print_success "$service_display_name built successfully"
        ((BUILD_SUCCESS++))
    else
        print_error "Failed to build $service_display_name"
        ((BUILD_FAILED++))
    fi
    
    echo ""
done

echo "=================================================="
if [ $BUILD_FAILED -eq 0 ]; then
    print_success "🎉 All Business Services built successfully!"
    print_status "✅ Successfully built: $BUILD_SUCCESS services"
else
    print_warning "⚠️ Business Services build completed with issues"
    print_status "✅ Successfully built: $BUILD_SUCCESS services"
    print_status "❌ Failed to build: $BUILD_FAILED services"
fi

echo ""
print_status "🚀 Ready to start Business Services:"
echo "  ./start-business-services.sh"