#!/bin/bash

# ========================================
# USC PLATFORM - BUILD ALL SERVICES BY GROUPS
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

print_header "🔨 USC PLATFORM - GROUPED SERVICE BUILD"
print_header "======================================="
print_status "Building services according to .kiro/specs organization"
print_status "Order: Foundation → Core → Business → Intelligence → System"
echo ""

# Track build results
TOTAL_GROUPS=5
SUCCESSFUL_GROUPS=0
FAILED_GROUPS=0

# Group 1: Foundation Infrastructure Services
print_group "Group 1/5: Foundation Infrastructure Services"
echo "=================================================="
./build-foundation-infrastructure.sh
if [ $? -eq 0 ]; then
    ((SUCCESSFUL_GROUPS++))
    print_success "✅ Foundation Infrastructure build completed successfully"
else
    ((FAILED_GROUPS++))
    print_warning "⚠️ Foundation Infrastructure build had issues"
fi

echo ""
sleep 2

# Group 2: Core Platform Services
print_group "Group 2/5: Core Platform Services"
echo "=================================================="
./build-core-platform.sh
if [ $? -eq 0 ]; then
    ((SUCCESSFUL_GROUPS++))
    print_success "✅ Core Platform build completed successfully"
else
    ((FAILED_GROUPS++))
    print_warning "⚠️ Core Platform build had issues"
fi

echo ""
sleep 2

# Group 3: Business Services
print_group "Group 3/5: Business Services"
echo "=================================================="
./build-business-services.sh
if [ $? -eq 0 ]; then
    ((SUCCESSFUL_GROUPS++))
    print_success "✅ Business Services build completed successfully"
else
    ((FAILED_GROUPS++))
    print_warning "⚠️ Business Services build had issues"
fi

echo ""
sleep 2

# Group 4: Intelligence Services
print_group "Group 4/5: Intelligence Services"
echo "=================================================="
./build-intelligence-services.sh
if [ $? -eq 0 ]; then
    ((SUCCESSFUL_GROUPS++))
    print_success "✅ Intelligence Services build completed successfully"
else
    ((FAILED_GROUPS++))
    print_warning "⚠️ Intelligence Services build had issues"
fi

echo ""
sleep 2

# Group 5: System Services
print_group "Group 5/5: System Services"
echo "=================================================="
./build-system-services.sh
if [ $? -eq 0 ]; then
    ((SUCCESSFUL_GROUPS++))
    print_success "✅ System Services build completed successfully"
else
    ((FAILED_GROUPS++))
    print_warning "⚠️ System Services build had issues"
fi

echo ""

# Final Summary
print_header "🎉 USC PLATFORM BUILD COMPLETED!"
print_header "================================"

print_status "📊 Build Summary:"
echo "=================================================="
print_success "Successfully built groups: $SUCCESSFUL_GROUPS/$TOTAL_GROUPS"
if [ $FAILED_GROUPS -gt 0 ]; then
    print_error "Failed groups: $FAILED_GROUPS/$TOTAL_GROUPS"
fi

echo ""
print_status "📋 Group Build Details:"
echo "  1. Foundation Infrastructure: Gateway, Auth, Security, Caching, Monitoring, Kafka"
echo "  2. Core Platform: User, Blockchain, AI, Notification, Analytics"
echo "  3. Business Services: Content, Wallet, Social, Rewards, Video, Commerce, Jobs-Grab"
echo "  4. Intelligence Services: Search, Recommendation"
echo "  5. System Services: Moderation, Advertising, Admin"

echo ""
print_status "🚀 Next Steps:"
echo "=================================================="
if [ $FAILED_GROUPS -eq 0 ]; then
    print_success "All services built successfully! Ready to start:"
    echo "  ./start-all-by-groups.sh"
else
    print_warning "Some builds failed. Check individual group build scripts:"
    echo "  ./build-foundation-infrastructure.sh"
    echo "  ./build-core-platform.sh"
    echo "  ./build-business-services.sh"
    echo "  ./build-intelligence-services.sh"
    echo "  ./build-system-services.sh"
fi

echo ""
print_status "🛠️ Individual Group Commands:"
echo "  Build: ./build-[group-name].sh"
echo "  Start: ./start-[group-name].sh"
echo "  Logs:  docker compose logs [service-name]"

if [ $FAILED_GROUPS -eq 0 ]; then
    print_success "🎉 All service groups built successfully!"
    exit 0
else
    print_warning "⚠️ Some service groups had build issues. Check logs for details."
    exit 1
fi