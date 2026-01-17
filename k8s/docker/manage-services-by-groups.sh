#!/bin/bash

# ========================================
# USC PLATFORM - UNIFIED SERVICE MANAGEMENT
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

# Function to show usage
show_usage() {
    print_header "🛠️  USC PLATFORM - UNIFIED SERVICE MANAGEMENT"
    print_header "============================================="
    echo ""
    echo "Usage: $0 [ACTION] [GROUP]"
    echo ""
    echo "ACTIONS:"
    echo "  build     - Build services"
    echo "  start     - Start services"
    echo "  stop      - Stop services"
    echo "  restart   - Restart services"
    echo "  status    - Show service status"
    echo "  logs      - Show service logs"
    echo ""
    echo "GROUPS:"
    echo "  all                    - All service groups"
    echo "  infrastructure         - Infrastructure layer (databases)"
    echo "  foundation             - Foundation services (Gateway, Auth, etc.)"
    echo "  core                   - Core platform services"
    echo "  business               - Business services"
    echo "  intelligence           - Intelligence services"
    echo "  system                 - System services"
    echo ""
    echo "EXAMPLES:"
    echo "  $0 build all                    # Build all services"
    echo "  $0 start foundation             # Start foundation services"
    echo "  $0 stop business                # Stop business services"
    echo "  $0 restart core                 # Restart core services"
    echo "  $0 status all                   # Show all service status"
    echo "  $0 logs foundation              # Show foundation service logs"
    echo ""
    echo "INDIVIDUAL GROUP SCRIPTS:"
    echo "  ./build-foundation-infrastructure.sh"
    echo "  ./start-foundation-infrastructure.sh"
    echo "  ./build-core-platform.sh"
    echo "  ./start-core-platform.sh"
    echo "  ./build-business-services.sh"
    echo "  ./start-business-services.sh"
    echo "  ./build-intelligence-services.sh"
    echo "  ./start-intelligence-services.sh"
    echo "  ./build-system-services.sh"
    echo "  ./start-system-services.sh"
    echo ""
}

# Function to execute group action
execute_group_action() {
    local action=$1
    local group=$2
    
    case $group in
        "infrastructure")
            case $action in
                "start")
                    print_group "Starting Infrastructure Layer..."
                    docker compose -f docker-compose.yml up -d \
                        scylladb-node1 scylladb-node2 scylladb-node3 \
                        redis-master-1 redis-master-2 redis-master-3 \
                        redis-replica-1 redis-replica-2 redis-replica-3 \
                        kafka-broker-1 kafka-broker-2 kafka-broker-3 \
                        schema-registry clickhouse influxdb qdrant minio \
                        quickwit prometheus grafana
                    ;;
                "stop")
                    print_group "Stopping Infrastructure Layer..."
                    docker compose -f docker-compose.yml stop \
                        scylladb-node1 scylladb-node2 scylladb-node3 \
                        redis-master-1 redis-master-2 redis-master-3 \
                        redis-replica-1 redis-replica-2 redis-replica-3 \
                        kafka-broker-1 kafka-broker-2 kafka-broker-3 \
                        schema-registry clickhouse influxdb qdrant minio \
                        quickwit prometheus grafana
                    ;;
                "status")
                    print_group "Infrastructure Layer Status:"
                    docker compose -f docker-compose.yml ps | grep -E "(scylladb|redis|kafka|clickhouse|influxdb|qdrant|minio|quickwit|prometheus|grafana|schema-registry)"
                    ;;
                *)
                    print_error "Action '$action' not supported for infrastructure group"
                    return 1
                    ;;
            esac
            ;;
        "foundation")
            case $action in
                "build") ./build-foundation-infrastructure.sh ;;
                "start") ./start-foundation-infrastructure.sh ;;
                "stop") 
                    docker compose -f docker-compose.yml stop \
                        service-01-gateway service-02-auth service-06-security \
                        service-07-caching service-08-monitoring service-22-kafka-messaging
                    ;;
                "restart")
                    docker compose -f docker-compose.yml restart \
                        service-01-gateway service-02-auth service-06-security \
                        service-07-caching service-08-monitoring service-22-kafka-messaging
                    ;;
                "status")
                    docker compose -f docker-compose.yml ps | grep -E "(gateway|auth|security|caching|monitoring|kafka-messaging)"
                    ;;
                "logs")
                    docker compose -f docker-compose.yml logs --tail=50 -f \
                        service-01-gateway service-02-auth service-06-security \
                        service-07-caching service-08-monitoring service-22-kafka-messaging
                    ;;
            esac
            ;;
        "core")
            case $action in
                "build") ./build-core-platform.sh ;;
                "start") ./start-core-platform.sh ;;
                "stop")
                    docker compose -f docker-compose.yml stop \
                        service-03-user service-04-blockchain service-13-ai \
                        service-15-notification service-17-analytics
                    ;;
                "restart")
                    docker compose -f docker-compose.yml restart \
                        service-03-user service-04-blockchain service-13-ai \
                        service-15-notification service-17-analytics
                    ;;
                "status")
                    docker compose -f docker-compose.yml ps | grep -E "(user|blockchain|ai|notification|analytics)"
                    ;;
                "logs")
                    docker compose -f docker-compose.yml logs --tail=50 -f \
                        service-03-user service-04-blockchain service-13-ai \
                        service-15-notification service-17-analytics
                    ;;
            esac
            ;;
        "business")
            case $action in
                "build") ./build-business-services.sh ;;
                "start") ./start-business-services.sh ;;
                "stop")
                    docker compose -f docker-compose.yml stop \
                        service-05-wallet service-09-social service-10-bilateral-rewards \
                        service-11-cms service-12-video service-14-commerce service-23-jobs-grab
                    ;;
                "restart")
                    docker compose -f docker-compose.yml restart \
                        service-05-wallet service-09-social service-10-bilateral-rewards \
                        service-11-cms service-12-video service-14-commerce service-23-jobs-grab
                    ;;
                "status")
                    docker compose -f docker-compose.yml ps | grep -E "(wallet|social|bilateral-rewards|cms|video|commerce|jobs-grab)"
                    ;;
                "logs")
                    docker compose -f docker-compose.yml logs --tail=50 -f \
                        service-05-wallet service-09-social service-10-bilateral-rewards \
                        service-11-cms service-12-video service-14-commerce service-23-jobs-grab
                    ;;
            esac
            ;;
        "intelligence")
            case $action in
                "build") ./build-intelligence-services.sh ;;
                "start") ./start-intelligence-services.sh ;;
                "stop")
                    docker compose -f docker-compose.yml stop \
                        service-16-search service-19-recommendation
                    ;;
                "restart")
                    docker compose -f docker-compose.yml restart \
                        service-16-search service-19-recommendation
                    ;;
                "status")
                    docker compose -f docker-compose.yml ps | grep -E "(search|recommendation)"
                    ;;
                "logs")
                    docker compose -f docker-compose.yml logs --tail=50 -f \
                        service-16-search service-19-recommendation
                    ;;
            esac
            ;;
        "system")
            case $action in
                "build") ./build-system-services.sh ;;
                "start") ./start-system-services.sh ;;
                "stop")
                    docker compose -f docker-compose.yml stop \
                        service-18-moderation service-20-advertising service-21-admin
                    ;;
                "restart")
                    docker compose -f docker-compose.yml restart \
                        service-18-moderation service-20-advertising service-21-admin
                    ;;
                "status")
                    docker compose -f docker-compose.yml ps | grep -E "(moderation|advertising|admin)"
                    ;;
                "logs")
                    docker compose -f docker-compose.yml logs --tail=50 -f \
                        service-18-moderation service-20-advertising service-21-admin
                    ;;
            esac
            ;;
        "all")
            case $action in
                "build") ./build-all-by-groups.sh ;;
                "start") ./start-all-by-groups.sh ;;
                "stop")
                    print_group "Stopping all services..."
                    docker compose -f docker-compose.yml down
                    ;;
                "restart")
                    print_group "Restarting all services..."
                    docker compose -f docker-compose.yml restart
                    ;;
                "status")
                    print_group "All Services Status:"
                    docker compose -f docker-compose.yml ps
                    ;;
                "logs")
                    print_group "All Services Logs (last 50 lines):"
                    docker compose -f docker-compose.yml logs --tail=50
                    ;;
            esac
            ;;
        *)
            print_error "Unknown group: $group"
            show_usage
            return 1
            ;;
    esac
}

# Main script logic
if [ $# -eq 0 ]; then
    show_usage
    exit 0
fi

ACTION=$1
GROUP=$2

if [ -z "$ACTION" ]; then
    print_error "Action is required"
    show_usage
    exit 1
fi

if [ -z "$GROUP" ]; then
    print_error "Group is required"
    show_usage
    exit 1
fi

# Validate action
case $ACTION in
    "build"|"start"|"stop"|"restart"|"status"|"logs")
        ;;
    *)
        print_error "Invalid action: $ACTION"
        show_usage
        exit 1
        ;;
esac

# Execute the action
print_header "🛠️  USC PLATFORM SERVICE MANAGEMENT"
print_header "===================================="
print_status "Action: $ACTION"
print_status "Group: $GROUP"
echo ""

execute_group_action "$ACTION" "$GROUP"

if [ $? -eq 0 ]; then
    print_success "✅ Action '$ACTION' completed successfully for group '$GROUP'"
else
    print_error "❌ Action '$ACTION' failed for group '$GROUP'"
    exit 1
fi