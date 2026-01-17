#!/bin/bash
# USC Platform Complete Health Check Script
# Verifies all infrastructure and services are healthy

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to check if a port is open
check_port() {
    local host=$1
    local port=$2
    local timeout=${3:-5}
    
    if timeout $timeout bash -c "</dev/tcp/$host/$port" 2>/dev/null; then
        return 0
    else
        return 1
    fi
}

# Function to check HTTP endpoint
check_http() {
    local url=$1
    local timeout=${2:-5}
    
    if curl -s -f --max-time $timeout "$url" > /dev/null 2>&1; then
        return 0
    else
        return 1
    fi
}

echo -e "${BLUE}🔍 USC Platform Health Check${NC}"
echo -e "${BLUE}================================${NC}"
echo "Started at: $(date)"
echo ""

# Infrastructure Health Checks
echo -e "${YELLOW}📊 Infrastructure Services:${NC}"

# Redis
if check_port localhost 6379; then
    echo -e "✅ Redis (6379): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Redis (6379): ${RED}Down${NC}"
fi

# ScyllaDB Cluster
if check_port localhost 9042; then
    echo -e "✅ ScyllaDB Node 1 (9042): ${GREEN}Healthy${NC}"
else
    echo -e "❌ ScyllaDB Node 1 (9042): ${RED}Down${NC}"
fi

if check_port localhost 9043; then
    echo -e "✅ ScyllaDB Node 2 (9043): ${GREEN}Healthy${NC}"
else
    echo -e "❌ ScyllaDB Node 2 (9043): ${RED}Down${NC}"
fi

# Kafka
if check_port localhost 9092; then
    echo -e "✅ Kafka (9092): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Kafka (9092): ${RED}Down${NC}"
fi

# ClickHouse
if check_http "http://localhost:8123/ping"; then
    echo -e "✅ ClickHouse (8123): ${GREEN}Healthy${NC}"
else
    echo -e "❌ ClickHouse (8123): ${RED}Down${NC}"
fi

# InfluxDB
if check_http "http://localhost:8086/health"; then
    echo -e "✅ InfluxDB (8086): ${GREEN}Healthy${NC}"
else
    echo -e "❌ InfluxDB (8086): ${RED}Down${NC}"
fi

# Qdrant
if check_port localhost 6333; then
    echo -e "✅ Qdrant (6333): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Qdrant (6333): ${RED}Down${NC}"
fi

# MinIO
if check_http "http://localhost:9030/minio/health/live"; then
    echo -e "✅ MinIO (9030): ${GREEN}Healthy${NC}"
else
    echo -e "❌ MinIO (9030): ${RED}Down${NC}"
fi

# Schema Registry
if check_http "http://localhost:8081/subjects"; then
    echo -e "✅ Schema Registry (8081): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Schema Registry (8081): ${RED}Down${NC}"
fi

# Prometheus
if check_http "http://localhost:9091/-/healthy"; then
    echo -e "✅ Prometheus (9091): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Prometheus (9091): ${RED}Down${NC}"
fi

# Grafana
if check_port localhost 3000; then
    echo -e "✅ Grafana (3000): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Grafana (3000): ${RED}Down${NC}"
fi

echo ""

# USC Services Health Checks (1-23)
echo -e "${YELLOW}🚀 USC Services (1-23):${NC}"

service_names=(
    "Gateway"
    "Auth"
    "User"
    "Blockchain-Core"
    "Wallet"
    "Security"
    "Caching"
    "Monitoring"
    "Social"
    "Bilateral-Rewards"
    "Content-Management"
    "Video"
    "AI"
    "Commerce"
    "Notification"
    "Search"
    "Analytics"
    "Moderation"
    "Recommendation"
    "Advertising"
    "Admin"
    "Kafka-Messaging"
    "Jobs-Grab"
)

healthy_services=0
total_services=23

for i in {1..23}; do
    port=$((8000 + i))
    service_name=${service_names[$((i-1))]}
    
    if check_port localhost $port; then
        echo -e "✅ Service-$(printf "%02d" $i) $service_name ($port): ${GREEN}Healthy${NC}"
        ((healthy_services++))
    else
        echo -e "❌ Service-$(printf "%02d" $i) $service_name ($port): ${RED}Down${NC}"
    fi
done

echo ""

# Metrics Endpoints Check
echo -e "${YELLOW}📈 Metrics Endpoints (9001-9023):${NC}"

healthy_metrics=0
total_metrics=23

for i in {1..23}; do
    port=$((9000 + i))
    service_name=${service_names[$((i-1))]}
    
    if check_http "http://localhost:$port/metrics"; then
        echo -e "✅ Service-$(printf "%02d" $i) $service_name Metrics ($port): ${GREEN}Available${NC}"
        ((healthy_metrics++))
    else
        echo -e "❌ Service-$(printf "%02d" $i) $service_name Metrics ($port): ${RED}Unavailable${NC}"
    fi
done

echo ""

# Special Service Checks
echo -e "${YELLOW}🔧 Special Service Endpoints:${NC}"

# Blockchain Substrate RPC
if check_port localhost 9933; then
    echo -e "✅ Blockchain Substrate RPC (9933): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Blockchain Substrate RPC (9933): ${RED}Down${NC}"
fi

# Social WebSocket
if check_port localhost 8090; then
    echo -e "✅ Social WebSocket (8090): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Social WebSocket (8090): ${RED}Down${NC}"
fi

# Notification WebSocket
if check_port localhost 8091; then
    echo -e "✅ Notification WebSocket (8091): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Notification WebSocket (8091): ${RED}Down${NC}"
fi

# Video RTMP
if check_port localhost 1935; then
    echo -e "✅ Video RTMP (1935): ${GREEN}Healthy${NC}"
else
    echo -e "❌ Video RTMP (1935): ${RED}Down${NC}"
fi

echo ""

# Summary
echo -e "${BLUE}📊 Health Check Summary:${NC}"
echo -e "${BLUE}========================${NC}"
echo -e "Services: ${healthy_services}/${total_services} healthy"
echo -e "Metrics: ${healthy_metrics}/${total_metrics} available"

if [ $healthy_services -eq $total_services ] && [ $healthy_metrics -eq $total_metrics ]; then
    echo -e "${GREEN}🎉 All systems operational!${NC}"
    exit 0
else
    echo -e "${RED}⚠️  Some services are down. Check logs for details.${NC}"
    exit 1
fi