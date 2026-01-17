#!/bin/bash

# Redis Cluster Health Check Script
# Monitors Redis cluster health and provides detailed status information
# Part of Task 1.1: Set up Redis cluster infrastructure

set -e

REDIS_PASSWORD="${REDIS_PASSWORD:-usc-platform-redis-secret-2025-11-30}"

echo "🏥 Redis Cluster Health Check"
echo "=============================="

# Function to check individual node health
check_node_health() {
    local host=$1
    local port=$2
    local node_type=$3
    
    if redis-cli -h $host -p $port -a "$REDIS_PASSWORD" ping > /dev/null 2>&1; then
        echo "✅ $node_type $host:$port - HEALTHY"
        return 0
    else
        echo "❌ $node_type $host:$port - FAILED"
        return 1
    fi
}

# Note: Redis Cluster has built-in failover, so no Sentinels needed

echo "📋 1. Checking Redis Cluster Nodes..."

# Check master nodes
healthy_masters=0
total_masters=3

echo "🔧 Master Nodes:"
if check_node_health "redis-master-1" "6379" "Master"; then
    healthy_masters=$((healthy_masters + 1))
fi
if check_node_health "redis-master-2" "6379" "Master"; then
    healthy_masters=$((healthy_masters + 1))
fi
if check_node_health "redis-master-3" "6379" "Master"; then
    healthy_masters=$((healthy_masters + 1))
fi

# Check replica nodes
healthy_replicas=0
total_replicas=3

echo ""
echo "🔄 Replica Nodes:"
if check_node_health "redis-replica-1" "6379" "Replica"; then
    healthy_replicas=$((healthy_replicas + 1))
fi
if check_node_health "redis-replica-2" "6379" "Replica"; then
    healthy_replicas=$((healthy_replicas + 1))
fi
if check_node_health "redis-replica-3" "6379" "Replica"; then
    healthy_replicas=$((healthy_replicas + 1))
fi

echo ""
echo "📋 2. Redis Cluster Failover Status..."
echo "ℹ️  Redis Cluster has built-in automatic failover"
echo "ℹ️  No external Sentinels needed for high availability"

echo ""
echo "📋 3. Cluster Status Information..."

if [ $healthy_masters -gt 0 ]; then
    echo "📊 Cluster Info:"
    redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster info 2>/dev/null || echo "❌ Could not retrieve cluster info"
    
    echo ""
    echo "📊 Cluster Nodes:"
    redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster nodes 2>/dev/null || echo "❌ Could not retrieve cluster nodes"
    
    echo ""
    echo "📊 Slot Distribution:"
    redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster slots 2>/dev/null | head -20 || echo "❌ Could not retrieve slot distribution"
fi

echo ""
echo "📋 4. Performance Test..."

if [ $healthy_masters -gt 0 ]; then
    echo "🧪 Testing cluster performance..."
    
    # Test SET operation
    start_time=$(date +%s%N)
    redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" -c set health_check_key "$(date)" > /dev/null 2>&1
    set_time=$(( ($(date +%s%N) - start_time) / 1000000 ))
    
    # Test GET operation
    start_time=$(date +%s%N)
    result=$(redis-cli -h redis-master-2 -p 6379 -a "$REDIS_PASSWORD" -c get health_check_key 2>/dev/null)
    get_time=$(( ($(date +%s%N) - start_time) / 1000000 ))
    
    if [ -n "$result" ]; then
        echo "✅ SET operation: ${set_time}ms"
        echo "✅ GET operation: ${get_time}ms"
        
        # Cleanup
        redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" -c del health_check_key > /dev/null 2>&1
    else
        echo "❌ Performance test failed"
    fi
fi

echo ""
echo "📋 5. Health Summary"
echo "==================="

echo "🔧 Masters: $healthy_masters/$total_masters healthy"
echo "🔄 Replicas: $healthy_replicas/$total_replicas healthy"
echo "🔄 Failover: Built-in Redis Cluster automatic failover"

# Calculate overall health status
total_nodes=$((total_masters + total_replicas))
healthy_nodes=$((healthy_masters + healthy_replicas))
health_percentage=$((healthy_nodes * 100 / total_nodes))

echo ""
if [ $health_percentage -eq 100 ]; then
    echo "🎉 CLUSTER STATUS: HEALTHY (100%)"
    echo "✅ All cluster nodes are operational with automatic failover"
    exit 0
elif [ $health_percentage -ge 67 ] && [ $healthy_masters -ge 2 ]; then
    echo "⚠️  CLUSTER STATUS: DEGRADED ($health_percentage%)"
    echo "⚠️  Cluster is operational but some nodes are down"
    exit 1
else
    echo "❌ CLUSTER STATUS: CRITICAL ($health_percentage%)"
    echo "❌ Cluster may not be fully operational"
    exit 2
fi