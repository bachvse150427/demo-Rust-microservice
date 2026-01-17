#!/bin/bash

# Redis Cluster Health Check Script (Internal Docker Network)
# Runs from within Docker network to check cluster health

set -e

REDIS_PASSWORD="${REDIS_PASSWORD:-usc-platform-redis-secret-2025-11-30}"

echo "🏥 Redis Cluster Health Check (Internal)"
echo "========================================"

echo "📋 1. Cluster Status Information..."

# Check cluster info from master-1
echo "📊 Cluster Info:"
redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster info 2>/dev/null || echo "❌ Could not retrieve cluster info"

echo ""
echo "📊 Cluster Nodes:"
redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster nodes 2>/dev/null || echo "❌ Could not retrieve cluster nodes"

echo ""
echo "📋 2. Performance Test..."

echo "🧪 Testing cluster performance..."

# Test SET operation
start_time=$(date +%s%N)
redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" -c set health_check_key "$(date)" > /dev/null 2>&1
set_time=$(( ($(date +%s%N) - start_time) / 1000000 ))

# Test GET operation from different master
start_time=$(date +%s%N)
result=$(redis-cli -h redis-master-2 -p 6379 -a "$REDIS_PASSWORD" -c get health_check_key 2>/dev/null)
get_time=$(( ($(date +%s%N) - start_time) / 1000000 ))

if [ -n "$result" ]; then
    echo "✅ SET operation: ${set_time}ms"
    echo "✅ GET operation: ${get_time}ms"
    echo "✅ Cross-node operation successful"
    
    # Cleanup
    redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" -c del health_check_key > /dev/null 2>&1
else
    echo "❌ Performance test failed"
fi

echo ""
echo "📋 3. Failover Capability Test..."

# Count masters and replicas
masters=$(redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster nodes 2>/dev/null | grep -c "master" || echo "0")
replicas=$(redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster nodes 2>/dev/null | grep -c "slave" || echo "0")

echo "🔧 Masters: $masters"
echo "🔄 Replicas: $replicas"
echo "🔄 Failover: Built-in Redis Cluster automatic failover"

# Check if all slots are covered
slots_info=$(redis-cli -h redis-master-1 -p 6379 -a "$REDIS_PASSWORD" cluster info 2>/dev/null | grep "cluster_slots_assigned" | cut -d: -f2 | tr -d '\r')
if [ "$slots_info" = "16384" ]; then
    echo "✅ All 16,384 hash slots are assigned"
else
    echo "❌ Hash slots not fully assigned: $slots_info/16384"
fi

echo ""
echo "📋 4. Health Summary"
echo "==================="

if [ "$masters" = "3" ] && [ "$replicas" = "3" ] && [ "$slots_info" = "16384" ]; then
    echo "🎉 CLUSTER STATUS: HEALTHY (100%)"
    echo "✅ All cluster nodes operational with automatic failover"
    exit 0
elif [ "$masters" -ge "2" ] && [ "$slots_info" = "16384" ]; then
    echo "⚠️  CLUSTER STATUS: DEGRADED"
    echo "⚠️  Cluster is operational but some nodes may be down"
    exit 1
else
    echo "❌ CLUSTER STATUS: CRITICAL"
    echo "❌ Cluster may not be fully operational"
    exit 2
fi