# DLQ Monitoring & Metrics Dashboard

This document describes the metrics, monitoring setup, and dashboard configuration for the Dead Letter Queue (DLQ) feature in Service-22.

## 📊 DLQ Metrics Overview

All DLQ metrics follow Prometheus conventions and are collected automatically during operation.

### Core Metrics

 | Metric | Type | Labels | Description | 
 | -------- | ------ | -------- | ------------- | 
 | `dlq_messages_total` | Counter | `topic`, `status` | Total DLQ messages by topic and status | 
 | `dlq_retries_total` | Counter | `topic`, `retry_count` | Total retries attempted | 
 | `dlq_auto_routed_total` | Counter | `topic`, `error_code` | Messages auto-routed to DLQ | 
 | `dlq_routing_failures_total` | Counter | `topic` | Failed DLQ routing attempts | 
 | `dlq_resolve_total` | Counter | `topic`, `resolution` | Resolved messages (success/failure) | 
 | `dlq_size_bytes` | Gauge | `topic` | Current DLQ queue size in bytes | 
 | `dlq_processing_duration_ms` | Histogram | `topic`, `operation` | Processing duration by operation | 

---

## 🔍 Detailed Metrics

### 1. DLQ Messages Total

**Type:** Counter (increments only)

## Labels

- `topic` - Original message topic
- `status` - Current message status (failed, retrying, resolved)

## Query Example

```promql

# Total DLQ messages per topic
sum by (topic) (dlq_messages_total)

# Messages by status
sum by (status) (dlq_messages_total)

# Failed messages currently in DLQ
dlq_messages_total{status="failed"}
```

## Use Cases

- Track total messages in DLQ
- Identify problematic topics
- Monitor system health

---

### 2. DLQ Retries Total

**Type:** Counter

## Labels

- `topic` - Original message topic
- `retry_count` - Number of retries (1-3)

## Query Example

```promql

# Retry frequency
sum by (retry_count) (dlq_retries_total)

# Failed retries for specific topic
sum by (topic) (rate(dlq_retries_total[5m]))

# Avg retries per message
dlq_retries_total / dlq_messages_total
```

## Use Cases

- Identify frequently retried messages
- Detect topics with cascading failures
- Measure retry effectiveness

---

### 3. DLQ Auto Routed

**Type:** Counter

## Labels

- `topic` - Original topic
- `error_code` - Error classification

## Query Example

```promql

# Messages auto-routed by error type
sum by (error_code) (dlq_auto_routed_total)

# Routing rate per second
rate(dlq_auto_routed_total[1m])

# Top error codes
topk(10, sum by (error_code) (dlq_auto_routed_total))
```

## Use Cases

- Root cause analysis
- Error categorization
- Trend analysis

---

### 4. DLQ Routing Failures

**Type:** Counter

## Labels

- `topic` - Original topic

## Query Example

```promql

# Routing failure rate
rate(dlq_routing_failures_total[5m])

# Topics with highest failure rate
topk(5, rate(dlq_routing_failures_total[5m]))
```

## Use Cases

- Alert on routing problems
- Identify infrastructure issues
- Track system stability

---

### 5. DLQ Processing Duration

**Type:** Histogram

## Labels

- `topic` - Original topic
- `operation` - Operation type (store, get, update, delete)

## Query Example

```promql

# P95 latency for store operations
histogram_quantile(0.95, dlq_processing_duration_ms{operation="store"})

# Average latency by operation
avg by (operation) (rate(dlq_processing_duration_ms_sum[5m])) /
avg by (operation) (rate(dlq_processing_duration_ms_count[5m]))
```

## Use Cases

- Performance monitoring
- SLA tracking
- Bottleneck identification

---

## 📈 Grafana Dashboard

### Dashboard Configuration

```json
{
  "dashboard": {
    "title": "Service-22 DLQ Monitoring",
    "timezone": "browser",
    "panels": [
      {
        "title": "DLQ Messages by Status",
        "targets": [
          {
            "expr": "sum by (status) (dlq_messages_total)",
            "legendFormat": "{{status}}"
          }
        ],
        "type": "graph"
      },
      {
        "title": "Retry Distribution",
        "targets": [
          {
            "expr": "sum by (retry_count) (dlq_retries_total)",
            "legendFormat": "Retry {{retry_count}}"
          }
        ],
        "type": "piechart"
      },
      {
        "title": "Error Codes Frequency",
        "targets": [
          {
            "expr": "topk(10, sum by (error_code) (dlq_auto_routed_total))",
            "legendFormat": "{{error_code}}"
          }
        ],
        "type": "table"
      },
      {
        "title": "Routing Failures Rate",
        "targets": [
          {
            "expr": "rate(dlq_routing_failures_total[5m])",
            "legendFormat": "{{topic}}"
          }
        ],
        "type": "graph"
      },
      {
        "title": "Processing Latency (P95)",
        "targets": [
          {
            "expr": "histogram_quantile(0.95, dlq_processing_duration_ms)",
            "legendFormat": "{{operation}}"
          }
        ],
        "type": "graph"
      }
    ]
  }
}
```

### Dashboard Panels

#### Panel 1: DLQ Messages by Status (Pie Chart)

Shows distribution of messages across statuses.

## Query

```promql
sum by (status) (dlq_messages_total)
```

**Visualization:** Pie char

## Thresholds

- Red: status=failed > 100
- Yellow: status=retrying > 50

---

#### Panel 2: Retry Distribution (Table)

Shows how many messages at each retry level.

## Query

```promql
sum by (retry_count, topic) (dlq_retries_total)
```

**Visualization:** Table
**Columns:** retry_count, topic, value

---

#### Panel 3: Error Codes (Top 10 Bar Chart)

Most common error codes.

## Query

```promql
topk(10, sum by (error_code) (dlq_auto_routed_total))
```

**Visualization:** Bar char
**Colors:** Red gradient (higher = worse)

---

#### Panel 4: Routing Failures (Time Series)

Failures over time per topic.

## Query

```promql
rate(dlq_routing_failures_total[5m])
```

**Visualization:** Time series line char
**Alert Threshold:** > 5 failures/min

---

#### Panel 5: Processing Latency (Percentiles)

Performance metrics by operation.

## Query

```promql
histogram_quantile(0.95, dlq_processing_duration_ms)
```

**Visualization:** Multi-series line char

## SLA Lines

- P50: 5ms
- P95: 20ms
- P99: 50ms

---

## 🚨 Alerting Rules

### Alert 1: High Failure Rate

```yaml
alert: DLQHighFailureRate
expr: rate(dlq_routing_failures_total[5m]) > 5
for: 5m
annotations:
  summary: "DLQ routing failures exceeding threshold"
  description: "{{ $value }} failures/min in DLQ"
  severity: critical
```

## Triggers when

- More than 5 routing failures per minute
- For at least 5 minutes

## Actions

1. Check Kafka/ScyllaDB connectivity
1. Review error logs
1. Check disk space
1. Restart affected services if needed

---

### Alert 2: DLQ Queue Growing

```yaml
alert: DLQQueueSize
expr: dlq_size_bytes > 1000000000  # 1GB
for: 10m
annotations:
  summary: "DLQ queue size exceeding 1GB"
  description: "Current size: {{ humanize $value }}B"
  severity: warning
```

## Triggers when

- DLQ queue exceeds 1GB
- For at least 10 minutes

## Actions

1. Investigate why messages aren't being resolved
1. Check for stuck retries
1. Review error patterns

---

### Alert 3: Retry Exhaustion

```yaml
alert: DLQMaxRetriesExhausted
expr: (dlq_retries_total{retry_count="3"}
        - dlq_retries_total{retry_count="3"} offset 1h) > 100
for: 5m
annotations:
  summary: "Many messages exhausting max retries"
  description: "{{ $value }} messages reached max retries in last hour"
  severity: warning
```

## Triggers when
>

- >100 messages in last hour reached retry limit 3
- Sustained for 5 minutes

## Actions

1. Review error patterns
1. Check if there's a systematic issue
1. Consider if error handling needs adjustmen

---

### Alert 4: High Latency

```yaml
alert: DLQHighLatency
expr: histogram_quantile(0.95, dlq_processing_duration_ms) > 100
for: 5m
annotations:
  summary: "DLQ processing latency high"
  description: "P95 latency: {{ $value }}ms"
  severity: warning
```

## Triggers when

- 95th percentile latency > 100ms
- For at least 5 minutes

## Actions

1. Check database performance
1. Review query optimization
1. Monitor system resources

---

## 📊 Key Performance Indicators (KPIs)

### Health KPIs

 | KPI | Target | Warning | Critical | 
 | ----- | -------- | --------- | ---------- | 
 | DLQ Message Resolution Rate | 99.9% | <99% | <95% | 
 | P95 Processing Latency | <20ms | >50ms | >100ms | 
 | Routing Success Rate | 100% | >99.5% | >99% | 
 | Message Retry Success | >95% | >90% | >80% | 

### Business KPIs

 | KPI | Meaning | Target | 
 | ----- | --------- | -------- | 
 | Mean Time To Resolve | Avg time from error to resolution | <30s | 
 | % Messages Resolved | Messages that got fixed by retry | >95% | 
 | % Messages Unrecoverable | Messages that couldn't be fixed | <5% | 
 | Error Rate | Messages that fail initially | <1% | 

---

## 🔧 Setting Up Monitoring

### Step 1: Enable Prometheus Scraping

Add to `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: 'service-22'
    static_configs:
      - targets: ['localhost:8080']
    metrics_path: '/metrics'
    scrape_interval: 15s
```

### Step 2: Create Grafana Dashboard

```bash

# Install grafana-cli
brew install grafana-cli  # macOS

# or
sudo apt-get install grafana-cli  # Linux

# Export dashboard
grafana-cli admin export-dashboard
  --database=prometheus
  --datasource="Prometheus"
  > dlq-dashboard.json
```

### Step 3: Import to Grafana

1. Open Grafana: `http://localhost:3000`
1. Go to Dashboards → New → Impor
1. Upload `dlq-dashboard.json`
1. Select Prometheus datasource
1. Save dashboard

### Step 4: Configure Alerts

1. Go to Alerting → Alert Rules
1. Add each alert rule from above
1. Set notification channels
1. Enable alerts

---

## 📋 Monitoring Checklis

- [ ] Prometheus scraping service-22 metrics
- [ ] All metrics visible in Prometheus UI
- [ ] Grafana connected to Prometheus
- [ ] DLQ dashboard created and populated
- [ ] All alert rules configured
- [ ] Alert notifications enabled (Slack, PagerDuty, etc.)
- [ ] Dashboard exported to version control
- [ ] Runbook created for each aler
- [ ] On-call team trained on alerts
- [ ] Metrics baseline established

---

## 📚 Runbooks

### Runbook: DLQ High Failure Rate

**Symptom:** Alert: `DLQHighFailureRate` triggered

## Investigation

```bash

# 1. Check recent errors
docker-compose logs service-22 | grep -i error | tail -20

# 2. Check database connectivity
docker-compose exec scylladb cqlsh -e "SELECT * FROM system.peers;"

# 3. Check Kafka
docker-compose exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# 4. Query metrics
curl 'http://localhost:8080/metrics' | grep dlq_routing_failures
```

## Resolution

1. Restart service-22: `docker-compose restart service-22`
1. Clear connection pools
1. Check system resources (CPU, memory, disk)
1. If persists, escalate to on-call engineer

---

### Runbook: DLQ Queue Growing

**Symptom:** Alert: `DLQQueueSize` triggered

## Investigation

```bash

# 1. Check queue size
docker-compose exec scylladb cqlsh -e "
  USE kafka_messaging;
  SELECT COUNT(*) FROM dlq_messages;
"

# 2. Check message ages
docker-compose exec scylladb cqlsh -e "
  USE kafka_messaging;
  SELECT dlq_message_id, created_at, status
  FROM dlq_messages
  LIMIT 10;
"

# 3. Check stuck messages
docker-compose exec scylladb cqlsh -e "
  USE kafka_messaging;
  SELECT COUNT(*) FROM dlq_messages
  WHERE status = 'retrying' ALLOW FILTERING;
"
```

## Resolution

1. Identify messages stuck in 'retrying' status
1. Manually mark as 'resolved' if they've exhausted retries
1. Implement batch cleanup process
1. Increase TTL cleanup frequency

---

## 🎯 Optimization Tips

### Query Optimization

```promql

# Instead of
sum(dlq_messages_total)

# Use (more efficient)
sum by (status) (dlq_messages_total)
```

### Alert Tuning

- Start with wide thresholds
- Gradually tighten based on baseline
- Use `for:` clause to reduce false positives
- Document threshold rationale

### Dashboard Best Practices

- Show what matters most (top panel)
- Use consistent time ranges
- Group related metrics
- Add annotations for deployments
- Export and version control

---

## 📞 Suppor

For monitoring issues:

1. Check Prometheus targets: `http://localhost:9090/targets`
1. Check Grafana logs: `docker-compose logs grafana`
1. Check metrics export: `curl http://localhost:8080/metrics`
1. Review Prometheus documentation
1. Contact platform team

---

**Last Updated:** 2025-11-30
**Version:** 1.0.0
**Status:** Production Ready
