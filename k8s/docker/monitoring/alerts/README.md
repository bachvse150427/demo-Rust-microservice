# USC Platform Alerting Configuration

This directory contains Prometheus alerting rules for the USC Platform.

## Alert Files

### 1. `usc-platform-alerts.yml`
Platform-wide alerts covering all 24 services:
- Service health alerts
- Latency alerts (P95, P99)
- Gateway alerts (circuit breaker, WebSocket)
- Auth alerts (login success, token validation)
- Cache alerts (hit rate)
- Kafka alerts (consumer lag, producer errors)
- Security alerts (rate limits, DDoS, threats)
- Infrastructure alerts (ScyllaDB, Redis)
- Resource alerts (CPU, memory)

### 2. `service-01-gateway-alerts.yml`
Service-01 Gateway specific alerts (Task 3.3):
- **Task 3.3.1: Latency Alerts**
  - P95 latency > 100ms (warning)
  - P99 latency > 200ms (critical)
  - WebSocket latency > 50ms
  - Timeout rate > 1%

- **Task 3.3.2: Error Rate Alerts**
  - Overall error rate > 1% (warning)
  - Critical error rate > 5%
  - 5xx errors (Internal, Unavailable, Unknown, DataLoss)
  - Authentication failures > 10/s
  - Rate limit violations > 100/s
  - WebSocket connection failures > 5%

- **Task 3.3.3: Availability Alerts**
  - Service down
  - Circuit breaker open/half-open
  - Frequent circuit breaker trips (>5 in 10min)
  - Backend service unavailable
  - Connection pool exhausted (>90%)
  - WebSocket connection limit reached (>90%)
  - Health check failures

- **Performance Alerts**
  - Cache hit rate < 80%
  - High memory usage > 80%
  - High CPU usage > 80%
  - Request queue depth > 1000

## Alert Severity Levels

| Severity | Description | Response Time |
|----------|-------------|---------------|
| **critical** | Service down, data loss, major outage | Immediate (< 5 min) |
| **warning** | Degraded performance, potential issues | Within 30 min |
| **info** | Informational, no action required | Monitor |

## Alert Annotations

Each alert includes:
- **summary**: Brief description of the issue
- **description**: Detailed information with metric values
- **impact**: User/business impact
- **action**: Recommended remediation steps
- **runbook_url**: Link to detailed runbook (when available)

## Testing Alerts

### Validate Alert Rules

```bash
# Check syntax
promtool check rules k8s/docker/monitoring/alerts/*.yml

# Test specific alert
promtool test rules k8s/docker/monitoring/alerts/test-alerts.yml
```

### Reload Prometheus Configuration

```bash
# Reload without restart
curl -X POST http://localhost:9090/-/reload

# Or restart Prometheus
docker compose -f k8s/docker/docker-compose.yml restart prometheus
```

## Viewing Alerts

### Prometheus UI
- **Alerts**: http://localhost:9090/alerts
- **Rules**: http://localhost:9090/rules

### Alertmanager UI
- **Alerts**: http://localhost:9093/#/alerts
- **Silences**: http://localhost:9093/#/silences

## Alert Routing

Alerts are routed to Alertmanager based on labels:

```yaml
# Example routing (configure in alertmanager.yml)
routes:
  - match:
      severity: critical
    receiver: pagerduty
    
  - match:
      severity: warning
    receiver: slack
    
  - match:
      severity: info
    receiver: email
```

## Silencing Alerts

### Temporary Silence (Maintenance)

```bash
# Silence Gateway alerts for 1 hour
amtool silence add \
  service=service-01-gateway \
  --duration=1h \
  --comment="Maintenance window"
```

### Permanent Silence (False Positive)

Update alert rule with higher threshold or remove the rule.

## Alert Metrics

All alerts are based on Prometheus metrics exposed by services:

### Gateway Metrics (Port 9001)
- `grpc_server_handling_seconds_bucket` - Request latency histogram
- `grpc_server_handled_total` - Request count by status
- `proxy_request_timeout_total` - Timeout count
- `circuit_breaker_state` - Circuit breaker state (0=closed, 1=open, 2=half-open)
- `websocket_active_connections` - Active WebSocket connections
- `cache_hits_total` / `cache_requests_total` - Cache hit rate
- `auth_validation_failed_total` - Auth failure count
- `rate_limit_exceeded_total` - Rate limit violations

## Runbooks

Detailed runbooks for each alert:
- https://docs.usc-platform.com/runbooks/gateway-high-latency
- https://docs.usc-platform.com/runbooks/gateway-critical-latency
- https://docs.usc-platform.com/runbooks/gateway-high-error-rate
- https://docs.usc-platform.com/runbooks/gateway-critical-error-rate
- https://docs.usc-platform.com/runbooks/gateway-5xx-errors
- https://docs.usc-platform.com/runbooks/gateway-service-down
- https://docs.usc-platform.com/runbooks/circuit-breaker-open

## Adding New Alerts

1. **Define alert rule** in appropriate YAML file
2. **Test alert rule** with promtool
3. **Document alert** in this README
4. **Create runbook** if needed
5. **Reload Prometheus** configuration

### Alert Rule Template

```yaml
- alert: AlertName
  expr: metric_expression > threshold
  for: duration
  labels:
    severity: warning|critical|info
    service: service-name
    component: component-name
  annotations:
    summary: "Brief description"
    description: "Detailed description with {{ $value }}"
    impact: "User/business impact"
    action: "Remediation steps"
    runbook_url: "https://docs.usc-platform.com/runbooks/alert-name"
```

## Monitoring Best Practices

1. **Alert on symptoms, not causes** - Alert on user-facing issues
2. **Use appropriate thresholds** - Avoid alert fatigue
3. **Include actionable information** - Clear remediation steps
4. **Test alerts regularly** - Ensure they fire correctly
5. **Review and tune** - Adjust thresholds based on experience
6. **Document runbooks** - Detailed troubleshooting guides

## References

- [Prometheus Alerting](https://prometheus.io/docs/alerting/latest/overview/)
- [Alertmanager](https://prometheus.io/docs/alerting/latest/alertmanager/)
- [Alert Rule Best Practices](https://prometheus.io/docs/practices/alerting/)
