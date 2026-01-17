# Security Testing for Service-01 Gateway

This directory contains security testing scripts and configurations for Service-01 Gateway.

## Prerequisites

### Install Security Testing Tools

```bash
# 1. OWASP ZAP - Web application security scanner
brew install --cask owasp-zap  # macOS
# or download from: https://www.zaproxy.org/download/

# 2. Nuclei - Vulnerability scanner
brew install nuclei  # macOS
# or
go install -v github.com/projectdiscovery/nuclei/v2/cmd/nuclei@latest

# 3. grpcurl - gRPC testing
brew install grpcurl  # macOS

# 4. sqlmap - SQL injection testing (if needed)
brew install sqlmap  # macOS

# 5. nikto - Web server scanner
brew install nikto  # macOS
```

## Security Testing Scenarios

### Scenario 1: Authentication Testing

**Target**: Verify authentication bypass is not possible

```bash
# Run authentication tests
./auth-security-test.sh

# Expected results:
# - Unauthenticated requests rejected
# - Invalid tokens rejected
# - Expired tokens rejected
# - Token tampering detected
```

### Scenario 2: Authorization Testing

**Target**: Verify RBAC enforcement

```bash
# Run authorization tests
./authz-security-test.sh

# Expected results:
# - Users cannot access unauthorized services
# - Role-based access enforced
# - Permission checks working
```

### Scenario 3: Input Validation Testing

**Target**: Verify injection attacks are prevented

```bash
# Run input validation tests
./input-validation-test.sh

# Expected results:
# - SQL injection blocked
# - XSS attacks blocked
# - Command injection blocked
# - Path traversal blocked
```

### Scenario 4: Rate Limiting Testing

**Target**: Verify rate limits are enforced

```bash
# Run rate limiting tests
./rate-limit-test.sh

# Expected results:
# - Rate limits enforced per IP
# - Rate limits enforced per user
# - Burst traffic handled correctly
# - Ban mechanism working
```

### Scenario 5: Vulnerability Scanning

**Target**: Identify known vulnerabilities

```bash
# Run vulnerability scan
./vulnerability-scan.sh

# Expected results:
# - No critical vulnerabilities
# - No high-severity issues
# - Known CVEs addressed
```

## Test Infrastructure

### Start Gateway in Test Mode

```bash
# Start Gateway with test configuration
cd usc-22-rust-services/service-01-gateway
RUST_LOG=debug cargo run --release

# Or use Docker
docker compose -f k8s/docker/docker-compose.yml up -d service-01-gateway
```

### Start Backend Services

```bash
# Start required services
docker compose -f k8s/docker/docker-compose.yml up -d \
  scylladb-node1 \
  redis \
  kafka \
  service-02-auth \
  service-03-user
```

## Security Test Scripts

All scripts are in this directory:
- `auth-security-test.sh` - Authentication security tests
- `authz-security-test.sh` - Authorization security tests
- `input-validation-test.sh` - Input validation tests
- `rate-limit-test.sh` - Rate limiting tests
- `vulnerability-scan.sh` - Vulnerability scanning
- `penetration-test.sh` - Comprehensive penetration testing
- `analyze-security-results.sh` - Results analysis

## Test Categories

### 1. Authentication Tests

**Tests**:
- Missing token rejection
- Invalid token rejection
- Expired token rejection
- Token tampering detection
- Token replay attack prevention
- Brute force protection

**Expected Behavior**:
```
✓ Request without token → 401 Unauthenticated
✓ Request with invalid token → 401 Unauthenticated
✓ Request with expired token → 401 Unauthenticated
✓ Request with tampered token → 401 Unauthenticated
✓ Repeated failed attempts → 429 Rate Limited
```

### 2. Authorization Tests

**Tests**:
- Access without permissions
- Role-based access control
- Privilege escalation attempts
- Cross-user data access
- Admin-only endpoint access

**Expected Behavior**:
```
✓ User accessing admin endpoint → 403 Forbidden
✓ User accessing other user's data → 403 Forbidden
✓ User with correct role → 200 OK
✓ Privilege escalation attempt → 403 Forbidden
```

### 3. Input Validation Tests

**Tests**:
- SQL injection attempts
- XSS payload injection
- Command injection attempts
- Path traversal attempts
- Buffer overflow attempts
- Malformed protobuf data

**Expected Behavior**:
```
✓ SQL injection payload → 400 Bad Request
✓ XSS payload → 400 Bad Request (sanitized)
✓ Command injection → 400 Bad Request
✓ Path traversal → 400 Bad Request
✓ Oversized payload → 413 Payload Too Large
✓ Malformed data → 400 Bad Request
```

### 4. Rate Limiting Tests

**Tests**:
- Per-IP rate limits
- Per-user rate limits
- Burst traffic handling
- Ban mechanism
- Whitelist functionality

**Expected Behavior**:
```
✓ 100 req/s from IP → OK
✓ 101 req/s from IP → 429 Rate Limited
✓ Burst of 200 requests → Handled with burst allowance
✓ 10 violations → IP banned
✓ Whitelisted IP → No rate limit
```

### 5. Vulnerability Scanning

**Tests**:
- Known CVE scanning
- Dependency vulnerabilities
- Configuration issues
- SSL/TLS vulnerabilities
- Header security issues

**Expected Behavior**:
```
✓ No critical CVEs
✓ No high-severity vulnerabilities
✓ Dependencies up to date
✓ Strong TLS configuration
✓ Security headers present
```

## Results Analysis

### Expected Results

**Authentication**:
- ✅ All unauthenticated requests rejected
- ✅ Token validation working correctly
- ✅ No authentication bypass possible

**Authorization**:
- ✅ RBAC enforcement working
- ✅ No privilege escalation possible
- ✅ Cross-user access prevented

**Input Validation**:
- ✅ All injection attacks blocked
- ✅ Sanitization working correctly
- ✅ Size limits enforced

**Rate Limiting**:
- ✅ Rate limits enforced correctly
- ✅ Ban mechanism working
- ✅ No DoS possible

**Vulnerabilities**:
- ✅ No critical vulnerabilities
- ✅ No high-severity issues
- ✅ Security best practices followed

### Actual Results

Results will be saved to:
- `results/auth-security-test-{timestamp}.txt`
- `results/authz-security-test-{timestamp}.txt`
- `results/input-validation-test-{timestamp}.txt`
- `results/rate-limit-test-{timestamp}.txt`
- `results/vulnerability-scan-{timestamp}.json`
- `results/penetration-test-{timestamp}.html`

## Troubleshooting

### Issue: Tests Failing Due to Missing Implementation

```bash
# Check if authentication is implemented
curl -v http://localhost:8001/health

# If authentication not implemented, tests will fail
# This is expected - implement security features first
```

### Issue: Rate Limiting Not Working

```bash
# Check if rate limiting is configured
grep -r "DdosProtection" usc-22-rust-services/service-01-gateway/src/

# Check Redis is running (required for rate limiting)
docker compose -f k8s/docker/docker-compose.yml ps redis
```

### Issue: False Positives in Vulnerability Scan

```bash
# Review scan results
cat results/vulnerability-scan-*.json | jq '.vulnerabilities[] | select(.severity == "CRITICAL")'

# Verify if vulnerabilities are actual issues or false positives
# Update scan configuration to exclude false positives
```

## Continuous Security Testing

### Run Nightly Security Tests

```bash
# Add to cron (run every night at 3 AM)
0 3 * * * cd /path/to/project && ./k8s/docker/security-testing/run-all-security-tests.sh
```

### CI/CD Integration

```yaml
# .github/workflows/security-test.yml
name: Security Test
on:
  push:
    branches: [main, develop]
  schedule:
    - cron: '0 3 * * *'  # Every night at 3 AM

jobs:
  security-test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Start services
        run: docker compose -f k8s/docker/docker-compose.yml up -d
      
      - name: Run security tests
        run: ./k8s/docker/security-testing/run-all-security-tests.sh
      
      - name: Upload results
        uses: actions/upload-artifact@v3
        with:
          name: security-test-results
          path: k8s/docker/security-testing/results/
      
      - name: Fail on critical issues
        run: |
          if grep -q "CRITICAL" results/vulnerability-scan-*.json; then
            echo "Critical vulnerabilities found!"
            exit 1
          fi
```

## Security Testing Checklist

### Before Testing
- [ ] Gateway is running
- [ ] Backend services are running
- [ ] Test environment is isolated
- [ ] Test data is prepared
- [ ] Security tools are installed

### During Testing
- [ ] Run authentication tests
- [ ] Run authorization tests
- [ ] Run input validation tests
- [ ] Run rate limiting tests
- [ ] Run vulnerability scan
- [ ] Run penetration tests

### After Testing
- [ ] Review all test results
- [ ] Document findings
- [ ] Create tickets for issues
- [ ] Verify fixes
- [ ] Re-run failed tests

## Compliance Testing

### OWASP Top 10 Testing

```bash
# Test for each OWASP Top 10 risk
./owasp-top10-test.sh

# Expected: All OWASP Top 10 risks mitigated
```

### PCI DSS Testing (if applicable)

```bash
# Test PCI DSS requirements
./pci-dss-test.sh

# Expected: All PCI DSS requirements met
```

## References

- [OWASP Testing Guide](https://owasp.org/www-project-web-security-testing-guide/)
- [OWASP ZAP Documentation](https://www.zaproxy.org/docs/)
- [Nuclei Templates](https://github.com/projectdiscovery/nuclei-templates)
- [gRPC Security Guide](https://grpc.io/docs/guides/auth/)
- [NIST Cybersecurity Framework](https://www.nist.gov/cyberframework)
