# Bash Scripts Production Migration - Quick Checklist

**Status**: 📋 TODO  
**Target Date**: After Service-22 completion  
**Estimated Time**: 5-8 days

---

## 🎯 Prerequisites

- [ ] Service-22 business logic 100% complete
- [ ] All Rust tests passing (50+ tests)
- [ ] Production Kubernetes cluster ready
- [ ] Domain names configured (auth.usc.com, api.usc.com)

---

## Phase 1: Verify Infrastructure (0.5 days)

### Service-01 Gateway Verification
- [ ] Verify Gateway is running
  ```bash
  kubectl get pods -l app=service-01-gateway
  # Should show: Running
  ```
- [ ] Test Gateway health
  ```bash
  curl https://api.usc.com/health
  # Should return: 200 OK
  ```
- [ ] Test token validation
  ```bash
  curl -H "authorization: Bearer invalid-token" https://api.usc.com/kafka/v1/health
  # Should return: 401 Unauthorized
  ```

### Service-02 Auth Verification
- [ ] Verify Auth service is running
  ```bash
  kubectl get pods -l app=service-02-auth
  # Should show: Running
  ```
- [ ] Test login endpoint
  ```bash
  curl -X POST https://api.usc.com/auth/login \
    -H "Content-Type: application/json" \
    -d '{"username":"test-user","password":"test-password"}'
  # Should return: {"access_token":"...","expires_in":900}
  ```
- [ ] Verify token in Redis
  ```bash
  TOKEN=$(curl -s -X POST https://api.usc.com/auth/login \
    -H "Content-Type: application/json" \
    -d '{"username":"test-user","password":"test-password"}' | jq -r '.access_token')
  redis-cli -c GET "token:${TOKEN}"
  # Should return: token metadata
  ```

### Redis Cluster Verification
- [ ] Check Redis cluster health
  ```bash
  redis-cli -c CLUSTER INFO
  # Should show: cluster_state:ok
  ```
- [ ] Test token storage
  ```bash
  redis-cli -c SET "test:key" "test:value" EX 60
  redis-cli -c GET "test:key"
  # Should return: "test:value"
  ```

---

## Phase 2: Service-22 Update (1 day)

### Code Changes
- [ ] Update `src/infrastructure/auth/interceptor.rs`
  - Remove: Direct Redis token validation (Gateway does this)
  - Add: Extract user_id from Gateway metadata
  - Keep: Optional endpoint-specific permission checks
- [ ] Update `config.prod.toml`
  - Set `auth.mode = "gateway"` (trust Gateway metadata)
  - Configure metadata headers (x-user-id, x-user-roles)
- [ ] Run quality workflow:
  ```bash
  cargo fmt
  cargo clippy --all-targets  # 0 warnings
  cargo test --lib            # All pass
  cargo build --release       # Success
  ```

### Deployment
- [ ] Build Docker image
  ```bash
  docker build -t service-22:prod .
  ```
- [ ] Deploy to K8s
  ```bash
  kubectl apply -f k8s/production/service-22.yaml
  ```
- [ ] Verify health check
  ```bash
  TOKEN=$(bash tests/docs/manual-testing/auth_client.sh)
  curl -H "authorization: Bearer $TOKEN" https://api.usc.com/kafka/v1/health
  # Should return: 200 OK
  ```

---

## Phase 3: Bash Scripts Update (0.5 days)

### Create New Scripts
- [ ] Create `auth_client.sh` (get OpaqueToken from Service-02 via Gateway)
  ```bash
  # tests/docs/manual-testing/auth_client.sh
  curl -X POST https://api.usc.com/auth/login \
    -H "Content-Type: application/json" \
    -d '{"username":"test-user","password":"test-password"}' \
    | jq -r '.access_token'
  ```
- [ ] Test token generation:
  ```bash
  TOKEN=$(bash auth_client.sh)
  echo "Token: ${TOKEN:0:20}..."
  redis-cli -c GET "token:${TOKEN}"
  # Should show token metadata
  ```

### Update Existing Scripts (7 files)
- [ ] `test_topic_management.sh`
  - Replace `generate_opaque_token.sh` with `auth_client.sh`
  - Change URL to Gateway: `https://api.usc.com`
- [ ] `test_consumer_group_management.sh`
- [ ] `test_message_consumption.sh`
- [ ] `test_message_publishing.sh`
- [ ] `test_schema_registry.sh`
- [ ] `test_stream_processing.sh`
- [ ] `test_monitoring.sh`

### Update Master Scripts
- [ ] `test_all.sh` - Update to use `auth_client.sh`
- [ ] `run_tests_docker.sh` - Update environment variables
- [ ] `run_integration_tests.sh` - Update Gateway URL

---

## Phase 4: Testing & Validation (1 day)

### Authentication Tests
- [ ] Valid token works
  ```bash
  bash test_topic_management.sh
  # Should succeed ✅
  ```
- [ ] Invalid token fails
  ```bash
  grpcurl -H "authorization: Bearer invalid" https://api.usc.com ...
  # Should return 401 ✅
  ```
- [ ] Expired token fails
  ```bash
  # Wait for token to expire, then test
  # Should return 401 ✅
  ```

### Authorization Tests
- [ ] User with permission succeeds
  ```bash
  USERNAME=admin-user bash test_topic_management.sh
  # Should succeed ✅
  ```
- [ ] User without permission fails
  ```bash
  USERNAME=readonly-user bash test_topic_management.sh
  # Should return 403 ✅
  ```

### Integration Tests
- [ ] All 7 test scripts pass
  ```bash
  bash test_all.sh
  # All tests pass ✅
  ```
- [ ] Load testing passes
  ```bash
  k6 run load_test_with_auth.js
  # p95 <100ms, p99 <200ms ✅
  ```

### Documentation
- [ ] Update `README.md` with new flow
- [ ] Document Auth service setup
- [ ] Document Gateway configuration
- [ ] Document environment variables
- [ ] Add troubleshooting section

---

## 🔍 Verification Commands

### Check Auth Service
```bash
# Keycloak health
curl https://auth.usc.com/health

# Get token
TOKEN=$(bash auth_client.sh)
echo "Token: ${TOKEN:0:20}..."

# Decode token
echo "$TOKEN" | cut -d. -f2 | base64 -d | jq .
```

### Check Gateway
```bash
# Gateway health
curl https://api.usc.com/health

# Test JWT validation
curl -H "authorization: Bearer invalid-token" https://api.usc.com/kafka/v1/health
# Should return 401
```

### Check Service-22
```bash
# Service health (via Gateway)
curl -H "authorization: Bearer $TOKEN" https://api.usc.com/kafka/v1/health

# Test endpoint
bash test_topic_management.sh
```

---

## 📊 Success Metrics

- [ ] **Auth service uptime**: >99.9%
- [ ] **Token generation**: <100ms
- [ ] **JWT validation**: <10ms
- [ ] **End-to-end latency**: p95 <100ms, p99 <200ms
- [ ] **All bash scripts work**: No limitations ✅
- [ ] **Zero bash array issues**: Fixed by using Auth service ✅

---

## 🚨 Rollback Plan

If migration fails:

1. **Revert Service-22**:
   ```bash
   kubectl rollout undo deployment/service-22
   ```

2. **Switch back to dev mode**:
   ```bash
   # Update config
   kubectl set env deployment/service-22 AUTH_MODE=redis
   ```

3. **Use old bash scripts**:
   ```bash
   cd tests/docs/manual-testing
   git checkout HEAD~1 *.sh
   ```

---

## 📚 Files to Update

### New Files
- `auth_client.sh` - Get token from Keycloak
- `PRODUCTION_MIGRATION_GUIDE.md` - Detailed guide (this file's companion)
- `MIGRATION_CHECKLIST.md` - This checklist

### Modified Files
- `test_topic_management.sh`
- `test_consumer_group_management.sh`
- `test_message_consumption.sh`
- `test_message_publishing.sh`
- `test_schema_registry.sh`
- `test_stream_processing.sh`
- `test_monitoring.sh`
- `test_all.sh`
- `run_tests_docker.sh`
- `run_integration_tests.sh`
- `README.md`

### Deprecated Files
- `generate_opaque_token.sh` - Replace with `auth_client.sh`
- `run_with_token.sh` - No longer needed

---

## 🎯 Timeline

| Week | Phase | Tasks |
|------|-------|-------|
| **Week 1** | Verify Infrastructure | Check Service-01 Gateway + Service-02 Auth |
| **Week 2** | Service Update | Update Service-22 code (minimal changes) |
| **Week 3** | Scripts Update | Update all bash scripts |
| **Week 4** | Testing | Validate + document |

---

## ✅ Final Verification

Before marking as complete:

```bash
# 1. All infrastructure healthy
kubectl get pods -n production
# All pods Running ✅

# 2. Auth flow works
TOKEN=$(bash auth_client.sh)
echo "$TOKEN" | cut -d. -f2 | base64 -d | jq .
# Valid JWT ✅

# 3. All tests pass
bash test_all.sh
# All pass ✅

# 4. Load testing passes
k6 run load_test_with_auth.js
# Meets SLA ✅

# 5. Documentation complete
ls -la *.md
# All docs updated ✅
```

---

**Status**: 📋 **READY TO START**  
**Blocked By**: Service-22 completion  
**Owner**: Backend + DevOps team  
**Priority**: High

---

**Created**: 2026-01-05  
**Last Updated**: 2026-01-05  
**Next Review**: After Service-22 completion
