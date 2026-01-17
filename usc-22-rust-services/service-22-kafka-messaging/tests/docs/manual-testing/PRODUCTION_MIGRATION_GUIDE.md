# Production Migration Guide - Bash Scripts

**Status**: 📋 **ROADMAP - TO BE IMPLEMENTED**  
**Created**: 2026-01-05  
**Target**: After Service-22 completion + Auth infrastructure setup

---

## 🎯 Purpose

This document describes how to migrate bash scripts from **development mode** (local token generation) to **production mode** (Auth service integration) after Service-22 is completed.

---

## 📊 Current State vs Target State

### Current State (Development)

```
Bash Script
    ↓
generate_opaque_token.sh (local Redis)
    ↓ [Generates token with Python]
Redis Cluster (localhost:6379)
    ↓ [Stores token metadata]
Service-22 (localhost:8022)
    ↓ [Validates token from Redis]
Business Logic
```

**Limitations**:
- ⚠️ Token generation has bash array + Redis cluster issues
- ⚠️ Subshell execution `$()` doesn't work
- ⚠️ Only works for local development
- ⚠️ Not production-ready

### Target State (Production)

```
Bash Script
    ↓
Service-01 Gateway (https://api.usc.com)
    ↓ [Validates OpaqueToken from Redis]
Service-02 Auth (Authentication Service)
    ↓ [Issues OpaqueToken, stores in Redis]
Service-22 (via Gateway routing)
    ↓ [Receives validated request]
Business Logic
```

**Benefits**:
- ✅ USC Platform standard flow (Service-01 → Service-02)
- ✅ OpaqueToken (HMAC-SHA256, Redis-backed)
- ✅ No bash script limitations
- ✅ Production-ready
- ✅ Works with all 24 services

---

## 🏗️ Production Architecture

### 1. Authentication Flow

```
┌─────────────┐
│ Client/Test │
└──────┬──────┘
       │ 1. POST /auth/login
       │    {username, password}
       ↓
┌─────────────┐
│Service-01   │ (Gateway - api.usc.com)
│Gateway      │
└──────┬──────┘
       │ 2. Routes to Service-02 Auth
       ↓
┌─────────────┐
│Service-02   │ (Authentication Service)
│Auth         │
└──────┬──────┘
       │ 3. Validates credentials
       │    Issues OpaqueToken (HMAC-SHA256)
       │    Stores in Redis
       │    Returns {access_token, expires_in}
       ↓
┌─────────────┐
│ Bash Script │
└──────┬──────┘
       │ 4. gRPC call with token
       │    Header: "authorization: Bearer {token}"
       ↓
┌─────────────┐
│Service-01   │
│Gateway      │
└──────┬──────┘
       │ 5. Validates OpaqueToken from Redis
       │    Extracts user_id, roles
       │    Routes to Service-22
       ↓
┌─────────────┐
│ Service-22  │
└──────┬──────┘
       │ 6. Receives validated request
       │    (user_id already in metadata)
       ↓
┌─────────────┐
│Business Logic│
└─────────────┘
```

### 2. Components to Implement

#### A. Service-01 Gateway (Already Exists)

**Current Status**: ✅ Already implemented
- Port: 8001
- Validates OpaqueToken from Redis
- Routes to all 24 backend services

**No changes needed** - Gateway already handles:
- Token validation
- User extraction
- Service routing

#### B. Service-02 Auth (Already Exists)

**Current Status**: ✅ Already implemented
- Port: 8002
- Issues OpaqueToken (HMAC-SHA256)
- Stores tokens in Redis
- OAuth 2.0 flow

**No changes needed** - Auth service already provides:
- Login endpoint
- Token issuance
- Token refresh
- Token revocation

#### C. Service-22 Update (Minimal Changes)

**Current** (Development):
```rust
// src/infrastructure/auth/interceptor.rs
pub async fn intercept(request: Request<T>) -> Result<Request<T>, Status> {
    // Validates token from Redis (local development)
    let token = extract_token(&request)?;
    let metadata = self.redis.get(&format!("token:{}", token)).await?;
    // ...
}
```

**Target** (Production):
```rust
// src/infrastructure/auth/interceptor.rs
pub async fn intercept(request: Request<T>) -> Result<Request<T>, Status> {
    // Gateway already validated token and extracted user_id
    // Just extract from metadata (set by Gateway)
    let user_id = request.metadata()
        .get("x-user-id")
        .ok_or(Status::unauthenticated("Missing user_id"))?;
    
    let roles = request.metadata()
        .get("x-user-roles")
        .unwrap_or("");
    
    // Optional: Check if user has required permission for this endpoint
    // (Most authorization is already done by Gateway)
    
    Ok(request)
}
```

**Key Changes**:
- ❌ Remove: Direct Redis token validation (Gateway does this)
- ✅ Add: Extract user_id from Gateway metadata
- ✅ Keep: Optional endpoint-specific permission checks

---

## 🔧 Migration Steps

### Phase 1: Verify Infrastructure (0.5 days)

#### Step 1.1: Verify Service-01 Gateway

```bash
# 1. Check Gateway is running
kubectl get pods -l app=service-01-gateway

# 2. Verify Gateway can validate tokens
curl -i https://api.usc.com/health
# Should return 200 OK

# 3. Test token validation
curl -i -H "authorization: Bearer invalid-token" https://api.usc.com/kafka/v1/health
# Should return 401 Unauthorized
```

#### Step 1.2: Verify Service-02 Auth

```bash
# 1. Check Auth service is running
kubectl get pods -l app=service-02-auth

# 2. Test login endpoint
curl -X POST https://api.usc.com/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"test-user","password":"test-password"}'
# Should return: {"access_token":"...","expires_in":900}

# 3. Verify token is stored in Redis
redis-cli -c GET "token:{access_token}"
# Should return token metadata
```

#### Step 1.3: Verify Redis Cluster

```bash
# 1. Check Redis cluster health
redis-cli -c CLUSTER INFO
# Should show: cluster_state:ok

# 2. Test token storage
redis-cli -c SET "test:key" "test:value" EX 60
redis-cli -c GET "test:key"
# Should return: "test:value"
```

### Phase 2: Update Service-22

#### Step 2.1: Update Interceptor

```rust
// src/infrastructure/auth/interceptor.rs

// Remove Redis token validation
// Add Gateway metadata validation

pub struct AuthInterceptor {
    // Remove: redis: Arc<RedisPool>
    // Add: permission_checker: Arc<PermissionChecker>
}

impl AuthInterceptor {
    pub async fn intercept<T>(&self, request: Request<T>) 
        -> Result<Request<T>, Status> {
        // Extract user_id from Gateway metadata
        let user_id = request.metadata()
            .get("x-user-id")
            .and_then(|v| v.to_str().ok())
            .ok_or(Status::unauthenticated("Missing user_id"))?;
        
        let roles = request.metadata()
            .get("x-user-roles")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        
        // Check authorization
        let endpoint = request.uri().path();
        if !self.permission_checker.has_permission(user_id, roles, endpoint) {
            return Err(Status::permission_denied("No permission"));
        }
        
        Ok(request)
    }
}
```

#### Step 2.2: Update Configuration

```toml
# config.prod.toml

[auth]
# Remove: redis_url, token_secret
# Add: gateway validation mode
mode = "gateway"  # Trust Gateway metadata

[gateway]
# Gateway sets these headers
user_id_header = "x-user-id"
roles_header = "x-user-roles"
permissions_header = "x-user-permissions"
```

### Phase 3: Update Bash Scripts

#### Step 3.1: Create Auth Service Client

```bash
# tests/docs/manual-testing/auth_client.sh
#!/bin/bash
# Get OpaqueToken from Service-02 Auth via Service-01 Gateway

set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-https://api.usc.com}"
USERNAME="${USERNAME:-test-user}"
PASSWORD="${PASSWORD:-test-password}"

# Login via Gateway → Auth service
TOKEN_RESPONSE=$(curl -s -X POST \
  "${GATEWAY_URL}/auth/login" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"${USERNAME}\",\"password\":\"${PASSWORD}\"}")

# Extract access token (OpaqueToken)
ACCESS_TOKEN=$(echo "$TOKEN_RESPONSE" | jq -r '.access_token')

if [ "$ACCESS_TOKEN" = "null" ] || [ -z "$ACCESS_TOKEN" ]; then
  echo "Error: Failed to get token" >&2
  echo "$TOKEN_RESPONSE" >&2
  exit 1
fi

echo "$ACCESS_TOKEN"
```

#### Step 3.2: Update Test Scripts

**Before** (Development):
```bash
# test_topic_management.sh (OLD)
#!/bin/bash

# Generate token locally (has limitations)
TOKEN=$(bash generate_opaque_token.sh)

grpcurl \
    -H "authorization: Bearer ${TOKEN}" \
    localhost:8022 \
    usc.kafka.v1.TopicManagementService/CreateTopic
```

**After** (Production):
```bash
# test_topic_management.sh (NEW)
#!/bin/bash

set -euo pipefail

# Get OpaqueToken from Auth service (via Gateway)
TOKEN=$(bash auth_client.sh)

# Call Service-22 via Gateway
GATEWAY_URL="${GATEWAY_URL:-https://api.usc.com}"

grpcurl \
    -H "authorization: Bearer ${TOKEN}" \
    "${GATEWAY_URL}" \
    usc.kafka.v1.TopicManagementService/CreateTopic \
    -d '{
      "topic_name": "test-topic",
      "partition_count": 3,
      "replication_factor": 2,
      "correlation_id": "dGVzdC1jb3JyLWlk"
    }'
```

#### Step 3.3: Update All Test Scripts

**Scripts to update**:
1. ✅ `test_topic_management.sh`
2. ✅ `test_consumer_group_management.sh`
3. ✅ `test_message_consumption.sh`
4. ✅ `test_message_publishing.sh`
5. ✅ `test_schema_registry.sh`
6. ✅ `test_stream_processing.sh`
7. ✅ `test_monitoring.sh`

**Pattern** (apply to all):
```bash
#!/bin/bash
set -euo pipefail

# 1. Get token from Auth service
TOKEN=$(bash auth_client.sh)

# 2. Set Gateway URL
GATEWAY_URL="${GATEWAY_URL:-https://api.usc.com}"

# 3. Call service via Gateway
grpcurl \
    -H "authorization: Bearer ${TOKEN}" \
    "${GATEWAY_URL}" \
    usc.kafka.v1.ServiceName/MethodName \
    -d '{...}'
```

### Phase 4: Testing & Validation

#### Step 4.1: Test Auth Flow

```bash
# 1. Get token
TOKEN=$(bash tests/docs/manual-testing/auth_client.sh)
echo "Token: ${TOKEN:0:20}..."

# 2. Decode token (verify claims)
echo "$TOKEN" | cut -d. -f2 | base64 -d | jq .
# Should show: user_id, roles, exp, iat

# 3. Test with valid token
bash tests/docs/manual-testing/test_topic_management.sh
# Should succeed ✅

# 4. Test with invalid token
GATEWAY_URL=https://api.usc.com grpcurl \
    -H "authorization: Bearer invalid-token" \
    https://api.usc.com \
    usc.kafka.v1.TopicManagementService/CreateTopic
# Should return 401 Unauthorized ✅
```

#### Step 4.2: Test Authorization

```bash
# 1. Create user without permissions
# (via Keycloak admin console)

# 2. Get token for that user
USERNAME=no-permission-user PASSWORD=test bash auth_client.sh

# 3. Try to create topic
bash test_topic_management.sh
# Should return 403 Forbidden ✅
```

#### Step 4.3: Load Testing

```bash
# Use k6 for load testing with real tokens
k6 run tests/docs/manual-testing/load_test_with_auth.js
```

---

## 📋 Checklist

### Infrastructure Setup
- [ ] Keycloak deployed and configured
- [ ] API Gateway deployed with JWT plugin
- [ ] Service-22 interceptor updated
- [ ] Configuration updated (prod mode)

### Bash Scripts Migration
- [ ] `auth_client.sh` created
- [ ] All 7 test scripts updated
- [ ] `test_all.sh` updated
- [ ] Environment variables documented

### Testing & Validation
- [ ] Token generation works
- [ ] Authentication flow works (401 for invalid token)
- [ ] Authorization works (403 for no permission)
- [ ] All test scripts pass
- [ ] Load testing passes

### Documentation
- [ ] Update README.md with new flow
- [ ] Document Auth service setup
- [ ] Document Gateway configuration
- [ ] Document troubleshooting

---

## 🔍 Troubleshooting

### Issue 1: Token Generation Fails

**Symptom**:
```bash
$ bash auth_client.sh
Error: Failed to get token
{"error":"invalid_grant","error_description":"Invalid user credentials"}
```

**Solution**:
1. Check username/password in Keycloak
2. Verify user is enabled
3. Check realm name is correct

### Issue 2: 401 Unauthorized

**Symptom**:
```bash
$ bash test_topic_management.sh
Error: 401 Unauthorized
```

**Solution**:
1. Check token is valid: `echo $TOKEN | cut -d. -f2 | base64 -d | jq .`
2. Verify token not expired (check `exp` claim)
3. Check Gateway JWT plugin configuration

### Issue 3: 403 Forbidden

**Symptom**:
```bash
$ bash test_topic_management.sh
Error: 403 Forbidden
```

**Solution**:
1. Check user has required roles in Keycloak
2. Verify Service-22 permission checker logic
3. Check Gateway forwards roles correctly

---

## 📊 Comparison: Before vs After

| Aspect | Before (Development) | After (Production) |
|--------|---------------------|-------------------|
| **Token Source** | Local bash script | Auth service (Keycloak) |
| **Token Type** | Custom opaque token | Standard JWT |
| **Storage** | Redis (local) | Keycloak database |
| **Validation** | Service-22 (Redis lookup) | Gateway (JWT signature) |
| **Limitations** | Bash array issues | None ✅ |
| **Scalability** | Single instance | Multi-instance ✅ |
| **Security** | Development only | Production-ready ✅ |
| **Standards** | Custom | OAuth2/OpenID Connect ✅ |

---

## 🎯 Timeline Estimate

| Phase | Tasks | Estimated Time |
|-------|-------|----------------|
| **Phase 1** | Setup Auth infrastructure | 2-3 days |
| **Phase 2** | Update Service-22 | 1-2 days |
| **Phase 3** | Update bash scripts | 1 day |
| **Phase 4** | Testing & validation | 1-2 days |
| **Total** | | **5-8 days** |

---

## 📚 References

### Keycloak
- [Official Documentation](https://www.keycloak.org/documentation)
- [Getting Started](https://www.keycloak.org/getting-started)
- [REST API](https://www.keycloak.org/docs-api/latest/rest-api/)

### Kong Gateway
- [JWT Plugin](https://docs.konghq.com/hub/kong-inc/jwt/)
- [Rate Limiting](https://docs.konghq.com/hub/kong-inc/rate-limiting/)
- [Kubernetes Ingress](https://docs.konghq.com/kubernetes-ingress-controller/)

### OAuth2/OpenID Connect
- [OAuth 2.0 RFC](https://datatracker.ietf.org/doc/html/rfc6749)
- [OpenID Connect](https://openid.net/connect/)
- [JWT RFC](https://datatracker.ietf.org/doc/html/rfc7519)

---

## ✅ Success Criteria

Migration is complete when:

1. ✅ **Auth service running**: Keycloak deployed, users configured
2. ✅ **Gateway validates tokens**: JWT plugin working, 401 for invalid tokens
3. ✅ **Service-22 checks authorization**: Interceptor validates permissions
4. ✅ **All bash scripts work**: No limitations, production-ready
5. ✅ **Tests pass**: Authentication + authorization working
6. ✅ **Documentation updated**: Clear instructions for future maintenance

---

**Status**: 📋 **READY FOR IMPLEMENTATION**  
**Next Step**: Deploy Auth infrastructure after Service-22 completion  
**Owner**: DevOps + Backend team  
**Priority**: High (required for production)

---

**Last Updated**: 2026-01-05  
**Version**: 1.0  
**Maintained By**: USC Platform Team
