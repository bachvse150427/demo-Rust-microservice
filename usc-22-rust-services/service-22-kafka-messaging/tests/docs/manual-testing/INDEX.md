# Manual Testing Documentation - Index

**Last Updated**: 2026-01-05  
**Status**: ✅ Production-ready documentation

---

## 📚 Documentation Structure

### 1. Overview & Getting Started
- **[README.md](./README.md)** - Start here!
  - What are these bash scripts?
  - When to use them (manual testing only)
  - Why Rust tests are better for automation
  - Production migration overview

### 2. Production Migration (Future Work)
- **[FUTURE_WORK.md](./FUTURE_WORK.md)** - Quick summary (5 min read)
  - What will change
  - Infrastructure needed (Service-01, Service-02)
  - Timeline: 3 days
  - Success criteria

- **[PRODUCTION_MIGRATION_GUIDE.md](./PRODUCTION_MIGRATION_GUIDE.md)** - Complete guide (30+ pages)
  - Detailed authentication flow
  - Step-by-step implementation
  - Code examples (Rust, bash, K8s)
  - Troubleshooting

- **[MIGRATION_CHECKLIST.md](./MIGRATION_CHECKLIST.md)** - Implementation checklist
  - Phase 1: Verify Infrastructure (0.5 days)
  - Phase 2: Update Service-22 (1 day)
  - Phase 3: Update Bash Scripts (0.5 days)
  - Phase 4: Testing (1 day)

- **[CORRECTION_SUMMARY.md](./CORRECTION_SUMMARY.md)** - What was corrected
  - Original mistake (Keycloak, JWT)
  - Correct architecture (Service-01, Service-02, OpaqueToken)
  - Files updated
  - Implementation steps

---

## 🎯 Quick Navigation

### For Developers
```
Want to understand bash scripts?
→ Read README.md

Want to run manual tests?
→ Use bash scripts (test_*.sh)

Want automated testing?
→ Use Rust tests (INTEGRATION_TESTS=true cargo test)
```

### For DevOps/Production
```
Planning production migration?
→ Start with FUTURE_WORK.md (5 min)
→ Then read PRODUCTION_MIGRATION_GUIDE.md (detailed)
→ Use MIGRATION_CHECKLIST.md during implementation
```

### For Reviewers
```
Want to understand what was corrected?
→ Read CORRECTION_SUMMARY.md
```

---

## 📁 File Organization

### Documentation (5 files)
```
README.md                      - Overview & getting started
FUTURE_WORK.md                 - Production migration summary
PRODUCTION_MIGRATION_GUIDE.md  - Detailed migration guide
MIGRATION_CHECKLIST.md         - Implementation checklist
CORRECTION_SUMMARY.md          - Correction history
INDEX.md                       - This file
```

### Bash Scripts (14 files)
```
# Token Generation
generate_opaque_token.sh       - Generate OpaqueToken (development only)
run_with_token.sh              - Wrapper script with auto token

# Test Scripts (7 services)
test_topic_management.sh
test_consumer_group_management.sh
test_message_consumption.sh
test_message_publishing.sh
test_schema_registry.sh
test_stream_processing.sh
test_monitoring.sh

# Master Scripts
test_all.sh                    - Run all tests
run_tests_docker.sh            - Run in Docker
run_integration_tests.sh       - Integration tests
run_tests_in_container.sh      - Run in container
run_schema_registry_tests.sh   - Schema registry specific
```

---

## 🚀 Quick Start

### Development (Current)
```bash
# 1. Start Service-22
docker compose -f k8s/docker/docker-compose.yml up -d service-22-kafka-messaging

# 2. Run manual test
cd tests/docs/manual-testing
bash run_with_token.sh test_topic_management.sh

# 3. Or use Rust tests (RECOMMENDED)
INTEGRATION_TESTS=true cargo test --test integration -- --ignored
```

### Production (Future - After Service-22 Completion)
```bash
# 1. Verify infrastructure
kubectl get pods -l app=service-01-gateway
kubectl get pods -l app=service-02-auth

# 2. Create auth_client.sh
# (Get OpaqueToken from Service-02 via Service-01 Gateway)

# 3. Update test scripts
# (Use auth_client.sh instead of generate_opaque_token.sh)

# 4. Test
TOKEN=$(bash auth_client.sh)
bash test_topic_management.sh
```

---

## 📊 Documentation Status

| Document | Status | Purpose |
|----------|--------|---------|
| README.md | ✅ Complete | Overview & getting started |
| FUTURE_WORK.md | ✅ Complete | Quick summary for planning |
| PRODUCTION_MIGRATION_GUIDE.md | ✅ Complete | Detailed implementation guide |
| MIGRATION_CHECKLIST.md | ✅ Complete | Step-by-step checklist |
| CORRECTION_SUMMARY.md | ✅ Complete | Correction history |
| INDEX.md | ✅ Complete | This navigation file |

---

## 🎯 Recommendations

### For Automated Testing
✅ **USE**: Rust integration tests
```bash
INTEGRATION_TESTS=true cargo test --test integration -- --ignored
# 50+ tests, type-safe, fast, reliable
```

### For Manual Testing
✅ **USE**: Bash scripts (reference only)
```bash
bash run_with_token.sh test_topic_management.sh
# Good for ad-hoc testing, debugging
```

### For Production
📋 **PLAN**: Follow migration guide after Service-22 completion
```
Timeline: 3 days
Infrastructure: Service-01 Gateway + Service-02 Auth (already exist)
Changes: Minimal (update Service-22 interceptor + bash scripts)
```

---

## 📞 Support

**Questions about**:
- Bash scripts usage → See README.md
- Production migration → See FUTURE_WORK.md + PRODUCTION_MIGRATION_GUIDE.md
- Implementation steps → See MIGRATION_CHECKLIST.md
- What was corrected → See CORRECTION_SUMMARY.md

**Owner**: Backend Team  
**Reviewer**: Tech Lead  
**Status**: Ready for production migration

---

**Created**: 2026-01-05  
**Purpose**: Navigation and organization  
**Maintained**: Keep updated with documentation changes
