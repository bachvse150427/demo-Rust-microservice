# Future Work - Production Migration

**Status**: 📋 **PLANNED**  
**Priority**: High  
**Blocked By**: Service-22 completion

---

## 🎯 Quick Summary

**What**: Migrate bash scripts from development mode (local token) to production mode (Auth service)

**When**: After Service-22 business logic is 100% complete

**Why**: Current bash scripts have limitations with Redis cluster + bash arrays

**How**: See detailed guides below

---

## 📚 Documentation

| Document | Purpose | Audience |
|----------|---------|----------|
| **[PRODUCTION_MIGRATION_GUIDE.md](./PRODUCTION_MIGRATION_GUIDE.md)** | Complete step-by-step guide (30+ pages) | DevOps + Backend team |
| **[MIGRATION_CHECKLIST.md](./MIGRATION_CHECKLIST.md)** | Quick checklist for implementation | Implementation team |
| **[README.md](./README.md)** | Overview + current usage | All developers |

---

## 🔄 What Will Change

### Before (Development)
```bash
# Local token generation (has limitations)
TOKEN=$(bash generate_opaque_token.sh)
grpcurl -H "authorization: Bearer ${TOKEN}" localhost:8022 ...
```

### After (Production)
```bash
# Get OpaqueToken from Service-02 Auth via Service-01 Gateway
TOKEN=$(bash auth_client.sh)
grpcurl -H "authorization: Bearer ${TOKEN}" https://api.usc.com ...
```

---

## 🏗️ Infrastructure Needed

1. **Service-01 Gateway** (Already Exists ✅)
   - Port: 8001
   - Validates OpaqueToken from Redis
   - Routes to all 24 services

2. **Service-02 Auth** (Already Exists ✅)
   - Port: 8002
   - Issues OpaqueToken (HMAC-SHA256)
   - Stores tokens in Redis

3. **Service-22 Update** (Minimal Changes)
   - Remove: Direct Redis token validation
   - Add: Extract user_id from Gateway metadata
   - Keep: Optional permission checks

---

## ⏱️ Timeline

| Phase | Duration | Tasks |
|-------|----------|-------|
| **Verify Infrastructure** | 0.5 days | Check Service-01 + Service-02 |
| **Service Update** | 1 day | Update Service-22 code |
| **Scripts Update** | 0.5 days | Update 7 bash scripts |
| **Testing** | 1 day | Validate everything |
| **Total** | **3 days** | |

---

## ✅ Success Criteria

- [ ] Service-01 Gateway validating tokens (already working)
- [ ] Service-02 Auth issuing tokens (already working)
- [ ] Service-22 extracting user_id from metadata
- [ ] All bash scripts work without limitations
- [ ] Tests pass (authentication + authorization)
- [ ] Documentation updated

---

## 🚀 Next Steps

1. **Complete Service-22 business logic** (current priority)
2. **Verify Service-01 Gateway + Service-02 Auth** (check they're working)
3. **Follow PRODUCTION_MIGRATION_GUIDE.md** (step-by-step)
4. **Use MIGRATION_CHECKLIST.md** (track progress)
5. **Update bash scripts** (7 files)
6. **Test and validate** (authentication + authorization)

---

## 📞 Contact

**Questions?** See detailed guides:
- Technical details → [PRODUCTION_MIGRATION_GUIDE.md](./PRODUCTION_MIGRATION_GUIDE.md)
- Implementation steps → [MIGRATION_CHECKLIST.md](./MIGRATION_CHECKLIST.md)

**Owner**: Backend + DevOps team  
**Reviewer**: Tech Lead

---

**Created**: 2026-01-05  
**Status**: Ready for implementation after Service-22 completion
