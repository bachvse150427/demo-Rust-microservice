#!/bin/bash
# Generate Redis-backed opaque token compatible with service interceptors
# Works in all contexts: direct execution, subshell, output redirection

set -euo pipefail

TOKEN_SECRET="${TOKEN_SECRET:-${OPAQUE_TOKEN_SECRET:-default-token-secret-min-32-chars-required-for-kafka-service}}"
REDIS_HOST="${REDIS_HOST:-localhost}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_PASSWORD="${REDIS_PASSWORD:-usc-platform-redis-secret-2025-11-30}"
TOKEN_TTL="${OPAQUE_TOKEN_TTL:-900}"
USER_ID="${OPAQUE_TOKEN_USER_ID:-test-user-id}"

# Export for Python
export TOKEN_SECRET REDIS_HOST REDIS_PORT REDIS_PASSWORD TOKEN_TTL USER_ID

# Check if redis-cli is available
if ! command -v redis-cli &> /dev/null; then
    echo "Error: redis-cli is not installed" >&2
    echo "Install: brew install redis (macOS) or apt-get install redis-tools (Linux)" >&2
    exit 1
fi

# Generate token using Python (avoids bash array issues)
python3 <<'PYTHON_SCRIPT'
import json
import os
import sys
import time
import uuid
import hmac
import hashlib
import subprocess

# Get config from environment
token_secret = os.environ['TOKEN_SECRET']
redis_host = os.environ['REDIS_HOST']
redis_port = os.environ['REDIS_PORT']
redis_password = os.environ['REDIS_PASSWORD']
ttl = os.environ['TOKEN_TTL']
user_id = os.environ['USER_ID']

# Generate token
token = str(uuid.uuid4())
now = int(time.time())
exp = now + int(ttl)

claims = {
    'sub': user_id,
    'exp': exp,
    'iat': now,
    'roles': ['test-role'],
    'permissions': []
}

signature = hmac.new(token_secret.encode(), token.encode(), hashlib.sha256).hexdigest()
metadata = {
    'user_id': user_id,
    'claims': claims,
    'signature': signature,
    'created_at': now
}

metadata_json = json.dumps(metadata)

# Store in Redis using subprocess (avoids bash array issues)
cmd = [
    'redis-cli',
    '-h', redis_host,
    '-p', redis_port,
    '-a', redis_password,
    '--no-auth-warning',
    '-c',
    'SETEX',
    f'token:{token}',
    ttl,
    metadata_json
]

try:
    result = subprocess.run(cmd, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=5)
    if result.returncode != 0:
        print(f'Error storing token: {result.stderr}', file=sys.stderr)
        sys.exit(1)
except subprocess.TimeoutExpired:
    print('Error: Redis command timed out', file=sys.stderr)
    sys.exit(1)
except Exception as e:
    print(f'Error: {e}', file=sys.stderr)
    sys.exit(1)

# Output token to stdout
print(token)
PYTHON_SCRIPT
