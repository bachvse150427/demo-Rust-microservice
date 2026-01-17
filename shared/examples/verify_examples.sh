#!/bin/bash
# Script để verify tất cả examples có thể compile

set -e

echo "🔍 Verifying all examples..."

cd "$(dirname "$0")/.."

# Check if cargo is available
if ! command -v cargo &> /dev/null; then
    echo "❌ Error: cargo not found. Please install Rust toolchain:"
    echo "   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh"
    exit 1
fi

echo "✅ Cargo found: $(cargo --version)"

# Check compilation
echo ""
echo "📦 Checking compilation..."
cargo check --examples

if [ $? -eq 0 ]; then
    echo "✅ All examples compile successfully!"
else
    echo "❌ Compilation failed"
    exit 1
fi

# List all examples
echo ""
echo "📋 Available examples:"
cargo run --example 2>&1 | grep -A 100 "Available examples:" || echo "  - all_modules"
echo "  - notifications_example"
echo "  - cache_example"
echo "  - metrics_example"
echo "  - database_example"
echo "  - compression_example"

echo ""
echo "🎯 To run an example:"
echo "   cargo run --example all_modules"
echo ""
echo "✅ Verification complete!"

