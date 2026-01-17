#!/bin/bash
# Script để chấp nhận Xcode license tự động

echo "🔐 Chấp nhận Xcode license..."
sudo xcodebuild -license accept

if [ $? -eq 0 ]; then
    echo "✅ Xcode license đã được chấp nhận!"
    echo ""
    echo "Bây giờ bạn có thể chạy examples:"
    echo "  cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared"
    echo "  source \"\$HOME/.cargo/env\""
    echo "  cargo run --example all_modules"
else
    echo "❌ Có lỗi khi chấp nhận license"
    exit 1
fi

