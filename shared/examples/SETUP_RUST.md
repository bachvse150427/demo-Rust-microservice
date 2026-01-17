# 🔧 Setup Rust Toolchain - Hướng Dẫn

## ✅ Rust Đã Được Cài Đặ

Rust toolchain đã được cài đặt thành công:

- **rustc**: 1.91.1
- **cargo**: 1.91.1

## ⚠️ Cần Chấp Nhận Xcode License

Để compile Rust code trên macOS, bạn cần chấp nhận Xcode license agreement.

### **Cách 1: Chấp Nhận License (Recommended)**

```bash
sudo xcodebuild -license
```

Sau đó:

1. Nhấn `Space` để đọc toàn bộ license
1. Nhấn `q` để qui
1. Gõ `agree` để chấp nhận

### **Cách 2: Chấp Nhận License Tự Động**

```bash
sudo xcodebuild -license accep
```

## 🚀 Sau Khi Chấp Nhận License

Sau khi chấp nhận Xcode license, bạn có thể chạy examples:

```bash
cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared
source "$HOME/.cargo/env"

# Verify Rust installation
rustc --version
cargo --version

# Check examples compile
cargo check --examples

# Run all modules example
cargo run --example all_modules
```

## 📋 Expected Output

Sau khi chấp nhận license và chạy example, bạn sẽ thấy:

```text
🚀 Starting all modules test...
📧 Testing Notifications...
✅ NotificationMessage created: msg-1
...
✅ All modules test completed successfully!
```

## 🔍 Troubleshooting

### **Error: "You have not agreed to the Xcode license agreements"**

**Solution**: Chạy `sudo xcodebuild -license` và chấp nhận license.

### **Error: "Permission denied"**

**Solution**: Sử dụng `sudo` để chấp nhận license.

### **Error: "command not found: cargo"**

**Solution**: Source cargo env:

```bash
source "$HOME/.cargo/env"
```

Hoặc thêm vào `~/.zshrc` hoặc `~/.bash_profile`:

```bash
export PATH="$HOME/.cargo/bin:$PATH"
```

---

**Sau khi chấp nhận Xcode license, bạn có thể chạy tất cả examples!** 🎉
