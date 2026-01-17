# 📦 Cài Đặt Dependencies

## ⚠️ Cần Cài Đặ

### **1. CMake** (Required cho rdkafka-sys)

**Cài đặt với Homebrew**:

```bash
brew install cmake
```

**Hoặc với MacPorts**:

```bash
sudo port install cmake
```

**Verify**:

```bash
cmake --version
```

### **2. OpenSSL** (Có thể cần cho một số dependencies)

**Cài đặt với Homebrew**:

```bash
brew install openssl
```

---

## 🔧 Đã Fix

### **Lettre Feature Configuration**

Đã sửa `Cargo.toml` để fix lettre feature issue:

```toml
lettre = { version = "0.11", default-features = false, features = ["tokio1", "tokio1-native-tls", "smtp-transport", "builder"] }
```

---

## ✅ Sau Khi Cài Đặ

Sau khi cài CMake, chạy lại:

```bash
cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared
source "$HOME/.cargo/env"
cargo clean
cargo run --example simple_tes
cargo run --example all_modules
```

---

## 🎯 Quick Install

```bash

# Install CMake
brew install cmake

# Verify
cmake --version

# Clean và rebuild
cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared
cargo clean
cargo run --example simple_tes
```
