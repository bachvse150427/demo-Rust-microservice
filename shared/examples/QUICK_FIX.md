# 🔧 Quick Fix - Cài Đặt Dependencies

## ⚠️ Vấn Đề

Có 2 lỗi khi compile:

1. ✅ **Lettre feature** - ĐÃ FIX trong Cargo.toml
1. ❌ **CMake chưa được cài** - CẦN CÀI

## ✅ Đã Fix

**Lettre configuration** đã được sửa trong `Cargo.toml`:

```toml
lettre = { version = "0.11", default-features = false, features = ["tokio1", "tokio1-native-tls", "smtp-transport", "builder"] }
```

## 📦 Cần Cài Đặt CMake

### **Cách 1: Với Homebrew** (Recommended)

```bash

# Cài Homebrew nếu chưa có
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Cài CMake
brew install cmake

# Verify
cmake --version
```

### **Cách 2: Với MacPorts**

```bash
sudo port install cmake
```

### **Cách 3: Download Binary**

Tải từ: <https://cmake.org/download/>

---

## 🚀 Sau Khi Cài CMake

```bash
cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared
source "$HOME/.cargo/env"

# Clean build
cargo clean

# Test simple example
cargo run --example simple_tes

# Test all modules
cargo run --example all_modules
```

---

## 📋 Checklis

- [x] Lettre feature đã được fix
- [ ] CMake đã được cài đặ
- [ ] Xcode license đã được chấp nhận
- [ ] Cargo env đã được source

---

**Sau khi cài CMake, examples sẽ chạy được!** ✅
