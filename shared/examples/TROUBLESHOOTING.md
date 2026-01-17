# 🔧 Troubleshooting - Giải Quyết Lỗi

## ⚠️ Lỗi Thường Gặp và Cách Fix

### **1. Lỗi: "You have not agreed to the Xcode license agreements"**

**Error Message**:

```tex
error: linking with `cc` failed: exit status: 69
note: You have not agreed to the Xcode license agreements.
```

**Solution**:

```bash

# Chấp nhận Xcode license
sudo xcodebuild -license

# Hoặc chấp nhận tự động
sudo xcodebuild -license accep
```

**Sau khi chấp nhận**:

- Nhấn `Space` để đọc license
- Nhấn `q` để qui
- Gõ `agree` để chấp nhận

---

### **2. Lỗi: "command not found: cargo"**

**Error Message**:

```tex
command not found: cargo
```

**Solution**:

```bash

# Source cargo env
source "$HOME/.cargo/env"

# Hoặc thêm vào ~/.zshrc hoặc ~/.bash_profile
export PATH="$HOME/.cargo/bin:$PATH"
```

---

### **3. Lỗi: "cannot find module" hoặc "no module named"**

**Error Message**:

```tex
error[E0432]: unresolved import `usc_platform_shared::notifications::channels::NotificationChannelService`
```

**Solution**:

- Kiểm tra `src/lib.rs` có export module không
- Kiểm tra `src/notifications/mod.rs` có export type không
- Verify imports trong example files

**Verify**:

```bash
# Check module exports
grep "pub mod notifications" src/lib.rs
grep "pub use.*NotificationChannelService" src/notifications/mod.rs
```

---

### **4. Lỗi: "the trait bound is not satisfied"**

**Error Message**:

```tex
error[E0277]: the trait bound `NotificationChannelService: Send` is not satisfied
```

**Solution**:

- Kiểm tra trait bounds trong struct definitions
- Đảm bảo async functions có `Send + Sync` bounds nếu cần

---

### **5. Lỗi: "cannot borrow as mutable"**

**Error Message**:

```rus
error[E0596]: cannot borrow `service` as mutable, as it is not declared as mutable
```

**Solution**:

- Thêm `mut` keyword:

```rus
let mut service = NotificationChannelService::new("email".to_string());
```

---

### **6. Lỗi: "expected async function"**

**Error Message**:

```tex
error[E0277]: `main` function is not async
```

**Solution**:

- Sử dụng `#[tokio::main]` cho async main:

```rus
#[tokio::main]
async fn main() -> Result<()> {
    // async code
}
```

---

### **7. Lỗi: "failed to resolve: use of undeclared crate or module"**

**Error Message**:

```text
error[E0432]: unresolved import `usc_platform_shared::notifications`
```

**Solution**:

- Kiểm tra `Cargo.toml` có đúng package name không
- Verify module được export trong `lib.rs`
- Check imports trong example files

---

### **8. Lỗi: "the trait `std::error::Error` is not implemented"**

**Error Message**:

```tex
error[E0277]: the trait bound `Error: std::error::Error` is not satisfied
```

**Solution**:

- Sử dụng `usc_platform_shared::errors::Error` thay vì generic error
- Hoặc sử dụng `Box<dyn std::error::Error>` cho examples

---

## 🔍 Debug Steps

### **Step 1: Verify Rust Installation**

```bash
rustc --version
cargo --version
```

### **Step 2: Check Xcode License**

```bash
xcodebuild -license check
```

### **Step 3: Clean Build**

```bash
cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared
cargo clean
cargo check --examples
```

### **Step 4: Check Specific Example**

```bash

# Check one example at a time
cargo check --example simple_tes
cargo check --example notifications_example
```

### **Step 5: Check Module Exports**

```bash
# Verify all modules are exported
grep "pub mod" src/lib.rs

# Verify specific module exports
grep "pub use" src/notifications/mod.rs
grep "pub use" src/cache/mod.rs
```

---

## ✅ Quick Fix Checklis

- [ ] Xcode license đã được chấp nhận
- [ ] Cargo env đã được source
- [ ] All modules được export trong `lib.rs`
- [ ] All types được export trong respective `mod.rs`
- [ ] Imports trong examples đúng
- [ ] Async functions có `#[tokio::main]`
- [ ] Mutable variables có `mut` keyword

---

## 📝 Test Simple Example Firs

Trước khi chạy complex examples, test simple example:

```bash
cargo run --example simple_tes
```

Nếu simple test chạy được, thì vấn đề có thể là:

- Import errors trong complex examples
- Missing dependencies
- Type mismatches

---

## 🆘 Nếu Vẫn Có Lỗi

1. **Check Error Message**: Đọc kỹ error message để biết lỗi cụ thể
1. **Check Line Number**: Xem dòng nào bị lỗi
1. **Check Imports**: Verify tất cả imports đúng
1. **Check Types**: Verify types match với definitions
1. **Clean Build**: Chạy `cargo clean` và build lại

---

**Nếu vẫn không fix được, hãy copy error message đầy đủ để tôi có thể help!** 🔧
