//! Encryption utilities
//!
//! AES-256-GCM encryption.

use aes_gcm::{aead::Aead, Aes256Gcm, KeyInit};

/// Encrypt data với AES-256-GCM
pub fn encrypt(key: &[u8], nonce: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, aes_gcm::Error> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| aes_gcm::Error)?;
    cipher.encrypt(nonce.into(), plaintext)
}

/// Decrypt data với AES-256-GCM
pub fn decrypt(key: &[u8], nonce: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, aes_gcm::Error> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| aes_gcm::Error)?;
    cipher.decrypt(nonce.into(), ciphertext)
}
