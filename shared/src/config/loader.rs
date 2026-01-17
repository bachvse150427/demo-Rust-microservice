//! Configuration loader
//!
//! Loads configuration from TOML files hoặc environment variables với validation.
//! Priority: TOML file > Environment variables

use serde::{Deserialize, Serialize};
use std::env;
use std::fs;
use std::path::Path;

/// Main configuration struct
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub database: DatabaseConfig,
    pub redis: RedisConfig,
    pub auth: OpaqueTokenConfig,
    pub logging: LoggingConfig,
    pub metrics: MetricsConfig,
}

/// Database configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseConfig {
    pub nodes: Vec<String>,             // ScyllaDB nodes (e.g., ["scylladb:9042"])
    pub keyspace: String,               // ScyllaDB keyspace name
    pub replication_factor: Option<u8>, // Replication factor (default: 3)
    pub consistency_level: Option<String>, // Consistency level (default: "QUORUM")
    pub enabled: Option<bool>,          // Whether database is enabled
}

/// Redis configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisConfig {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
}

/// Token/Authentication configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpaqueTokenConfig {
    pub secret: String,
    pub expiration_seconds: u64,
}

/// Logging configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingConfig {
    pub level: String,
    pub format: String,
}

/// Metrics configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    pub enabled: bool,
    pub port: u16,
}

/// TOML Configuration struct (matches TOML file structure)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct TomlConfig {
    database: Option<TomlDatabaseConfig>,
    redis: Option<TomlRedisConfig>,
    auth: Option<TomlAuthConfig>,
    log: Option<TomlLogConfig>,
    metrics: Option<TomlMetricsConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct TomlDatabaseConfig {
    nodes: Option<Vec<String>>,     // ScyllaDB nodes (e.g., ["scylladb:9042"])
    host: Option<String>,           // Legacy: can be used as comma-separated nodes
    keyspace: Option<String>,       // ScyllaDB keyspace name
    dbname: Option<String>,         // Legacy: can be used as keyspace name
    replication_factor: Option<u8>, // Replication factor (default: 3)
    consistency_level: Option<String>, // Consistency level (default: "QUORUM")
    sslmode: Option<String>,        // Legacy: can be used as consistency_level
    max_conns: Option<u32>,         // Legacy: can be used as replication_factor
    min_conns: Option<u32>,         // Not used for ScyllaDB
    enabled: Option<bool>,          // Whether database is enabled
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct TomlRedisConfig {
    host: Option<String>,
    port: Option<u16>,
    password: Option<String>,
    db: Option<u8>,
    max_retries: Option<u32>,
    pool_size: Option<u32>,
    enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct TomlAuthConfig {
    token_secret: Option<String>,
    token_expiry: Option<String>,
    refresh_expiry: Option<String>,
    issuer: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct TomlLogConfig {
    level: Option<String>,
    format: Option<String>,
    output: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct TomlMetricsConfig {
    enabled: Option<bool>,
    port: Option<u16>,
    path: Option<String>,
}

impl Config {
    /// Load configuration from TOML file hoặc environment variables
    /// Priority: TOML file > Environment variables
    pub fn load() -> Result<Self, Box<dyn std::error::Error>> {
        // Try to load from TOML file first
        if let Ok(config) = Self::load_from_file() {
            return Ok(config);
        }

        // Fallback to environment variables
        Self::load_from_env()
    }

    /// Load configuration from TOML file
    /// Looks for config.toml in configs/ directory relative to service root
    fn load_from_file() -> Result<Self, Box<dyn std::error::Error>> {
        // Try multiple possible paths for config.toml
        let mut possible_paths = vec![
            "configs/config.toml",
            "./configs/config.toml",
            "../configs/config.toml",
        ];

        // Add custom path from environment if set
        if let Ok(custom_path) = env::var("CONFIG_PATH") {
            possible_paths.insert(0, Box::leak(custom_path.into_boxed_str()));
        }

        for path_str in &possible_paths {
            let path = Path::new(path_str);
            if path.exists() {
                let content = fs::read_to_string(path)?;
                let expanded = expand_env_placeholders(&content);

                // Parse TOML directly into TomlConfig
                match toml::from_str::<TomlConfig>(&expanded) {
                    Ok(toml_config) => {
                        return Ok(toml_config.into());
                    }
                    Err(e) => {
                        // If TOML parsing fails, return error
                        return Err(format!("Failed to parse TOML config: {}", e).into());
                    }
                }
            }
        }

        Err("No config.toml file found".into())
    }

    /// Load configuration from environment variables
    fn load_from_env() -> Result<Self, Box<dyn std::error::Error>> {
        // SCYLLADB_NODES must be set
        let nodes_str = env::var("SCYLLADB_NODES").unwrap_or_else(|_| "scylladb:9042".to_string());
        let nodes: Vec<String> = nodes_str.split(',').map(|s| s.trim().to_string()).collect();

        let keyspace = env::var("SCYLLADB_KEYSPACE").unwrap_or_else(|_| "usc_keyspace".to_string());

        let replication_factor = env::var("SCYLLADB_REPLICATION_FACTOR")
            .unwrap_or_else(|_| "3".to_string())
            .parse::<u8>()
            .unwrap_or(3);

        let consistency_level =
            env::var("SCYLLADB_CONSISTENCY_LEVEL").unwrap_or_else(|_| "QUORUM".to_string());

        let enabled = env::var("SCYLLADB_ENABLED")
            .unwrap_or_else(|_| "true".to_string())
            .parse::<bool>()
            .unwrap_or(true);

        let redis_host = env::var("REDIS_HOST").unwrap_or_else(|_| "localhost".to_string());
        let redis_port = env::var("REDIS_PORT")
            .unwrap_or_else(|_| "6379".to_string())
            .parse::<u16>()
            .unwrap_or(6379);
        let redis_password = env::var("REDIS_PASSWORD").ok();

        // Prefer TOKEN_SECRET; fallback to OPAQUE_TOKEN_SECRET for compatibility
        let token_secret = env::var("TOKEN_SECRET")
            .or_else(|_| env::var("OPAQUE_TOKEN_SECRET"))
            .map_err(|_| "TOKEN_SECRET/OPAQUE_TOKEN_SECRET environment variable must be set (minimum 32 characters)")?;

        if token_secret.len() < 32 {
            return Err("TOKEN_SECRET must be at least 32 characters".into());
        }

        let token_expiration = env::var("TOKEN_EXPIRATION_SECONDS")
            .unwrap_or_else(|_| "3600".to_string())
            .parse::<u64>()
            .unwrap_or(3600);

        let log_level = env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
        let log_format = env::var("LOG_FORMAT").unwrap_or_else(|_| "json".to_string());

        let metrics_enabled = env::var("METRICS_ENABLED")
            .unwrap_or_else(|_| "true".to_string())
            .parse::<bool>()
            .unwrap_or(true);

        let metrics_port = env::var("METRICS_PORT")
            .unwrap_or_else(|_| "9090".to_string())
            .parse::<u16>()
            .unwrap_or(9090);

        Ok(Config {
            database: DatabaseConfig {
                nodes,
                keyspace,
                replication_factor: Some(replication_factor),
                consistency_level: Some(consistency_level),
                enabled: Some(enabled),
            },
            redis: RedisConfig {
                host: redis_host,
                port: redis_port,
                password: redis_password,
            },
            auth: OpaqueTokenConfig {
                secret: token_secret,
                expiration_seconds: token_expiration,
            },
            logging: LoggingConfig {
                level: log_level,
                format: log_format,
            },
            metrics: MetricsConfig {
                enabled: metrics_enabled,
                port: metrics_port,
            },
        })
    }
}

/// Convert TOML config to internal Config struct
impl From<TomlConfig> for Config {
    fn from(toml: TomlConfig) -> Self {
        // Build ScyllaDB config from TOML database config
        let (nodes, keyspace, replication_factor, consistency_level, enabled) = if let Some(db) =
            &toml.database
        {
            // Parse nodes from TOML (can be array or string)
            let nodes = if let Some(nodes_vec) = &db.nodes {
                nodes_vec.clone()
            } else if let Some(nodes_str) = &db.host {
                // Legacy: If host is provided, treat as comma-separated nodes
                nodes_str.split(',').map(|s| s.trim().to_string()).collect()
            } else {
                // Fallback to environment variable or default
                env::var("SCYLLADB_NODES")
                    .unwrap_or_else(|_| "scylladb:9042".to_string())
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect()
            };

            let keyspace = db
                .keyspace
                .as_deref()
                .or(db.dbname.as_deref()) // Legacy: dbname can be used as keyspace
                .map(|s| s.to_string())
                .or_else(|| env::var("SCYLLADB_KEYSPACE").ok())
                .unwrap_or_else(|| "usc_keyspace".to_string());

            let replication_factor = db
                .replication_factor
                .or_else(|| db.max_conns.map(|v| v as u8)) // Legacy: max_conns can be used as replication_factor
                .or_else(|| {
                    env::var("SCYLLADB_REPLICATION_FACTOR")
                        .ok()
                        .and_then(|s| s.parse::<u8>().ok())
                })
                .unwrap_or(3);

            let consistency_level = db
                .consistency_level
                .as_deref()
                .or(db.sslmode.as_deref()) // Legacy: sslmode can be used as consistency_level
                .map(|s| s.to_string())
                .or_else(|| env::var("SCYLLADB_CONSISTENCY_LEVEL").ok())
                .unwrap_or_else(|| "QUORUM".to_string());

            let enabled = db
                .enabled
                .or_else(|| {
                    env::var("SCYLLADB_ENABLED")
                        .ok()
                        .and_then(|s| s.parse::<bool>().ok())
                })
                .unwrap_or(true);

            (
                nodes,
                keyspace,
                replication_factor,
                consistency_level,
                enabled,
            )
        } else {
            // Fallback to environment variables
            let nodes_str =
                env::var("SCYLLADB_NODES").unwrap_or_else(|_| "scylladb:9042".to_string());
            let nodes: Vec<String> = nodes_str.split(',').map(|s| s.trim().to_string()).collect();

            let keyspace =
                env::var("SCYLLADB_KEYSPACE").unwrap_or_else(|_| "usc_keyspace".to_string());

            let replication_factor = env::var("SCYLLADB_REPLICATION_FACTOR")
                .unwrap_or_else(|_| "3".to_string())
                .parse::<u8>()
                .unwrap_or(3);

            let consistency_level =
                env::var("SCYLLADB_CONSISTENCY_LEVEL").unwrap_or_else(|_| "QUORUM".to_string());

            let enabled = env::var("SCYLLADB_ENABLED")
                .unwrap_or_else(|_| "true".to_string())
                .parse::<bool>()
                .unwrap_or(true);

            (
                nodes,
                keyspace,
                replication_factor,
                consistency_level,
                enabled,
            )
        };

        let redis_host = toml
            .redis
            .as_ref()
            .and_then(|r| r.host.clone())
            .unwrap_or_else(|| env::var("REDIS_HOST").unwrap_or_else(|_| "localhost".to_string()));

        let redis_port = toml.redis.as_ref().and_then(|r| r.port).unwrap_or_else(|| {
            env::var("REDIS_PORT")
                .unwrap_or_else(|_| "6379".to_string())
                .parse::<u16>()
                .unwrap_or(6379)
        });

        let redis_password = toml
            .redis
            .as_ref()
            .and_then(|r| r.password.clone())
            .filter(|p| !p.is_empty());

        // Opaque Token secret from TOML or environment
        let token_secret = toml
            .auth
            .as_ref()
            .and_then(|a| a.token_secret.clone())
            .or_else(|| env::var("TOKEN_SECRET").ok())
            .unwrap_or_else(|| {
                // Generate a warning but provide a default for development
                eprintln!("WARNING: TOKEN_SECRET/OPAQUE_TOKEN_SECRET not set. Using default (NOT SECURE FOR PRODUCTION)");
                "default-token-secret-change-in-production-minimum-32-characters".to_string()
            });

        // Validate token secret length (warn in development)
        if token_secret.len() < 32 {
            eprintln!("WARNING: TOKEN_SECRET is less than 32 characters. This is insecure.");
        }

        // Parse token expiry (e.g., "24h" -> seconds)
        let token_expiration = toml
            .auth
            .as_ref()
            .and_then(|a| a.token_expiry.as_ref())
            .and_then(|exp| parse_duration(exp))
            .unwrap_or(3600);

        let log_level = toml
            .log
            .as_ref()
            .and_then(|l| l.level.clone())
            .unwrap_or_else(|| env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()));

        let log_format = toml
            .log
            .as_ref()
            .and_then(|l| l.format.clone())
            .unwrap_or_else(|| env::var("LOG_FORMAT").unwrap_or_else(|_| "json".to_string()));

        let metrics_enabled = toml
            .metrics
            .as_ref()
            .and_then(|m| m.enabled)
            .unwrap_or(true);

        let metrics_port = toml
            .metrics
            .as_ref()
            .and_then(|m| m.port)
            .unwrap_or_else(|| {
                env::var("METRICS_PORT")
                    .unwrap_or_else(|_| "9090".to_string())
                    .parse::<u16>()
                    .unwrap_or(9090)
            });

        Config {
            database: DatabaseConfig {
                nodes,
                keyspace,
                replication_factor: Some(replication_factor),
                consistency_level: Some(consistency_level),
                enabled: Some(enabled),
            },
            redis: RedisConfig {
                host: redis_host,
                port: redis_port,
                password: redis_password,
            },
            auth: OpaqueTokenConfig {
                secret: token_secret,
                expiration_seconds: token_expiration,
            },
            logging: LoggingConfig {
                level: log_level,
                format: log_format,
            },
            metrics: MetricsConfig {
                enabled: metrics_enabled,
                port: metrics_port,
            },
        }
    }
}

fn expand_env_placeholders(content: &str) -> String {
    let mut output = String::with_capacity(content.len());
    let mut chars = content.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch == '$' && matches!(chars.peek(), Some('{')) {
            // Skip '{'
            chars.next();
            let mut token = String::new();
            let mut closed = false;

            for next in chars.by_ref() {
                if next == '}' {
                    closed = true;
                    break;
                }
                token.push(next);
            }

            if closed {
                if let Some(resolved) = resolve_placeholder_token(&token) {
                    output.push_str(&resolved);
                    continue;
                }

                output.push_str("${");
                output.push_str(&token);
                output.push('}');
                continue;
            }

            output.push('$');
            output.push('{');
            output.push_str(&token);
            break;
        }

        output.push(ch);
    }

    output
}

fn resolve_placeholder_token(token: &str) -> Option<String> {
    let (key, default) = if let Some((name, default)) = token.split_once(":-") {
        (name.trim(), Some(default.trim().to_string()))
    } else {
        (token.trim(), None)
    };

    if key.is_empty() {
        return default;
    }

    env::var(key).ok().or(default)
}

/// Parse duration string (e.g., "24h", "3600s") to seconds
fn parse_duration(duration_str: &str) -> Option<u64> {
    let duration_str = duration_str.trim();
    if let Some(stripped) = duration_str.strip_suffix('h') {
        stripped.parse::<u64>().ok().map(|h| h * 3600)
    } else if let Some(stripped) = duration_str.strip_suffix('m') {
        stripped.parse::<u64>().ok().map(|m| m * 60)
    } else if let Some(stripped) = duration_str.strip_suffix('s') {
        stripped.parse::<u64>().ok()
    } else {
        // Try parsing as plain number (assume seconds)
        duration_str.parse::<u64>().ok()
    }
}

/// Load configuration (convenience function)
pub fn load_config() -> Result<Config, Box<dyn std::error::Error>> {
    Config::load()
}
