//! Port constants for all USC services
//!
//! Service ports: 8001-8023
//! Metrics ports: 9001-9023

/// Service ports
pub const PORT_GATEWAY: u16 = 8001;
pub const PORT_AUTH: u16 = 8002;
pub const PORT_USER: u16 = 8003;
pub const PORT_BLOCKCHAIN: u16 = 8004;
pub const PORT_WALLET: u16 = 8005;
pub const PORT_SECURITY: u16 = 8006;
pub const PORT_CACHING: u16 = 8007;
pub const PORT_MONITORING: u16 = 8008;
pub const PORT_SOCIAL: u16 = 8009;
pub const PORT_REWARDS: u16 = 8010;
pub const PORT_CONTENT: u16 = 8011;
pub const PORT_VIDEO: u16 = 8012;
pub const PORT_AI: u16 = 8013;
pub const PORT_COMMERCE: u16 = 8014;
pub const PORT_NOTIFICATION: u16 = 8015;
pub const PORT_SEARCH: u16 = 8016;
pub const PORT_ANALYTICS: u16 = 8017;
pub const PORT_MODERATION: u16 = 8018;
pub const PORT_RECOMMENDATION: u16 = 8019;
pub const PORT_ADVERTISING: u16 = 8020;
pub const PORT_ADMIN: u16 = 8021;
pub const PORT_KAFKA_MESSAGING: u16 = 8022;
pub const PORT_JOBS_GRAB: u16 = 8023;

/// Metrics ports
pub const METRICS_PORT_GATEWAY: u16 = 9001;
pub const METRICS_PORT_AUTH: u16 = 9002;
pub const METRICS_PORT_USER: u16 = 9003;
pub const METRICS_PORT_BLOCKCHAIN: u16 = 9004;
pub const METRICS_PORT_WALLET: u16 = 9005;
pub const METRICS_PORT_SECURITY: u16 = 9006;
pub const METRICS_PORT_CACHING: u16 = 9007;
pub const METRICS_PORT_MONITORING: u16 = 9008;
pub const METRICS_PORT_SOCIAL: u16 = 9009;
pub const METRICS_PORT_REWARDS: u16 = 9010;
pub const METRICS_PORT_CONTENT: u16 = 9011;
pub const METRICS_PORT_VIDEO: u16 = 9012;
pub const METRICS_PORT_AI: u16 = 9013;
pub const METRICS_PORT_COMMERCE: u16 = 9014;
pub const METRICS_PORT_NOTIFICATION: u16 = 9015;
pub const METRICS_PORT_SEARCH: u16 = 9016;
pub const METRICS_PORT_ANALYTICS: u16 = 9017;
pub const METRICS_PORT_MODERATION: u16 = 9018;
pub const METRICS_PORT_RECOMMENDATION: u16 = 9019;
pub const METRICS_PORT_ADVERTISING: u16 = 9020;
pub const METRICS_PORT_ADMIN: u16 = 9021;
pub const METRICS_PORT_KAFKA_MESSAGING: u16 = 9022;
pub const METRICS_PORT_JOBS_GRAB: u16 = 9023;

/// Special ports
pub const PORT_WEBSOCKET_SOCIAL: u16 = 8090;
pub const PORT_WEBSOCKET_NOTIFICATION: u16 = 8091;
pub const PORT_RTMP: u16 = 1935;
pub const PORT_REDIS_CLUSTER: u16 = 7000;
pub const PORT_SUBSTRATE_WS_RPC: u16 = 9944;
pub const PORT_SUBSTRATE_HTTP_RPC: u16 = 9933;
pub const PORT_SUBSTRATE_P2P: u16 = 30333;

/// Database ports
pub const PORT_REDIS: u16 = 6379;
pub const PORT_CLICKHOUSE: u16 = 9000;
pub const PORT_INFLUXDB: u16 = 8086;
pub const PORT_QUICKWIT_GRPC: u16 = 7281; // Quickwit gRPC
pub const PORT_QDRANT: u16 = 6333;
pub const PORT_SCYLLADB: u16 = 9042;
pub const PORT_KAFKA: u16 = 9092;
pub const PORT_PROMETHEUS: u16 = 9091;
pub const PORT_GRAFANA: u16 = 3000;
