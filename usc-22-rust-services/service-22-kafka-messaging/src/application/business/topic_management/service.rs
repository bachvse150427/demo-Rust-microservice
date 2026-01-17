//! Topic Management Service
//!
//! Business logic for topic management operations.

// External crates
use std::sync::Arc;
use std::time::Instant;

// Crate modules
use crate::application::{models::topic_management::*, repository::TopicManagementRepository};
use crate::infrastructure::{
    dt_to_ts, ensure_correlation_id, generate_uuid_v7_bytes, MetricsRegistry, Result,
};

/// Topic Management Service
pub struct TopicManagementService {
    repository: Arc<TopicManagementRepository>,
    metrics: Arc<MetricsRegistry>,
}

impl TopicManagementService {
    /// Create new topic management service
    pub fn new(repository: Arc<TopicManagementRepository>, metrics: Arc<MetricsRegistry>) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// Create topic
    pub async fn create_topic(&self, request: CreateTopicRequest) -> Result<CreateTopicData> {
        let start = Instant::now();

        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic_name = %request.topic_name,
            partitions = request.partitions,
            "Creating topic"
        );

        // Business validation
        request.validate()?;

        // Create topic via repository
        let topic_info = self.repository.create_topic(&request).await?;

        // Metrics - with status label
        self.metrics
            .record_duration("topic_management.create_topic", start.elapsed());
        self.metrics
            .increment_counter("topics_created", &[("status", "success")]);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic_name = %topic_info.topic_name,
            "✓ Topic created successfully"
        );

        Ok(CreateTopicData {
            topic_name: topic_info.topic_name.clone(),
            topic_id: generate_uuid_v7_bytes(),
            created_at: topic_info.created_at,
            topic_info: Some(topic_info),
        })
    }

    /// Delete topic
    pub async fn delete_topic(&self, request: DeleteTopicRequest) -> Result<DeleteTopicData> {
        let start = Instant::now();

        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic_name = %request.topic_name,
            force = request.force,
            "Deleting topic"
        );

        // Business validation
        request.validate()?;

        // Delete topic via repository
        self.repository.delete_topic(&request).await?;

        // Metrics - with force label
        self.metrics
            .record_duration("topic_management.delete_topic", start.elapsed());
        self.metrics.increment_counter(
            "topics_deleted",
            &[
                ("status", "success"),
                ("force", if request.force { "true" } else { "false" }),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "✓ Topic deleted successfully"
        );

        Ok(DeleteTopicData {
            success: true,
            deleted_at: Some(dt_to_ts(chrono::Utc::now())),
        })
    }

    /// List topics
    pub async fn list_topics(&self, request: ListTopicsRequest) -> Result<ListTopicsData> {
        let start = Instant::now();

        // List topics via repository
        let topics = self.repository.list_topics(&request).await?;

        // Metrics
        self.metrics
            .record_duration("topic_management.list_topics", start.elapsed());
        self.metrics.increment_counter("topics_listed_total", &[]);

        let total_count = topics.len() as i32;
        Ok(ListTopicsData {
            topics,
            total_count,
            next_page_token: String::new(),
        })
    }

    /// Get topic info
    pub async fn get_topic_info(&self, request: GetTopicInfoRequest) -> Result<GetTopicInfoData> {
        let start = Instant::now();

        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic_name = %request.topic_name,
            "Getting topic info"
        );

        // Business validation
        request.validate()?;

        // Get topic info via repository
        let topic_info = self.repository.get_topic_info(&request).await?;

        // Metrics
        self.metrics
            .record_duration("topic_management.get_topic_info", start.elapsed());
        self.metrics
            .increment_counter("topic_info_retrieved_total", &[]);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "✓ Topic info retrieved successfully"
        );

        // Note: Metrics and partitions can be fetched from Monitoring service if needed
        // For now, return None/empty to keep service boundaries clean
        // To get metrics: Use MonitoringService.get_topic_metrics()
        // To get partitions: Use MonitoringService.get_partition_metrics()
        Ok(GetTopicInfoData {
            topic_info: Some(topic_info),
            metrics: None,      // Optional: Can be fetched from Monitoring service
            partitions: vec![], // Optional: Can be fetched from Monitoring service
        })
    }

    /// Update topic config
    pub async fn update_topic_config(
        &self,
        request: UpdateTopicConfigRequest,
    ) -> Result<UpdateTopicConfigData> {
        let start = Instant::now();

        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            topic_name = %request.topic_name,
            "Updating topic config"
        );

        // Business validation
        request.validate()?;

        // Update topic config via repository
        self.repository.update_topic_config(&request).await?;

        // Metrics
        self.metrics
            .record_duration("topic_management.update_topic_config", start.elapsed());
        self.metrics
            .increment_counter("topic_configs_updated_total", &[]);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "✓ Topic config updated successfully"
        );

        Ok(UpdateTopicConfigData {
            success: true,
            updated_at: Some(dt_to_ts(chrono::Utc::now())),
        })
    }
}
