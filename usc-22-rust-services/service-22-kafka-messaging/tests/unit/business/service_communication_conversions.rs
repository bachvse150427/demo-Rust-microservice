//! Unit tests for ServiceCommunication proto ↔ domain conversions

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::service_communication::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    #[test]
    fn test_send_message_request_proto_to_domain() {
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());

        let proto = proto::SendMessageRequest {
            correlation_id: test_uuid(),
            target_service: "service-13".to_string(),
            message_type: "user.created".to_string(),
            payload: b"payload".to_vec(),
            headers: headers.clone(),
            source_service: "service-22".to_string(),
            priority: 1,
            ttl_ms: 5000,
            require_ack: true,
            user_id: test_uuid(),
        };

        let domain: SendMessageRequest = proto.into();

        assert_eq!(domain.target_service, "service-13");
        assert_eq!(domain.message_type, "user.created");
        assert!(domain.require_ack);
        assert_eq!(domain.headers, headers);
    }

    #[test]
    fn test_send_batch_messages_request_proto_to_domain() {
        let proto = proto::SendBatchMessagesRequest {
            correlation_id: test_uuid(),
            messages: vec![],
            source_service: "service-22".to_string(),
            ordered: true,
        };

        let domain: SendBatchMessagesRequest = proto.into();

        assert!(domain.ordered);
        assert_eq!(domain.messages.len(), 0);
    }

    #[test]
    fn test_request_reply_request_proto_to_domain() {
        let mut headers = HashMap::new();
        headers.insert("request-id".to_string(), "req-123".to_string());

        let proto = proto::RequestReplyRequest {
            correlation_id: test_uuid(),
            target_service: "service-13".to_string(),
            request_type: "get_user".to_string(),
            request_payload: b"request".to_vec(),
            headers: headers.clone(),
            source_service: "service-22".to_string(),
            timeout_ms: 5000,
            user_id: test_uuid(),
        };

        let domain: RequestReplyRequest = proto.into();

        assert_eq!(domain.target_service, "service-13");
        assert_eq!(domain.timeout_ms, 5000);
    }

    #[test]
    fn test_broadcast_message_request_proto_to_domain() {
        let proto = proto::BroadcastMessageRequest {
            correlation_id: test_uuid(),
            target_services: vec!["service-13".to_string(), "service-14".to_string()],
            message_type: "system.alert".to_string(),
            payload: b"alert".to_vec(),
            headers: HashMap::new(),
            source_service: "service-22".to_string(),
            exclude_self: true,
            user_id: test_uuid(),
        };

        let domain: BroadcastMessageRequest = proto.into();

        assert_eq!(domain.target_services.len(), 2);
        assert!(domain.exclude_self);
    }

    #[test]
    fn test_get_message_status_request_proto_to_domain() {
        let proto = proto::GetMessageStatusRequest {
            correlation_id: test_uuid(),
            message_id: test_uuid(),
        };

        let domain: GetMessageStatusRequest = proto.into();

        assert_eq!(domain.message_id, test_uuid());
    }

    #[test]
    fn test_subscribe_to_service_request_proto_to_domain() {
        let proto = proto::SubscribeToServiceRequest {
            correlation_id: test_uuid(),
            service_name: "service-13".to_string(),
            message_types: vec!["user.created".to_string()],
            consumer_id: test_uuid(),
            from_timestamp: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: SubscribeToServiceRequest = proto.into();

        assert_eq!(domain.service_name, "service-13");
        assert_eq!(domain.message_types.len(), 1);
    }

    #[test]
    fn test_service_message_bidirectional() {
        let mut headers = HashMap::new();
        headers.insert("event-type".to_string(), "user.created".to_string());

        let proto = proto::ServiceMessage {
            message_id: test_uuid(),
            source_service: "service-22".to_string(),
            target_service: "service-13".to_string(),
            message_type: "user.created".to_string(),
            payload: b"payload".to_vec(),
            headers: headers.clone(),
            correlation_id: test_uuid(),
            priority: 1,
            sent_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            received_at: Some(prost_types::Timestamp {
                seconds: 1640000001,
                nanos: 0,
            }),
        };

        let domain: ServiceMessage = proto.clone().into();
        let back_to_proto: proto::ServiceMessage = domain.into();

        assert_eq!(back_to_proto.source_service, proto.source_service);
        assert_eq!(back_to_proto.message_type, proto.message_type);
        assert_eq!(back_to_proto.headers, headers);
    }

    #[test]
    fn test_send_message_data_domain_to_proto() {
        let domain = SendMessageData {
            message_id: test_uuid(),
            status: 1,
            sent_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto: proto::SendMessageData = domain.into();

        assert_eq!(proto.message_id, test_uuid());
        assert_eq!(proto.status, 1);
    }

    #[test]
    fn test_batch_message_result_domain_to_proto() {
        let domain = BatchMessageResult {
            message_id: test_uuid(),
            success: true,
            status: 1,
            error_message: String::new(),
        };

        let proto: proto::BatchMessageResult = domain.into();

        assert!(proto.success);
        assert_eq!(proto.status, 1);
    }

    #[test]
    fn test_send_batch_messages_data_domain_to_proto() {
        let results = vec![BatchMessageResult {
            message_id: test_uuid(),
            success: true,
            status: 1,
            error_message: String::new(),
        }];

        let domain = SendBatchMessagesData {
            batch_id: test_uuid(),
            sent_count: 1,
            failed_count: 0,
            results,
            sent_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto: proto::SendBatchMessagesData = domain.into();

        assert_eq!(proto.sent_count, 1);
        assert_eq!(proto.failed_count, 0);
        assert_eq!(proto.results.len(), 1);
    }

    #[test]
    fn test_request_reply_data_domain_to_proto() {
        let mut headers = HashMap::new();
        headers.insert("response-code".to_string(), "200".to_string());

        let domain = RequestReplyData {
            request_id: test_uuid(),
            response_payload: b"response".to_vec(),
            response_headers: headers.clone(),
            responded_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            latency_ms: 150,
        };

        let proto: proto::RequestReplyData = domain.into();

        assert_eq!(proto.latency_ms, 150);
        assert_eq!(proto.response_headers, headers);
    }

    #[test]
    fn test_broadcast_message_data_domain_to_proto() {
        let domain = BroadcastMessageData {
            broadcast_id: test_uuid(),
            recipients_count: 5,
            recipient_services: vec!["service-13".to_string(), "service-14".to_string()],
            broadcast_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto: proto::BroadcastMessageData = domain.into();

        assert_eq!(proto.recipients_count, 5);
        assert_eq!(proto.recipient_services.len(), 2);
    }

    #[test]
    fn test_get_message_status_data_domain_to_proto() {
        let domain = GetMessageStatusData {
            found: true,
            message_id: test_uuid(),
            status: 1,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            delivered_at: Some(prost_types::Timestamp {
                seconds: 1640000001,
                nanos: 0,
            }),
            retry_count: 0,
            error_message: String::new(),
        };

        let proto: proto::GetMessageStatusData = domain.into();

        assert!(proto.found);
        assert_eq!(proto.retry_count, 0);
    }
}
