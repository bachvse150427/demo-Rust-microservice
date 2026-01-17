fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile proto files
    let proto_dir = "proto";
    let shared_proto_dir = "../../shared/proto"; // Path to shared proto files
    let proto_files = [
        "schema_registry.proto",
        "stream_processing.proto",
        "topic_management.proto",
        "message_consumption.proto",
        "message_publishing.proto",
        "monitoring.proto",
        "consumer_group_management.proto",
        "event_sourcing.proto",
        "service_communication.proto",
    ];

    // Collect proto file paths (only local files)
    let mut proto_file_paths: Vec<String> = proto_files
        .iter()
        .map(|f| format!("{}/{}", proto_dir, f))
        .collect();

    // Add health.proto explicitly (for health check service)
    proto_file_paths.push(format!("{}/health.proto", proto_dir));

    // Compile proto files
    // Note: common.proto and health.proto are accessible via symlinks in proto/
    // so we only need to include proto_dir in the include path
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path("src/generated/kafka_descriptor.bin")
        .out_dir("src/generated")
        .compile_protos(
            &proto_file_paths,
            &[proto_dir, shared_proto_dir], // Include both for imports
        )?;

    // Recompile if proto files change
    for file in &proto_files {
        println!("cargo:rerun-if-changed={}/{}", proto_dir, file);
    }


    // Watch shared proto files (via symlinks)
    println!("cargo:rerun-if-changed={}/common.proto", proto_dir);
    println!("cargo:rerun-if-changed={}/health.proto", proto_dir);

    Ok(())
}
