fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(false)  // gateway is a gRPC client, not server
        .build_client(true)
        .out_dir("src/gen")
        .compile_protos(
            &[
                "../../proto/aiol/v1/agent.proto",
                "../../proto/aiol/v1/conversation.proto",
                "../../proto/aiol/v1/gateway.proto",
                "../../proto/aiol/v1/services.proto",
                "../../proto/aiol/v1/antimonopoly.proto",
            ],
            &["../../proto"],
        )?;
    Ok(())
}
