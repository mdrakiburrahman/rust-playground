use otel_deltalake_exporter as _;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    dfe_host::run()
}
