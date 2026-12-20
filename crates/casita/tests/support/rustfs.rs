//! A private S3 fixture; application tests never construct Casita backends.

#[path = "rustfs/server.rs"]
mod server;

pub use server::Rustfs;
use std::process::Command;

pub const BUCKET: &str = "casita-application-test";

impl Rustfs {
    pub async fn create_bucket(&self) {
        let config = aws_sdk_s3::config::Builder::new()
            .endpoint_url(self.endpoint())
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "minio",
                "minio123",
                None,
                None,
                "application-test",
            ))
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .force_path_style(true)
            .build();
        aws_sdk_s3::Client::from_conf(config)
            .create_bucket()
            .bucket(BUCKET)
            .send()
            .await
            .unwrap();
    }

    pub fn configure(&self, command: &mut Command) {
        // Set credentials only on child processes, avoiding process-global
        // environment mutation in a parallel Rust test binary.
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("AWS_") {
                command.env_remove(name);
            }
        }
        let config = self.data.path().join("empty-aws-config");
        std::fs::write(&config, "").unwrap();
        command
            .env("AWS_ACCESS_KEY_ID", "minio")
            .env("AWS_SECRET_ACCESS_KEY", "minio123")
            .env("AWS_REGION", "us-east-1")
            .env("AWS_DEFAULT_REGION", "us-east-1")
            .env("AWS_ENDPOINT_URL", self.endpoint())
            .env("AWS_ALLOW_HTTP", "true")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", &config)
            .env("AWS_SHARED_CREDENTIALS_FILE", &config)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost");
    }
}
