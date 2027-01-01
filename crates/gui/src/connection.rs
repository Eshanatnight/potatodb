//! Database connection configuration shared by CLI startup and the Open Database dialog.

use potatodb_engine::S3Config;

/// Parameters used to open a [`potatodb_engine::PotatoDB`] instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionConfig {
    /// Local path, `s3://bucket/prefix`, or `:memory:` / `memory://...`.
    pub data_dir: String,
    /// Optional S3-compatible endpoint URL (e.g. `http://localhost:9000`).
    pub s3_endpoint: Option<String>,
    /// AWS / S3 region.
    pub s3_region: String,
    /// Allow plain HTTP (non-TLS) connections to S3.
    pub s3_allow_http: bool,
    /// Optional local directory for write-ahead logs when using S3.
    pub wal_dir: Option<String>,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            data_dir: "./potatodb_data".to_string(),
            s3_endpoint: None,
            s3_region: "us-east-1".to_string(),
            s3_allow_http: false,
            wal_dir: None,
        }
    }
}

impl ConnectionConfig {
    /// Builds the `(data_url, Option<S3Config>)` pair expected by `PotatoDB::new`.
    #[must_use]
    pub fn into_engine_args(self) -> (String, Option<S3Config>) {
        if self.data_dir.starts_with("s3://") {
            let mut cfg = S3Config::default();
            cfg.endpoint = self.s3_endpoint.filter(|s| !s.trim().is_empty());
            cfg.region = if self.s3_region.trim().is_empty() {
                None
            } else {
                Some(self.s3_region)
            };
            cfg.allow_http = self.s3_allow_http;
            cfg.wal_dir = self.wal_dir.filter(|s| !s.trim().is_empty());
            (self.data_dir, Some(cfg))
        } else {
            (self.data_dir, None)
        }
    }
}

/// Which connection tab is selected in the Open Database dialog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionMode {
    #[default]
    Local,
    InMemory,
    S3,
}

impl ConnectionMode {
    #[must_use]
    pub fn infer(data_dir: &str) -> Self {
        let trimmed = data_dir.trim();
        if trimmed == ":memory:" || trimmed.starts_with("memory://") {
            Self::InMemory
        } else if trimmed.starts_with("s3://") {
            Self::S3
        } else {
            Self::Local
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infer_mode_and_engine_args() {
        assert_eq!(ConnectionMode::infer(":memory:"), ConnectionMode::InMemory);
        assert_eq!(
            ConnectionMode::infer("memory://test"),
            ConnectionMode::InMemory
        );
        assert_eq!(
            ConnectionMode::infer("s3://bucket/prefix"),
            ConnectionMode::S3
        );
        assert_eq!(
            ConnectionMode::infer("./potatodb_data"),
            ConnectionMode::Local
        );

        let local = ConnectionConfig::default();
        let (url, s3) = local.into_engine_args();
        assert_eq!(url, "./potatodb_data");
        assert!(s3.is_none());

        let s3_cfg = ConnectionConfig {
            data_dir: "s3://bucket/path".to_string(),
            s3_endpoint: Some("http://localhost:9000".to_string()),
            s3_region: "eu-west-1".to_string(),
            s3_allow_http: true,
            wal_dir: Some("  ".to_string()),
        };
        let (url, s3) = s3_cfg.into_engine_args();
        assert_eq!(url, "s3://bucket/path");
        let s3 = s3.expect("s3 config present");
        assert_eq!(s3.endpoint.as_deref(), Some("http://localhost:9000"));
        assert_eq!(s3.region.as_deref(), Some("eu-west-1"));
        assert!(s3.allow_http);
        assert!(s3.wal_dir.is_none());
    }
}
