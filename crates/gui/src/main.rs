use clap::Parser;
use potatodb_gui::{ConnectionConfig, LaunchOptions, ThemeChoice};

#[derive(Parser)]
#[command(name = "potatodb-gui", about = "Native egui GUI for PotatoDB")]
struct Cli {
    /// Data location: local path, S3 URL (<s3://bucket/prefix>), or in-memory (`:memory:` / `memory://...`)
    #[arg(long, default_value = "./potatodb_data")]
    data_dir: String,

    /// S3-compatible endpoint URL (e.g. <http://localhost:9000> for `MinIO`)
    #[arg(long)]
    s3_endpoint: Option<String>,

    /// AWS / S3 region
    #[arg(long, default_value = "us-east-1")]
    s3_region: String,

    /// Allow plain HTTP (non-TLS) connections to S3
    #[arg(long)]
    s3_allow_http: bool,

    /// Local directory for write-ahead logs (optional)
    #[arg(long)]
    wal_dir: Option<String>,

    /// Colour theme: 'potato' (default), 'catppuccin-mocha', or 'editorial-light'
    #[arg(long, default_value = "potato", env = "POTATODB_THEME")]
    theme: ThemeChoice,
}

fn main() -> Result<(), potatodb_gui::Error> {
    let cli = Cli::parse();
    let options = LaunchOptions {
        connection: ConnectionConfig {
            data_dir: cli.data_dir,
            s3_endpoint: cli.s3_endpoint,
            s3_region: cli.s3_region,
            s3_allow_http: cli.s3_allow_http,
            wal_dir: cli.wal_dir,
        },
        theme: cli.theme,
    };
    potatodb_gui::run(options)
}
