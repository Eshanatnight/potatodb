//! Structured error type for `potatodb-engine`.

use std::fmt;

/// Error type returned by [`crate::PotatoDB`] operations.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// An I/O error occurred (filesystem, archive backup/restore, or WAL).
    Io(std::io::Error),
    /// An Arrow array or schema error occurred.
    Arrow(arrow::error::ArrowError),
    /// A Parquet read or write error occurred.
    Parquet(parquet::errors::ParquetError),
    /// A `DataFusion` planning or execution error occurred.
    DataFusion(datafusion::error::DataFusionError),
    /// A SQL syntax or parsing error occurred.
    SqlParser(sqlparser::parser::ParserError),
    /// An object-store error occurred (local, S3, or in-memory).
    ObjectStore(object_store::Error),
    /// A JSON serialization or deserialization error occurred.
    Json(serde_json::Error),
    /// A URL parsing error occurred.
    Url(url::ParseError),
    /// A catalog persistence or lookup error occurred.
    Catalog(Box<dyn std::error::Error + Send + Sync>),
    /// A database error with a descriptive message.
    Message(String),
}

impl Error {
    /// Wraps a catalog error while preserving its error source chain.
    pub(crate) fn catalog(err: Box<dyn std::error::Error + Send + Sync>) -> Self {
        Self::Catalog(err)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::Arrow(err) => write!(f, "{err}"),
            Self::Parquet(err) => write!(f, "{err}"),
            Self::DataFusion(err) => write!(f, "{err}"),
            Self::SqlParser(err) => write!(f, "{err}"),
            Self::ObjectStore(err) => write!(f, "{err}"),
            Self::Json(err) => write!(f, "{err}"),
            Self::Url(err) => write!(f, "{err}"),
            Self::Catalog(err) => write!(f, "{err}"),
            Self::Message(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Arrow(err) => Some(err),
            Self::Parquet(err) => Some(err),
            Self::DataFusion(err) => Some(err),
            Self::SqlParser(err) => Some(err),
            Self::ObjectStore(err) => Some(err),
            Self::Json(err) => Some(err),
            Self::Url(err) => Some(err),
            Self::Catalog(err) => Some(err.as_ref()),
            Self::Message(_) => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<arrow::error::ArrowError> for Error {
    fn from(err: arrow::error::ArrowError) -> Self {
        Self::Arrow(err)
    }
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(err: parquet::errors::ParquetError) -> Self {
        Self::Parquet(err)
    }
}

impl From<datafusion::error::DataFusionError> for Error {
    fn from(err: datafusion::error::DataFusionError) -> Self {
        Self::DataFusion(err)
    }
}

impl From<sqlparser::parser::ParserError> for Error {
    fn from(err: sqlparser::parser::ParserError) -> Self {
        Self::SqlParser(err)
    }
}

impl From<object_store::Error> for Error {
    fn from(err: object_store::Error) -> Self {
        Self::ObjectStore(err)
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}

impl From<url::ParseError> for Error {
    fn from(err: url::ParseError) -> Self {
        Self::Url(err)
    }
}

impl From<String> for Error {
    fn from(msg: String) -> Self {
        Self::Message(msg)
    }
}

impl From<&str> for Error {
    fn from(msg: &str) -> Self {
        Self::Message(msg.to_owned())
    }
}
