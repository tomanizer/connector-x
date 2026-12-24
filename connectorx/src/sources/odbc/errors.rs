use std::{num::ParseFloatError, num::ParseIntError, string::FromUtf8Error};

use chrono::ParseError as ChronoParseError;
use thiserror::Error;

/// Errors returned while configuring or reading from an ODBC source.
#[derive(Error, Debug)]
pub enum OdbcSourceError {
    /// The count query did not return a row count.
    #[error("Cannot get # of rows in the partition")]
    GetNRowsFailed,

    /// The statement returned no result set.
    #[error("ODBC query returned no result set")]
    NoResultSet,

    /// The value cannot be represented by the requested type.
    #[error("Cannot parse ODBC value as {ty}")]
    ParseValue {
        /// Requested result type.
        ty: &'static str,
    },

    /// The driver reported a login timeout.
    #[error("ODBC connection timed out for source={source_name} after {timeout_secs}s: {cause}")]
    ConnectionTimeout {
        /// Source reporting the failure.
        source_name: &'static str,
        /// Requested timeout in seconds.
        timeout_secs: u32,
        /// Sanitized driver diagnostic.
        cause: String,
    },

    /// The driver reported a statement timeout.
    #[error("ODBC query timed out for source={source_name} after {timeout_secs}s: {cause}")]
    QueryTimeout {
        /// Source reporting the failure.
        source_name: &'static str,
        /// Requested timeout in seconds.
        timeout_secs: usize,
        /// Sanitized driver diagnostic.
        cause: String,
    },

    /// A partition bound is missing or inexact.
    #[error(
        "Invalid ODBC partition bound for source={source_name} column_name={column_name} bound={bound_name}: {reason}"
    )]
    InvalidPartitionBound {
        /// Source reporting the failure.
        source_name: &'static str,
        /// Name of the result column.
        column_name: String,
        /// Lower or upper bound.
        bound_name: &'static str,
        /// Reason the value cannot be used.
        reason: &'static str,
    },

    /// An unpaired surrogate appeared in a wide character column.
    #[error(
        "Invalid UTF-16 sequence for source={source_name} column_name={column_name} row_index={row_index} byte_offset={byte_offset} surrogate={surrogate:#06X}. Set replace_invalid_utf16=true to replace invalid UTF-16 with U+FFFD."
    )]
    InvalidUtf16 {
        /// Source reporting the failure.
        source_name: &'static str,
        /// Name of the result column.
        column_name: String,
        /// Zero-based row in the current batch.
        row_index: usize,
        /// Offset of the first invalid byte.
        byte_offset: usize,
        /// Unpaired UTF-16 code unit.
        surrogate: u16,
    },

    /// A character column contained invalid UTF-8.
    #[error(
        "Invalid UTF-8 sequence for source={source_name} column_name={column_name} row_index={row_index} byte_offset={byte_offset}. Set replace_invalid_utf8=true to replace invalid UTF-8 with U+FFFD."
    )]
    InvalidUtf8 {
        /// Source reporting the failure.
        source_name: &'static str,
        /// Name of the result column.
        column_name: String,
        /// Zero-based row in the current batch.
        row_index: usize,
        /// Offset of the first invalid byte.
        byte_offset: usize,
    },

    /// The source could not fulfil a ConnectorX request.
    #[error(transparent)]
    ConnectorXError(#[from] crate::errors::ConnectorXError),

    /// Driver diagnostic code with connection and statement text omitted.
    #[error("ODBC driver error ({0})")]
    OdbcError(String),

    /// The ODBC URL is malformed.
    #[error(transparent)]
    UrlError(#[from] url::ParseError),

    /// A URL component could not be percent-decoded as UTF-8.
    #[error("invalid UTF-8 in ODBC URL")]
    UrlDecodeError,

    /// Integer conversion failed.
    #[error(transparent)]
    ParseIntError(#[from] ParseIntError),

    /// Floating-point conversion failed.
    #[error(transparent)]
    ParseFloatError(#[from] ParseFloatError),

    /// Date or time conversion failed.
    #[error(transparent)]
    ParseChronoError(#[from] ChronoParseError),

    /// UTF-8 conversion failed.
    #[error(transparent)]
    Utf8Error(#[from] std::str::Utf8Error),

    /// A resource limit, type check or other source operation failed.
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl From<odbc_api::Error> for OdbcSourceError {
    fn from(err: odbc_api::Error) -> Self {
        Self::OdbcError(crate::sources::odbc_core::odbc_error_message(&err))
    }
}

impl From<FromUtf8Error> for OdbcSourceError {
    fn from(_: FromUtf8Error) -> Self {
        Self::UrlDecodeError
    }
}
