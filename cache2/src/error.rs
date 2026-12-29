// Copyright 2026 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::error;
use std::fmt;
use std::io;

use crate::io::file::is_lock_contention;
use crate::io::file::is_read_resource_exhaustion;

/// Stable, actionable classification for a C² failure.
///
/// Match this value instead of parsing [`Error`]'s display text or branching
/// directly on [`io::ErrorKind`]. The underlying I/O kind remains available
/// through [`Error::io_kind`] for diagnostics and compatibility.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ErrorKind {
    /// A storage option, runtime option, file path, key, or value is invalid.
    InvalidInput,
    /// The selected engine, I/O mode, or platform capability is unsupported.
    Unsupported,
    /// Opening the cache or publishing a recovery image encountered a file ownership conflict.
    Busy,
    /// A bounded request-path resource is temporarily saturated.
    Overloaded,
    /// A required allocation or fixed resource requirement cannot be satisfied.
    ResourceExhausted,
    /// The cache runtime or one of its required services is no longer available.
    Unavailable,
    /// Persisted or in-memory cache data failed structural validation.
    CorruptData,
    /// A filesystem or device operation failed.
    Io,
    /// A worker, synchronization primitive, or internal invariant failed.
    Internal,
}

impl ErrorKind {
    /// Returns the stable snake-case label used in logs and metrics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::Unsupported => "unsupported",
            Self::Busy => "busy",
            Self::Overloaded => "overloaded",
            Self::ResourceExhausted => "resource_exhausted",
            Self::Unavailable => "unavailable",
            Self::CorruptData => "corrupt_data",
            Self::Io => "io",
            Self::Internal => "internal",
        }
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Public operation during which a C² failure occurred.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ErrorOperation {
    /// [`CacheConfig::new`](crate::CacheConfig::new) or
    /// [`CacheConfig::plan`](crate::CacheConfig::plan).
    BuildConfig,
    /// [`StorageOptions::build`](crate::StorageOptions::build).
    BuildStorage,
    /// [`Cache::open`](crate::Cache::open) or
    /// [`Cache::open_with_handle`](crate::Cache::open_with_handle).
    Open,
    /// [`Cache::put`](crate::Cache::put).
    Put,
    /// [`Cache::put_l2`](crate::Cache::put_l2).
    PutL2,
    /// [`Cache::delete`](crate::Cache::delete).
    Delete,
    /// [`Cache::get`](crate::Cache::get).
    Get,
    /// [`Cache::drain`](crate::Cache::drain).
    Drain,
    /// [`Cache::snapshot`](crate::Cache::snapshot),
    /// [`Cache::stats_snapshot`](crate::Cache::stats_snapshot), or
    /// [`Cache::io_pressure`](crate::Cache::io_pressure).
    Snapshot,
    /// [`Cache::detailed_snapshot`](crate::Cache::detailed_snapshot).
    DetailedSnapshot,
    /// [`Cache::close_fast`](crate::Cache::close_fast).
    CloseFast,
    /// [`Cache::close_warm`](crate::Cache::close_warm).
    CloseWarm,
}

impl ErrorOperation {
    /// Returns the stable snake-case label used in logs and metrics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BuildConfig => "build_config",
            Self::BuildStorage => "build_storage",
            Self::Open => "open",
            Self::Put => "put",
            Self::PutL2 => "put_l2",
            Self::Delete => "delete",
            Self::Get => "get",
            Self::Drain => "drain",
            Self::Snapshot => "snapshot",
            Self::DetailedSnapshot => "detailed_snapshot",
            Self::CloseFast => "close_fast",
            Self::CloseWarm => "close_warm",
        }
    }
}

impl fmt::Display for ErrorOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Structured failure returned by a public C² operation.
///
/// The classification and operation are stable programmatic fields. The
/// wrapped [`io::Error`] retains the detailed cause, its raw OS error when one
/// exists, and the complete [`Error::source`](std::error::Error::source) chain.
#[doc = include_str!("../ERRORS.md")]
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    operation: ErrorOperation,
    source: io::Error,
}

impl Error {
    /// Returns the actionable C² error classification.
    pub const fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Returns the public operation that failed.
    pub const fn operation(&self) -> ErrorOperation {
        self.operation
    }

    /// Returns whether temporary pressure or contention warrants a bounded
    /// retry with the same inputs.
    ///
    /// Returns `true` for [`ErrorKind::Overloaded`] and for [`ErrorKind::Busy`]
    /// during [`ErrorOperation::Open`]. Both close operations are final even
    /// on failure. Other errors may require intervention before trying again.
    ///
    /// Keep retries within the original deadline and preserve mutation order.
    /// A retry is a new operation. Check
    /// [`CacheHealth::is_terminal`](crate::CacheHealth::is_terminal) separately
    /// to decide whether to replace an instance.
    pub const fn is_retryable(&self) -> bool {
        matches!(
            (self.operation, self.kind),
            (_, ErrorKind::Overloaded) | (ErrorOperation::Open, ErrorKind::Busy)
        )
    }

    /// Returns the underlying standard-library I/O error kind.
    ///
    /// Prefer [`Self::kind`] for application policy; reserve this method for
    /// detailed diagnostics.
    pub fn io_kind(&self) -> io::ErrorKind {
        self.source.kind()
    }

    /// Returns the raw OS error code carried by the underlying I/O failure.
    pub fn raw_os_error(&self) -> Option<i32> {
        self.source.raw_os_error()
    }

    /// Borrows the underlying standard-library I/O error.
    pub const fn as_io_error(&self) -> &io::Error {
        &self.source
    }

    /// Removes the structured C² context and returns the underlying I/O error.
    ///
    /// This preserves the original raw OS error code and source chain. The
    /// `From<Error>` conversion uses the same lossless path.
    pub fn into_io_error(self) -> io::Error {
        self.source
    }

    /// Wraps this error in a standard-library I/O error.
    ///
    /// This keeps the C² operation and classification in the source chain, but
    /// the returned outer error does not expose the underlying raw OS error
    /// directly. Use [`Self::into_io_error`] when preserving that code is more
    /// important than retaining the structured context.
    pub fn into_io_error_with_context(self) -> io::Error {
        let kind = self.io_kind();
        io::Error::new(kind, self)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} failed [{}]: {}",
            self.operation, self.kind, self.source
        )
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(&self.source)
    }
}

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        error.into_io_error()
    }
}

pub fn from_io(operation: ErrorOperation, source: io::Error) -> Error {
    Error {
        kind: classify(operation, &source),
        operation,
        source,
    }
}

fn classify(operation: ErrorOperation, source: &io::Error) -> ErrorKind {
    match source.kind() {
        io::ErrorKind::InvalidInput if source.raw_os_error().is_some() => ErrorKind::Io,
        io::ErrorKind::InvalidInput if accepts_caller_input(operation) => ErrorKind::InvalidInput,
        io::ErrorKind::InvalidInput => ErrorKind::Internal,
        io::ErrorKind::Unsupported => ErrorKind::Unsupported,
        _ if matches!(operation, ErrorOperation::Open | ErrorOperation::CloseWarm)
            && is_lock_contention(source) =>
        {
            ErrorKind::Busy
        }
        io::ErrorKind::WouldBlock if source.raw_os_error().is_some() => ErrorKind::Io,
        io::ErrorKind::WouldBlock if has_bounded_admission(operation) => ErrorKind::Overloaded,
        io::ErrorKind::WouldBlock | io::ErrorKind::AlreadyExists => ErrorKind::Internal,
        io::ErrorKind::TimedOut if operation == ErrorOperation::Get => ErrorKind::Overloaded,
        io::ErrorKind::TimedOut => ErrorKind::Io,
        io::ErrorKind::OutOfMemory if operation == ErrorOperation::Get => ErrorKind::Overloaded,
        _ if operation == ErrorOperation::Get && is_read_resource_exhaustion(source) => {
            ErrorKind::Overloaded
        }
        io::ErrorKind::OutOfMemory => ErrorKind::ResourceExhausted,
        _ if is_read_resource_exhaustion(source) => ErrorKind::ResourceExhausted,
        io::ErrorKind::BrokenPipe | io::ErrorKind::NotConnected | io::ErrorKind::Interrupted => {
            ErrorKind::Unavailable
        }
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => ErrorKind::CorruptData,
        io::ErrorKind::Other if source.raw_os_error().is_none() => ErrorKind::Internal,
        _ => ErrorKind::Io,
    }
}

const fn accepts_caller_input(operation: ErrorOperation) -> bool {
    matches!(
        operation,
        ErrorOperation::BuildConfig
            | ErrorOperation::BuildStorage
            | ErrorOperation::Open
            | ErrorOperation::Put
            | ErrorOperation::PutL2
            | ErrorOperation::Delete
    )
}

const fn has_bounded_admission(operation: ErrorOperation) -> bool {
    matches!(
        operation,
        ErrorOperation::Put
            | ErrorOperation::PutL2
            | ErrorOperation::Delete
            | ErrorOperation::Get
            | ErrorOperation::Drain
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(operation: ErrorOperation, kind: io::ErrorKind) -> Error {
        from_io(operation, io::Error::new(kind, "injected failure"))
    }

    #[test]
    fn request_pressure_and_open_contention_are_distinct() {
        for (operation, kind, retryable) in [
            (ErrorOperation::Put, ErrorKind::Overloaded, true),
            (ErrorOperation::PutL2, ErrorKind::Overloaded, true),
            (ErrorOperation::Delete, ErrorKind::Overloaded, true),
            (ErrorOperation::Drain, ErrorKind::Overloaded, true),
            (ErrorOperation::Open, ErrorKind::Busy, true),
            (ErrorOperation::CloseWarm, ErrorKind::Busy, false),
            (ErrorOperation::Snapshot, ErrorKind::Internal, false),
        ] {
            let failure = error(operation, io::ErrorKind::WouldBlock);
            assert_eq!(failure.kind(), kind, "{operation}");
            assert_eq!(failure.is_retryable(), retryable, "{operation}");
        }
    }

    #[test]
    fn request_deadline_and_device_completion_timeout_are_distinct() {
        let read = error(ErrorOperation::Get, io::ErrorKind::TimedOut);
        assert_eq!(read.kind(), ErrorKind::Overloaded);
        assert!(read.is_retryable());
        let drain = error(ErrorOperation::Drain, io::ErrorKind::TimedOut);
        assert_eq!(drain.kind(), ErrorKind::Io);
        assert!(!drain.is_retryable());
    }

    #[test]
    fn bounded_get_memory_pressure_is_overload() {
        assert_eq!(
            error(ErrorOperation::Get, io::ErrorKind::OutOfMemory).kind(),
            ErrorKind::Overloaded
        );
        let open = error(ErrorOperation::Open, io::ErrorKind::OutOfMemory);
        assert_eq!(open.kind(), ErrorKind::ResourceExhausted);
        assert!(!open.is_retryable());
    }

    #[test]
    fn low_level_failures_map_to_actionable_categories() {
        for (io_kind, expected) in [
            (io::ErrorKind::InvalidInput, ErrorKind::Internal),
            (io::ErrorKind::Unsupported, ErrorKind::Unsupported),
            (io::ErrorKind::BrokenPipe, ErrorKind::Unavailable),
            (io::ErrorKind::InvalidData, ErrorKind::CorruptData),
            (io::ErrorKind::PermissionDenied, ErrorKind::Io),
            (io::ErrorKind::Other, ErrorKind::Internal),
        ] {
            let failure = error(ErrorOperation::Drain, io_kind);
            assert_eq!(failure.kind(), expected);
            assert!(!failure.is_retryable());
        }

        assert_eq!(
            error(ErrorOperation::Put, io::ErrorKind::InvalidInput).kind(),
            ErrorKind::InvalidInput
        );
    }

    #[test]
    fn default_io_conversion_preserves_raw_os_error() {
        let error = from_io(ErrorOperation::Open, io::Error::from_raw_os_error(13));
        let error = io::Error::from(error);

        assert_eq!(error.raw_os_error(), Some(13));
    }

    #[test]
    fn contextual_io_conversion_retains_structured_error() {
        let error = from_io(ErrorOperation::Open, io::Error::from_raw_os_error(13))
            .into_io_error_with_context();

        assert_eq!(error.raw_os_error(), None);
        let source = error
            .get_ref()
            .and_then(|source| source.downcast_ref::<Error>())
            .expect("structured error remains in the source chain");
        assert_eq!(source.operation(), ErrorOperation::Open);
        assert_eq!(source.raw_os_error(), Some(13));
    }
}
