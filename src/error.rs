//! Errors returned by the PACE resource engine.
//!
//! No global last-error. Every failure returns an owned value; APIs that take
//! ownership preserve the caller's input on pre-insert/pre-allocation failure.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Error returned by PACE operations; there is no global last-error.
pub enum Error {
    /// Requested capacity exceeds the configured hard limit `L`.
    LimitExceeded {
        /// Bytes requested by the failed operation.
        requested: usize,
        /// Bytes available under the hard limit at failure time.
        available: usize,
    },
    /// No suitably aligned contiguous extent is available in the page.
    NoContiguousExtent,
    /// Layout size/alignment is not representable or checked arithmetic overflowed.
    LayoutInvalid {
        /// Static description of the invalid layout or checked-arithmetic failure.
        detail: &'static str,
    },
    /// The fallible backing allocator refused the request (real exhaustion or
    /// deterministic fault injection).
    BackendFailure,
    /// Identifier space exhausted; retired, never wrapped.
    IdExhausted,
    /// Instance ID is not known to this root.
    InvalidInstance,
    /// Extent/object generation is stale (slot reused or retired).
    StaleGeneration,
    /// `TypeId` does not match the stored descriptor.
    WrongType,
    /// Operation targets a different instance.
    CrossInstance,
    /// Root or page is closed; no new grants.
    Closed,
    /// Conflicting effect or holder; retry or abort.
    Conflict,
    /// Object or region is quarantined due to uncertain state or panic.
    Quarantined,
    /// Close cannot complete while live leases, cycles, or quarantine remain.
    IncompleteClose,
    /// Operation or mode conversion is incompatible with stored data or mode.
    IncompatibleMode,
    /// Attempted to move a pinned object.
    NotMovable,
    /// A required dependency failed or was canceled.
    DependencyFailed,
    /// Strict dependency cycle rejected.
    CycleDetected,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::LimitExceeded {
                requested,
                available,
            } => write!(
                f,
                "capacity limit exceeded: requested {requested} bytes, {available} bytes available"
            ),
            Error::LayoutInvalid { detail } => write!(f, "invalid layout: {detail}"),
            Error::NoContiguousExtent => f.write_str("no suitably aligned contiguous extent"),
            Error::BackendFailure => f.write_str("backing allocation failure"),
            Error::IdExhausted => f.write_str("identifier space exhausted; retired"),
            Error::InvalidInstance => f.write_str("invalid instance ID"),
            Error::StaleGeneration => f.write_str("stale generation"),
            Error::WrongType => f.write_str("type mismatch"),
            Error::CrossInstance => f.write_str("cross-instance operation"),
            Error::Closed => f.write_str("root or page is closed"),
            Error::Conflict => f.write_str("conflicting effect or holder"),
            Error::Quarantined => f.write_str("object or region is quarantined"),
            Error::IncompleteClose => {
                f.write_str("close blocked by active obligations or quarantine")
            }
            Error::IncompatibleMode => f.write_str("incompatible mode or thread-affine data"),
            Error::NotMovable => f.write_str("object is pinned and cannot be moved"),
            Error::DependencyFailed => f.write_str("required dependency failed"),
            Error::CycleDetected => f.write_str("strict dependency cycle detected"),
        }
    }
}

impl std::error::Error for Error {}
