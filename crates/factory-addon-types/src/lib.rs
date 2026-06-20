//! Shared, addon-agnostic leaf primitives for the factory-lib addon
//! framework (#182).
//!
//! This crate is the bottom of the addon layering: it names no addon
//! and no orchestrator type, depends only on `rkyv`, and is in turn
//! named by [`factory-composition`](../factory_composition/index.html)
//! (the trait + composite-save home) and by every concrete addon (so
//! each can tag its own save/wire sections without depending on the
//! composition crate's heavier surface).
//!
//! P0 (#183) populates it with the two types the composite save path
//! needs: [`AddonTag`] (the per-addon section tag) and [`AddonError`]
//! (the addon-side save/load failure). Later phases grow it with the
//! wire `MsgKind` / `Subscription` primitives (P2) — see
//! `docs/plans/addon-decouple-182.md` §5.

#![forbid(unsafe_code)]

use core::fmt;

use rkyv::api::high::{HighDeserializer, HighSerializer, HighValidator};
use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Error as RancorError;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Compile-time wire/save tag for one addon, agreed by the matched
/// server+client builds (Regime 1 — see
/// `docs/plans/addon-decouple-182.md` §5/§18).
///
/// Carried on each section of the composite save blob
/// (`factory_composition::SaveBlob.addons`) so load can route a section
/// back to the addon that wrote it. Two builds of the same source agree
/// on the `u16` by construction; the dynamic-loading regime that would
/// promote this to a reverse-DNS string is deferred (§18).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct AddonTag(pub u16);

/// An addon-side failure surfaced through the typed save facet
/// (`factory_composition::AddonSave::load`).
///
/// P0 carries only the load-apply failure; the composition layer owns
/// the framing/version errors ([`SaveError`](../factory_core/world/enum.SaveError.html))
/// and maps an `AddonError` into one when it assembles the composite
/// blob. Wire-decode / version-mismatch variants arrive with the wire
/// and handshake phases (P2/P3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddonError {
    /// An addon could not apply its save section in `AddonSave::load`
    /// (e.g. an internal invariant the deserialized state violated).
    Load(String),
}

impl fmt::Display for AddonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AddonError::Load(msg) => write!(f, "addon save-section load failed: {msg}"),
        }
    }
}

impl std::error::Error for AddonError {}

// ============================================================================
// Generic addon wire framing (#182 P2)
// ============================================================================
//
// The addon wire envelope (`factory-server`'s `ServerOutput::SendAddon*` /
// `factory-client`'s `ClientInput::ReceiveAddon*`) carries an [`AddonTag`]
// plus an opaque [`AlignedVec`] payload. These two helpers are the **only**
// serde the generic envelope touches: the thin per-addon layer
// (`ServerAddons` / `ClientAddons`) calls [`encode_addon_frame`] on a
// **typed** addon wire message to build the payload, and
// [`decode_addon_frame`] to recover the typed value on the far side. The
// server/client *cores* never see `&[u8]` — exactly the Regime-1 confinement
// the composite save path already applies (`factory_composition::SaveBlob`).
//
// Bytes leave addon code only at this boundary; the tag (matched
// server↔client builds, Regime 1) routes a frame back to the addon that
// produced it. A 16-byte-aligned buffer is required for the checked decode —
// a payload that travelled as a plain `Vec<u8>` (e.g. a network embedder that
// rebuilt the frame from a socket read) carries no rkyv alignment guarantee,
// so [`decode_addon_frame`] copies into an [`AlignedVec`] first (same pattern
// as `factory_composition::from_save_bytes`).

/// The 16-byte-aligned byte buffer the generic addon wire envelope carries
/// as its opaque payload. Re-exported from `rkyv` so the envelope-bearing
/// crates (`factory-server` / `factory-client` / `factory-host`) name it
/// through the addon-wire leaf rather than taking a direct `rkyv` dependency
/// just for the wire framing.
pub use rkyv::util::AlignedVec;

/// rkyv serializer strategy the wire-framing helpers drive (the
/// `rkyv::to_bytes` high-level path: 16-byte-aligned [`AlignedVec`] writer +
/// arena allocator + the `rancor` error).
type WireSerializer<'a> = HighSerializer<AlignedVec, ArenaHandle<'a>, RancorError>;
/// rkyv validator strategy backing the checked [`decode_addon_frame`] path.
type WireValidator<'a> = HighValidator<'a, RancorError>;
/// rkyv deserializer strategy backing [`decode_addon_frame`].
type WireDeserializer = HighDeserializer<RancorError>;

/// Serialize a **typed** addon wire message into the opaque payload the
/// generic envelope carries.
///
/// Infallible for well-formed messages (rkyv high-level serialization of an
/// owned, valid value does not fail); a panic here indicates a serializer
/// misconfiguration, not runtime data.
pub fn encode_addon_frame<T>(msg: &T) -> AlignedVec
where
    T: for<'a> RkyvSerialize<WireSerializer<'a>>,
{
    rkyv::to_bytes::<RancorError>(msg).expect("addon wire frame rkyv serialization is infallible")
}

/// Recover a **typed** addon wire message from an envelope payload.
///
/// Copies `bytes` into a 16-byte-aligned buffer before the checked decode so
/// a payload with no inherent rkyv alignment (e.g. one rebuilt from a network
/// read) is handled correctly. Returns the rkyv validation/deserialization
/// error on malformed input rather than panicking — a networked embedder can
/// surface a corrupt frame instead of aborting.
pub fn decode_addon_frame<T>(bytes: &[u8]) -> Result<T, RancorError>
where
    T: Archive,
    T::Archived: for<'a> CheckBytes<WireValidator<'a>> + RkyvDeserialize<T, WireDeserializer>,
{
    let mut aligned = AlignedVec::<16>::new();
    aligned.extend_from_slice(bytes);
    rkyv::from_bytes::<T, RancorError>(&aligned)
}
