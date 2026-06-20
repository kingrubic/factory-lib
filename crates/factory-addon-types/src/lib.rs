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
//! (the addon-side save/load failure); the wire-framing helpers
//! ([`encode_addon_frame`] / [`decode_addon_frame`]) arrive with P2.
//! P3 (#185) adds the connect-time [`BuildCompat`] handshake descriptor
//! and its [`BuildCompatMismatch`] diagnostic. See
//! `docs/plans/addon-decouple-182.md` §5/§8.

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

/// The connect-time **build-compatibility descriptor** (#182 P3 / #185).
///
/// A version-skewed addon set silently desyncs lockstep, so connect must
/// gate on build agreement. In Regime 1 (matched server+client builds
/// compiled from the same source — see
/// `docs/plans/addon-decouple-182.md` §8/§18) the whole build's wire
/// identity collapses to: the **core wire version** plus the
/// `(tag, wire_version)` of every compiled addon, **in registration
/// order**. Both ends carry this in their handshake
/// (`factory_protocol::{ClientHello, ServerWelcome}`) and the embedder
/// compares them at connect, refusing on mismatch.
///
/// The descriptor carries the full **vector** (not just a fingerprint)
/// so a mismatch is *diagnosable* — [`check_against`](Self::check_against)
/// reports whether the core version or the addon set differs, and which.
/// Equality is structural and **order-sensitive**: registration order is
/// part of the identity (matched builds agree by construction, so a
/// differing order is itself a build skew ⇒ refuse). A compact
/// const-folded fingerprint over the same data is a Regime-2 / P4
/// `compose_addons!` concern, deliberately not built here.
///
/// `core_version` is the embedder-supplied core wire token
/// (`factory_protocol::PROTOCOL_VERSION`, stamped by
/// `factory_protocol::local_build_compat`); `addons` pairs each addon's
/// [`AddonTag`] with its wire version (at N=1 the single
/// `factory_spatial_protocol::SPATIAL_BUILD_COMPAT_ENTRY`).
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct BuildCompat {
    /// The core wire-protocol version (`factory_protocol::PROTOCOL_VERSION`).
    pub core_version: u32,
    /// `(tag, wire_version)` for the compiled addon set, in registration
    /// order. Empty for a no-addon build.
    pub addons: Vec<(AddonTag, u32)>,
}

impl BuildCompat {
    /// Construct a descriptor directly. Most embedders use
    /// `factory_protocol::local_build_compat` instead, which binds
    /// `core_version` to `PROTOCOL_VERSION` so the core token can't be
    /// mis-supplied.
    pub fn new(core_version: u32, addons: Vec<(AddonTag, u32)>) -> Self {
        Self {
            core_version,
            addons,
        }
    }

    /// Compare this (local) descriptor against a `remote` peer's,
    /// returning `Ok(())` when the builds are compatible and a
    /// [`BuildCompatMismatch`] (with both sides, for diagnostics) when
    /// they are not.
    ///
    /// This is a **pure comparison**, not a negotiation: Regime 1 requires
    /// identical sets, so the first difference (core version, then addon
    /// set) is fatal. The embedder calls this at connect and refuses on
    /// `Err` — the library performs no transport or refuse action itself.
    pub fn check_against(&self, remote: &BuildCompat) -> Result<(), BuildCompatMismatch> {
        if self.core_version != remote.core_version {
            return Err(BuildCompatMismatch::CoreVersion {
                local: self.core_version,
                remote: remote.core_version,
            });
        }
        if self.addons != remote.addons {
            return Err(BuildCompatMismatch::AddonSet {
                local: self.addons.clone(),
                remote: remote.addons.clone(),
            });
        }
        Ok(())
    }
}

/// Why two [`BuildCompat`] descriptors are incompatible — the diagnosable
/// outcome of [`BuildCompat::check_against`]. Local diagnostic only; never
/// serialized onto the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildCompatMismatch {
    /// The core wire-protocol versions differ.
    CoreVersion { local: u32, remote: u32 },
    /// The addon `(tag, wire_version)` sets differ — an addon present on
    /// only one side, a version skew, or a different registration order.
    AddonSet {
        local: Vec<(AddonTag, u32)>,
        remote: Vec<(AddonTag, u32)>,
    },
}

impl fmt::Display for BuildCompatMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BuildCompatMismatch::CoreVersion { local, remote } => write!(
                f,
                "core wire-protocol version mismatch: local {local}, remote {remote}"
            ),
            BuildCompatMismatch::AddonSet { local, remote } => write!(
                f,
                "addon build-compat set mismatch: local {local:?}, remote {remote:?}"
            ),
        }
    }
}

impl std::error::Error for BuildCompatMismatch {}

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

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> BuildCompat {
        BuildCompat::new(37, vec![(AddonTag(0), 19)])
    }

    #[test]
    fn build_compat_rkyv_roundtrip() {
        let bc = sample();
        let bytes = encode_addon_frame(&bc);
        let back: BuildCompat = decode_addon_frame(&bytes).expect("valid frame");
        assert_eq!(bc, back);
    }

    #[test]
    fn matched_builds_are_compatible() {
        assert_eq!(sample().check_against(&sample()), Ok(()));
    }

    #[test]
    fn core_version_skew_refuses() {
        let local = sample();
        let remote = BuildCompat::new(36, vec![(AddonTag(0), 19)]);
        assert_eq!(
            local.check_against(&remote),
            Err(BuildCompatMismatch::CoreVersion {
                local: 37,
                remote: 36,
            })
        );
        // Core version is checked first, so it masks a simultaneous addon skew.
        let remote2 = BuildCompat::new(36, vec![(AddonTag(0), 20)]);
        assert!(matches!(
            local.check_against(&remote2),
            Err(BuildCompatMismatch::CoreVersion { .. })
        ));
    }

    #[test]
    fn addon_version_skew_refuses() {
        let local = sample();
        let remote = BuildCompat::new(37, vec![(AddonTag(0), 20)]);
        assert_eq!(
            local.check_against(&remote),
            Err(BuildCompatMismatch::AddonSet {
                local: vec![(AddonTag(0), 19)],
                remote: vec![(AddonTag(0), 20)],
            })
        );
    }

    #[test]
    fn missing_addon_refuses() {
        let local = sample();
        let remote = BuildCompat::new(37, vec![]);
        assert!(matches!(
            local.check_against(&remote),
            Err(BuildCompatMismatch::AddonSet { .. })
        ));
    }

    #[test]
    fn registration_order_is_part_of_identity() {
        let local = BuildCompat::new(37, vec![(AddonTag(0), 19), (AddonTag(1), 3)]);
        let remote = BuildCompat::new(37, vec![(AddonTag(1), 3), (AddonTag(0), 19)]);
        assert!(matches!(
            local.check_against(&remote),
            Err(BuildCompatMismatch::AddonSet { .. })
        ));
    }
}
