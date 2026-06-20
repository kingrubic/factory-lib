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
