//! Composite save / load / state-hash assembly over the addon set
//! (#182 P0).
//!
//! This is the **thin layer** the design (`docs/plans/addon-decouple-182.md`
//! §5/§7) confines all save-path serde to. Each [`AddonSave`] addon
//! produces a **typed** [`AddonSave::SaveState`]; this layer serializes
//! it into one tagged section, frames the composite blob with core's
//! [`SAVE_MAGIC`]/[`SAVE_VERSION`], and on load deserializes each section
//! back to the addon's typed state and calls [`AddonSave::load`] — no
//! `&[u8]` ever reaches addon code.
//!
//! The composite blob ([`SaveBlob`]) and the assembly live here — **not**
//! in `factory-core` (no core→addon edge) and **not** in `factory-spatial`
//! (the assembly is not welded to one addon). The only `factory-core`
//! touch the whole phase needs is the `SAVE_VERSION` bump, because the
//! blob layout changed.
//!
//! P0 is a **single-addon fold**: the orchestrator owns one addon
//! (`SpatialSim`), so the section vector has length one. The generic
//! multi-addon fold (and the `compose_addons!` macro that generates it)
//! arrives with later phases; the surface here already takes the addon
//! by trait so spatial is "just another addon."
//!
//! **No save compat** (plan §13 Q2): load hard-fails on any tag-set /
//! version mismatch — there is no migration path across addon sets.

use std::io::{Read, Write};

use factory_addon_types::{AddonError, AddonTag};
use factory_core::world::{SAVE_MAGIC, SAVE_VERSION, SaveError, Universe, UniverseSnapshot};
use rkyv::api::high::{HighDeserializer, HighSerializer, HighValidator};
use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Error as RancorError;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::Addon;

/// rkyv serializer strategy the composite-save thin layer drives
/// (the `rkyv::to_bytes` high-level path: 16-byte-aligned `AlignedVec`
/// writer + arena allocator + the `rancor` error).
type SaveSerializer<'a> = HighSerializer<AlignedVec, ArenaHandle<'a>, RancorError>;
/// rkyv validator strategy backing the checked `rkyv::from_bytes` path.
type SaveValidator<'a> = HighValidator<'a, RancorError>;
/// rkyv deserializer strategy backing `rkyv::from_bytes`.
type SaveDeserializer = HighDeserializer<RancorError>;

/// The composite save blob: core's snapshot plus one **typed** section
/// per addon, the section being the thin layer's rkyv serialization of
/// that addon's [`AddonSave::SaveState`].
///
/// Bytes appear **only** at the section boundary; addon code never sees
/// `&[u8]`. The section is tagged with the producing addon's
/// [`AddonTag`] so [`from_save_bytes`] can route it back. Sections are
/// independently encoded, so a section's inner bytes are re-aligned into
/// an [`AlignedVec`] before the checked decode (a deserialized `Vec<u8>`
/// carries no rkyv alignment guarantee).
#[derive(Archive, RkyvSerialize, RkyvDeserialize)]
pub struct SaveBlob {
    /// Core's serialized surface (`factory-core` owns this type).
    pub universe: UniverseSnapshot,
    /// One `(tag, serialize(addon.save()))` section per addon, in
    /// registration order (length 1 in the P0 single-addon fold).
    pub addons: Vec<(AddonTag, Vec<u8>)>,
}

/// The optional **typed** save facet of an [`Addon`].
///
/// An addon that participates in the composite save implements this with
/// its own `SaveState` type; the orchestrator (this crate) assembles the
/// sections. Serde stays in the thin layer ([`to_save_bytes`] /
/// [`from_save_bytes`]) — `save`/`load` are pure
/// state↔`SaveState` conversions on typed values.
pub trait AddonSave: Addon {
    /// The compile-time section tag (Regime 1 — see plan §5/§18). Two
    /// builds of the same source agree on this `u16`; load routes a
    /// section back to its addon by it. (P1 hoists tagging onto the
    /// object-safe `Addon` trait alongside `apply_phase`; for P0 the
    /// save facet is the only consumer, so it lives here.)
    const TAG: AddonTag;

    /// The addon's typed, archivable save state. The thin layer rkyv-
    /// serializes it into the section and back; no `&[u8]` in addon code.
    type SaveState: Archive + for<'a> RkyvSerialize<SaveSerializer<'a>>;

    /// Extract the addon's canonical save state (between-tick only — the
    /// addon's own snapshot guards apply).
    fn save(&self, core: &Universe) -> Self::SaveState;

    /// REPLACE-apply a previously-saved state onto a fresh addon.
    fn load(&mut self, core: &Universe, state: Self::SaveState) -> Result<(), AddonError>;

    /// A 64-bit hash of the addon's own canonical state. The composite
    /// [`state_hash`] folds this with the core hash; an addon's parity
    /// oracle can also read it directly (plan §12).
    fn state_hash(&self, core: &Universe) -> u64;
}

/// Assemble the composite [`SaveBlob`] for `core` plus one `addon`
/// (P0 single-addon fold).
fn build_save_blob<A: AddonSave>(core: &Universe, addon: &A) -> Result<SaveBlob, SaveError> {
    let state = addon.save(core);
    let section = rkyv::to_bytes::<RancorError>(&state)
        .map_err(|e| SaveError::Rkyv(e.to_string()))?
        .to_vec();
    Ok(SaveBlob {
        universe: core.snapshot(),
        addons: vec![(A::TAG, section)],
    })
}

/// Serialize the paired `(core, addon)` into a self-contained, versioned
/// save blob: the 8-byte [`SAVE_MAGIC`], a little-endian [`SAVE_VERSION`],
/// and the gzip-compressed rkyv-encoded [`SaveBlob`]. The caller owns the
/// bytes and chooses the transport; this does not touch the filesystem.
pub fn to_save_bytes<A: AddonSave>(core: &Universe, addon: &A) -> Result<Vec<u8>, SaveError> {
    let blob = build_save_blob(core, addon)?;
    let rkyv_bytes =
        rkyv::to_bytes::<RancorError>(&blob).map_err(|e| SaveError::Rkyv(e.to_string()))?;

    let mut out = Vec::with_capacity(SAVE_MAGIC.len() + 4 + rkyv_bytes.len() / 2);
    out.extend_from_slice(SAVE_MAGIC);
    out.extend_from_slice(&SAVE_VERSION.to_le_bytes());

    let mut encoder = flate2::write::GzEncoder::new(out, flate2::Compression::default());
    encoder.write_all(&rkyv_bytes)?;
    Ok(encoder.finish()?)
}

/// A 64-bit hash of the canonical universe + addon state, for
/// determinism tests and lockstep desync detection.
///
/// Canonical fold: hash the core snapshot bytes, then mix each addon's
/// own [`AddonSave::state_hash`] keyed by its [`AddonTag`]. Deterministic
/// and registration-order-stable (length 1 in the P0 single-addon fold).
/// *Canonical-but-slow*: allocates the serialized core buffer on every
/// call.
pub fn state_hash<A: AddonSave>(core: &Universe, addon: &A) -> u64 {
    let core_bytes = rkyv::to_bytes::<RancorError>(&core.snapshot())
        .expect("UniverseSnapshot rkyv serialization is infallible for valid worlds");

    // [core_bytes][tag_le][addon_state_hash_le], hashed once. A second
    // addon would append its own (tag, hash) pair in registration order.
    let mut buf = Vec::with_capacity(core_bytes.len() + 2 + 8);
    buf.extend_from_slice(&core_bytes);
    buf.extend_from_slice(&A::TAG.0.to_le_bytes());
    buf.extend_from_slice(&addon.state_hash(core).to_le_bytes());
    xxhash_rust::xxh3::xxh3_64(&buf)
}

/// Reconstruct the paired `(Universe, addon)` from a blob produced by
/// [`to_save_bytes`]. The caller supplies a fresh addon to load into
/// (e.g. `SpatialSim::new()`); on success `core` and `addon` are both
/// restored. The returned universe uses a single-worker thread pool —
/// reconstruct via `Universe::new_with_threads` / `_with_pool` to restore
/// parallelism.
///
/// Rejects a wrong magic / mismatched [`SAVE_VERSION`], and — per the
/// **no-compat** rule (plan §13 Q2) — a section set that is not exactly
/// the registered addon's tag (missing, foreign, or extra section).
pub fn from_save_bytes<A>(bytes: &[u8], addon: &mut A) -> Result<Universe, SaveError>
where
    A: AddonSave,
    <A::SaveState as Archive>::Archived:
        for<'a> CheckBytes<SaveValidator<'a>> + RkyvDeserialize<A::SaveState, SaveDeserializer>,
{
    let header_len = SAVE_MAGIC.len() + 4;
    if bytes.len() < header_len {
        return Err(SaveError::BadMagic);
    }
    if &bytes[..SAVE_MAGIC.len()] != SAVE_MAGIC {
        return Err(SaveError::BadMagic);
    }
    let mut version_bytes = [0u8; 4];
    version_bytes.copy_from_slice(&bytes[SAVE_MAGIC.len()..header_len]);
    let version = u32::from_le_bytes(version_bytes);
    if version != SAVE_VERSION {
        return Err(SaveError::VersionMismatch {
            found: version,
            expected: SAVE_VERSION,
        });
    }

    let mut decoder = flate2::read::GzDecoder::new(&bytes[header_len..]);
    let mut rkyv_bytes = Vec::new();
    decoder.read_to_end(&mut rkyv_bytes)?;

    let blob = rkyv::from_bytes::<SaveBlob, RancorError>(&rkyv_bytes)
        .map_err(|e| SaveError::Rkyv(e.to_string()))?;
    let universe = Universe::from_snapshot(blob.universe);

    // No save compat (plan §13 Q2): the section set must be exactly the
    // registered addon's tag. For the single-addon fold that is `[A::TAG]`
    // — a missing, foreign, or extra section hard-fails.
    if blob.addons.len() != 1 || blob.addons[0].0 != A::TAG {
        return Err(SaveError::Rkyv(format!(
            "addon save-section set mismatch: expected exactly [{:?}], found {:?}",
            A::TAG,
            blob.addons.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        )));
    }

    // A deserialized `Vec<u8>` carries no rkyv alignment guarantee;
    // copy the section into a 16-byte-aligned buffer before the checked
    // decode (the design's `AlignedVec` section requirement, §5).
    let mut aligned = AlignedVec::<16>::new();
    aligned.extend_from_slice(&blob.addons[0].1);
    let state = rkyv::from_bytes::<A::SaveState, RancorError>(&aligned)
        .map_err(|e| SaveError::Rkyv(e.to_string()))?;
    addon
        .load(&universe, state)
        .map_err(|e| SaveError::Rkyv(e.to_string()))?;

    Ok(universe)
}
