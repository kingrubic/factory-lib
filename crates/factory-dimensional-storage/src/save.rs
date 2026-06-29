//! The crate's **server-only save artifact** (GH #198 D3a): a parallel,
//! self-contained, versioned blob — committed buckets + soft caps + endpoint
//! registry + outstanding withdraw reservations.
//!
//! It is persisted *alongside* the core `SaveBlob`, **not** inside it: the
//! dimensional pool is advisory out-of-band state with no place in core's
//! `UniverseSnapshot` (design §5). The framing mirrors the core save — an
//! 8-byte magic, a little-endian [`DIMENSIONAL_SAVE_VERSION`], then the
//! gzip-compressed rkyv-encoded `DimensionalSave`.
//!
//! **Orphan reconcile on restore (§4.1 path b).** A from-disk restore *always*
//! releases every saved withdraw reservation: the pending scheduled
//! `StoragePushStacks` ops that would settle them live only in the transient
//! server queue (never in any save blob), so each saved reservation is an
//! orphan. Releasing it leaves the items in the pool — conservation holds (the
//! puller never received them). See [`DimensionalStorage::from_save_bytes`].

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};

use factory_types::{ItemType, StorageRef};
use rkyv::rancor::Error as RancorError;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::{DimensionalPool, DimensionalStorage, Endpoint};

/// Magic prefix for the dimensional-storage save artifact — distinct from
/// core's `FLIBSAVE`, so a misrouted core save (or any foreign blob) fails fast
/// with [`DimensionalSaveError::BadMagic`].
pub(crate) const DIMENSIONAL_SAVE_MAGIC: &[u8; 8] = b"FLIBDIMS";

/// Version of the dimensional-storage save format. Bump on any breaking change
/// to the serialized layout. **Independent of** core's `SAVE_VERSION`: the
/// dimensional save is a *separate* artifact (design §5), so this never forces
/// a core save bump and vice-versa. The embedder owns persisting + version-
/// matching both artifacts (out-of-band ⇒ embedder-owned versioning, see
/// `out-of-band-consumers.md`).
pub const DIMENSIONAL_SAVE_VERSION: u32 = 2;

/// The serialized dimensional-storage state. Sorted `(item, value)` vectors
/// (`BTreeMap` iteration order) keep the bytes deterministic.
#[derive(Archive, RkyvSerialize, RkyvDeserialize)]
struct DimensionalSave {
    /// Committed per-item balances.
    buckets: Vec<(ItemType, u64)>,
    /// Per-item soft caps.
    caps: Vec<(ItemType, u64)>,
    /// Outstanding withdraw reservations — saved faithfully, but released on
    /// restore (orphan reconcile; see the module docs).
    reservations: Vec<(ItemType, u64)>,
    /// The endpoint registry (`storage → {item, role}`). Persisted here even
    /// though it is never replicated ("server-only" ≠ "not persisted", §3.3).
    registry: Vec<(StorageRef, Endpoint)>,
}

impl DimensionalStorage {
    /// Serialize the server-only dimensional state into a self-contained,
    /// versioned save artifact — committed buckets + caps + endpoint registry +
    /// outstanding withdraw reservations (design §5). Persisted **alongside**
    /// the core save (a parallel artifact, not part of the core `SaveBlob`).
    /// The caller owns the bytes and chooses the transport; this does not touch
    /// the filesystem.
    pub fn to_save_bytes(&self) -> Result<Vec<u8>, DimensionalSaveError> {
        let save = DimensionalSave {
            buckets: self.pool().bucket_entries(),
            caps: self.pool().cap_entries(),
            reservations: self.pool().reservation_entries(),
            registry: self.endpoints().collect(),
        };
        let rkyv_bytes = rkyv::to_bytes::<RancorError>(&save)
            .map_err(|e| DimensionalSaveError::Rkyv(e.to_string()))?;

        let mut out = Vec::with_capacity(DIMENSIONAL_SAVE_MAGIC.len() + 4 + rkyv_bytes.len() / 2);
        out.extend_from_slice(DIMENSIONAL_SAVE_MAGIC);
        out.extend_from_slice(&DIMENSIONAL_SAVE_VERSION.to_le_bytes());

        let mut encoder = flate2::write::GzEncoder::new(out, flate2::Compression::default());
        encoder.write_all(&rkyv_bytes)?;
        Ok(encoder.finish()?)
    }

    /// Reconstruct a [`DimensionalStorage`] from a blob produced by
    /// [`to_save_bytes`](Self::to_save_bytes). Rejects a wrong magic /
    /// mismatched [`DIMENSIONAL_SAVE_VERSION`].
    ///
    /// **Orphan reconcile (§4.1 path b):** every saved withdraw reservation is
    /// released in full — a disk save never carries the pending scheduled op
    /// that would settle it, so the items stay in the pool (the puller never
    /// received them). The returned subsystem therefore has `reserved == 0` for
    /// every item, with balances + caps + registry intact. The pending-settle
    /// map starts empty (it is transient server state, never saved).
    pub fn from_save_bytes(bytes: &[u8]) -> Result<Self, DimensionalSaveError> {
        let header_len = DIMENSIONAL_SAVE_MAGIC.len() + 4;
        if bytes.len() < header_len
            || &bytes[..DIMENSIONAL_SAVE_MAGIC.len()] != DIMENSIONAL_SAVE_MAGIC
        {
            return Err(DimensionalSaveError::BadMagic);
        }
        let mut version_bytes = [0u8; 4];
        version_bytes.copy_from_slice(&bytes[DIMENSIONAL_SAVE_MAGIC.len()..header_len]);
        let version = u32::from_le_bytes(version_bytes);
        if version != DIMENSIONAL_SAVE_VERSION {
            return Err(DimensionalSaveError::VersionMismatch {
                found: version,
                expected: DIMENSIONAL_SAVE_VERSION,
            });
        }

        let mut decoder = flate2::read::GzDecoder::new(&bytes[header_len..]);
        let mut rkyv_bytes = Vec::new();
        decoder.read_to_end(&mut rkyv_bytes)?;

        let save = rkyv::from_bytes::<DimensionalSave, RancorError>(&rkyv_bytes)
            .map_err(|e| DimensionalSaveError::Rkyv(e.to_string()))?;

        let mut pool = DimensionalPool::restore(save.buckets, save.caps, save.reservations);
        // Orphan reconcile: the pending ops that would settle these reservations
        // never survive a disk save → release them all (items stay in the pool).
        pool.release_all_reservations();

        let registry: BTreeMap<StorageRef, Endpoint> = save.registry.into_iter().collect();

        Ok(Self {
            pool,
            registry,
            pending: HashMap::new(),
        })
    }
}

/// Error from [`DimensionalStorage::to_save_bytes`] /
/// [`DimensionalStorage::from_save_bytes`].
#[derive(Debug)]
pub enum DimensionalSaveError {
    /// Gzip codec error. Gzip is buffered in-memory, so an `Io` error here
    /// indicates a malformed/truncated compressed payload, **not** a filesystem
    /// failure — this API never touches the filesystem.
    Io(std::io::Error),
    /// Blob does not start with the dimensional-save magic (not a dimensional
    /// save — e.g. a misrouted core save blob).
    BadMagic,
    /// Version field does not match [`DIMENSIONAL_SAVE_VERSION`].
    VersionMismatch {
        /// The version found in the blob header.
        found: u32,
        /// The version this build expects ([`DIMENSIONAL_SAVE_VERSION`]).
        expected: u32,
    },
    /// rkyv failed to serialize or deserialize the payload.
    Rkyv(String),
}

impl std::fmt::Display for DimensionalSaveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DimensionalSaveError::Io(e) => {
                write!(f, "dimensional save gzip codec error: {e}")
            }
            DimensionalSaveError::BadMagic => write!(
                f,
                "dimensional save has bad magic (not a factory-lib dimensional save)"
            ),
            DimensionalSaveError::VersionMismatch { found, expected } => write!(
                f,
                "dimensional save version mismatch: found {found}, expected {expected}"
            ),
            DimensionalSaveError::Rkyv(msg) => write!(f, "dimensional save rkyv error: {msg}"),
        }
    }
}

impl std::error::Error for DimensionalSaveError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DimensionalSaveError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for DimensionalSaveError {
    fn from(e: std::io::Error) -> Self {
        DimensionalSaveError::Io(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EndpointRole;
    use factory_types::{SegmentId, StorageId};

    const IRON: ItemType = 1;
    const COPPER: ItemType = 2;

    fn store(seg: u16, id: u16) -> StorageRef {
        StorageRef::new(SegmentId::new(seg, 0), StorageId::new(id))
    }

    #[test]
    fn round_trip_preserves_buckets_caps_registry() {
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 500);
        ds.pool_mut().credit(COPPER, 250);
        ds.set_cap(IRON, 1000);
        ds.register_endpoint(store(0, 0), IRON, EndpointRole::Push, 4);
        ds.register_endpoint(store(1, 3), COPPER, EndpointRole::Pull, 7);

        let bytes = ds.to_save_bytes().unwrap();
        let restored = DimensionalStorage::from_save_bytes(&bytes).unwrap();

        assert_eq!(restored.balance(IRON), 500);
        assert_eq!(restored.balance(COPPER), 250);
        assert_eq!(restored.cap(IRON), Some(1000));
        assert_eq!(restored.cap(COPPER), None);
        assert_eq!(restored.endpoint_count(), 2);
        // The generation stamp round-trips with the registry.
        assert_eq!(
            restored.endpoint(store(0, 0)),
            Some(Endpoint {
                item: IRON,
                role: EndpointRole::Push,
                generation: 4,
            })
        );
        assert_eq!(
            restored.endpoint(store(1, 3)),
            Some(Endpoint {
                item: COPPER,
                role: EndpointRole::Pull,
                generation: 7,
            })
        );
    }

    #[test]
    fn restore_releases_reservations_keeping_balance() {
        // A withdraw reservation outstanding at save time is an orphan on
        // restore (the pending push never survives a disk save) → released in
        // full; the items stay in the pool (§4.1 path b).
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 100);
        assert_eq!(ds.pool_mut().reserve(IRON, 40), 40);
        assert_eq!(ds.available(IRON), 60);

        let bytes = ds.to_save_bytes().unwrap();
        let restored = DimensionalStorage::from_save_bytes(&bytes).unwrap();

        assert_eq!(restored.balance(IRON), 100, "no items left the pool");
        assert_eq!(
            restored.available(IRON),
            100,
            "the orphan reservation was released"
        );
        assert_eq!(restored.pending_count(), 0);
    }

    #[test]
    fn empty_round_trips() {
        let ds = DimensionalStorage::new();
        let bytes = ds.to_save_bytes().unwrap();
        let restored = DimensionalStorage::from_save_bytes(&bytes).unwrap();
        assert_eq!(restored.endpoint_count(), 0);
        assert_eq!(restored.balance(IRON), 0);
    }

    #[test]
    fn rejects_bad_magic() {
        let err = DimensionalStorage::from_save_bytes(b"not a real save blob").unwrap_err();
        assert!(matches!(err, DimensionalSaveError::BadMagic));
    }

    #[test]
    fn rejects_too_short() {
        let err = DimensionalStorage::from_save_bytes(b"abc").unwrap_err();
        assert!(matches!(err, DimensionalSaveError::BadMagic));
    }

    #[test]
    fn rejects_version_mismatch() {
        let mut bytes = DimensionalStorage::new().to_save_bytes().unwrap();
        // Corrupt the version field (4 LE bytes right after the 8-byte magic).
        bytes[DIMENSIONAL_SAVE_MAGIC.len()] = bytes[DIMENSIONAL_SAVE_MAGIC.len()].wrapping_add(1);
        let err = DimensionalStorage::from_save_bytes(&bytes).unwrap_err();
        assert!(matches!(
            err,
            DimensionalSaveError::VersionMismatch { expected, .. } if expected == DIMENSIONAL_SAVE_VERSION
        ));
    }

    #[test]
    fn cap_of_zero_survives_round_trip() {
        // A 0 cap is a meaningful "no deposits" state — must not be dropped.
        let mut ds = DimensionalStorage::new();
        ds.set_cap(IRON, 0);
        let bytes = ds.to_save_bytes().unwrap();
        let restored = DimensionalStorage::from_save_bytes(&bytes).unwrap();
        assert_eq!(restored.cap(IRON), Some(0));
    }
}
