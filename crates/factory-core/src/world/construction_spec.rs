//! Owned born-configuration payload for an `Add*` entity.
//!
//! [`ConstructionSpec`] captures the spec data for a `SegmentOp::Add*` so
//! a placeholder ("ghost") can be rendered and, eventually, a
//! born-configured `SegmentOp::Add*` replayed against the closed core.
//! It wraps the core entity specs, so it lives in `factory-core` — the
//! one type is shared by:
//!
//! * the client-side render overlay
//!   (`factory_client::pending_constructions`), which captures the spec
//!   at submit time to draw the placeholder; and
//! * the server-authoritative construction-request subsystem
//!   (the consumer (driver) crate), which stores the born-configured target
//!   spec on its ghost entities.
//!
//! `rkyv` derives so the subsystem can serialize the spec into the
//! spatial snapshot / resync carriers (the construction-ghost storage).

use crate::world::mutation::{
    FactorySpec, FluidNodeIdRef, PendingEdgeSpec, RouterSpec, SlotBankSpec, StorageSpec,
};
use crate::world::wire_ops::SegmentOp;
use factory_types::{FluidRate, FluidVolume};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Owned spec data for an `Add*` op. Captured at submit time (client
/// overlay) or held as a ghost's born-configured target (construction
/// subsystem) so callers do not maintain a parallel "what was submitted"
/// cache.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum ConstructionSpec {
    Factory(FactorySpec),
    Storage(StorageSpec),
    Router(RouterSpec),
    SlotBank(SlotBankSpec),
    Belt(PendingEdgeSpec),
    Tank {
        node: FluidNodeIdRef,
        capacity: FluidVolume,
    },
    FluidNode,
    PassiveFluidSource {
        rate: FluidRate,
    },
}

impl ConstructionSpec {
    /// Static name of the variant — used by tracing without pulling
    /// the full payload into the log line. Match-on-spec is the
    /// preferred way to dispatch on kind in production code; this is
    /// for diagnostics.
    pub fn variant_name(&self) -> &'static str {
        match self {
            Self::Factory(_) => "Factory",
            Self::Storage(_) => "Storage",
            Self::Router(_) => "Router",
            Self::SlotBank(_) => "SlotBank",
            Self::Belt(_) => "Belt",
            Self::Tank { .. } => "Tank",
            Self::FluidNode => "FluidNode",
            Self::PassiveFluidSource { .. } => "PassiveFluidSource",
        }
    }

    /// Build a spec from a wire op. Returns `None` for non-`Add*`
    /// variants — callers filter the batch by matching on the result.
    pub fn from_op(op: &SegmentOp) -> Option<Self> {
        match op {
            SegmentOp::AddFactory { spec } => Some(Self::Factory(spec.clone())),
            SegmentOp::AddStorage { spec } => Some(Self::Storage(spec.clone())),
            SegmentOp::AddRouter { spec } => Some(Self::Router(spec.clone())),
            SegmentOp::AddSlotBank { spec } => Some(Self::SlotBank(spec.clone())),
            SegmentOp::AddEdge { spec } => Some(Self::Belt(spec.clone())),
            SegmentOp::AddFluidNode => Some(Self::FluidNode),
            SegmentOp::AddTank { node, capacity } => Some(Self::Tank {
                node: *node,
                capacity: *capacity,
            }),
            SegmentOp::AddPassiveFluidSource { rate } => {
                Some(Self::PassiveFluidSource { rate: *rate })
            }
            _ => None,
        }
    }

    /// Rebuild the born-configured `SegmentOp::Add*` this spec captures —
    /// the inverse of [`Self::from_op`]. The construction-request
    /// subsystem (the consumer (driver) crate) holds the spec on a ghost and
    /// replays this op through the normal server mutation pipeline when the
    /// build completes.
    pub fn to_add_op(&self) -> SegmentOp {
        match self {
            Self::Factory(spec) => SegmentOp::AddFactory { spec: spec.clone() },
            Self::Storage(spec) => SegmentOp::AddStorage { spec: spec.clone() },
            Self::Router(spec) => SegmentOp::AddRouter { spec: spec.clone() },
            Self::SlotBank(spec) => SegmentOp::AddSlotBank { spec: spec.clone() },
            Self::Belt(spec) => SegmentOp::AddEdge { spec: spec.clone() },
            Self::Tank { node, capacity } => SegmentOp::AddTank {
                node: *node,
                capacity: *capacity,
            },
            Self::FluidNode => SegmentOp::AddFluidNode,
            Self::PassiveFluidSource { rate } => SegmentOp::AddPassiveFluidSource { rate: *rate },
        }
    }
}

/// Equality via rkyv-serialized bytes.
///
/// `ConstructionSpec` wraps the core entity specs (`FactorySpec` /
/// `StorageSpec` / … and their nested types like `PendingEdgeSpec` /
/// `BeltEndpointRef`), none of which implement `PartialEq`. Comparing the
/// canonical rkyv encoding keeps the spec storable in a `#[derive(PartialEq)]`
/// SoA (`factory_drone`'s `GhostArrays`, and through it
/// `SegmentSpatialState`'s round-trip equality) **without** a cross-crate
/// `PartialEq` cascade onto those core specs. Equality is never on a hot
/// path (snapshot round-trip / test assertions only); the per-call
/// serialization cost is acceptable there.
impl PartialEq for ConstructionSpec {
    fn eq(&self, other: &Self) -> bool {
        fn bytes(s: &ConstructionSpec) -> rkyv::util::AlignedVec {
            rkyv::to_bytes::<rkyv::rancor::Error>(s)
                .expect("ConstructionSpec rkyv serialization is infallible")
        }
        *bytes(self) == *bytes(other)
    }
}
