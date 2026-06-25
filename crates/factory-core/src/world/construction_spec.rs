//! Owned born-configuration payload for an `Add*` entity.
//!
//! [`ConstructionSpec`] captures the spec data for a `SegmentOp::Add*` so
//! a placeholder ("ghost") can be rendered and, eventually, a
//! born-configured `SegmentOp::Add*` replayed against the closed core.
//! It wraps the core entity specs, so it lives in `factory-core` — the
//! one type is shared by:
//!
//! * the client-side #176 render overlay
//!   (`factory_client::pending_constructions`), which captures the spec
//!   at submit time to draw the placeholder; and
//! * the server-authoritative construction-request subsystem
//!   (`factory-drone`, GH #189), which stores the born-configured target
//!   spec on its ghost entities.
//!
//! `rkyv` derives so the subsystem can serialize the spec into the
//! spatial snapshot / resync carriers (the construction-ghost storage).

use crate::world::mutation::{
    FactorySpec, FluidNodeIdRef, PendingEdgeSpec, RouterSpec, StationSpec, StorageSpec,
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
    Station(StationSpec),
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
            Self::Station(_) => "Station",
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
            SegmentOp::AddStation { spec } => Some(Self::Station(spec.clone())),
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
}
