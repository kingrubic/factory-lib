//! Fluid network APIs for the Universe orchestrator.
//!
//! Fluid network CRUD, attach/detach fluid buffers to networks,
//! passive sources, tank capacity, satisfaction queries, and
//! the deterministic fluid flow phase.
//!
//! Fluid networks and their node graph live on segments. Each segment owns
//! its own `FluidNodeGraph`; network IDs are minted through `FluidNetAlloc`
//! (backed by `DenseMap::allocate`) so freed slots are reused.

use crate::fluid::{
    FluidAttachResult, FluidConnectionMutationResult, FluidDetachResult,
    FluidDisconnectionMutationResult, FluidFlushResult, FluidNetwork, FluidNetworkError,
    FluidNetworkStats, FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
use crate::utils::soa_lifecycle::TombstonedArrays;
#[cfg(test)]
use factory_types::FluidType;
use factory_types::{
    DenseId, EntityKind, FactoryFluidPort, FactoryId, FactoryRef, FluidConsumerId,
    FluidConsumerRef, FluidEntityId, FluidNetworkId, FluidNetworkRef, FluidNodeId, FluidNodeRef,
    FluidProducerId, FluidProducerRef, FluidRate, FluidTankId, FluidTankRef, FluidVolume,
    PassiveFluidSourceId, PassiveFluidSourceRef, SegmentId,
};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use super::Universe;
use super::mutation::{
    PendingFluidNodeId, PendingFluidTankId, PendingPassiveFluidSourceId, SegmentMutationBatch,
};
use super::orchestrator::InsertError;
use super::ref_validation::StaleRefError;
use super::segment::Segment;

/// Narrows a caller-supplied `usize` port index to the `u8` the wire + graph
/// types use (`FluidEntityId::Factory{Input,Output}(_, u8)`,
/// `SegmentMutation::{connect,disconnect}_fluid_{input,output}`'s `port: u8`).
/// Rejects out-of-range values with `PortIndexOutOfRange` so silent truncation
/// (`300 as u8 == 44`) cannot mutate a different port than the caller asked
/// for.
fn validate_fluid_port_index(port_index: usize) -> Result<u8, FluidNodeError> {
    u8::try_from(port_index).map_err(|_| FluidNodeError::PortIndexOutOfRange)
}

/// Debug tripwire (#222 D8) for the direct imperative fluid mutators that lock a
/// segment and mutate fluid state in place instead of routing through
/// `SegmentMutationBatch` + `commit_segment_batch`.
///
/// The sanctioned batch/wire path fires the coarse decompile hook
/// (`SegmentMutationBatch::commit_inner`) before applying any non-exempt op, so
/// a fluid mutation there decompiles a compiled segment first. These direct
/// mutators skip that hook. A direct call on a *compiled* segment would silently
/// falsify the frozen compiled eligibility snapshot (network rates, pool
/// capacity, node graph, or buffer attachment — the inputs the now-fluid-aware
/// validator reads) and can trip the restore-eligibility assert on a later save.
/// They are the legacy/test lane per repo policy; decompile first, or route the
/// mutation through a batch. Compiled segments never reach this in production —
/// the wire/batch API is the only sanctioned fluid mutation path — so this is a
/// `debug_assert!` rather than a runtime decompile.
#[inline]
fn debug_assert_fluid_direct_not_compiled(segment: &Segment, op: &str) {
    debug_assert!(
        !segment.is_compiled(),
        "{op}: direct fluid mutation on a compiled segment bypasses the \
         commit_inner decompile hook and would falsify compiled eligibility; \
         decompile first or route through SegmentMutationBatch"
    );
}

/// Unwraps a single-op commit's `CommitFailures` to the inner
/// `FluidNodeError`. Library fluid shims each queue a single op of a
/// known error family, so the batch must have exactly one `Direct`
/// failure carrying a `MutationError::FluidNodeOperationFailed`. Any
/// other shape is a pipeline-regression indicator and panics with the
/// offending op's name.
fn expect_fluid_node_error(e: super::mutation::CommitFailures, op: &'static str) -> FluidNodeError {
    let (_, failure) = e
        .first_direct()
        .unwrap_or_else(|| panic!("expected a Direct failure from {op}, got {e:?}"));
    match &failure.error {
        super::mutation::MutationError::FluidNodeOperationFailed { source } => source.clone(),
        // Entity-cap failures (#211) ride the wire/batch path as the top-level
        // `EntityCapExceeded`, not wrapped in `FluidNodeOperationFailed`; the
        // direct fluid APIs that funnel through `commit_inner` re-surface it as
        // the fluid-local cap error so their `Result<_, FluidNodeError>` callers
        // see a structured cap failure.
        super::mutation::MutationError::EntityCapExceeded { kind } => {
            FluidNodeError::EntityCapExceeded { kind: *kind }
        }
        other => panic!("unexpected mutation error from {op}: {other:?}"),
    }
}

/// Sibling of [`expect_fluid_node_error`] for shims that wrap the
/// `PassiveFluidSourceError`-family apply helpers.
fn expect_passive_fluid_source_error(
    e: super::mutation::CommitFailures,
    op: &'static str,
) -> PassiveFluidSourceError {
    let (_, failure) = e
        .first_direct()
        .unwrap_or_else(|| panic!("expected a Direct failure from {op}, got {e:?}"));
    match &failure.error {
        super::mutation::MutationError::PassiveFluidSourceOperationFailed { source } => {
            source.clone()
        }
        other => panic!("unexpected mutation error from {op}: {other:?}"),
    }
}

/// After a topology mutation (merge / split) on a fluid network, recompute
/// satisfaction and wake fluid-blocked consumers on that network — but only
/// if the network actually has fluid available, so we don't burn a tick's
/// worth of wakes on empty networks.
fn flush_and_wake(segment: &mut Segment, network_id: FluidNetworkId) {
    let has_fluid = if let Some(network) = segment.fluid_network_mut(network_id) {
        network.flush_satisfaction();
        network.total_production() > 0 || network.pool_level() > 0
    } else {
        return;
    };
    if has_fluid {
        segment.targeted_fluid_wake(network_id);
    }
}

/// Move a single `FluidEntityId`'s buffer membership from `from_net` to
/// `to_net`. Resolves the consumer/producer id for the entity, removes it
/// from `from_net`'s list, and pushes it onto `to_net`. Tanks and passive
/// sources are tracked only in the node graph, not in per-network
/// membership lists, so they fall through the `_` arm as a no-op.
///
/// **Caller contract**: the entity MUST currently live in `from_net`'s
/// membership list. Today the only callers iterate
/// `fluid_node_graph.entities_in_network(from_net)`, which preserves this
/// invariant because detach paths (e.g., `disconnect_fluid_input_from_segment`)
/// call `fluid_node_graph.detach_entity` before any split fires — detached
/// buffers are never present in the iteration set. Callers must also have
/// already pointed the buffer's tracked network id at `to_net` via
/// `sync_fluid_entity_network`; this helper keeps the per-network
/// membership lists consistent with that sync.
///
/// If the invariant breaks, `FluidNetwork::remove_consumer` / `remove_producer`
/// debug-assert membership and the post-commit `Segment::sanity_check` run
/// would fire. Nothing in this helper validates the invariant itself — the
/// debug_assert inside the network primitive is the canonical guard.
fn move_entity_between_networks(
    segment: &mut Segment,
    entity: &FluidEntityId,
    from_net: FluidNetworkId,
    to_net: FluidNetworkId,
) {
    match *entity {
        FluidEntityId::FactoryInput(factory_id, idx) => {
            let Ok(cid) = resolve_fluid_consumer(segment, factory_id, idx as usize) else {
                return;
            };
            #[cfg(feature = "sanity-check")]
            debug_assert_eq!(
                segment.fluid_buffers().consumer_network_id(cid),
                Some(to_net),
                "move_entity_between_networks called before sync_fluid_entity_network \
                 (or on a detached buffer) — membership lists would desync",
            );
            if let Some(old) = segment.fluid_network_mut(from_net) {
                old.remove_consumer(cid);
            }
            if let Some(new) = segment.fluid_network_mut(to_net) {
                new.push_consumer(cid);
            }
        }
        FluidEntityId::FactoryOutput(factory_id, idx) => {
            let Ok(pid) = resolve_fluid_producer(segment, factory_id, idx as usize) else {
                return;
            };
            #[cfg(feature = "sanity-check")]
            debug_assert_eq!(
                segment.fluid_buffers().producer_network_id(pid),
                Some(to_net),
                "move_entity_between_networks called before sync_fluid_entity_network \
                 (or on a detached buffer) — membership lists would desync",
            );
            if let Some(old) = segment.fluid_network_mut(from_net) {
                old.remove_producer(pid);
            }
            if let Some(new) = segment.fluid_network_mut(to_net) {
                new.push_producer(pid);
            }
        }
        _ => {}
    }
}

/// Maps a `FluidNetworkError` to the corresponding `FluidNodeError` variant,
/// preserving the specific error kind rather than discarding it.
fn map_network_error(e: FluidNetworkError) -> FluidNodeError {
    match e {
        FluidNetworkError::FluidTypeMismatch {
            buffer_type,
            network_type,
        } => FluidNodeError::FluidTypeMismatch {
            type_a: buffer_type,
            type_b: network_type,
        },
        FluidNetworkError::SegmentNotFound => FluidNodeError::SegmentNotFound,
        FluidNetworkError::FactoryNotFound => FluidNodeError::FactoryNotFound,
        FluidNetworkError::PortIndexOutOfRange => FluidNodeError::PortIndexOutOfRange,
        FluidNetworkError::NetworkNotFound(id) => FluidNodeError::NetworkNotFound(id),
        FluidNetworkError::SegmentMismatch {
            factory_segment,
            network_segment,
        } => FluidNodeError::SegmentMismatch {
            segment_a: factory_segment,
            segment_b: network_segment,
        },
        FluidNetworkError::AlreadyAttached(id) => FluidNodeError::AlreadyAttached(id),
        FluidNetworkError::AlreadyDetached => FluidNodeError::AlreadyDetached,
        FluidNetworkError::NetworkInUse => FluidNodeError::NetworkInUse,
        FluidNetworkError::CrossWorld {
            segment,
            facade_world,
        } => FluidNodeError::CrossWorld {
            segment,
            facade_world,
        },
    }
}

/// Validates factory liveness and resolves a fluid consumer buffer ID for the
/// given input port index.
fn resolve_fluid_consumer(
    segment: &Segment,
    factory_local: factory_types::FactoryId,
    input_index: usize,
) -> Result<FluidConsumerId, FluidNetworkError> {
    if !segment.factory_arrays().is_valid(factory_local) {
        return Err(FluidNetworkError::FactoryNotFound);
    }
    segment
        .factory_arrays()
        .fluid_consumer_ids(factory_local)
        .get(input_index)
        .copied()
        .ok_or(FluidNetworkError::PortIndexOutOfRange)
}

/// Validates factory liveness and resolves a fluid producer buffer ID for the
/// given output port index.
fn resolve_fluid_producer(
    segment: &Segment,
    factory_local: factory_types::FactoryId,
    output_index: usize,
) -> Result<FluidProducerId, FluidNetworkError> {
    if !segment.factory_arrays().is_valid(factory_local) {
        return Err(FluidNetworkError::FactoryNotFound);
    }
    segment
        .factory_arrays()
        .fluid_producer_ids(factory_local)
        .get(output_index)
        .copied()
        .ok_or(FluidNetworkError::PortIndexOutOfRange)
}

/// Extracts the `FactoryId` from a `FluidEntityId`, if it represents a factory port.
fn entity_factory_id(entity: &FluidEntityId) -> Option<FactoryId> {
    match entity {
        FluidEntityId::FactoryInput(factory_id, _)
        | FluidEntityId::FactoryOutput(factory_id, _) => Some(*factory_id),
        FluidEntityId::Tank(..) | FluidEntityId::PassiveSource(..) => None,
    }
}

/// Updates a single entity's buffer network ID after a topology change.
///
/// For factory inputs/outputs: sets the buffer's network ID and syncs the
/// delivery counter to prevent historical backfill. Also updates the
/// factory config's network reference.
///
/// Tanks and passive sources have no per-entity buffer to update (they are
/// handled by pool transfer in merge/split).
fn sync_fluid_entity_network(
    segment: &mut Segment,
    entity: &FluidEntityId,
    new_network: FluidNetworkId,
    delivered: &[u64],
) {
    match *entity {
        FluidEntityId::FactoryInput(factory_id, idx) => {
            let Ok(cid) = resolve_fluid_consumer(segment, factory_id, idx as usize) else {
                return;
            };
            segment
                .fluid_buffers_mut()
                .set_consumer_network_id(cid, Some(new_network));
            segment
                .fluid_buffers_mut()
                .sync_consumer_delivery(cid, delivered);
        }
        FluidEntityId::FactoryOutput(factory_id, idx) => {
            let Ok(pid) = resolve_fluid_producer(segment, factory_id, idx as usize) else {
                return;
            };
            segment
                .fluid_buffers_mut()
                .set_producer_network_id(pid, Some(new_network));
        }
        FluidEntityId::Tank(..) | FluidEntityId::PassiveSource(..) => {
            // No per-entity buffer to update
        }
    }
}

/// Transfers online production/consumption rates for a single entity
/// from `old_network` to `new_network`.
///
/// Only factory entities have online rates. The factory must be mid-cycle
/// (online) for there to be any rate to transfer.
fn transfer_fluid_entity_online_rate(
    segment: &mut Segment,
    entity: &FluidEntityId,
    old_network: FluidNetworkId,
    new_network: FluidNetworkId,
) {
    match *entity {
        FluidEntityId::FactoryInput(factory_id, idx) => {
            if !segment.factory_arrays().is_online(factory_id) {
                return;
            }
            let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory_id, idx as usize)
            else {
                return;
            };
            if rate > 0 {
                if let Some(old_net) = segment.fluid_network_mut(old_network) {
                    old_net.report_consumption_offline(rate);
                }
                if let Some(new_net) = segment.fluid_network_mut(new_network) {
                    new_net.report_consumption_online(rate);
                }
            }
        }
        FluidEntityId::FactoryOutput(factory_id, idx) => {
            if !segment.factory_arrays().is_online(factory_id) {
                return;
            }
            let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory_id, idx as usize)
            else {
                return;
            };
            if rate > 0 {
                if let Some(old_net) = segment.fluid_network_mut(old_network) {
                    old_net.report_production_offline(rate);
                }
                if let Some(new_net) = segment.fluid_network_mut(new_network) {
                    new_net.report_production_online(rate);
                }
            }
        }
        FluidEntityId::Tank(..) | FluidEntityId::PassiveSource(..) => {
            // No online rates for non-factory entities
        }
    }
}

/// Transfers all online production/consumption rates from an absorbed
/// network to the surviving network during a merge.
///
/// Since all entities on the absorbed network move to the surviving network,
/// we can transfer the entire counters at once instead of per-entity.
fn transfer_fluid_online_rates_merge(
    segment: &mut Segment,
    absorbed: FluidNetworkId,
    keep: FluidNetworkId,
) {
    // Read absorbed network's raw counters, then apply to keep
    let (cons, prod) = {
        let Some(absorbed_net) = segment.fluid_network(absorbed) else {
            return;
        };
        (
            absorbed_net.online_consumption_raw(),
            absorbed_net.online_production_raw(),
        )
    };

    if let Some(keep_net) = segment.fluid_network_mut(keep) {
        if cons > 0 {
            keep_net.report_consumption_online(cons);
        }
        if prod > 0 {
            keep_net.report_production_online(prod);
        }
    }
}

/// Returns the total implicit pool capacity contributed by producer buffers
/// attached to the given fluid nodes.
///
/// Producer buffers contribute their `volume_per_cycle` as implicit capacity
/// (added during `attach_fluid_output_to_network`). This must be included
/// when computing capacity for network splits.
fn total_producer_vpc_on_nodes(segment: &Segment, nodes: &HashSet<FluidNodeId>) -> FluidVolume {
    let mut total: FluidVolume = 0;
    for &node in nodes {
        for entity in segment.fluid_node_graph.entities_on_node(node) {
            if let FluidEntityId::FactoryOutput(factory_id, idx) = entity {
                let Ok(pid) = resolve_fluid_producer(segment, factory_id, idx as usize) else {
                    continue;
                };
                total += segment.fluid_buffers().producer_volume_per_cycle(pid) as FluidVolume;
            }
        }
    }
    total
}

/// Merges two fluid networks on a segment, absorbing the second into the first.
///
/// Transfers pool level, capacity, production/consumption rates.
fn merge_fluid_networks(segment: &mut Segment, keep: FluidNetworkId, absorb: FluidNetworkId) {
    // Remove the absorbed network from the segment
    let Some(absorb_net) = segment.remove_fluid_network(absorb) else {
        return;
    };

    let Some(keep_net) = segment.fluid_network_mut(keep) else {
        return;
    };

    // Conservation check: record pre-merge totals
    let pre_level = keep_net.pool_level() + absorb_net.pool_level();
    let pre_capacity = keep_net.pool_capacity() + absorb_net.pool_capacity();

    // Transfer pool capacity FIRST (so fluid addition isn't clamped)
    keep_net.add_tank_capacity(absorb_net.pool_capacity());

    // Transfer pool level
    keep_net.add_fluid(absorb_net.pool_level());

    // Transfer passive production
    keep_net.add_passive_source(absorb_net.passive_production());
    // Note: Online production/consumption counters are transferred by
    // transfer_fluid_online_rates_merge() before this method is called.

    // Set fluid type if keep is typeless but absorb has a type
    if keep_net.fluid_type().is_none()
        && let Some(absorb_type) = absorb_net.fluid_type()
    {
        keep_net.set_fluid_type(absorb_type);
    }

    // Conservation assertion
    debug_assert_eq!(
        keep_net.pool_level(),
        pre_level,
        "pool level must be conserved across merge"
    );
    debug_assert_eq!(
        keep_net.pool_capacity(),
        pre_capacity,
        "pool capacity must be conserved across merge"
    );
}

/// Splits a fluid network after a 2-way disconnection.
///
/// `network_a` keeps its identity (the same FluidNetwork object).
/// `network_b` is freshly created (empty). Distributes pool contents
/// proportionally based on tank capacity. Uses integer arithmetic for
/// determinism.
fn split_fluid_network(
    segment: &mut Segment,
    network_a: FluidNetworkId,
    network_b: FluidNetworkId,
) {
    // Get nodes on each side
    let nodes_a: HashSet<FluidNodeId> = segment
        .fluid_node_graph
        .nodes_in_network(network_a)
        .into_iter()
        .collect();
    let nodes_b: HashSet<FluidNodeId> = segment
        .fluid_node_graph
        .nodes_in_network(network_b)
        .into_iter()
        .collect();

    // Calculate passive source rates and producer VPC on each side
    let source_rate_a = segment.fluid_sources().total_rate_on_nodes(&nodes_a);
    let source_rate_b = segment.fluid_sources().total_rate_on_nodes(&nodes_b);
    let producer_vpc_a = total_producer_vpc_on_nodes(segment, &nodes_a);
    let producer_vpc_b = total_producer_vpc_on_nodes(segment, &nodes_b);

    // Calculate total capacity on each side (tanks + passive source + producer VPC)
    let tank_capacity_a =
        segment.fluid_tanks().total_capacity_on_nodes(&nodes_a) + source_rate_a + producer_vpc_a;
    let tank_capacity_b =
        segment.fluid_tanks().total_capacity_on_nodes(&nodes_b) + source_rate_b + producer_vpc_b;
    let total_tank_capacity = tank_capacity_a as u64 + tank_capacity_b as u64;

    // Get original network state
    let (pre_level, fluid_type) = {
        let Some(net_a) = segment.fluid_network(network_a) else {
            return;
        };
        (net_a.pool_level() as u64, net_a.fluid_type())
    };
    #[cfg(debug_assertions)]
    let pre_capacity = {
        let net_a = segment.fluid_network(network_a).unwrap();
        net_a.pool_capacity()
    };

    // Calculate how much goes to network B using integer arithmetic.
    // B gets floor(level * cap_b / total_cap), A gets the remainder.
    let level_b = (pre_level * tank_capacity_b as u64)
        .checked_div(total_tank_capacity)
        .unwrap_or(pre_level / 2);
    let level_a = pre_level - level_b;

    // Update network A (keep what's left)
    if let Some(net_a) = segment.fluid_network_mut(network_a) {
        net_a.remove_tank_capacity(tank_capacity_b);
        net_a.remove_passive_source(source_rate_b);
        net_a.set_pool_level(level_a as FluidVolume);
    }

    // Update network B (set up from scratch)
    if let Some(net_b) = segment.fluid_network_mut(network_b) {
        net_b.add_tank_capacity(tank_capacity_b);
        net_b.add_passive_source(source_rate_b);
        net_b.set_pool_level(level_b as FluidVolume);
        if let Some(ft) = fluid_type {
            net_b.set_fluid_type(ft);
        }
    }

    // Conservation assertions
    #[cfg(debug_assertions)]
    {
        let net_a = segment.fluid_network(network_a).unwrap();
        let net_b = segment.fluid_network(network_b).unwrap();
        debug_assert_eq!(
            net_a.pool_capacity() + net_b.pool_capacity(),
            pre_capacity,
            "pool capacity must be conserved across split"
        );
        debug_assert_eq!(
            net_a.pool_level() as u64 + net_b.pool_level() as u64,
            pre_level,
            "pool level must be conserved across split"
        );
    }
}

/// Segment-local equivalent of `Universe::remove_fluid_node`. Shared between
/// the direct Universe API path and the queued `SegmentMutation::remove_fluid_node`
/// builder path (see [`super::mutation::apply_fluid_node_removal`]).
///
/// Takes a locked `&mut Segment` rather than `&mut Universe` so callers
/// inside a mutation apply pass — which hold the segment's lock already —
/// don't have to re-enter Universe.
pub(super) fn remove_fluid_node_from_segment(
    segment: &mut Segment,
    node_id: factory_types::FluidNodeId,
) -> Result<FluidNodeRemovalResult, FluidNodeError> {
    let segment_id = segment.id();
    let mut result = segment.fluid_graph_remove_node(node_id)?;

    if result.resulting_networks.is_empty() {
        segment.remove_fluid_network(result.old_network);
    } else {
        let delivered = segment.build_fluid_delivered_array();
        for &network_id in &result.resulting_networks {
            let entities = segment.fluid_node_graph.entities_in_network(network_id);
            for entity in &entities {
                transfer_fluid_entity_online_rate(segment, entity, result.old_network, network_id);
                sync_fluid_entity_network(segment, entity, network_id, &delivered);
                if let Some(factory_id) = entity_factory_id(entity) {
                    result
                        .affected_factories
                        .push(FactoryRef::new(segment_id, factory_id));
                }
                move_entity_between_networks(segment, entity, result.old_network, network_id);
            }
        }

        split_fluid_network_n_way(segment, result.old_network, &result.resulting_networks);
        segment.remove_fluid_network(result.old_network);
    }

    // Mark every affected factory dirty so the client cache observes the
    // network membership change (split / removal). Same gap as the
    // power-topology path: the next-tick fluid sat-changed wake path only
    // iterates current network members, so a sleeping factory whose
    // network was split won't be re-marked there.
    for fr in &result.affected_factories {
        if fr.segment == segment_id {
            segment.mark_factory_dirty(fr.local);
        }
    }

    Ok(result)
}

/// Segment-local equivalent of `Universe::connect_fluid_nodes`. Shared between
/// the direct Universe API path and the queued
/// `SegmentMutation::connect_fluid_nodes` builder path (see
/// [`super::mutation::apply_fluid_node_connect`]).
///
/// Both nodes must live on the same segment — the caller enforces that and
/// maps to `FluidNodeError::SegmentMismatch` before entering here.
pub(super) fn connect_fluid_nodes_in_segment(
    segment: &mut Segment,
    a: FluidNodeId,
    b: FluidNodeId,
) -> Result<FluidConnectionMutationResult, FluidNodeError> {
    let segment_id = segment.id();

    // Get networks for both nodes first to check type compatibility
    let network_a = segment
        .fluid_node_graph
        .network_for_node(a)
        .ok_or(FluidNodeError::NodeNotFound(a))?;
    let network_b = segment
        .fluid_node_graph
        .network_for_node(b)
        .ok_or(FluidNodeError::NodeNotFound(b))?;

    // If already same network, just add the edge (no merge needed)
    if network_a != network_b {
        // Check fluid type compatibility
        let type_a = segment
            .fluid_network(network_a)
            .and_then(|n| n.fluid_type());
        let type_b = segment
            .fluid_network(network_b)
            .and_then(|n| n.fluid_type());

        if let (Some(ta), Some(tb)) = (type_a, type_b)
            && ta != tb
        {
            return Err(FluidNodeError::FluidTypeMismatch {
                type_a: ta,
                type_b: tb,
            });
        }
    }

    // Collect entities on the to-be-absorbed side BEFORE the graph merge
    // (so we know which network each entity was on). The graph merge will
    // pick one side as `keep` and absorb the other — we need to determine
    // which side gets absorbed after the merge.
    let entities_a: Vec<FluidEntityId> = segment.fluid_node_graph.entities_in_network(network_a);
    let entities_b: Vec<FluidEntityId> = segment.fluid_node_graph.entities_in_network(network_b);

    // Perform the graph connection
    let result = segment.fluid_node_graph.connect_nodes(a, b)?;

    let mut affected_factories_set = HashSet::new();

    // If networks merged, handle the merge
    if let Some(absorbed_network) = result.absorbed_network {
        // Transfer online rates from absorbed → keep (entire network moves)
        transfer_fluid_online_rates_merge(segment, absorbed_network, result.resulting_network);

        // Determine which entities were on the absorbed side
        let absorbed_entities = if absorbed_network == network_a {
            &entities_a
        } else {
            &entities_b
        };

        // Update buffer network IDs for entities that moved
        let delivered = segment.build_fluid_delivered_array();
        for entity in absorbed_entities {
            sync_fluid_entity_network(segment, entity, result.resulting_network, &delivered);
        }

        // Collect ALL factories on the merged network (both sides).
        // Factories from the absorbed side may have been stalled at 0%, and
        // factories on the surviving side may benefit from new production/pool.
        for entity in entities_a.iter().chain(entities_b.iter()) {
            if let Some(factory_id) = entity_factory_id(entity) {
                affected_factories_set.insert(FactoryRef::new(segment_id, factory_id));
            }
        }

        // Move membership lists from absorbed → keep before merge removes the absorbed network.
        {
            let consumers = segment
                .fluid_network_mut(absorbed_network)
                .map(|n| n.take_consumers())
                .unwrap_or_default();
            let producers = segment
                .fluid_network_mut(absorbed_network)
                .map(|n| n.take_producers())
                .unwrap_or_default();
            if let Some(keep_net) = segment.fluid_network_mut(result.resulting_network) {
                for cid in consumers {
                    keep_net.push_consumer(cid);
                }
                for pid in producers {
                    keep_net.push_producer(pid);
                }
            }
        }

        // Merge the FluidNetwork objects (pool, capacity, passive sources)
        merge_fluid_networks(segment, result.resulting_network, absorbed_network);

        flush_and_wake(segment, result.resulting_network);
    }

    let affected_factories: Vec<FactoryRef> = affected_factories_set.into_iter().collect();
    // Mark every affected factory dirty so the client cache observes the
    // membership change after a connect/merge.
    for fr in &affected_factories {
        if fr.segment == segment_id {
            segment.mark_factory_dirty(fr.local);
        }
    }
    Ok(FluidConnectionMutationResult {
        connection: result,
        affected_factories,
    })
}

/// Segment-local equivalent of `Universe::disconnect_fluid_nodes`. Shared
/// between the direct Universe API path and the queued
/// `SegmentMutation::disconnect_fluid_nodes` builder path (see
/// [`super::mutation::apply_fluid_node_disconnect`]).
///
/// Both nodes must live on the same segment — the caller enforces that and
/// maps to `FluidNodeError::SegmentMismatch` before entering here.
pub(super) fn disconnect_fluid_nodes_in_segment(
    segment: &mut Segment,
    a: FluidNodeId,
    b: FluidNodeId,
) -> Result<FluidDisconnectionMutationResult, FluidNodeError> {
    let segment_id = segment.id();

    let result = segment.fluid_graph_disconnect_nodes(a, b)?;

    let mut affected_factories_set = HashSet::new();

    if result.did_split() {
        // The allocator already materialized `network_b` inside the
        // graph-disconnect call — no post-insert is required here.

        // Get entities on the split-off side (network_b)
        let entities_b = segment
            .fluid_node_graph
            .entities_in_network(result.network_b);

        // Transfer online rates and update buffer network IDs for network_b entities
        let delivered = segment.build_fluid_delivered_array();
        for entity in &entities_b {
            transfer_fluid_entity_online_rate(segment, entity, result.network_a, result.network_b);
            sync_fluid_entity_network(segment, entity, result.network_b, &delivered);
        }

        // Move membership lists: resolve consumer/producer IDs from entities_b
        // that are still attached to network_a, remove from a, add to b.
        // Some entities may already be detached (e.g., disconnect_fluid_output
        // detaches before remove_fluid_node triggers the split).
        for entity in &entities_b {
            move_entity_between_networks(segment, entity, result.network_a, result.network_b);
        }

        // Collect ALL factories on both halves — satisfaction changes on
        // both sides (network_a loses production/pool, network_b is new).
        let entities_a = segment
            .fluid_node_graph
            .entities_in_network(result.network_a);
        for entity in entities_a.iter().chain(entities_b.iter()) {
            if let Some(factory_id) = entity_factory_id(entity) {
                affected_factories_set.insert(FactoryRef::new(segment_id, factory_id));
            }
        }

        // Distribute pool capacity and level proportionally
        split_fluid_network(segment, result.network_a, result.network_b);

        // Recompute satisfaction + wake on both halves. network_a lost
        // production/pool; network_b is new. Satisfaction on network_b may
        // have increased if it retained more production than consumption.
        flush_and_wake(segment, result.network_a);
        flush_and_wake(segment, result.network_b);
    }

    let affected_factories: Vec<FactoryRef> = affected_factories_set.into_iter().collect();
    // Mark every affected factory dirty so the client cache observes the
    // membership change after a disconnect/split.
    for fr in &affected_factories {
        if fr.segment == segment_id {
            segment.mark_factory_dirty(fr.local);
        }
    }
    Ok(FluidDisconnectionMutationResult {
        disconnection: result,
        affected_factories,
    })
}

/// Segment-local equivalent of `Universe::add_tank`. Allocates a tank slot,
/// attaches the tank entity to `node`, and adds its `capacity` to the
/// enclosing network. Returns the new tank id and the generation sidecar
/// value captured at allocation time (see
/// [`super::mutation::apply_tank_add`] for the mutation-side plumbing).
///
/// Takes a locked `&mut Segment` rather than going through Universe so
/// callers inside a mutation apply pass — which hold the segment's lock
/// already — don't re-enter Universe.
pub(super) fn add_tank_to_segment(
    segment: &mut Segment,
    node: FluidNodeId,
    capacity: FluidVolume,
) -> Result<(FluidTankId, u16), FluidNodeError> {
    // Verify node exists and get its network
    let network_id = segment
        .fluid_node_graph
        .network_for_node(node)
        .ok_or(FluidNodeError::NodeNotFound(node))?;

    // Add tank to storage
    let tank_id = segment.fluid_tanks_mut().add(capacity, node);

    // Capture the per-slot generation sidecar value. This is what
    // `validate_wire_ops` checks against `FluidTankIdRef::External.generation`
    // on later wire ops; it must be surfaced via `CommitResult` →
    // `SegmentIdMappings.fluid_tanks` so clients can claim it correctly.
    let generation = segment
        .fluid_tanks()
        .generation(tank_id.idx())
        .expect("slot just allocated has a generation");

    // Register entity in node graph
    segment
        .fluid_node_graph
        .attach_entity(FluidEntityId::Tank(tank_id), node)?;

    // Add capacity to the network
    if let Some(network) = segment.fluid_network_mut(network_id) {
        network.add_tank_capacity(capacity);
    }

    Ok((tank_id, generation.raw()))
}

/// Segment-local equivalent of `Universe::remove_tank`. Removes the tank's
/// capacity contribution from its network, detaches the entity, and
/// tombstones the slot. Returns the removed capacity so the direct-path
/// shim `Universe::remove_tank` can surface it to callers (see
/// [`super::mutation::apply_tank_removal`]).
pub(super) fn remove_tank_from_segment(
    segment: &mut Segment,
    tank_id: FluidTankId,
) -> Result<FluidVolume, FluidNodeError> {
    let entity = FluidEntityId::Tank(tank_id);
    let node = segment
        .fluid_node_graph
        .node_for_entity(entity)
        .ok_or(FluidNodeError::EntityNotFound)?;
    let network_id = segment.fluid_node_graph.network_for_node(node);

    // Get tank info before removal
    let capacity = segment
        .fluid_tanks()
        .capacity(tank_id)
        .ok_or(FluidNodeError::EntityNotFound)?;

    // Detach entity from node graph
    segment.fluid_node_graph.detach_entity(entity)?;

    // Remove tank from storage. Pass `cache_tracking` so the tombstone
    // is atomically signalled to client cache pruning via
    // `CacheTracking::tank_removed`. Disjoint borrow on `Segment`
    // fields rather than going through the `fluid_tanks_mut()`
    // accessor (which would lock out `cache_tracking`).
    segment
        .fluid_tanks
        .remove(tank_id, Some(&mut segment.cache_tracking));

    // Remove capacity from the network
    if let Some(nid) = network_id
        && let Some(network) = segment.fluid_network_mut(nid)
    {
        network.remove_tank_capacity(capacity);
    }

    Ok(capacity)
}

/// Segment-local equivalent of `Universe::add_passive_fluid_source`.
/// Allocates an unattached source with the given production `rate` and
/// returns the new id plus its per-slot generation sidecar value. Attach
/// happens via a separate call.
pub(super) fn add_passive_fluid_source_to_segment(
    segment: &mut Segment,
    rate: FluidRate,
) -> (PassiveFluidSourceId, u16) {
    let source_id = segment.fluid_sources_mut().add(rate);
    let generation = segment
        .fluid_sources()
        .generation(source_id.idx())
        .expect("slot just allocated has a generation");
    (source_id, generation.raw())
}

/// Segment-local equivalent of `Universe::remove_passive_fluid_source`.
/// If the source is currently attached, detaches it first and subtracts
/// its rate + implicit capacity from the enclosing network. Returns the
/// removed rate so the direct-path shim can surface it.
pub(super) fn remove_passive_fluid_source_from_segment(
    segment: &mut Segment,
    source_id: PassiveFluidSourceId,
) -> Result<FluidRate, PassiveFluidSourceError> {
    if !segment.fluid_sources().is_valid(source_id) {
        return Err(PassiveFluidSourceError::SourceNotFound(source_id));
    }
    let rate = segment.fluid_sources().rate[source_id.idx()];
    let node_id = segment.fluid_sources().node[source_id.idx()];

    if !node_id.is_none() {
        // Detach entity from node graph.
        let _ = segment
            .fluid_node_graph
            .detach_entity(FluidEntityId::PassiveSource(source_id));

        // Remove production rate and implicit capacity from the network.
        if let Some(network_id) = segment.fluid_node_graph.network_for_node(node_id)
            && let Some(network) = segment.fluid_network_mut(network_id)
        {
            network.remove_passive_source(rate);
            network.remove_tank_capacity(rate);
        }
    }

    segment.fluid_sources_mut().remove(source_id);
    Ok(rate)
}

/// Segment-local equivalent of `Universe::attach_passive_fluid_source`.
/// Verifies the source is alive and unattached, then registers it on the
/// node and adds its rate + implicit capacity to the node's network.
pub(super) fn attach_passive_fluid_source_to_segment(
    segment: &mut Segment,
    source_id: PassiveFluidSourceId,
    node: FluidNodeId,
) -> Result<(), FluidNodeError> {
    if !segment.fluid_sources().is_valid(source_id) {
        return Err(FluidNodeError::EntityNotFound);
    }
    let idx = source_id.idx();
    if !segment.fluid_sources().node[idx].is_none() {
        return Err(FluidNodeError::EntityAlreadyAttached);
    }
    let rate = segment.fluid_sources().rate[idx];

    // Verify node exists and get its network
    let network_id = segment
        .fluid_node_graph
        .network_for_node(node)
        .ok_or(FluidNodeError::NodeNotFound(node))?;

    // Register entity in node graph
    segment
        .fluid_node_graph
        .attach_entity(FluidEntityId::PassiveSource(source_id), node)?;

    // Add production rate and implicit capacity to the network
    if let Some(network) = segment.fluid_network_mut(network_id) {
        network.add_passive_source(rate);
        network.add_tank_capacity(rate);
    }

    segment.fluid_sources_mut().node[idx] = node;
    Ok(())
}

/// Segment-local equivalent of `Universe::detach_passive_fluid_source`.
/// Verifies the source is attached, then detaches from the graph and
/// subtracts its rate + implicit capacity from the enclosing network.
/// The source slot stays alive — reattach later to reactivate it.
pub(super) fn detach_passive_fluid_source_from_segment(
    segment: &mut Segment,
    source_id: PassiveFluidSourceId,
) -> Result<(), PassiveFluidSourceError> {
    if !segment.fluid_sources().is_valid(source_id) {
        return Err(PassiveFluidSourceError::SourceNotFound(source_id));
    }
    let idx = source_id.idx();
    let node_id = segment.fluid_sources().node[idx];
    if node_id.is_none() {
        return Err(PassiveFluidSourceError::NotAttached);
    }
    let rate = segment.fluid_sources().rate[idx];

    segment.fluid_sources_mut().node[idx] = FluidNodeId::NONE;

    let _ = segment
        .fluid_node_graph
        .detach_entity(FluidEntityId::PassiveSource(source_id));

    if let Some(network_id) = segment.fluid_node_graph.network_for_node(node_id)
        && let Some(network) = segment.fluid_network_mut(network_id)
    {
        network.remove_passive_source(rate);
        network.remove_tank_capacity(rate);
    }
    Ok(())
}

/// Segment-local equivalent of `Universe::attach_fluid_input_to_network`.
/// Shared between the direct Universe API path and the queued
/// `SegmentMutation::connect_fluid_input` builder path. Assumes the caller
/// holds a mutable borrow of the segment.
pub(super) fn attach_fluid_input_to_network_in_segment(
    segment: &mut Segment,
    factory: FactoryId,
    input_index: usize,
    network_id: FluidNetworkId,
) -> Result<FluidAttachResult, FluidNetworkError> {
    if segment.fluid_network(network_id).is_none() {
        return Err(FluidNetworkError::NetworkNotFound(network_id));
    }

    let cid = resolve_fluid_consumer(segment, factory, input_index)?;

    let buffer_fluid_type = segment.fluid_buffers().consumer_fluid_type(cid);
    {
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        match network.fluid_type() {
            None => network.set_fluid_type(buffer_fluid_type),
            Some(network_type) if network_type != buffer_fluid_type => {
                return Err(FluidNetworkError::FluidTypeMismatch {
                    buffer_type: buffer_fluid_type,
                    network_type,
                });
            }
            Some(_) => {}
        }
    }

    let network_delivered = segment
        .fluid_network(network_id)
        .map(|n| n.fluid_delivered(segment.current_tick))
        .unwrap_or(0);
    if let Some(existing) =
        segment
            .fluid_buffers_mut()
            .attach_consumer(cid, network_id, network_delivered)
    {
        return Err(FluidNetworkError::AlreadyAttached(existing));
    }
    segment
        .fluid_network_mut(network_id)
        .expect("network verified above")
        .push_consumer(cid);

    if segment.factory_arrays().is_online(factory)
        && let Some(rate) = segment
            .factory_arrays()
            .fluid_consumer_rate(factory, input_index)
        && rate > 0
        && let Some(network) = segment.fluid_network_mut(network_id)
    {
        network.report_consumption_online(rate);
    }

    // Mark the factory dirty so the client cache observes the membership
    // change. Symmetric with `detach_fluid_input_from_network_in_segment` —
    // a sleeping factory transitioning `network_id = None → Some(_)` would
    // otherwise silently retain stale fluid satisfaction in the cache: the
    // next-tick fluid sat-changed wake path only iterates current network
    // members and only fires when the network's satisfaction *changed*, so
    // an attach into an already-satisfied network never reaches the cache.
    segment.mark_factory_dirty(factory);

    Ok(FluidAttachResult {
        network: network_id,
    })
}

/// Segment-local equivalent of `Universe::detach_fluid_input`.
pub(super) fn detach_fluid_input_from_network_in_segment(
    segment: &mut Segment,
    factory: FactoryId,
    input_index: usize,
) -> Result<FluidDetachResult, FluidNetworkError> {
    let cid = resolve_fluid_consumer(segment, factory, input_index)?;

    let (old_network, level) = segment
        .fluid_buffers_mut()
        .detach_consumer(cid)
        .ok_or(FluidNetworkError::AlreadyDetached)?;
    if let Some(network) = segment.fluid_network_mut(old_network) {
        network.remove_consumer(cid);
    }

    if segment.factory_arrays().is_online(factory)
        && let Some(rate) = segment
            .factory_arrays()
            .fluid_consumer_rate(factory, input_index)
        && rate > 0
        && let Some(network) = segment.fluid_network_mut(old_network)
    {
        network.report_consumption_offline(rate);
    }

    // Mark the factory dirty so client cache observes the membership change.
    // A sleeping detached consumer would otherwise retain stale fluid
    // satisfaction in the cache — the next-tick fluid sat-changed wake path
    // (`segment/batch_exec.rs`) only iterates current network members, so
    // the just-detached factory never appears there.
    segment.mark_factory_dirty(factory);

    Ok(FluidDetachResult {
        previous_network: old_network,
        retained_level: level,
    })
}

/// Segment-local equivalent of `Universe::attach_fluid_output_to_network`.
pub(super) fn attach_fluid_output_to_network_in_segment(
    segment: &mut Segment,
    factory: FactoryId,
    output_index: usize,
    network_id: FluidNetworkId,
) -> Result<FluidAttachResult, FluidNetworkError> {
    if segment.fluid_network(network_id).is_none() {
        return Err(FluidNetworkError::NetworkNotFound(network_id));
    }

    let pid = resolve_fluid_producer(segment, factory, output_index)?;

    let buffer_fluid_type = segment.fluid_buffers().producer_fluid_type(pid);
    {
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        match network.fluid_type() {
            None => network.set_fluid_type(buffer_fluid_type),
            Some(network_type) if network_type != buffer_fluid_type => {
                return Err(FluidNetworkError::FluidTypeMismatch {
                    buffer_type: buffer_fluid_type,
                    network_type,
                });
            }
            Some(_) => {}
        }
    }

    if let Some(existing) = segment.fluid_buffers_mut().attach_producer(pid, network_id) {
        return Err(FluidNetworkError::AlreadyAttached(existing));
    }
    segment
        .fluid_network_mut(network_id)
        .expect("network verified above")
        .push_producer(pid);

    let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);
    if vpc > 0
        && let Some(network) = segment.fluid_network_mut(network_id)
    {
        network.add_tank_capacity(vpc as FluidVolume);
    }

    if segment.factory_arrays().is_online(factory)
        && let Some(rate) = segment
            .factory_arrays()
            .fluid_producer_rate(factory, output_index)
        && rate > 0
        && let Some(network) = segment.fluid_network_mut(network_id)
    {
        network.report_production_online(rate);
    }

    // Mark the factory dirty so the client cache observes the membership
    // change. Symmetric with `detach_fluid_output_from_network_in_segment`
    // — sleeping producers attaching to a network would otherwise retain
    // stale state.
    segment.mark_factory_dirty(factory);

    Ok(FluidAttachResult {
        network: network_id,
    })
}

/// Segment-local equivalent of `Universe::detach_fluid_output`.
pub(super) fn detach_fluid_output_from_network_in_segment(
    segment: &mut Segment,
    factory: FactoryId,
    output_index: usize,
) -> Result<FluidDetachResult, FluidNetworkError> {
    let pid = resolve_fluid_producer(segment, factory, output_index)?;

    let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);

    let (old_network, level) = segment
        .fluid_buffers_mut()
        .detach_producer(pid)
        .ok_or(FluidNetworkError::AlreadyDetached)?;
    if let Some(network) = segment.fluid_network_mut(old_network) {
        network.remove_producer(pid);
    }

    if vpc > 0
        && let Some(network) = segment.fluid_network_mut(old_network)
    {
        network.remove_tank_capacity(vpc as FluidVolume);
    }

    if segment.factory_arrays().is_online(factory)
        && let Some(rate) = segment
            .factory_arrays()
            .fluid_producer_rate(factory, output_index)
        && rate > 0
        && let Some(network) = segment.fluid_network_mut(old_network)
    {
        network.report_production_offline(rate);
    }

    if factory.idx() < segment.fluid_production_reported.len() {
        segment.fluid_production_reported.clear_bit(factory.idx());
    }

    // Mark the factory dirty so client cache observes the membership change.
    // Same gap as detach_fluid_input — sleeping detached producers would
    // retain stale state otherwise.
    segment.mark_factory_dirty(factory);

    Ok(FluidDetachResult {
        previous_network: old_network,
        retained_level: level,
    })
}

/// Attach a factory fluid port directly to an existing fluid node's
/// network (without creating a new implicit node). Used by
/// `connect_factory_fluid_ports` to attach each port to its own existing
/// node, producing a two-node topology rather than the three-node
/// topology that [`connect_fluid_input_to_segment`] /
/// [`connect_fluid_output_to_segment`] produce when they synthesize an
/// implicit node for every attach. Rolls back the network attach if
/// registering the entity in the node graph fails.
pub(super) fn attach_port_to_node_in_segment(
    segment: &mut Segment,
    port: FactoryFluidPort,
    node: FluidNodeId,
) -> Result<(), FluidNodeError> {
    let network_id = segment
        .fluid_node_graph
        .network_for_node(node)
        .ok_or(FluidNodeError::NodeNotFound(node))?;

    match port {
        FactoryFluidPort::Input(factory, index) => {
            attach_fluid_input_to_network_in_segment(
                segment,
                factory.local,
                index as usize,
                network_id,
            )
            .map_err(map_network_error)?;
            let entity = FluidEntityId::FactoryInput(factory.local, index);
            if let Err(e) = segment.fluid_node_graph.attach_entity(entity, node) {
                let _ = detach_fluid_input_from_network_in_segment(
                    segment,
                    factory.local,
                    index as usize,
                );
                return Err(e);
            }
        }
        FactoryFluidPort::Output(factory, index) => {
            attach_fluid_output_to_network_in_segment(
                segment,
                factory.local,
                index as usize,
                network_id,
            )
            .map_err(map_network_error)?;
            let entity = FluidEntityId::FactoryOutput(factory.local, index);
            if let Err(e) = segment.fluid_node_graph.attach_entity(entity, node) {
                let _ = detach_fluid_output_from_network_in_segment(
                    segment,
                    factory.local,
                    index as usize,
                );
                return Err(e);
            }
        }
    }
    Ok(())
}

/// Detach a factory fluid port from its node, reversing
/// [`attach_port_to_node_in_segment`]. Used by `connect_factory_fluid_ports`
/// rollback.
pub(super) fn detach_port_from_node_in_segment(
    segment: &mut Segment,
    port: FactoryFluidPort,
) -> Result<(), FluidNodeError> {
    match port {
        FactoryFluidPort::Input(factory, index) => {
            let entity = FluidEntityId::FactoryInput(factory.local, index);
            if segment.fluid_node_graph.node_for_entity(entity).is_some() {
                segment.fluid_node_graph.detach_entity(entity)?;
            }
            detach_fluid_input_from_network_in_segment(segment, factory.local, index as usize)
                .map_err(map_network_error)?;
        }
        FactoryFluidPort::Output(factory, index) => {
            let entity = FluidEntityId::FactoryOutput(factory.local, index);
            if segment.fluid_node_graph.node_for_entity(entity).is_some() {
                segment.fluid_node_graph.detach_entity(entity)?;
            }
            detach_fluid_output_from_network_in_segment(segment, factory.local, index as usize)
                .map_err(map_network_error)?;
        }
    }
    Ok(())
}

/// Segment-local equivalent of `Universe::connect_fluid_input`. Creates an
/// implicit fluid node for the factory input port, attaches the factory
/// buffer to that implicit node's singleton network, registers the entity
/// in the node graph, and connects the implicit node to the user-supplied
/// junction (merging the two networks). Rolls back any partial state on
/// failure so the segment invariants hold.
pub(super) fn connect_fluid_input_to_segment(
    segment: &mut Segment,
    factory: FactoryId,
    input_index: u8,
    junction: FluidNodeId,
) -> Result<FluidConnectionMutationResult, FluidNodeError> {
    if segment
        .fluid_node_graph
        .network_for_node(junction)
        .is_none()
    {
        return Err(FluidNodeError::NodeNotFound(junction));
    }

    // Entity-cap gate (#211): the implicit node this connect mints
    // (node + singleton network). `fluid_graph_add_node` checks both caps and
    // mints nothing on failure — no partial implicit node leaks.
    let (implicit_node, implicit_network) = segment
        .fluid_graph_add_node()
        .map_err(|kind| FluidNodeError::EntityCapExceeded { kind })?;

    if let Err(e) = attach_fluid_input_to_network_in_segment(
        segment,
        factory,
        input_index as usize,
        implicit_network,
    ) {
        let _ = remove_fluid_node_from_segment(segment, implicit_node);
        return Err(map_network_error(e));
    }

    let entity = FluidEntityId::FactoryInput(factory, input_index);
    if let Err(e) = segment
        .fluid_node_graph
        .attach_entity(entity, implicit_node)
    {
        let _ = detach_fluid_input_from_network_in_segment(segment, factory, input_index as usize);
        let _ = remove_fluid_node_from_segment(segment, implicit_node);
        return Err(e);
    }

    match connect_fluid_nodes_in_segment(segment, implicit_node, junction) {
        Ok(r) => Ok(r),
        Err(e) => {
            let _ = segment.fluid_node_graph.detach_entity(entity);
            let _ =
                detach_fluid_input_from_network_in_segment(segment, factory, input_index as usize);
            let _ = remove_fluid_node_from_segment(segment, implicit_node);
            Err(e)
        }
    }
}

/// Segment-local equivalent of `Universe::disconnect_fluid_input`. Looks up
/// the implicit fluid node the factory input is attached to, detaches the
/// entity + buffer from the network, then removes the now-empty implicit
/// node (which may also split the enclosing network if the implicit node
/// was a bridge).
pub(super) fn disconnect_fluid_input_from_segment(
    segment: &mut Segment,
    factory: FactoryId,
    input_index: u8,
) -> Result<FluidNodeRemovalResult, FluidNodeError> {
    let entity = FluidEntityId::FactoryInput(factory, input_index);
    let implicit_node = segment
        .fluid_node_graph
        .node_for_entity(entity)
        .ok_or(FluidNodeError::EntityNotFound)?;

    segment.fluid_node_graph.detach_entity(entity)?;

    if let Err(e) =
        detach_fluid_input_from_network_in_segment(segment, factory, input_index as usize)
    {
        let _ = segment
            .fluid_node_graph
            .attach_entity(entity, implicit_node);
        return Err(map_network_error(e));
    }

    remove_fluid_node_from_segment(segment, implicit_node)
}

/// Segment-local equivalent of `Universe::connect_fluid_output`. Mirror of
/// `connect_fluid_input_to_segment` for producer buffers.
pub(super) fn connect_fluid_output_to_segment(
    segment: &mut Segment,
    factory: FactoryId,
    output_index: u8,
    junction: FluidNodeId,
) -> Result<FluidConnectionMutationResult, FluidNodeError> {
    if segment
        .fluid_node_graph
        .network_for_node(junction)
        .is_none()
    {
        return Err(FluidNodeError::NodeNotFound(junction));
    }

    // Entity-cap gate (#211): the implicit node this connect mints
    // (node + singleton network); mints nothing on cap failure.
    let (implicit_node, implicit_network) = segment
        .fluid_graph_add_node()
        .map_err(|kind| FluidNodeError::EntityCapExceeded { kind })?;

    if let Err(e) = attach_fluid_output_to_network_in_segment(
        segment,
        factory,
        output_index as usize,
        implicit_network,
    ) {
        let _ = remove_fluid_node_from_segment(segment, implicit_node);
        return Err(map_network_error(e));
    }

    let entity = FluidEntityId::FactoryOutput(factory, output_index);
    if let Err(e) = segment
        .fluid_node_graph
        .attach_entity(entity, implicit_node)
    {
        let _ =
            detach_fluid_output_from_network_in_segment(segment, factory, output_index as usize);
        let _ = remove_fluid_node_from_segment(segment, implicit_node);
        return Err(e);
    }

    match connect_fluid_nodes_in_segment(segment, implicit_node, junction) {
        Ok(r) => Ok(r),
        Err(e) => {
            let _ = segment.fluid_node_graph.detach_entity(entity);
            let _ = detach_fluid_output_from_network_in_segment(
                segment,
                factory,
                output_index as usize,
            );
            let _ = remove_fluid_node_from_segment(segment, implicit_node);
            Err(e)
        }
    }
}

/// Segment-local equivalent of `Universe::disconnect_fluid_output`. Mirror
/// of `disconnect_fluid_input_from_segment` for producer buffers.
pub(super) fn disconnect_fluid_output_from_segment(
    segment: &mut Segment,
    factory: FactoryId,
    output_index: u8,
) -> Result<FluidNodeRemovalResult, FluidNodeError> {
    let entity = FluidEntityId::FactoryOutput(factory, output_index);
    let implicit_node = segment
        .fluid_node_graph
        .node_for_entity(entity)
        .ok_or(FluidNodeError::EntityNotFound)?;

    segment.fluid_node_graph.detach_entity(entity)?;

    if let Err(e) =
        detach_fluid_output_from_network_in_segment(segment, factory, output_index as usize)
    {
        let _ = segment
            .fluid_node_graph
            .attach_entity(entity, implicit_node);
        return Err(map_network_error(e));
    }

    remove_fluid_node_from_segment(segment, implicit_node)
}

/// Distributes an old network's pool, capacity, passive sources, and fluid
/// type across N freshly-created (empty) networks.
///
/// Used by `remove_fluid_node` when a bridge removal produces multiple
/// connected components. All `new_networks` must already have empty
/// FluidNetwork objects inserted on the segment. The old network is NOT
/// modified here — the caller removes it afterwards.
///
/// Uses integer arithmetic only for cross-platform determinism.
fn split_fluid_network_n_way(
    segment: &mut Segment,
    old_network: FluidNetworkId,
    new_networks: &[FluidNetworkId],
) {
    if new_networks.is_empty() {
        return;
    }

    // Read old network state
    let (pre_level, _pre_capacity, fluid_type) = {
        let Some(old) = segment.fluid_network(old_network) else {
            return;
        };
        (
            old.pool_level() as u64,
            old.pool_capacity(),
            old.fluid_type(),
        )
    };

    // Collect per-component tank capacity and passive source rates
    let n = new_networks.len();
    let mut tank_caps: Vec<u64> = Vec::with_capacity(n);
    let mut source_rates: Vec<FluidRate> = Vec::with_capacity(n);
    let mut total_tank_cap: u64 = 0;

    for &net_id in new_networks {
        let nodes: HashSet<FluidNodeId> = segment
            .fluid_node_graph
            .nodes_in_network(net_id)
            .into_iter()
            .collect();
        let rate = segment.fluid_sources().total_rate_on_nodes(&nodes);
        let producer_vpc = total_producer_vpc_on_nodes(segment, &nodes);
        let cap = segment.fluid_tanks().total_capacity_on_nodes(&nodes) as u64
            + rate as u64
            + producer_vpc as u64;
        tank_caps.push(cap);
        source_rates.push(rate);
        total_tank_cap += cap;
    }

    // Distribute pool level proportionally. Last component gets the
    // remainder to guarantee conservation.
    let mut remaining_level = pre_level;
    let mut levels: Vec<u64> = Vec::with_capacity(n);

    for (i, &cap) in tank_caps.iter().enumerate() {
        if i == n - 1 {
            levels.push(remaining_level);
        } else {
            let share = (pre_level * cap)
                .checked_div(total_tank_cap)
                .unwrap_or(pre_level / n as u64);
            levels.push(share);
            remaining_level -= share;
        }
    }

    // Write to each new (empty) network
    for (i, &net_id) in new_networks.iter().enumerate() {
        let Some(net) = segment.fluid_network_mut(net_id) else {
            continue;
        };
        net.add_tank_capacity(tank_caps[i] as FluidVolume);
        net.add_passive_source(source_rates[i]);
        net.set_pool_level(levels[i] as FluidVolume);
        if let Some(ft) = fluid_type {
            net.set_fluid_type(ft);
        }
    }

    // Conservation assertion
    #[cfg(debug_assertions)]
    {
        let total_level: u64 = new_networks
            .iter()
            .filter_map(|id| segment.fluid_network(*id))
            .map(|net| net.pool_level() as u64)
            .sum();
        let total_cap: FluidVolume = new_networks
            .iter()
            .filter_map(|id| segment.fluid_network(*id))
            .map(|net| net.pool_capacity())
            .sum();
        debug_assert_eq!(
            total_level, pre_level,
            "pool level must be conserved across N-way split"
        );
        debug_assert_eq!(
            total_cap, _pre_capacity,
            "pool capacity must be conserved across N-way split"
        );
    }
}

impl Universe {
    // =========================================================================
    // Fluid Network CRUD
    // =========================================================================

    /// Adds a fluid network with an auto-generated ID on the given segment.
    ///
    /// The network is created without a fluid type. The type is set lazily
    /// when the first consumer or producer buffer is attached.
    pub fn add_fluid_network(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<FluidNetworkRef, FluidNodeError> {
        let segment_arc = self
            .segment_arc(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        // Entity-cap gate (#211): a standalone network mint that
        // bypasses `commit_inner`. Pre-check headroom so `allocate_fluid_network`
        // never mints the `NONE` sentinel.
        if !segment.fluid_networks_have_headroom(1) {
            return Err(FluidNodeError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork,
            });
        }
        let mut network = FluidNetwork::new();
        network.set_segment_id(Some(segment_id));
        let id = segment.allocate_fluid_network(network);
        Ok(FluidNetworkRef::new(segment_id, id))
    }

    /// Inserts a fluid network with a specific ID (for client sync).
    pub fn insert_fluid_network(
        &mut self,
        id: FluidNetworkId,
        network: FluidNetwork,
        segment_id: SegmentId,
    ) -> Result<(), InsertError<FluidNetworkId>> {
        // Entity-cap gate (#211): reject an id
        // at or past the cap — index `u16::MAX` is the reserved `NONE` sentinel
        // and must never be installed as a live network (mirrors
        // `insert_segment`'s sentinel check). Explicit ids arrive via client sync /
        // deserialization.
        if id.to_index() >= factory_types::SEGMENT_LOCAL_ID_CAP {
            return Err(InsertError { id });
        }
        let Some(segment_arc) = self.segment_arc(segment_id) else {
            return Err(InsertError { id });
        };
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        // Check if already exists on this segment
        if segment.fluid_network(id).is_some() {
            return Err(InsertError { id });
        }
        segment.insert_fluid_network(id, network);
        Ok(())
    }

    /// Removes a fluid network.
    ///
    /// Returns an error if the network still has nodes in the graph.
    /// Returns `false` if the network ID didn't exist.
    pub fn remove_fluid_network(
        &mut self,
        network: FluidNetworkRef,
    ) -> Result<bool, FluidNodeError> {
        let segment_id = network.segment;
        let id = network.local;
        let segment_arc = self
            .segment_arc(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Guard: ensure no nodes reference this network
        let nodes = segment.fluid_node_graph.nodes_in_network(id);
        if !nodes.is_empty() {
            return Err(FluidNodeError::NetworkHasNodes);
        }

        if segment.fluid_network(id).is_none() {
            return Ok(false);
        }
        segment.remove_fluid_network(id);
        Ok(true)
    }

    /// Validates an external `FluidNetworkRef` against the server's
    /// current per-slot generation sidecar.
    ///
    /// Returns `Ok(())` when the claimed generation matches the server's
    /// current value for the slot. Returns `StaleRefError::Mismatch` when
    /// the slot is still occupied but the generation differs, and
    /// `StaleRefError::NotFound` when the segment is missing, the slot is
    /// out of range, or the slot is currently empty (freed without
    /// reuse).
    //
    // Test-only consumer today — fluid networks don't have wire ops yet
    // (clients touch them indirectly through node/tank/source ops).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_fluid_network_ref(
        &self,
        r: FluidNetworkRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<FluidNetworkRef>> {
        use super::ref_validation::check_generation_parts;
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_generation_parts(
            segment.fluid_network_generation(r.local),
            segment.fluid_network(r.local).is_some(),
            r,
            claimed_generation,
        )
    }

    /// Validates an external `FluidNodeRef` against the target segment's
    /// current `FluidNodeGraph` generation sidecar.
    ///
    /// `FluidNodeGraph` reuses freed `FluidNodeId` slots (lowest-first) and
    /// bumps a per-slot generation on reuse, so a stale ref to a reused slot
    /// must be rejected. Returns `Ok(())` when the slot is live and the claim
    /// matches, `Mismatch` when the slot is live but the generation differs
    /// (the slot was reused), and `NotFound` when the segment is missing, the
    /// slot was never allocated, or the slot is freed without reuse.
    pub(super) fn validate_fluid_node_ref(
        &self,
        r: FluidNodeRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<FluidNodeRef>> {
        use super::ref_validation::check_generation_parts;
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_generation_parts(
            segment
                .fluid_node_graph
                .node_generation(r.local)
                .map(Into::into),
            segment.fluid_node_graph.contains_node(r.local),
            r,
            claimed_generation,
        )
    }

    /// Validates an external `FluidTankRef` against the server's current
    /// per-slot generation sidecar inside `FluidTankArrays`.
    ///
    /// See [`Self::validate_fluid_network_ref`] for the general shape and
    /// error semantics. Consumed by `validate_wire_ops` for the
    /// `RemoveTank` variant.
    pub(super) fn validate_fluid_tank_ref(
        &self,
        r: FluidTankRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<FluidTankRef>> {
        use super::ref_validation::check_tombstoned_generation;
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.fluid_tanks(), r, r.local, claimed_generation)
    }

    /// Validates an external `PassiveFluidSourceRef` against the server's
    /// current per-slot generation sidecar inside
    /// `PassiveFluidSourceArrays`.
    ///
    /// See [`Self::validate_fluid_network_ref`] for the general shape and
    /// error semantics. Consumed by `validate_wire_ops` for
    /// `RemovePassiveFluidSource`, `AttachPassiveFluidSource`, and
    /// `DetachPassiveFluidSource`.
    pub(super) fn validate_passive_fluid_source_ref(
        &self,
        r: PassiveFluidSourceRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<PassiveFluidSourceRef>> {
        use super::ref_validation::check_tombstoned_generation;
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(segment.fluid_sources(), r, r.local, claimed_generation)
    }

    /// Validates a `FluidConsumerRef` against the per-slot generation
    /// sidecar inside `FluidConsumerBufferArrays`.
    //
    // Test-only consumer today — addressed via parent factory ref.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_fluid_consumer_ref(
        &self,
        r: FluidConsumerRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<FluidConsumerRef>> {
        use super::ref_validation::check_tombstoned_generation;
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(
            &segment.fluid_buffers().consumers,
            r,
            r.local,
            claimed_generation,
        )
    }

    /// Validates a `FluidProducerRef` against the per-slot generation
    /// sidecar inside `FluidProducerBufferArrays`.
    //
    // Test-only consumer today — addressed via parent factory ref.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn validate_fluid_producer_ref(
        &self,
        r: FluidProducerRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<FluidProducerRef>> {
        use super::ref_validation::check_tombstoned_generation;
        let Some(segment_arc) = self.segment_arc(r.segment) else {
            return Err(StaleRefError::NotFound {
                r,
                claimed_generation,
            });
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        check_tombstoned_generation(
            &segment.fluid_buffers().producers,
            r,
            r.local,
            claimed_generation,
        )
    }

    /// Returns the current sidecar generation for a fluid consumer, or
    /// `None` if the segment or slot doesn't exist.
    pub fn fluid_consumer_generation(&self, r: FluidConsumerRef) -> Option<u16> {
        let segment = self
            .segment_arc(r.segment)?
            .lock()
            .expect("segment lock poisoned");
        segment
            .fluid_buffers()
            .consumers
            .generation(r.local.idx())
            .map(Into::into)
    }

    /// Returns the current sidecar generation for a fluid producer, or
    /// `None` if the segment or slot doesn't exist.
    pub fn fluid_producer_generation(&self, r: FluidProducerRef) -> Option<u16> {
        let segment = self
            .segment_arc(r.segment)?
            .lock()
            .expect("segment lock poisoned");
        segment
            .fluid_buffers()
            .producers
            .generation(r.local.idx())
            .map(Into::into)
    }

    /// Returns the current sidecar generation for a fluid network, or
    /// `None` if the segment or slot doesn't exist. Public read accessor
    /// for tests and for callers that need to stamp a wire ref.
    pub fn fluid_network_generation(&self, r: FluidNetworkRef) -> Option<u16> {
        let segment = self
            .segment_arc(r.segment)?
            .lock()
            .expect("segment lock poisoned");
        segment.fluid_network_generation(r.local)
    }

    /// Returns the number of fluid networks across all segments.
    pub fn fluid_network_count(&self) -> usize {
        self.all_segment_arcs()
            .map(|arc| {
                arc.lock()
                    .expect("segment lock poisoned")
                    .fluid_network_ids()
                    .count()
            })
            .sum()
    }

    /// Flushes a fluid network: drains the pool and resets the fluid type.
    ///
    /// Tank capacity and passive source rates are retained (infrastructure stays).
    /// Returns an error if the network has online production or consumption
    /// (all consumers/producers must be detached first).
    pub fn flush_fluid_network(
        &mut self,
        network: FluidNetworkRef,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        let segment_id = network.segment;
        let id = network.local;
        let segment_arc = self
            .segment_arc(segment_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "flush_fluid_network");
        let network = segment
            .fluid_network_mut(id)
            .ok_or(FluidNetworkError::NetworkNotFound(id))?;
        if network.is_in_use() {
            return Err(FluidNetworkError::NetworkInUse);
        }
        Ok(network.flush())
    }

    // =========================================================================
    // Fluid Node Management
    // =========================================================================

    /// Adds a fluid node with an auto-generated ID.
    ///
    /// The node is created in its own singleton network on the given segment.
    /// Returns both the node ref and the network ref.
    ///
    /// Internally delegates through `SegmentMutation::add_fluid_node` +
    /// `commit()` so the wire-op and in-process paths share identical
    /// semantics. The network ref comes from the fresh singleton network the
    /// allocator mints alongside the node.
    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        let pending = PendingFluidNodeId::from_position(0);
        let mut batch = SegmentMutationBatch::new();
        let _ = batch.add_fluid_node();
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            // #211: the `AddFluidNode` arm is fallible (node/network cap), so a
            // cap failure must surface as `FluidNodeError::EntityCapExceeded`,
            // not panic — mirrors every sibling shim (`add_tank`, `remove_node`,
            // …). `expect_fluid_node_error` maps the top-level `EntityCapExceeded`.
            .map_err(|e| expect_fluid_node_error(e, "add_fluid_node"))?;
        let node_id = commit
            .fluid_node(pending)
            .expect("add_fluid_node populates added_fluid_nodes");
        let segment_arc = self
            .segment_arc(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let network_id = segment
            .fluid_node_graph
            .network_for_node(node_id)
            .expect("freshly-added node belongs to its singleton network");
        Ok((
            FluidNodeRef::new(segment_id, node_id),
            FluidNetworkRef::new(segment_id, network_id),
        ))
    }

    /// Removes a fluid node and all its connections.
    ///
    /// Requires all entities to be detached first (returns error otherwise).
    /// May cause the network to split into multiple networks if the node was
    /// a bridge. Delegates through `SegmentMutation::remove_fluid_node` so
    /// the wire-op and in-process paths share identical semantics; the
    /// returned removal result is pulled back out of `CommitResult`.
    pub fn remove_fluid_node(
        &mut self,
        node: FluidNodeRef,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_fluid_node(node.local);
        let commit = self
            .commit_segment_batch(node.segment, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "remove_fluid_node"))?;
        // Direct-path calls pass a concrete `FluidNodeId` (never a pending
        // ref), so `apply_fluid_node_removal`'s unresolved-pending silent-skip
        // can't fire here today — an empty `removed_fluid_nodes` would mean an
        // invariant break. Surface `ShimInvariantBroken` rather than panicking
        // so a future apply-side refactor that widens the skip condition
        // doesn't turn this into a library-level panic.
        let (_, removal) = commit
            .removed_fluid_nodes
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)?;
        Ok(removal)
    }

    /// Connects two fluid nodes, potentially merging their networks.
    ///
    /// Validates fluid type compatibility: if both networks have a fluid type,
    /// they must match. If one or both are typeless, the connection is allowed.
    ///
    /// Both nodes must be on the same segment.
    ///
    /// On merge: updates factory buffer network IDs and transfers online
    /// production/consumption counters from the absorbed network to the
    /// surviving network.
    ///
    /// Delegates through `SegmentMutation::connect_fluid_nodes` so the wire-op
    /// and in-process paths share identical semantics; the returned connection
    /// result is pulled back out of `CommitResult`.
    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        if a.segment != b.segment {
            return Err(FluidNodeError::SegmentMismatch {
                segment_a: a.segment,
                segment_b: b.segment,
            });
        }
        let segment_id = a.segment;
        let mut batch = SegmentMutationBatch::new();
        batch.connect_fluid_nodes(a.local, b.local);
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "connect_fluid_nodes"))?;
        // See `remove_fluid_node` for the `ShimInvariantBroken` rationale.
        commit
            .fluid_connections
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Disconnects two fluid nodes, potentially splitting their network.
    ///
    /// If the disconnection causes the network to split, the pool level and
    /// capacity are distributed proportionally based on buffer + tank capacity
    /// on each side. Also updates factory buffer network IDs and transfers
    /// online production/consumption counters.
    ///
    /// Delegates through `SegmentMutation::disconnect_fluid_nodes` so the
    /// wire-op and in-process paths share identical semantics; the returned
    /// disconnection result is pulled back out of `CommitResult`.
    pub fn disconnect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidDisconnectionMutationResult, FluidNodeError> {
        if a.segment != b.segment {
            return Err(FluidNodeError::SegmentMismatch {
                segment_a: a.segment,
                segment_b: b.segment,
            });
        }
        let segment_id = a.segment;
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_fluid_nodes(a.local, b.local);
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "disconnect_fluid_nodes"))?;
        // See `remove_fluid_node` for the `ShimInvariantBroken` rationale.
        commit
            .fluid_disconnections
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Returns the network ref for a fluid node.
    pub fn network_for_fluid_node(&self, node: FluidNodeRef) -> Option<FluidNetworkRef> {
        let segment_arc = self.segment_arc(node.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment
            .fluid_node_graph
            .network_for_node(node.local)
            .map(|net_id| FluidNetworkRef::new(node.segment, net_id))
    }

    /// Returns all nodes in a fluid network.
    pub fn fluid_nodes_in_network(&self, network: FluidNetworkRef) -> Vec<FluidNodeId> {
        let Some(segment_arc) = self.segment_arc(network.segment) else {
            return Vec::new();
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_node_graph.nodes_in_network(network.local)
    }

    /// Returns all entities attached to a fluid node.
    pub fn entities_on_fluid_node(&self, node: FluidNodeRef) -> Vec<FluidEntityId> {
        let Some(segment_arc) = self.segment_arc(node.segment) else {
            return Vec::new();
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_node_graph.entities_on_node(node.local)
    }

    /// Returns all entities in a fluid network (across all nodes).
    pub fn entities_in_fluid_network(&self, network: FluidNetworkRef) -> Vec<FluidEntityId> {
        let Some(segment_arc) = self.segment_arc(network.segment) else {
            return Vec::new();
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_node_graph.entities_in_network(network.local)
    }

    /// Returns all fluid network refs currently in use across all segments.
    pub fn fluid_network_ids(&self) -> Vec<FluidNetworkRef> {
        let mut refs = Vec::new();
        for (seg_id, arc) in self.all_segments_with_ids() {
            let segment = arc.lock().expect("segment lock poisoned");
            refs.extend(
                segment
                    .fluid_network_ids()
                    .map(|id| FluidNetworkRef::new(seg_id, id)),
            );
        }
        refs
    }

    // =========================================================================
    // Fluid Tank Management
    // =========================================================================

    /// Adds a tank to a fluid node.
    ///
    /// The tank provides pool capacity to the node's network.
    /// Returns the tank ID.
    ///
    /// Delegates through `SegmentMutation::add_tank` so the wire-op and
    /// in-process paths share identical semantics; the returned tank id
    /// is pulled back out of `CommitResult`.
    pub fn add_tank(
        &mut self,
        node: FluidNodeRef,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        let segment_id = node.segment;
        let mut batch = SegmentMutationBatch::new();
        let _ = batch.add_tank(node.local, capacity);
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "add_tank"))?;
        // See `remove_fluid_node` for the `ShimInvariantBroken` rationale.
        commit
            .fluid_tank(PendingFluidTankId::from_position(0))
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Removes a tank from its fluid node.
    ///
    /// Returns the tank's capacity if it existed.
    ///
    /// Delegates through `SegmentMutation::remove_tank` so the wire-op
    /// and in-process paths share identical semantics; the returned
    /// capacity is pulled back out of `CommitResult`.
    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_tank(tank_id);
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "remove_tank"))?;
        // See `remove_fluid_node` for the `ShimInvariantBroken` rationale.
        commit
            .removed_tanks
            .into_iter()
            .next()
            .map(|(_, cap)| cap)
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Returns the capacity of a tank.
    pub fn tank_capacity(
        &self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Option<FluidVolume> {
        let segment_arc = self.segment_arc(segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_tanks().capacity(tank_id)
    }

    /// Returns the node a tank is attached to.
    pub fn tank_node(&self, segment_id: SegmentId, tank_id: FluidTankId) -> Option<FluidNodeId> {
        let segment_arc = self.segment_arc(segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_tanks().node(tank_id)
    }

    /// Returns total tank capacity attached to the given nodes on a segment.
    pub fn total_tank_capacity_on_nodes(
        &self,
        segment_id: SegmentId,
        nodes: &HashSet<FluidNodeId>,
    ) -> FluidVolume {
        let Some(segment_arc) = self.segment_arc(segment_id) else {
            return 0;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_tanks().total_capacity_on_nodes(nodes)
    }

    // =========================================================================
    // Fluid Passive Source Management
    // =========================================================================

    /// Creates a new passive fluid source with the given production rate on a segment.
    ///
    /// Starts unattached. Attach to a fluid node via [`Self::attach_passive_fluid_source`].
    ///
    /// Delegates through `SegmentMutation::add_passive_fluid_source` so the
    /// wire-op and in-process paths share identical semantics; the returned
    /// source id is pulled back out of `CommitResult`.
    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        let mut batch = SegmentMutationBatch::new();
        let _ = batch.add_passive_fluid_source(rate);
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "add_passive_fluid_source"))?;
        // The apply helper for AddPassiveFluidSource has no silent-skip path
        // (no refs to resolve), so this `ok_or` is unreachable today.
        commit
            .fluid_source(PendingPassiveFluidSourceId::from_position(0))
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Removes a passive fluid source. If attached, detaches from its node first.
    ///
    /// Returns the source's rate on success.
    ///
    /// Delegates through `SegmentMutation::remove_passive_fluid_source` so
    /// the wire-op and in-process paths share identical semantics; the
    /// returned rate is pulled back out of `CommitResult`.
    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_passive_fluid_source(source_id);
        let commit = self
            .commit_segment_batch(segment_id, batch)
            .ok_or(PassiveFluidSourceError::SourceNotFound(source_id))?
            .map_err(|e| expect_passive_fluid_source_error(e, "remove_passive_fluid_source"))?;
        // See `remove_fluid_node` for the `ShimInvariantBroken` rationale.
        commit
            .removed_fluid_sources
            .into_iter()
            .next()
            .map(|(_, rate)| rate)
            .ok_or(PassiveFluidSourceError::ShimInvariantBroken)
    }

    /// Attaches a passive fluid source to a fluid node.
    ///
    /// The source's production rate is immediately applied to the node's network.
    ///
    /// Delegates through `SegmentMutation::attach_passive_fluid_source` so
    /// the wire-op and in-process paths share identical semantics.
    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        let mut batch = SegmentMutationBatch::new();
        batch.attach_passive_fluid_source(source_id, node);
        self.commit_segment_batch(segment_id, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "attach_passive_fluid_source"))?;
        Ok(())
    }

    /// Detaches a passive fluid source from its fluid node.
    ///
    /// Delegates through `SegmentMutation::detach_passive_fluid_source`.
    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        let mut batch = SegmentMutationBatch::new();
        batch.detach_passive_fluid_source(source_id);
        self.commit_segment_batch(segment_id, batch)
            .ok_or(PassiveFluidSourceError::SourceNotFound(source_id))?
            .map_err(|e| expect_passive_fluid_source_error(e, "detach_passive_fluid_source"))?;
        Ok(())
    }

    /// Returns the production rate of a passive fluid source.
    pub fn passive_source_rate(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidRate> {
        let segment_arc = self.segment_arc(segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_sources().rate(source_id)
    }

    /// Returns the node a passive fluid source is attached to, or `None` if unattached.
    pub fn passive_source_node(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidNodeId> {
        let segment_arc = self.segment_arc(segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_sources().node(source_id)
    }

    /// Returns total passive production rate attached to the given nodes on a segment.
    pub fn total_passive_production_on_nodes(
        &self,
        segment_id: SegmentId,
        nodes: &HashSet<FluidNodeId>,
    ) -> FluidRate {
        let Some(segment_arc) = self.segment_arc(segment_id) else {
            return 0;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_sources().total_rate_on_nodes(nodes)
    }

    // =========================================================================
    // Fluid Factory Port Connection (Public API)
    // =========================================================================

    /// Connect a factory's fluid input port to a pipe junction.
    ///
    /// Internally creates an implicit node for the port, attaches the entity,
    /// and connects it to the target junction. The caller never manages the
    /// implicit node.
    ///
    /// Returns the resulting network and affected factories (for cache sync).
    /// Delegates through `SegmentMutation::connect_fluid_input` so the
    /// wire-op and in-process paths share identical semantics; the
    /// returned connection result is pulled back out of `CommitResult`.
    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let port = validate_fluid_port_index(input_index)?;
        let mut batch = SegmentMutationBatch::new();
        batch.connect_fluid_input(factory.local, port, junction.local);
        let commit = self
            .commit_segment_batch(factory.segment, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "connect_fluid_input"))?;
        // Direct-path calls pass concrete refs, so the apply helper's
        // unresolved-pending silent-skip can't fire here — surface the
        // invariant via `ShimInvariantBroken` rather than panicking if a
        // future apply refactor widens the skip.
        commit
            .fluid_port_connections
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Disconnect a factory's fluid input port from its pipe junction.
    ///
    /// Removes the implicit node and detaches the entity from the network.
    /// Returns the removal result with affected factories (for cache sync).
    pub fn disconnect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let port = validate_fluid_port_index(input_index)?;
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_fluid_input(factory.local, port);
        let commit = self
            .commit_segment_batch(factory.segment, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "disconnect_fluid_input"))?;
        commit
            .fluid_port_disconnections
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Connect a factory's fluid output port to a pipe junction.
    ///
    /// Internally creates an implicit node for the port, attaches the entity,
    /// and connects it to the target junction. The caller never manages the
    /// implicit node.
    ///
    /// Returns the resulting network and affected factories (for cache sync).
    pub fn connect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        let port = validate_fluid_port_index(output_index)?;
        let mut batch = SegmentMutationBatch::new();
        batch.connect_fluid_output(factory.local, port, junction.local);
        let commit = self
            .commit_segment_batch(factory.segment, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "connect_fluid_output"))?;
        commit
            .fluid_port_connections
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    /// Disconnect a factory's fluid output port from its pipe junction.
    ///
    /// Removes the implicit node and detaches the entity from the network.
    /// Returns the removal result with affected factories (for cache sync).
    pub fn disconnect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let port = validate_fluid_port_index(output_index)?;
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_fluid_output(factory.local, port);
        let commit = self
            .commit_segment_batch(factory.segment, batch)
            .ok_or(FluidNodeError::SegmentNotFound)?
            .map_err(|e| expect_fluid_node_error(e, "disconnect_fluid_output"))?;
        commit
            .fluid_port_disconnections
            .into_iter()
            .next()
            .ok_or(FluidNodeError::ShimInvariantBroken)
    }

    // =========================================================================
    // Fluid Factory-to-Factory Port Connection (Public API)
    // =========================================================================

    /// Connect two factory fluid ports directly (factory-to-factory).
    ///
    /// Creates one implicit fluid node per port and connects them, merging
    /// their networks. Either port may be an input or output. The caller
    /// never manages the implicit nodes — they are cleaned up automatically
    /// on disconnect via [`disconnect_fluid_input`](Universe::disconnect_fluid_input)
    /// / [`disconnect_fluid_output`](Universe::disconnect_fluid_output).
    ///
    /// Convenience wrapper over the segment-local fluid helpers — not a
    /// wire op. Holds a single segment lock for the whole sequence and
    /// rolls back on partial failure.
    ///
    /// Returns the resulting network and affected factories (for cache sync).
    pub fn connect_factory_fluid_ports(
        &mut self,
        port_a: FactoryFluidPort,
        port_b: FactoryFluidPort,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        if port_a.segment() != port_b.segment() {
            return Err(FluidNodeError::SegmentMismatch {
                segment_a: port_a.segment(),
                segment_b: port_b.segment(),
            });
        }

        let segment_id = port_a.segment();
        let segment_arc = self
            .segment_arc(segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "connect_factory_fluid_ports");

        // Entity-cap gate (#211): this convenience wrapper bypasses
        // `commit_inner` and mints TWO implicit nodes + TWO singleton networks
        // before merging. Pre-check the FULL mint set up front so a cap failure
        // returns cleanly with ZERO partial materialization (rather than
        // minting the first node/network and unwinding it). The two
        // `fluid_graph_add_node` calls below then can't hit the cap; their
        // `map_err` is a defensive backstop.
        if !segment.fluid_node_graph().has_capacity_for(2) {
            return Err(FluidNodeError::EntityCapExceeded {
                kind: EntityKind::FluidNode,
            });
        }
        if !segment.fluid_networks_have_headroom(2) {
            return Err(FluidNodeError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork,
            });
        }

        let (node_a, _net_a) = segment
            .fluid_graph_add_node()
            .map_err(|kind| FluidNodeError::EntityCapExceeded { kind })?;
        if let Err(e) = attach_port_to_node_in_segment(&mut segment, port_a, node_a) {
            let _ = remove_fluid_node_from_segment(&mut segment, node_a);
            return Err(e);
        }

        let (node_b, _net_b) = segment
            .fluid_graph_add_node()
            .map_err(|kind| FluidNodeError::EntityCapExceeded { kind })?;
        if let Err(e) = attach_port_to_node_in_segment(&mut segment, port_b, node_b) {
            let _ = remove_fluid_node_from_segment(&mut segment, node_b);
            let _ = detach_port_from_node_in_segment(&mut segment, port_a);
            let _ = remove_fluid_node_from_segment(&mut segment, node_a);
            return Err(e);
        }

        match connect_fluid_nodes_in_segment(&mut segment, node_a, node_b) {
            Ok(result) => Ok(result),
            Err(e) => {
                let _ = detach_port_from_node_in_segment(&mut segment, port_b);
                let _ = remove_fluid_node_from_segment(&mut segment, node_b);
                let _ = detach_port_from_node_in_segment(&mut segment, port_a);
                let _ = remove_fluid_node_from_segment(&mut segment, node_a);
                Err(e)
            }
        }
    }

    /// Returns the node a factory fluid input is attached to.
    pub fn fluid_input_node(
        &self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Option<FluidNodeRef> {
        let entity = FluidEntityId::FactoryInput(factory.local, input_index as u8);
        let segment_arc = self.segment_arc(factory.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment
            .fluid_node_graph
            .node_for_entity(entity)
            .map(|node_id| FluidNodeRef::new(factory.segment, node_id))
    }

    /// Returns the node a factory fluid output is attached to.
    pub fn fluid_output_node(
        &self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Option<FluidNodeRef> {
        let entity = FluidEntityId::FactoryOutput(factory.local, output_index as u8);
        let segment_arc = self.segment_arc(factory.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment
            .fluid_node_graph
            .node_for_entity(entity)
            .map(|node_id| FluidNodeRef::new(factory.segment, node_id))
    }

    // =========================================================================
    // Fluid Queries
    // =========================================================================

    /// Returns the satisfaction ratio for a fluid network (0-1024, where 1024 = 100%).
    ///
    /// Returns 0 if the network doesn't exist.
    pub fn fluid_satisfaction(&self, network: FluidNetworkRef) -> u64 {
        let Some(segment_arc) = self.segment_arc(network.segment) else {
            return 0;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment
            .fluid_network(network.local)
            .map(|n| n.satisfaction())
            .unwrap_or(0)
    }

    /// Returns a snapshot of all fluid network satisfactions keyed by
    /// `FluidNetworkRef`. Each segment's networks are queried independently
    /// to avoid ID collisions across segments.
    pub fn collect_fluid_network_satisfactions(
        &self,
    ) -> std::collections::HashMap<FluidNetworkRef, u64> {
        let mut satisfactions = std::collections::HashMap::new();
        for (seg_id, arc) in self.all_segments_with_ids() {
            let segment = arc.lock().expect("segment lock poisoned");
            for id in segment.fluid_network_ids() {
                if let Some(network) = segment.fluid_network(id) {
                    satisfactions.insert(FluidNetworkRef::new(seg_id, id), network.satisfaction());
                }
            }
        }
        satisfactions
    }

    /// Returns the pool level and capacity for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_pool_level(&self, network: FluidNetworkRef) -> Option<(FluidVolume, FluidVolume)> {
        let segment_arc = self.segment_arc(network.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let net = segment.fluid_network(network.local)?;
        Some((net.pool_level(), net.pool_capacity()))
    }

    /// Returns statistics for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_network_stats(&self, network: FluidNetworkRef) -> Option<FluidNetworkStats> {
        let segment_arc = self.segment_arc(network.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let net = segment.fluid_network(network.local)?;
        Some(net.stats())
    }

    /// Returns the signed pool-level delta per tick in mB (positive = filling,
    /// negative = draining) for a fluid network. Used by client-side tank
    /// cache interpolation.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_pool_rate_per_tick(&self, network: FluidNetworkRef) -> Option<i64> {
        let segment_arc = self.segment_arc(network.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let net = segment.fluid_network(network.local)?;
        // Render freeze while compiled (#222 D9): the frozen fluid tick moves no
        // pool fluid, so the interpolation rate is 0. Both render callers (this
        // and `fluid_network_stats`) already lock the segment, so gating here —
        // under the same lock — spares the client pool-cache sync a redundant
        // per-tick `is_compiled()` lock. Self-heals at decompile (live rate
        // returns on the first post-decompile read).
        if segment.is_compiled() {
            return Some(0);
        }
        Some(net.pool_rate_per_tick())
    }

    /// Resolves a tank reference to the fluid network the tank's node belongs
    /// to. Returns `None` if the tank doesn't exist or its node isn't
    /// attached to any network.
    ///
    /// Used by client-side tank observation to re-resolve tank → network on
    /// every sync tick (tank node→network membership can change under pipe
    /// splits/merges).
    pub fn fluid_tank_network(&self, tank: FluidTankRef) -> Option<FluidNetworkRef> {
        let segment_arc = self.segment_arc(tank.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let node = segment.fluid_tanks().node(tank.local)?;
        let net_id = segment.fluid_node_graph.network_for_node(node)?;
        Some(FluidNetworkRef::new(tank.segment, net_id))
    }

    /// Returns whether passive sources on a fluid network are stalled.
    ///
    /// Passive sources stall when the pool is at capacity and passive production
    /// exceeds consumption. Returns `None` if the network doesn't exist.
    pub fn fluid_network_passive_stalled(&self, network: FluidNetworkRef) -> Option<bool> {
        let segment_arc = self.segment_arc(network.segment)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let net = segment.fluid_network(network.local)?;
        Some(net.passive_stalled())
    }

    /// Returns whether a passive fluid source is stalled.
    ///
    /// Looks up the source's node → network → stall flag.
    /// Returns `None` if the source or its network doesn't exist.
    pub fn passive_source_stalled(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<bool> {
        let segment_arc = self.segment_arc(segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let node = segment.fluid_sources().node(source_id)?;
        let network_id = segment.fluid_node_graph.network_for_node(node)?;
        let network = segment.fluid_network(network_id)?;
        Some(network.passive_stalled())
    }

    /// Sets the fluid type for a network.
    ///
    /// This is `pub(crate)` because network types should normally be set by attaching
    /// typed factory buffers. This method is exposed for testing type mismatch logic.
    ///
    /// Returns an error if the network doesn't exist or already has a different type.
    #[cfg(test)]
    pub(crate) fn set_fluid_type(
        &mut self,
        network: FluidNetworkRef,
        fluid_type: FluidType,
    ) -> Result<(), FluidNetworkError> {
        let segment_arc = self
            .segment_arc(network.segment)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        // Uniform with the other direct fluid mutators. Fluid *type* is not an
        // eligibility input today, but the guard keeps the "decompile first"
        // policy consistent across every direct mutator (and safe if type ever
        // becomes one).
        debug_assert_fluid_direct_not_compiled(&segment, "set_fluid_type");
        let network = segment
            .fluid_network_mut(network.local)
            .ok_or(FluidNetworkError::NetworkNotFound(network.local))?;

        // Check if already typed with a different type
        if let Some(existing) = network.fluid_type()
            && existing != fluid_type
        {
            return Err(FluidNetworkError::FluidTypeMismatch {
                buffer_type: fluid_type,
                network_type: existing,
            });
        }

        network.set_fluid_type(fluid_type);
        Ok(())
    }

    // =========================================================================
    // Passive Sources & Tank Capacity
    // =========================================================================

    /// Adds passive production rate directly to a network (bypasses entity tracking).
    ///
    /// Prefer [`Self::add_passive_fluid_source`] + [`Self::attach_passive_fluid_source`] for
    /// entity-tracked sources. This lower-level API is for internal use.
    pub fn add_passive_production_to_network(
        &mut self,
        network: FluidNetworkRef,
        rate: FluidRate,
    ) -> Result<(), FluidNetworkError> {
        let segment_arc = self
            .segment_arc(network.segment)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "add_passive_production_to_network");
        let network = segment
            .fluid_network_mut(network.local)
            .ok_or(FluidNetworkError::NetworkNotFound(network.local))?;
        network.add_passive_source(rate);
        network.add_tank_capacity(rate);
        Ok(())
    }

    /// Removes passive production rate directly from a network (bypasses entity tracking).
    ///
    /// Prefer [`Self::remove_passive_fluid_source`] for entity-tracked sources.
    pub fn remove_passive_production_from_network(
        &mut self,
        network: FluidNetworkRef,
        rate: FluidRate,
    ) -> Result<(), FluidNetworkError> {
        let segment_arc = self
            .segment_arc(network.segment)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "remove_passive_production_from_network");
        let network = segment
            .fluid_network_mut(network.local)
            .ok_or(FluidNetworkError::NetworkNotFound(network.local))?;
        network.remove_passive_source(rate);
        network.remove_tank_capacity(rate);
        Ok(())
    }

    /// Adds tank capacity to a fluid network.
    ///
    /// **Raw adjustment, no backing entity** (fixture/scenario tooling —
    /// production capacity normally rides `add_tank` / the attach paths).
    /// Untracked capacity sits *above* the sanity-check 6c conservation
    /// floor (#229), so raw adds are audit-safe; raw *removals* below the
    /// tracked floor trip the audit on the next checked tick.
    pub fn add_tank_capacity(
        &mut self,
        network: FluidNetworkRef,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let segment_arc = self
            .segment_arc(network.segment)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "add_tank_capacity");
        let network = segment
            .fluid_network_mut(network.local)
            .ok_or(FluidNetworkError::NetworkNotFound(network.local))?;
        network.add_tank_capacity(capacity);
        Ok(())
    }

    /// Removes tank capacity from a fluid network.
    ///
    /// **Raw adjustment, no backing entity** — see
    /// [`Self::add_tank_capacity`]. Removing below the entity-tracked floor
    /// (Σ attached producer vpc + Σ source rate + Σ tank capacity) leaves
    /// the network failing the sanity-check 6c audit (#229); tests use
    /// exactly that to inject stored-capacity corruption.
    pub fn remove_tank_capacity(
        &mut self,
        network: FluidNetworkRef,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let segment_arc = self
            .segment_arc(network.segment)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "remove_tank_capacity");
        let network = segment
            .fluid_network_mut(network.local)
            .ok_or(FluidNetworkError::NetworkNotFound(network.local))?;
        network.remove_tank_capacity(capacity);
        Ok(())
    }

    /// Adds fluid directly to a network's pool (e.g., tank with initial contents).
    ///
    /// Clamped to pool capacity. Returns the amount actually added.
    pub fn add_fluid_to_pool(
        &mut self,
        network: FluidNetworkRef,
        amount: FluidVolume,
    ) -> Result<FluidVolume, FluidNetworkError> {
        let segment_arc = self
            .segment_arc(network.segment)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "add_fluid_to_pool");
        let network = segment
            .fluid_network_mut(network.local)
            .ok_or(FluidNetworkError::NetworkNotFound(network.local))?;
        Ok(network.add_fluid(amount))
    }

    // =========================================================================
    // Fluid Network Attach / Detach
    // =========================================================================

    /// Resolves segment + factory liveness, returning a cloned Arc for locking.
    fn fluid_segment(
        &self,
        segment_id: SegmentId,
    ) -> Result<Arc<Mutex<Segment>>, FluidNetworkError> {
        self.segment_arc(segment_id)
            .cloned()
            .ok_or(FluidNetworkError::SegmentNotFound)
    }

    /// Attach a factory's fluid input buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, the buffer is
    /// not already attached, and the network's fluid type matches the buffer's.
    /// Syncs the delivery counter to prevent historical backfill.
    /// If the factory is mid-cycle, reports consumption online to the network.
    pub fn attach_fluid_input_to_network(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        network: FluidNetworkRef,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "attach_fluid_input_to_network");
        attach_fluid_input_to_network_in_segment(
            &mut segment,
            factory.local,
            input_index,
            network.local,
        )
    }

    /// Detach a factory's fluid input buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports consumption offline to the old network.
    pub fn detach_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidDetachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "detach_fluid_input");
        detach_fluid_input_from_network_in_segment(&mut segment, factory.local, input_index)
    }

    /// Attach a factory's fluid output buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, and the buffer is
    /// not already attached. Sets the network's fluid type on first attach, or
    /// validates the buffer's type matches the network's existing type.
    /// If the factory is mid-cycle, reports production online to the network.
    pub fn attach_fluid_output_to_network(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        network: FluidNetworkRef,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "attach_fluid_output_to_network");
        attach_fluid_output_to_network_in_segment(
            &mut segment,
            factory.local,
            output_index,
            network.local,
        )
    }

    /// Detach a factory's fluid output buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports production offline to the old network.
    pub fn detach_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidDetachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        debug_assert_fluid_direct_not_compiled(&segment, "detach_fluid_output");
        detach_fluid_output_from_network_in_segment(&mut segment, factory.local, output_index)
    }
}

#[cfg(test)]
mod sidecar_tests {
    //! Tests for the fluid network generation sidecar and
    //! `Universe::validate_fluid_network_ref`.

    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::SegmentId;

    fn make_world_with_segment() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (mut universe, seg_id) = make_world_with_segment();
        let r = universe.add_fluid_network(seg_id).unwrap();
        assert_eq!(universe.fluid_network_generation(r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (mut universe, seg_id) = make_world_with_segment();
        let r0 = universe.add_fluid_network(seg_id).unwrap();
        assert_eq!(universe.fluid_network_generation(r0), Some(0));
        universe.remove_fluid_network(r0).unwrap();
        let r1 = universe.add_fluid_network(seg_id).unwrap();
        assert_eq!(r1.local, r0.local, "DenseMap should reuse the freed slot");
        assert_eq!(universe.fluid_network_generation(r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (mut universe, seg_id) = make_world_with_segment();
        let mut last = universe.add_fluid_network(seg_id).unwrap();
        for expected in 1u16..=4 {
            universe.remove_fluid_network(last).unwrap();
            last = universe.add_fluid_network(seg_id).unwrap();
            assert_eq!(universe.fluid_network_generation(last), Some(expected));
        }
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (mut universe, seg_id) = make_world_with_segment();
        let r = universe.add_fluid_network(seg_id).unwrap();
        universe.validate_fluid_network_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (mut universe, seg_id) = make_world_with_segment();
        let r = universe.add_fluid_network(seg_id).unwrap();
        universe.remove_fluid_network(r).unwrap();
        let r_new = universe.add_fluid_network(seg_id).unwrap();
        assert_eq!(r_new.local, r.local);
        // Old ref (same slot, but generation 0) is stale: server is now at 1.
        let err = universe.validate_fluid_network_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_missing_slot_with_not_found() {
        let (mut universe, seg_id) = make_world_with_segment();
        let r = universe.add_fluid_network(seg_id).unwrap();
        universe.remove_fluid_network(r).unwrap();
        // Slot is freed and not yet reused — NotFound.
        let err = universe.validate_fluid_network_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _) = make_world_with_segment();
        let bogus = FluidNetworkRef::new(SegmentId::new(999, 0), FluidNetworkId(0));
        let err = universe.validate_fluid_network_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn merge_does_not_bump_survivor_and_defers_absorbed_bump_to_reuse() {
        // Build two singleton fluid networks via add_fluid_node, then connect
        // their nodes — `connect_fluid_nodes` merges the smaller into the
        // larger (ties broken by lower id). Sidecar on the survivor must
        // remain untouched; the absorbed slot's bump is deferred to the next
        // `allocate` that reuses it.
        let (mut universe, seg_id) = make_world_with_segment();
        let (node_a, net_a) = universe.add_fluid_node(seg_id).unwrap();
        let (node_b, net_b) = universe.add_fluid_node(seg_id).unwrap();
        let gen_a_before = universe.fluid_network_generation(net_a).unwrap();
        let gen_b_before = universe.fluid_network_generation(net_b).unwrap();
        assert_eq!(gen_a_before, 0);
        assert_eq!(gen_b_before, 0);

        universe.connect_fluid_nodes(node_a, node_b).unwrap();

        // Exactly one of (net_a, net_b) survives; the other's slot is on
        // the free list. Check liveness on the segment directly.
        let (a_live, b_live) = {
            let segment = universe.segment_arc(seg_id).unwrap().lock().unwrap();
            (
                segment.fluid_network(net_a.local).is_some(),
                segment.fluid_network(net_b.local).is_some(),
            )
        };
        assert!(
            a_live ^ b_live,
            "exactly one network should survive the merge"
        );

        let (survivor, absorbed) = if a_live {
            (net_a, net_b)
        } else {
            (net_b, net_a)
        };

        // Survivor's generation is unchanged.
        assert_eq!(universe.fluid_network_generation(survivor), Some(0));

        // Absorbed slot's bump is deferred to the next allocate: a fresh
        // `add_fluid_node` should reuse the lowest free index (the absorbed
        // slot) and the sidecar should land at 1.
        let (_new_node, new_net) = universe.add_fluid_node(seg_id).unwrap();
        assert_eq!(
            new_net.local, absorbed.local,
            "DenseMap should reuse the absorbed slot (lowest free index)"
        );
        assert_eq!(
            universe.fluid_network_generation(new_net),
            Some(1),
            "absorbed slot's deferred bump must land on next allocate"
        );
    }

    // =========================================================================
    // Entity-cap contract (#211): direct fluid-API (bypass-commit) gates.
    // =========================================================================

    /// Fills `seg_id`'s fluid networks to exactly `n` rows via the pub(crate)
    /// `allocate_fluid_network` (fast; assumes the segment starts network-empty).
    fn fill_fluid_networks_to(universe: &Universe, seg_id: SegmentId, n: usize) {
        let arc = universe.segment_arc(seg_id).unwrap();
        let mut segment = arc.lock().unwrap();
        for _ in 0..n {
            segment.allocate_fluid_network(FluidNetwork::new());
        }
        assert_eq!(segment.entity_counts().fluid_network, n);
    }

    #[test]
    fn add_fluid_network_rejects_at_cap() {
        let (mut universe, seg_id) = make_world_with_segment();
        fill_fluid_networks_to(&universe, seg_id, factory_types::SEGMENT_LOCAL_ID_CAP);
        let err = universe.add_fluid_network(seg_id).unwrap_err();
        assert!(matches!(
            err,
            FluidNodeError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
    }

    #[test]
    fn add_fluid_node_rejects_at_cap_without_panicking() {
        // #211 review C2: `AddFluidNode` became fallible (node / network cap), so
        // the direct `Universe::add_fluid_node` must return the typed cap error,
        // not the old `.unwrap_or_else(|e| panic!(..))` that fired once the arm
        // could fail. (At network cap, `fluid_graph_add_node` reports the network
        // family first.)
        let (mut universe, seg_id) = make_world_with_segment();
        fill_fluid_networks_to(&universe, seg_id, factory_types::SEGMENT_LOCAL_ID_CAP);
        let err = universe.add_fluid_node(seg_id).unwrap_err();
        assert!(matches!(
            err,
            FluidNodeError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
    }

    #[test]
    fn insert_fluid_network_rejects_none_sentinel_id() {
        // Index `u16::MAX` is the reserved `NONE` sentinel — an explicit-id
        // install must reject it (#211).
        let (mut universe, seg_id) = make_world_with_segment();
        let none_id = FluidNetworkId(u16::MAX);
        let err = universe
            .insert_fluid_network(none_id, FluidNetwork::new(), seg_id)
            .unwrap_err();
        assert_eq!(err.id, none_id);
        // A within-cap explicit id still installs fine.
        let ok_id = FluidNetworkId(7);
        assert!(
            universe
                .insert_fluid_network(ok_id, FluidNetwork::new(), seg_id)
                .is_ok()
        );
    }

    #[test]
    fn connect_factory_fluid_ports_zero_partial_at_network_cap() {
        // `connect_factory_fluid_ports` bypasses `commit_inner` and mints TWO
        // implicit nodes + TWO singleton networks. With only one network of
        // headroom, the up-front pre-check rejects before minting anything
        // (the cap check fires ahead of any port resolution, so bogus factory
        // refs are fine here).
        let (mut universe, seg_id) = make_world_with_segment();
        fill_fluid_networks_to(&universe, seg_id, factory_types::SEGMENT_LOCAL_ID_CAP - 1);
        let port_a = FactoryFluidPort::Output(FactoryRef::new(seg_id, FactoryId::new(0)), 0);
        let port_b = FactoryFluidPort::Input(FactoryRef::new(seg_id, FactoryId::new(1)), 0);
        let err = universe
            .connect_factory_fluid_ports(port_a, port_b)
            .unwrap_err();
        assert!(matches!(
            err,
            FluidNodeError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
        // Zero partial materialization: no implicit node minted, network count
        // still exactly one short of the cap.
        let segment = universe.segment_arc(seg_id).unwrap().lock().unwrap();
        assert_eq!(segment.entity_counts().fluid_node, 0);
        assert_eq!(
            segment.entity_counts().fluid_network,
            factory_types::SEGMENT_LOCAL_ID_CAP - 1,
        );
    }
}

#[cfg(test)]
mod fluid_tank_sidecar_tests {
    //! Tests for the `FluidTankArrays` per-slot generation sidecar and
    //! `Universe::validate_fluid_tank_ref`. Mirrors the shape of
    //! `factory_sidecar_tests`. `FluidTankArrays` has no live
    //! mutator API (capacity/node are set only at `add`) so a
    //! `live_mutation_does_not_bump_sidecar` case is not applicable and
    //! is omitted. `WakeableArrays` is not impl'd here, so a
    //! `reused_slot_gets_fresh_wake_at_tick` case is also omitted.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{FluidTankId, FluidTankRef, SegmentId};

    fn make_world_with_node() -> (Universe, SegmentId, FluidNodeRef) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        let (node, _net) = universe.add_fluid_node(seg_id).unwrap();
        (universe, seg_id, node)
    }

    fn alloc_tank(universe: &mut Universe, node: FluidNodeRef) -> FluidTankRef {
        let id = universe.add_tank(node, 1_000).unwrap();
        FluidTankRef::new(node.segment, id)
    }

    fn current_generation(universe: &Universe, r: FluidTankRef) -> Option<u16> {
        let seg = universe.segment_arc(r.segment)?.lock().unwrap();
        seg.fluid_tanks().generation(r.local.idx()).map(Into::into)
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (mut universe, _seg_id, node) = make_world_with_node();
        let r = alloc_tank(&mut universe, node);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (mut universe, seg_id, node) = make_world_with_node();
        let r0 = alloc_tank(&mut universe, node);
        universe.remove_tank(seg_id, r0.local).unwrap();
        let r1 = alloc_tank(&mut universe, node);
        assert_eq!(r1.local, r0.local, "free list should reuse the same slot");
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (mut universe, seg_id, node) = make_world_with_node();
        let mut last = alloc_tank(&mut universe, node);
        for expected in 1u16..=4 {
            universe.remove_tank(seg_id, last.local).unwrap();
            last = alloc_tank(&mut universe, node);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (mut universe, _seg_id, node) = make_world_with_node();
        let r = alloc_tank(&mut universe, node);
        universe.validate_fluid_tank_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (mut universe, seg_id, node) = make_world_with_node();
        let r = alloc_tank(&mut universe, node);
        universe.remove_tank(seg_id, r.local).unwrap();
        let r_new = alloc_tank(&mut universe, node);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_fluid_tank_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (mut universe, seg_id, node) = make_world_with_node();
        let r = alloc_tank(&mut universe, node);
        universe.remove_tank(seg_id, r.local).unwrap();
        let err = universe.validate_fluid_tank_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _seg_id, _node) = make_world_with_node();
        let bogus = FluidTankRef::new(SegmentId::new(999, 0), FluidTankId::new(0));
        let err = universe.validate_fluid_tank_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id, _node) = make_world_with_node();
        let bogus = FluidTankRef::new(seg_id, FluidTankId::new(42));
        let err = universe.validate_fluid_tank_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn size_of_fluid_tank_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<FluidTankId>(), 2);
    }
}

#[cfg(test)]
mod fluid_node_sidecar_tests {
    //! Tests for `Universe::validate_fluid_node_ref`. `FluidNodeGraph` reuses
    //! freed `FluidNodeId` slots (lowest-first) with a per-slot generation
    //! sidecar: a stale claim to a reused slot is `Mismatch`, a missing
    //! / freed-without-reuse / unknown-segment claim is `NotFound`.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::SegmentId;

    fn make_world_with_node() -> (Universe, SegmentId, FluidNodeRef) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        let (node, _net) = universe.add_fluid_node(seg_id).unwrap();
        (universe, seg_id, node)
    }

    #[test]
    fn validate_accepts_live_node_at_matching_generation() {
        let (universe, _seg_id, node) = make_world_with_node();
        // First node in a fresh segment: slot 0, generation 0.
        universe.validate_fluid_node_ref(node, 0).unwrap();
    }

    #[test]
    fn validate_rejects_wrong_generation_on_live_node_with_mismatch() {
        let (universe, _seg_id, node) = make_world_with_node();
        let err = universe.validate_fluid_node_ref(node, 7).unwrap_err();
        assert!(
            matches!(
                err,
                StaleRefError::Mismatch {
                    current_generation: 0,
                    claimed_generation: 7,
                    ..
                }
            ),
            "wrong generation on a live node is Mismatch, got {err:?}"
        );
    }

    /// The ABA negative control: remove a node, re-add it (reusing the slot at
    /// a bumped generation), and confirm a stale claim to the old generation is
    /// rejected at ingress while the new generation is accepted.
    #[test]
    fn validate_rejects_reused_slot_stale_claim_with_mismatch() {
        let (mut universe, seg_id, node) = make_world_with_node();
        assert_eq!(node.local, factory_types::FluidNodeId(0));
        universe.remove_fluid_node(node).unwrap();
        let (readded, _net) = universe.add_fluid_node(seg_id).unwrap();
        assert_eq!(readded.local, node.local, "lowest freed slot reused");

        // Stale claim to the pre-reuse generation (0) is rejected.
        let err = universe.validate_fluid_node_ref(readded, 0).unwrap_err();
        assert!(
            matches!(
                err,
                StaleRefError::Mismatch {
                    current_generation: 1,
                    claimed_generation: 0,
                    ..
                }
            ),
            "stale reused-slot claim is Mismatch, got {err:?}"
        );
        // Current generation (1) is accepted.
        universe.validate_fluid_node_ref(readded, 1).unwrap();
    }

    #[test]
    fn validate_rejects_removed_node_with_not_found() {
        let (mut universe, _seg_id, node) = make_world_with_node();
        universe.remove_fluid_node(node).unwrap();
        // Freed without reuse: the slot's generation persists but the node is
        // not live → NotFound regardless of the claimed generation.
        let err = universe.validate_fluid_node_ref(node, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_never_allocated_node_with_not_found() {
        let (universe, seg_id, _node) = make_world_with_node();
        let bogus = FluidNodeRef::new(seg_id, factory_types::FluidNodeId(42));
        let err = universe.validate_fluid_node_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _seg_id, _node) = make_world_with_node();
        let bogus = FluidNodeRef::new(SegmentId::new(999, 0), factory_types::FluidNodeId(0));
        let err = universe.validate_fluid_node_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }
}

#[cfg(test)]
mod passive_fluid_source_sidecar_tests {
    //! Tests for the `PassiveFluidSourceArrays` per-slot generation
    //! sidecar and `Universe::validate_passive_fluid_source_ref`.
    //! Mirrors `fluid_tank_sidecar_tests`. No live mutator API and no
    //! `WakeableArrays` impl, so the corresponding cases are omitted.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{PassiveFluidSourceId, PassiveFluidSourceRef, SegmentId};

    fn make_world() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn alloc_source(universe: &mut Universe, seg_id: SegmentId) -> PassiveFluidSourceRef {
        let id = universe.add_passive_fluid_source(seg_id, 100).unwrap();
        PassiveFluidSourceRef::new(seg_id, id)
    }

    fn current_generation(universe: &Universe, r: PassiveFluidSourceRef) -> Option<u16> {
        let seg = universe.segment_arc(r.segment)?.lock().unwrap();
        seg.fluid_sources()
            .generation(r.local.idx())
            .map(Into::into)
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_source(&mut universe, seg_id);
        assert_eq!(current_generation(&universe, r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (mut universe, seg_id) = make_world();
        let r0 = alloc_source(&mut universe, seg_id);
        universe
            .remove_passive_fluid_source(seg_id, r0.local)
            .unwrap();
        let r1 = alloc_source(&mut universe, seg_id);
        assert_eq!(r1.local, r0.local);
        assert_eq!(current_generation(&universe, r1), Some(1));
    }

    #[test]
    fn repeated_reuse_bumps_monotonically() {
        let (mut universe, seg_id) = make_world();
        let mut last = alloc_source(&mut universe, seg_id);
        for expected in 1u16..=4 {
            universe
                .remove_passive_fluid_source(seg_id, last.local)
                .unwrap();
            last = alloc_source(&mut universe, seg_id);
            assert_eq!(current_generation(&universe, last), Some(expected));
        }
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_source(&mut universe, seg_id);
        universe.validate_passive_fluid_source_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_source(&mut universe, seg_id);
        universe
            .remove_passive_fluid_source(seg_id, r.local)
            .unwrap();
        let r_new = alloc_source(&mut universe, seg_id);
        assert_eq!(r_new.local, r.local);
        let err = universe
            .validate_passive_fluid_source_ref(r, 0)
            .unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_source(&mut universe, seg_id);
        universe
            .remove_passive_fluid_source(seg_id, r.local)
            .unwrap();
        let err = universe
            .validate_passive_fluid_source_ref(r, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _seg_id) = make_world();
        let bogus =
            PassiveFluidSourceRef::new(SegmentId::new(999, 0), PassiveFluidSourceId::new(0));
        let err = universe
            .validate_passive_fluid_source_ref(bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world();
        let bogus = PassiveFluidSourceRef::new(seg_id, PassiveFluidSourceId::new(42));
        let err = universe
            .validate_passive_fluid_source_ref(bogus, 0)
            .unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn size_of_passive_fluid_source_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<PassiveFluidSourceId>(), 2);
    }
}

#[cfg(test)]
mod fluid_consumer_sidecar_tests {
    //! Tests for the `FluidConsumerBufferArrays` per-slot generation
    //! sidecar and `Universe::validate_fluid_consumer_ref`.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{FluidConsumerId, FluidConsumerRef, FluidType, SegmentId};

    const WATER: FluidType = 1;

    fn make_world() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn alloc_consumer(universe: &mut Universe, seg_id: SegmentId) -> FluidConsumerRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let id = seg.fluid_buffers_mut().add_consumer(1000, 100, 10, WATER);
        FluidConsumerRef::new(seg_id, id)
    }

    fn tombstone_consumer(universe: &mut Universe, r: FluidConsumerRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.fluid_buffers_mut().tombstone_consumer(r.local);
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_consumer(&mut universe, seg_id);
        assert_eq!(universe.fluid_consumer_generation(r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (mut universe, seg_id) = make_world();
        let r0 = alloc_consumer(&mut universe, seg_id);
        tombstone_consumer(&mut universe, r0);
        let r1 = alloc_consumer(&mut universe, seg_id);
        assert_eq!(r1.local, r0.local);
        assert_eq!(universe.fluid_consumer_generation(r1), Some(1));
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_consumer(&mut universe, seg_id);
        universe.validate_fluid_consumer_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_consumer(&mut universe, seg_id);
        tombstone_consumer(&mut universe, r);
        let r_new = alloc_consumer(&mut universe, seg_id);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_fluid_consumer_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_consumer(&mut universe, seg_id);
        tombstone_consumer(&mut universe, r);
        let err = universe.validate_fluid_consumer_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _seg_id) = make_world();
        let bogus = FluidConsumerRef::new(SegmentId::new(999, 0), FluidConsumerId::new(0));
        let err = universe.validate_fluid_consumer_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world();
        let bogus = FluidConsumerRef::new(seg_id, FluidConsumerId::new(42));
        let err = universe.validate_fluid_consumer_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn size_of_fluid_consumer_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<FluidConsumerId>(), 2);
    }
}

#[cfg(test)]
mod fluid_producer_sidecar_tests {
    //! Tests for the `FluidProducerBufferArrays` per-slot generation
    //! sidecar and `Universe::validate_fluid_producer_ref`. Mirrors
    //! `fluid_consumer_sidecar_tests`.
    use super::*;
    use crate::utils::builders::SegmentBuilder;
    use crate::world::ref_validation::StaleRefError;
    use factory_types::{FluidProducerId, FluidProducerRef, FluidType, SegmentId};

    const WATER: FluidType = 1;

    fn make_world() -> (Universe, SegmentId) {
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        (universe, seg_id)
    }

    fn alloc_producer(universe: &mut Universe, seg_id: SegmentId) -> FluidProducerRef {
        let seg_arc = universe.segment(seg_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let id = seg.fluid_buffers_mut().add_producer(500, 0, WATER);
        FluidProducerRef::new(seg_id, id)
    }

    fn tombstone_producer(universe: &mut Universe, r: FluidProducerRef) {
        let seg_arc = universe.segment(r.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        seg.fluid_buffers_mut().tombstone_producer(r.local);
    }

    #[test]
    fn fresh_allocate_starts_at_generation_zero() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_producer(&mut universe, seg_id);
        assert_eq!(universe.fluid_producer_generation(r), Some(0));
    }

    #[test]
    fn slot_reuse_bumps_generation() {
        let (mut universe, seg_id) = make_world();
        let r0 = alloc_producer(&mut universe, seg_id);
        tombstone_producer(&mut universe, r0);
        let r1 = alloc_producer(&mut universe, seg_id);
        assert_eq!(r1.local, r0.local);
        assert_eq!(universe.fluid_producer_generation(r1), Some(1));
    }

    #[test]
    fn validate_accepts_current_generation() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_producer(&mut universe, seg_id);
        universe.validate_fluid_producer_ref(r, 0).unwrap();
    }

    #[test]
    fn validate_rejects_stale_generation_with_mismatch() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_producer(&mut universe, seg_id);
        tombstone_producer(&mut universe, r);
        let r_new = alloc_producer(&mut universe, seg_id);
        assert_eq!(r_new.local, r.local);
        let err = universe.validate_fluid_producer_ref(r, 0).unwrap_err();
        match err {
            StaleRefError::Mismatch {
                r: got_r,
                claimed_generation,
                current_generation,
            } => {
                assert_eq!(got_r, r);
                assert_eq!(claimed_generation, 0);
                assert_eq!(current_generation, 1);
            }
            StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
        }
    }

    #[test]
    fn validate_rejects_tombstoned_slot_with_not_found() {
        let (mut universe, seg_id) = make_world();
        let r = alloc_producer(&mut universe, seg_id);
        tombstone_producer(&mut universe, r);
        let err = universe.validate_fluid_producer_ref(r, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_unknown_segment_with_not_found() {
        let (universe, _seg_id) = make_world();
        let bogus = FluidProducerRef::new(SegmentId::new(999, 0), FluidProducerId::new(0));
        let err = universe.validate_fluid_producer_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn validate_rejects_out_of_range_slot_with_not_found() {
        let (universe, seg_id) = make_world();
        let bogus = FluidProducerRef::new(seg_id, FluidProducerId::new(42));
        let err = universe.validate_fluid_producer_ref(bogus, 0).unwrap_err();
        assert!(matches!(err, StaleRefError::NotFound { .. }));
    }

    #[test]
    fn size_of_fluid_producer_id_is_two_bytes() {
        assert_eq!(core::mem::size_of::<FluidProducerId>(), 2);
    }
}
