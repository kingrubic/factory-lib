//! Sanity check methods for Segment.
//!
//! Contains debug-only invariant checking methods gated behind
//! the `sanity-check` feature flag.

#[cfg(feature = "sanity-check")]
use std::collections::HashSet;

use crate::logistics::SlotLimitConfigRegistry;
#[cfg(feature = "sanity-check")]
use crate::utils::TombstonedArrays;

use super::Segment;

impl Segment {
    /// Verifies all internal invariants of the segment, panicking when something is inconsistent.
    ///
    /// Delegates to per-component sanity checks and validates cross-cutting structural consistency.
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self, slot_limit_registry: &SlotLimitConfigRegistry) {
        // === Component-level checks ===

        // 1. All alive belts
        for (_id, belt) in self.alive_belts() {
            belt.sanity_check();
        }

        // 2. All storages (including tombstoned slots — `Storage::sanity_check`
        //    is state-only and does not require liveness).
        self.storages.sanity_check();
        for storage in self.storages.items() {
            let config = slot_limit_registry.get(storage.slot_limit_config_id());
            storage.sanity_check(config);
        }

        // 3. Connection buffer pool
        self.connection_buffers.sanity_check(slot_limit_registry);

        // 4. Factory arrays
        self.factory_arrays.sanity_check();

        // 4b. Fluid buffer arrays
        self.fluid_buffers.sanity_check();

        // 5. Router arrays (needs connection_buffers for buffer ID validation)
        self.router_arrays.sanity_check(&self.connection_buffers);

        // 6. Slot-bank arrays (consumer logistics)
        self.port_state.slot_banks().sanity_check();

        // 6a. Consumer-agnostic power buffers — `charge <= capacity`
        //     invariant + tombstone bookkeeping.
        self.power_buffer_arrays.sanity_check();

        // 6a-ii. Fluid node graph: reverse-index consistency + the node-ID
        //        free-list/generation partition.
        self.fluid_node_graph.sanity_check();

        // 6b. Fluid network membership lists consistent with buffer network IDs
        {
            // Forward check: every alive consumer/producer with a network ID
            // must reference an existing network and appear in its membership list.
            self.fluid_buffers.for_each_alive_consumer(|cid| {
                if let Some(nid) = self.fluid_buffers.consumer_network_id(cid) {
                    let network = self.fluid_networks.get(nid);
                    debug_assert!(
                        network.is_some(),
                        "consumer {cid:?} references non-existent network {nid:?}"
                    );
                    debug_assert!(
                        network.is_some_and(|n| n.consumers().contains(&cid)),
                        "consumer {cid:?} attached to network {nid:?} \
                         but not in membership list"
                    );
                }
            });
            self.fluid_buffers.for_each_alive_producer(|pid| {
                if let Some(nid) = self.fluid_buffers.producer_network_id(pid) {
                    let network = self.fluid_networks.get(nid);
                    debug_assert!(
                        network.is_some(),
                        "producer {pid:?} references non-existent network {nid:?}"
                    );
                    debug_assert!(
                        network.is_some_and(|n| n.producers().contains(&pid)),
                        "producer {pid:?} attached to network {nid:?} \
                         but not in membership list"
                    );
                }
            });

            // Reverse check: every ID in a network's membership list must be
            // alive and point back to that network.
            for (nid, network) in &self.fluid_networks {
                for &cid in network.consumers() {
                    debug_assert!(
                        self.fluid_buffers.consumer_network_id(cid) == Some(nid),
                        "network {nid:?} membership lists consumer {cid:?} \
                         but buffer points to {:?}",
                        self.fluid_buffers.consumer_network_id(cid)
                    );
                }
                for &pid in network.producers() {
                    debug_assert!(
                        self.fluid_buffers.producer_network_id(pid) == Some(nid),
                        "network {nid:?} membership lists producer {pid:?} \
                         but buffer points to {:?}",
                        self.fluid_buffers.producer_network_id(pid)
                    );
                }
            }
        }

        // 6c. Pool-capacity conservation floor (#229): the stored
        //     `pool_capacity` must cover the attach-registered contributions
        //     at their CURRENT values — Σ volume_per_cycle over attached
        //     producer rows (a producer's output buffer is its one-cycle
        //     tank) + Σ rate over attached passive sources + Σ tank
        //     capacity. Attach/detach/removal/split/merge maintain the
        //     stored value directly; in-place vpc changes (SetFactoryRecipe
        //     rewrite / reactivation / deactivation) flow through
        //     `SetRecipeResult::attached_producer_vpc_deltas`, and
        //     resize-shrinks through the vpc captured in
        //     `removed_producer_networks`.
        //
        //     A `>=` floor, not equality: `Universe::add_tank_capacity` /
        //     `remove_tank_capacity` are sanctioned RAW adjustments with no
        //     backing entity (fixture/scenario tooling), so untracked
        //     capacity above the floor is legal. Understatement is what the
        //     one-cycle-tank rationale (and the D3 compile floor's premise)
        //     cannot tolerate — the overstatement half of the #229 class is
        //     pinned by the per-path regression tests instead.
        {
            use factory_types::FluidEntityId;
            for (nid, network) in &self.fluid_networks {
                let mut tracked_floor: u64 = 0;
                for &pid in network.producers() {
                    tracked_floor += self.fluid_buffers.producer_volume_per_cycle(pid) as u64;
                }
                for entity in self.fluid_node_graph.entities_in_network(nid) {
                    match entity {
                        FluidEntityId::Tank(tid) => {
                            tracked_floor += self.fluid_tanks.capacity(tid).unwrap_or(0) as u64;
                        }
                        FluidEntityId::PassiveSource(sid) => {
                            tracked_floor += self.fluid_sources.rate(sid).unwrap_or(0) as u64;
                        }
                        FluidEntityId::FactoryInput(..) | FluidEntityId::FactoryOutput(..) => {}
                    }
                }
                debug_assert!(
                    network.pool_capacity() as u64 >= tracked_floor,
                    "network {nid:?} pool_capacity {} fell below the sum of its \
                     current tracked contributions {} (Σ attached producer vpc + \
                     Σ source rate + Σ tank capacity) — some vpc/rate-changing \
                     path failed to maintain the attach-time registration (#229)",
                    network.pool_capacity(),
                    tracked_floor
                );
            }
        }

        // === Cross-cutting structural consistency ===

        // 7. Belt sleep arrays length matches belts
        debug_assert_eq!(
            self.belts.len(),
            self.belt_sleep_arrays.len(),
            "belts.len()={} != belt_sleep_arrays.len()={}",
            self.belts.len(),
            self.belt_sleep_arrays.len()
        );

        // 8. Belt-to-graph-edge index length matches belts
        debug_assert_eq!(
            self.belt_to_graph_edge.len(),
            self.belts.len(),
            "belt_to_graph_edge.len()={} != belts.len()={}",
            self.belt_to_graph_edge.len(),
            self.belts.len()
        );

        // 9. Graph edges reference valid belt indices
        for (edge_idx, edge) in self.graph_edges.iter().enumerate() {
            debug_assert!(
                edge.belt.idx() < self.belts.len(),
                "graph_edge[{}].belt index {} out of bounds (belts.len()={})",
                edge_idx,
                edge.belt.idx(),
                self.belts.len()
            );
        }

        // 10. Belt endpoint cache sizes match
        debug_assert!(
            self.belt_has_input_cache.len() >= self.belts.len(),
            "belt_has_input_cache.len()={} < belts.len()={}",
            self.belt_has_input_cache.len(),
            self.belts.len()
        );
        debug_assert!(
            self.belt_has_output_cache.len() >= self.belts.len(),
            "belt_has_output_cache.len()={} < belts.len()={}",
            self.belt_has_output_cache.len(),
            self.belts.len()
        );
        debug_assert_eq!(
            self.belt_io_topology_cache.len(),
            self.belts.len(),
            "belt_io_topology_cache.len()={} != belts.len()={}",
            self.belt_io_topology_cache.len(),
            self.belts.len()
        );

        // 11. Compiled-state coherence
        if let Some(compiled) = self.compiled_state.as_ref() {
            let n_factories = self.factory_arrays.len();
            let n_storages = self.storages.len();

            // 11a. All factory IDs in classification vectors are in bounds
            let all_factory_ids = compiled
                .source_factories
                .iter()
                .chain(compiled.exit_factories.iter())
                .chain(compiled.executed_factories.iter())
                .chain(compiled.intermediate_factories.iter());
            for &fid in all_factory_ids {
                debug_assert!(
                    fid.idx() < n_factories,
                    "compiled_state references factory {} but segment has only {} factories",
                    fid.idx(),
                    n_factories
                );
            }

            // 11b. executed_factories and intermediate_factories partition the
            //      LIVE factories: disjoint AND together cover exactly the
            //      alive slots. Tombstoned slots appear in neither vector — the
            //      eligibility classification skips them (a dead slot has no
            //      external I/O to run and no state to freeze).
            let executed: HashSet<_> = compiled.executed_factories.iter().copied().collect();
            let intermediate: HashSet<_> =
                compiled.intermediate_factories.iter().copied().collect();
            debug_assert!(
                executed.is_disjoint(&intermediate),
                "compiled_state: executed and intermediate factory sets overlap"
            );
            debug_assert_eq!(
                executed.len() + intermediate.len(),
                self.factory_arrays.alive_count(),
                "compiled_state: executed ({}) + intermediate ({}) factories \
                 don't cover all {} live factory slots",
                executed.len(),
                intermediate.len(),
                self.factory_arrays.alive_count()
            );

            // 11c. Recorded power_network_id matches every powered factory's network
            if let Some(network_id) = compiled.power_network_id {
                for fid_idx in 0..n_factories {
                    let fid = factory_types::FactoryId::new(fid_idx as u16);
                    if let Some(config) = self.factory_arrays.config(fid)
                        && let Some(actual) = config.network_id
                    {
                        debug_assert_eq!(
                            actual, network_id,
                            "compiled_state.power_network_id={:?} but factory {:?} \
                             is on network {:?}",
                            network_id, fid, actual
                        );
                    }
                }
            }

            // 11d. external_outputs / external_inputs reference in-bounds storages
            for (&fid, outputs) in &compiled.external_outputs {
                for output in outputs {
                    debug_assert!(
                        output.storage.idx() < n_storages,
                        "compiled_state.external_outputs[{:?}] references storage {} \
                         but segment has only {} storages",
                        fid,
                        output.storage.idx(),
                        n_storages
                    );
                }
            }
            for (&fid, inputs) in &compiled.external_inputs {
                for input in inputs {
                    debug_assert!(
                        input.storage.idx() < n_storages,
                        "compiled_state.external_inputs[{:?}] references storage {} \
                         but segment has only {} storages",
                        fid,
                        input.storage.idx(),
                        n_storages
                    );
                }
            }

            // 11e. Fluid coherence (#222). The fluid-aware eligibility validator
            //      (`validate_fluid_networks`) enforced at compile that (D1) no
            //      *executed* factory carries fluid I/O — its fluid flows would
            //      need real drain/fill machinery `run_compiled` lacks — and
            //      (D5) every *intermediate* factory's fluid buffer rows are
            //      attached to a network (a detached row never fills / eventually
            //      output-blocks in interpreted, diverging from compiled-at-
            //      nominal). Every mutation that could break either decompiles at
            //      its source (coarse hook; the D8 direct-mutator debug-asserts),
            //      so a live compiled snapshot must still honor both. Re-check
            //      here — cheaper and more localized than the full re-validation
            //      the restore assert (`debug_assert_restored_compiled_eligibility`)
            //      runs, and it also covers the post-compile live window.
            let buffers = self.fluid_buffers();
            for &fid in &compiled.executed_factories {
                if let Some(config) = self.factory_arrays.config(fid) {
                    debug_assert!(
                        config.fluid_inputs.is_empty() && config.fluid_outputs.is_empty(),
                        "compiled_state: executed factory {:?} carries fluid I/O \
                         (inputs={}, outputs={}) — D1 requires it to have decompiled",
                        fid,
                        config.fluid_inputs.len(),
                        config.fluid_outputs.len()
                    );
                }
            }
            for &fid in &compiled.intermediate_factories {
                for &cid in self.factory_arrays.fluid_consumer_ids(fid) {
                    debug_assert!(
                        buffers.consumer_network_id(cid).is_some(),
                        "compiled_state: intermediate factory {:?} has a detached \
                         fluid consumer row {:?} (D5 FluidPortDetached)",
                        fid,
                        cid
                    );
                }
                for &pid in self.factory_arrays.fluid_producer_ids(fid) {
                    debug_assert!(
                        buffers.producer_network_id(pid).is_some(),
                        "compiled_state: intermediate factory {:?} has a detached \
                         fluid producer row {:?} (D5 FluidPortDetached)",
                        fid,
                        pid
                    );
                }
            }
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self, _slot_limit_registry: &SlotLimitConfigRegistry) {}

    /// Restore-time corruption backstop (#217). A serialized compiled
    /// segment must still be eligible **by construction**: every change that
    /// would invalidate eligibility decompiles at its source (the coarse
    /// mutation hook, `run_compiled`'s runtime pre-checks, the power-topology
    /// hook), so a compiled snapshot is eligible or its bytes are corrupt.
    /// Under `sanity-check`, re-validate and **hard-fail** on violation —
    /// restore must NEVER silently decompile one peer (a late-joiner
    /// decompiling while the live server stays compiled is itself an instant
    /// hash divergence). No-op in release: trust the bytes.
    ///
    /// Called at the two restore sites (`Universe::from_snapshot` /
    /// `Universe::apply_world_snapshot`) *after* `rebuild_derived_state`, which
    /// rebuilds the topology `validate_compilation_eligibility` reads.
    /// Interpreted segments short-circuit (nothing to validate).
    #[cfg(feature = "sanity-check")]
    pub(crate) fn debug_assert_restored_compiled_eligibility(
        &self,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        if self.is_compiled() {
            let eligibility = crate::world::validation::validate_compilation_eligibility(
                self,
                slot_limit_registry,
            );
            assert!(
                eligibility.is_eligible,
                "restored compiled segment {:?} is ineligible — corrupt save/resync bytes: \
                 {:?}. Restore must hard-fail here, never silently decompile one peer (#217).",
                self.id, eligibility.errors
            );
        }
    }

    /// No-op when the `sanity-check` feature is disabled — restore trusts the
    /// serialized `compiled_state` (eligibility invariance under compiled
    /// execution).
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub(crate) fn debug_assert_restored_compiled_eligibility(
        &self,
        _slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
    }
}
