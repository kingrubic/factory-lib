//! Sanity check methods for Segment.
//!
//! Contains debug-only invariant checking methods gated behind
//! the `sanity-check` feature flag.

use crate::logistics::SlotLimitConfigRegistry;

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

        // 6. Station arrays (drone logistics)
        self.drone_state.station_arrays().sanity_check();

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
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self, _slot_limit_registry: &SlotLimitConfigRegistry) {}
}
