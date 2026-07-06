//! Configuration types for storage slot limits and output stack sizes.
//!
//! Both config types use a default value with optional per-item overrides stored
//! in a `Vec` for cache-efficient linear scan (~16 entries fits one cache line).
//!
//! `SlotLimitConfigRegistry` provides centralized ownership of `SlotLimitConfig`
//! instances, allowing storages to reference configs by ID. This enables:
//! - Shared configs across storages of the same tier (same ID)
//! - Instant config updates (modify registry, all users see it)
//! - Clean serde (serialize config IDs, not inline config data)

use factory_types::{ItemType, SlotLimitConfigId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

// =============================================================================
// SlotLimitConfig
// =============================================================================

/// Configuration for storage slot item limits.
///
/// Controls the maximum number of items that can be stacked in a single
/// storage slot. Shared across storages of the same tier via the registry.
///
/// Per-item overrides are stored in a `Vec` for cache-efficient linear scan.
/// The override list is designed to stay small — ideally under ~64 bytes (~16 entries)
/// so the scan fits within a single cache line. At ~30 entries (120 bytes) it spans
/// 2 cache lines, which is still acceptable. Avoid growing significantly beyond that;
/// if you need hundreds of overrides, consider a different data structure.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotLimitConfig {
    default: u16,
    per_item: Vec<(ItemType, u16)>,
}

impl SlotLimitConfig {
    /// Creates a new config with the given default slot limit and no per-item overrides.
    pub fn new(default: u16) -> Self {
        debug_assert!(default > 0, "default slot limit must be non-zero");
        Self {
            default,
            per_item: Vec::new(),
        }
    }

    /// Creates an unlimited config (`u16::MAX` default, no per-item overrides).
    pub fn unlimited() -> Self {
        Self::new(u16::MAX)
    }

    /// Returns the slot limit for the given item type.
    ///
    /// Returns the per-item override if one is set, otherwise the default.
    #[inline]
    pub fn get(&self, item_type: ItemType) -> u16 {
        for &(ty, limit) in &self.per_item {
            if ty == item_type {
                return limit;
            }
        }
        self.default
    }

    /// Returns the default slot limit.
    pub fn default_limit(&self) -> u16 {
        self.default
    }

    /// Sets the default slot limit used for items without a per-item override.
    pub fn set_default(&mut self, limit: u16) {
        debug_assert!(limit > 0, "default slot limit must be non-zero");
        self.default = limit;
    }

    /// Sets a per-item slot limit override. Upserts by linear scan.
    pub fn set_for_item(&mut self, item_type: ItemType, limit: u16) {
        debug_assert!(limit > 0, "per-item slot limit must be non-zero");
        for entry in &mut self.per_item {
            if entry.0 == item_type {
                entry.1 = limit;
                return;
            }
        }
        self.per_item.push((item_type, limit));
    }

    /// Removes a per-item slot limit override, reverting to the default for that item.
    pub fn remove_for_item(&mut self, item_type: ItemType) {
        if let Some(idx) = self.per_item.iter().position(|&(ty, _)| ty == item_type) {
            self.per_item.swap_remove(idx);
        }
    }

    /// Returns `true` if `self` is a per-item **raise** of `old`: for every
    /// item type, `self.get(item) >= old.get(item)`. Equal configs are a
    /// (degenerate) raise.
    ///
    /// This is the v1 `UniverseOp::SetSlotLimitConfig` contract (GH #143):
    /// mid-session slot-limit changes may only raise limits, never shrink
    /// them. A shrink below a storage's live occupancy would trip the
    /// `sanity-check` occupancy assertions (`Storage::sanity_check`), whose
    /// premise is "inserts respected the limit" — a legitimate shrink breaks
    /// that for every existing over-limit stack. Shrink support is future
    /// work, unlocked by designing over-limit tolerance explicitly.
    ///
    /// The comparison is over *effective* `get(item)` values, so the union
    /// of both configs' `per_item` keys plus the default is sufficient: an
    /// item overridden in exactly one config resolves to the other's default
    /// there, and an item overridden in neither is covered by the default
    /// comparison.
    pub fn is_raise_of(&self, old: &SlotLimitConfig) -> bool {
        // The default covers every item with no override in either config.
        if self.default < old.default {
            return false;
        }
        // Walk the union of overridden keys — a duplicate (item present in
        // both) is compared twice, which is harmless.
        for &(item, _) in self.per_item.iter().chain(old.per_item.iter()) {
            if self.get(item) < old.get(item) {
                return false;
            }
        }
        true
    }

    /// Returns `true` if any effective limit (the default or a per-item
    /// override) is zero.
    ///
    /// The constructors `debug_assert!(value > 0)`, so a zero can only reach
    /// here in a release build. A zero slot limit is not installable state
    /// (a storage that can hold nothing) — the `SetSlotLimitConfig` apply
    /// arm no-ops on it as a release-build backstop (GH #143 D2).
    pub fn has_zero_value(&self) -> bool {
        self.default == 0 || self.per_item.iter().any(|&(_, limit)| limit == 0)
    }
}

impl Default for SlotLimitConfig {
    fn default() -> Self {
        Self::unlimited()
    }
}

// =============================================================================
// StackSizeConfig
// =============================================================================

/// Configuration for output stack sizes on belts.
///
/// Controls how many items are batched into a single stack when buffers
/// and storages emit items onto belts. Stored directly in `Universe` and
/// passed by reference through the execution path.
///
/// Per-item overrides are stored in a `Vec` for cache-efficient linear scan.
/// The override list is designed to stay small — ideally under ~64 bytes (~16 entries)
/// so the scan fits within a single cache line.
///
/// Individual entities can override this via a local `output_stack_size_override`.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StackSizeConfig {
    default: u16,
    per_item: Vec<(ItemType, u16)>,
}

impl StackSizeConfig {
    /// Creates a new config with the given default stack size and no per-item overrides.
    pub fn new(default: u16) -> Self {
        debug_assert!(default > 0, "default stack size must be non-zero");
        Self {
            default,
            per_item: Vec::new(),
        }
    }

    /// Returns the stack size for the given item type.
    ///
    /// Returns the per-item override if one is set, otherwise the default.
    #[inline]
    pub fn get(&self, item_type: ItemType) -> u16 {
        for &(ty, size) in &self.per_item {
            if ty == item_type {
                return size;
            }
        }
        self.default
    }

    /// Returns the default stack size.
    pub fn default_size(&self) -> u16 {
        self.default
    }

    /// Sets the default stack size used for items without a per-item override.
    pub fn set_default(&mut self, size: u16) {
        debug_assert!(size > 0, "default stack size must be non-zero");
        self.default = size;
    }

    /// Sets a per-item stack size override. Upserts by linear scan.
    pub fn set_for_item(&mut self, item_type: ItemType, size: u16) {
        debug_assert!(size > 0, "per-item stack size must be non-zero");
        for entry in &mut self.per_item {
            if entry.0 == item_type {
                entry.1 = size;
                return;
            }
        }
        self.per_item.push((item_type, size));
    }

    /// Removes a per-item stack size override, reverting to the default.
    pub fn remove_for_item(&mut self, item_type: ItemType) {
        if let Some(idx) = self.per_item.iter().position(|&(ty, _)| ty == item_type) {
            self.per_item.swap_remove(idx);
        }
    }

    /// Returns `true` if any effective stack size (the default or a per-item
    /// override) is zero.
    ///
    /// The constructors `debug_assert!(size > 0)`, so a zero can only reach
    /// here in a release build. A zero stack size sizes belt-emission
    /// batches to nothing — the `SetStackSizeConfig` apply arm no-ops on it
    /// as a release-build backstop (GH #143 D2). Unlike slot limits, stack
    /// size is otherwise unrestricted: a shrink only changes future pull
    /// batching and ties to no sanity assertion.
    pub fn has_zero_value(&self) -> bool {
        self.default == 0 || self.per_item.iter().any(|&(_, size)| size == 0)
    }
}

impl Default for StackSizeConfig {
    fn default() -> Self {
        Self::new(1)
    }
}

// =============================================================================
// SlotLimitConfigRegistry
// =============================================================================

/// Central registry of `SlotLimitConfig` instances.
///
/// Storages reference configs by `SlotLimitConfigId`. Multiple storages can
/// share the same config ID (same tier). Modifying a config in the registry
/// is immediately visible to all storages using that ID on their next access.
///
/// For serde: serialize the registry as a list of configs. Storages serialize
/// their `SlotLimitConfigId`. On deserialization, rebuild the registry first,
/// then storages resolve their IDs.
#[derive(Debug, Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotLimitConfigRegistry {
    configs: Vec<SlotLimitConfig>,
}

impl SlotLimitConfigRegistry {
    /// Creates an empty registry.
    pub const fn new() -> Self {
        Self {
            configs: Vec::new(),
        }
    }

    /// Registers a config and returns its ID.
    pub fn add(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        let id = SlotLimitConfigId(self.configs.len() as u32);
        self.configs.push(config);
        id
    }

    /// Returns a reference to the config, or `None` if the ID is invalid.
    #[inline]
    pub fn try_get(&self, id: SlotLimitConfigId) -> Option<&SlotLimitConfig> {
        self.configs.get(id.0 as usize)
    }

    /// Returns a reference to the config for the given ID.
    ///
    /// # Panics
    ///
    /// Panics if the ID is not registered. An invalid lookup means internal
    /// state is corrupted — the mutation API prevents creation of storages
    /// with unregistered config IDs, and config removal is not supported.
    #[inline]
    pub fn get(&self, id: SlotLimitConfigId) -> &SlotLimitConfig {
        self.configs
            .get(id.0 as usize)
            .expect("SlotLimitConfigId not found in registry — stale or invalid ID")
    }

    /// Replaces the config at `id` with `config`. Returns `true` if the ID was valid.
    pub fn set(&mut self, id: SlotLimitConfigId, config: SlotLimitConfig) -> bool {
        if let Some(slot) = self.configs.get_mut(id.0 as usize) {
            *slot = config;
            true
        } else {
            false
        }
    }

    /// Creates a registry with a single unlimited config registered.
    ///
    /// Returns the registry and the ID of the unlimited config. Useful for
    /// tests and builders that need a valid config ID without setting up a
    /// full `Universe`.
    pub fn with_unlimited() -> (Self, SlotLimitConfigId) {
        let mut registry = Self::new();
        let id = registry.add(SlotLimitConfig::unlimited());
        (registry, id)
    }

    /// Returns the number of registered configs.
    pub fn len(&self) -> usize {
        self.configs.len()
    }

    /// Returns `true` if no configs are registered.
    pub fn is_empty(&self) -> bool {
        self.configs.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // =========================================================================
    // SlotLimitConfig Tests
    // =========================================================================

    #[test]
    fn config_new_returns_default_limit() {
        let config = SlotLimitConfig::new(64);
        assert_eq!(config.default_limit(), 64);
        assert_eq!(config.get(1), 64);
        assert_eq!(config.get(999), 64);
    }

    #[test]
    fn config_unlimited_returns_max() {
        let config = SlotLimitConfig::unlimited();
        assert_eq!(config.default_limit(), u16::MAX);
        assert_eq!(config.get(1), u16::MAX);
    }

    #[test]
    fn config_set_for_item_overrides_default() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(5, 10);
        assert_eq!(config.get(5), 10);
        assert_eq!(config.get(1), 64); // other items unchanged
    }

    #[test]
    fn config_set_for_item_upserts() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(5, 10);
        config.set_for_item(5, 20);
        assert_eq!(config.get(5), 20);
    }

    #[test]
    fn config_remove_for_item_reverts_to_default() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(5, 10);
        config.remove_for_item(5);
        assert_eq!(config.get(5), 64);
    }

    #[test]
    fn config_remove_nonexistent_item_is_noop() {
        let mut config = SlotLimitConfig::new(64);
        config.remove_for_item(5); // no-op
        assert_eq!(config.get(5), 64);
    }

    #[test]
    fn config_multiple_overrides() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(10, 100);
        config.set_for_item(3, 30);
        config.set_for_item(7, 70);
        assert_eq!(config.get(3), 30);
        assert_eq!(config.get(7), 70);
        assert_eq!(config.get(10), 100);
        assert_eq!(config.get(5), 64); // no override
    }

    #[test]
    fn config_set_default_changes_fallback() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(1, 10);
        config.set_default(128);
        assert_eq!(config.default_limit(), 128);
        assert_eq!(config.get(1), 10); // override unchanged
        assert_eq!(config.get(2), 128); // new default
    }

    // =========================================================================
    // is_raise_of (GH #143 D2) Tests
    // =========================================================================

    #[test]
    fn is_raise_of_equal_is_raise() {
        // A degenerate raise: equal configs satisfy `>=` everywhere.
        let a = SlotLimitConfig::new(64);
        let b = SlotLimitConfig::new(64);
        assert!(a.is_raise_of(&b));
        assert!(b.is_raise_of(&a));
    }

    #[test]
    fn is_raise_of_default_only_raise() {
        let old = SlotLimitConfig::new(64);
        let new = SlotLimitConfig::new(128);
        assert!(new.is_raise_of(&old), "128 >= 64 default");
        assert!(!old.is_raise_of(&new), "64 < 128 default is a shrink");
    }

    #[test]
    fn is_raise_of_per_item_raise_and_shrink() {
        let mut old = SlotLimitConfig::new(64);
        old.set_for_item(5, 10);
        let mut raised = SlotLimitConfig::new(64);
        raised.set_for_item(5, 20);
        assert!(raised.is_raise_of(&old), "item 5: 20 >= 10");

        let mut shrunk = SlotLimitConfig::new(64);
        shrunk.set_for_item(5, 5);
        assert!(!shrunk.is_raise_of(&old), "item 5: 5 < 10 is a shrink");
    }

    #[test]
    fn is_raise_of_disjoint_per_item_keys() {
        // `old` overrides item 3; `new` overrides item 7. Neither override
        // key is shared, so each must be compared against the other config's
        // *default* — the union walk covers both.
        let mut old = SlotLimitConfig::new(64);
        old.set_for_item(3, 50); // below default 64
        let mut new = SlotLimitConfig::new(64);
        new.set_for_item(7, 100); // above default 64

        // new.get(3) = default 64 >= old.get(3) = 50  ✓
        // new.get(7) = 100         >= old.get(7) = 64  ✓
        assert!(new.is_raise_of(&old));

        // Reverse: old.get(7) = 64 < new.get(7) = 100 → not a raise.
        assert!(!old.is_raise_of(&new));
    }

    #[test]
    fn is_raise_of_item_in_old_absent_in_new_uses_new_default() {
        // Item 3 overridden low in `old`, no override in `new`. `new.get(3)`
        // falls back to `new.default`, which must be >= `old.get(3)`.
        let mut old = SlotLimitConfig::new(100);
        old.set_for_item(3, 40);
        // new has no per-item override; default 100 >= old.get(3)=40 and
        // 100 >= old.default 100.
        let new = SlotLimitConfig::new(100);
        assert!(new.is_raise_of(&old));

        // If new's default drops below the old override, it's a shrink for
        // that item.
        let new_low = SlotLimitConfig::new(30);
        assert!(!new_low.is_raise_of(&old), "new default 30 < old.get(3)=40");
    }

    #[test]
    fn is_raise_of_mixed_default_raise_per_item_shrink() {
        // Default raises but a per-item override shrinks → not a raise.
        let mut old = SlotLimitConfig::new(64);
        old.set_for_item(5, 200);
        let mut new = SlotLimitConfig::new(128); // default up
        new.set_for_item(5, 150); // item 5 down from 200
        assert!(!new.is_raise_of(&old));
    }

    #[test]
    fn has_zero_value_detects_zero_default_and_override() {
        assert!(!SlotLimitConfig::new(64).has_zero_value());
        // Force a zero past the constructor guard (release-build shape).
        let mut z = SlotLimitConfig::new(64);
        z.per_item.push((5, 0));
        assert!(z.has_zero_value());
        let zd = SlotLimitConfig {
            default: 0,
            per_item: Vec::new(),
        };
        assert!(zd.has_zero_value());
    }

    #[test]
    fn stack_size_has_zero_value() {
        assert!(!StackSizeConfig::new(4).has_zero_value());
        let z = StackSizeConfig {
            default: 0,
            per_item: Vec::new(),
        };
        assert!(z.has_zero_value());
        let mut zi = StackSizeConfig::new(4);
        zi.per_item.push((2, 0));
        assert!(zi.has_zero_value());
    }

    // =========================================================================
    // SlotLimitConfigRegistry Tests
    // =========================================================================

    #[test]
    fn registry_add_and_get() {
        let mut registry = SlotLimitConfigRegistry::new();
        let id = registry.add(SlotLimitConfig::new(64));
        assert_eq!(registry.get(id).default_limit(), 64);
    }

    #[test]
    fn registry_try_get_returns_none_for_invalid_id() {
        let registry = SlotLimitConfigRegistry::new();
        assert!(registry.try_get(SlotLimitConfigId(0)).is_none());
        assert!(registry.try_get(SlotLimitConfigId(999)).is_none());
    }

    #[test]
    #[should_panic(expected = "SlotLimitConfigId not found in registry")]
    fn registry_get_panics_for_invalid_id() {
        let registry = SlotLimitConfigRegistry::new();
        registry.get(SlotLimitConfigId(0));
    }

    #[test]
    fn registry_set_replaces_config() {
        let mut registry = SlotLimitConfigRegistry::new();
        let id = registry.add(SlotLimitConfig::new(64));
        assert!(registry.set(id, SlotLimitConfig::new(128)));
        assert_eq!(registry.get(id).default_limit(), 128);
    }

    #[test]
    fn registry_multiple_configs() {
        let mut registry = SlotLimitConfigRegistry::new();
        let id1 = registry.add(SlotLimitConfig::new(10));
        let id2 = registry.add(SlotLimitConfig::new(20));
        let id3 = registry.add(SlotLimitConfig::unlimited());
        assert_eq!(registry.len(), 3);
        assert_eq!(registry.get(id1).default_limit(), 10);
        assert_eq!(registry.get(id2).default_limit(), 20);
        assert_eq!(registry.get(id3).default_limit(), u16::MAX);
    }

    #[test]
    fn registry_with_unlimited_creates_valid_config() {
        let (registry, id) = SlotLimitConfigRegistry::with_unlimited();
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.get(id).default_limit(), u16::MAX);
    }
}
