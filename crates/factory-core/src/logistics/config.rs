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
