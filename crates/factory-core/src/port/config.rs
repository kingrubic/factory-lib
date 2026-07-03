//! Configuration types for slot banks (the belt-coupled port container).
//!
//! Bank configuration (`SlotBankConfig`, `SlotConfig`) defines
//! per-bank structure. The transport-agent-count slice (the transport
//! mode-config) lives in `factory-spatial` (closed-core
//! boundary: consumer-domain — only the transport scheduler
//! reads the agent count for the conservation invariant). Per-network
//! transport cost configuration (`TransportCostConfig`,
//! `TransportCostConfigRegistry`) lives in the consumer crate's
//! `transport_cost` module.

use factory_types::{ItemType, SlotLimitConfigId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

// =============================================================================
// Slot Configuration
// =============================================================================

/// Mode for a slot: supply items to the network or demand items from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum SlotMode {
    /// Slot supplies items to the network (other banks can pull from here).
    /// If `push_enabled` is true, this bank can initiate trips to demanders.
    Supply { push_enabled: bool },
    /// Slot demands items from the network (will pull from suppliers).
    Demand,
    /// Slot is disabled and does not participate in logistics.
    #[default]
    Disabled,
}

/// Configuration for a slot.
/// Used when configuring an unconfigured slot or reconfiguring an existing slot.
#[derive(Debug, Clone)]
pub struct SlotConfigParams {
    /// Item type filter for this slot.
    pub item_type: ItemType,
    /// Mode: supply, demand, or disabled.
    pub mode: SlotMode,
    /// Maximum number of items this slot can hold.
    pub capacity: u16,
    /// Minimum batch size before shipping.
    pub min_batch_size: u16,
    /// Maximum batch size per trip (0 = no limit, request full quantity).
    pub max_batch_size: u16,
}

impl SlotConfigParams {
    /// Creates a supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u16, push_enabled: bool) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Creates a demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u16) -> Self {
        Self {
            item_type,
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Sets the minimum batch size.
    pub fn with_min_batch_size(mut self, min_batch_size: u16) -> Self {
        debug_assert!(
            self.max_batch_size == 0 || self.max_batch_size >= min_batch_size,
            "min_batch_size ({min_batch_size}) must be <= max_batch_size ({})",
            self.max_batch_size
        );
        self.min_batch_size = min_batch_size;
        self
    }

    /// Sets the maximum batch size per trip (0 = no limit).
    pub fn with_max_batch_size(mut self, max_batch_size: u16) -> Self {
        debug_assert!(
            max_batch_size == 0 || max_batch_size >= self.min_batch_size,
            "max_batch_size ({max_batch_size}) must be 0 or >= min_batch_size ({})",
            self.min_batch_size
        );
        self.max_batch_size = max_batch_size;
        self
    }
}

/// Result of configuring a slot when items were already present with a different type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DisplacedItems {
    /// The item type that was displaced.
    pub item_type: ItemType,
    /// The number of items displaced.
    pub count: u16,
}

/// Immutable configuration for a slot.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotConfig {
    /// Item type filter. None = unconfigured (rejects all items).
    pub item_type: Option<ItemType>,
    /// Maximum number of items this slot can hold.
    pub capacity: u16,
    /// Mode: supply or demand.
    pub mode: SlotMode,
    /// Minimum batch size before shipping (wait until this many items available).
    pub min_batch_size: u16,
    /// Maximum batch size per trip (0 = no limit, request full quantity).
    pub max_batch_size: u16,
}

impl SlotConfig {
    /// Creates an unconfigured slot with the given capacity.
    /// Unconfigured slots reject all items and do not participate in logistics.
    pub fn unconfigured(capacity: u16) -> Self {
        Self {
            item_type: None,
            capacity,
            mode: SlotMode::Disabled,
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Creates a new supply slot configuration.
    pub fn supply(item_type: ItemType, capacity: u16, push_enabled: bool) -> Self {
        Self {
            item_type: Some(item_type),
            capacity,
            mode: SlotMode::Supply { push_enabled },
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Creates a new demand slot configuration.
    pub fn demand(item_type: ItemType, capacity: u16) -> Self {
        Self {
            item_type: Some(item_type),
            capacity,
            mode: SlotMode::Demand,
            min_batch_size: 1,
            max_batch_size: 0,
        }
    }

    /// Sets the minimum batch size for shipping. A value of `0` is treated
    /// as `1` by demand generation (a request always ships at least one
    /// item), so it can never produce a zero-quantity request or stall the
    /// demand-gen loop.
    pub fn with_min_batch_size(mut self, min_batch_size: u16) -> Self {
        debug_assert!(
            self.max_batch_size == 0 || self.max_batch_size >= min_batch_size,
            "min_batch_size ({min_batch_size}) must be <= max_batch_size ({})",
            self.max_batch_size
        );
        self.min_batch_size = min_batch_size;
        self
    }

    /// Sets the maximum batch size per trip (0 = no limit).
    pub fn with_max_batch_size(mut self, max_batch_size: u16) -> Self {
        debug_assert!(
            max_batch_size == 0 || max_batch_size >= self.min_batch_size,
            "max_batch_size ({max_batch_size}) must be 0 or >= min_batch_size ({})",
            self.min_batch_size
        );
        self.max_batch_size = max_batch_size;
        self
    }

    /// Returns true if this slot is configured (has an item type filter).
    pub fn is_configured(&self) -> bool {
        self.item_type.is_some()
    }

    /// Returns true if this slot accepts the given item type.
    /// Unconfigured slots (item_type = None) reject all items.
    pub fn accepts_item(&self, item: ItemType) -> bool {
        self.item_type == Some(item)
    }

    /// Returns true if this is a supply slot.
    pub fn is_supply(&self) -> bool {
        matches!(self.mode, SlotMode::Supply { .. })
    }

    /// Returns true if this is a demand slot.
    pub fn is_demand(&self) -> bool {
        matches!(self.mode, SlotMode::Demand)
    }

    /// Returns true if push is enabled (only meaningful for supply slots).
    pub fn is_push_enabled(&self) -> bool {
        matches!(self.mode, SlotMode::Supply { push_enabled: true })
    }
}

// =============================================================================
// Bank Configuration
// =============================================================================

// The transport mode-config lives in `factory-spatial` (closed-core
// boundary: it is the conservation-invariant RHS;
// consumer-domain). Callers import it from `factory-spatial`.

/// Immutable configuration for a slot bank — substrate-only.
///
/// The transport-agent-count slice
/// (the local + global agent counts, in the transport mode-config) lives
/// on the consumer's per-segment spatial index (closed-core
/// boundary), and so does the trip-energy `power_source` link
/// (GH #191 — a bank carries no core energy state; trip energy is a
/// segment `PowerBufferArrays` row the spatial addon links). `SlotBankConfig`
/// carries only the substrate fields that core's per-tick simulation
/// reads (slots — port logic; slot-limit config id — port logic).
///
/// `Default` is derived so that `SlotBankArrays::remove_slot_bank`
/// can swap in `SlotBankConfig::default()` on tombstone, freeing the
/// `slots` heap without needing to enumerate every field. Any future
/// heap-owning field added here is automatically cleared on removal.
#[derive(Debug, Clone, Default, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotBankConfig {
    /// Slot configurations for this bank.
    pub slots: Vec<SlotConfig>,
    /// Slot limit config ID for connection buffer item limits.
    pub slot_limit_config_id: SlotLimitConfigId,
}

impl SlotBankConfig {
    /// Creates a new bank configuration with the given slots.
    pub fn new(slots: Vec<SlotConfig>, slot_limit_config_id: SlotLimitConfigId) -> Self {
        Self {
            slots,
            slot_limit_config_id,
        }
    }

    // There are intentionally no agent-count builders here
    // (closed-core boundary). Set the agent counts via the
    // wire-spec's builders instead — the wire-spec carries the
    // spatial-side agent-count fields directly. Likewise no energy
    // builders: link a segment power buffer via the spatial
    // power-source op instead (GH #191).
}
