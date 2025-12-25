use crate::logistics::Stack;
use crate::logistics::buffer::Buffer;
use crate::types::{ItemType, Ticks};

#[derive(Debug, Clone)]
struct ConnectionState {
    item_limit: u16,
    item_filter: Option<Vec<ItemType>>,
    buffer: Option<Stack>,
    /// Maximum items per tick this connection can transfer.
    /// Derived from attached belt: belt_speed / ITEM_WIDTH.
    /// Default is 1 (conservative estimate).
    max_rate: u16,
}

impl ConnectionState {
    fn new(item_limit: u16, item_filter: Option<Vec<ItemType>>) -> Self {
        Self {
            item_limit,
            item_filter,
            buffer: None,
            max_rate: 1,
        }
    }

    fn with_rate(item_limit: u16, item_filter: Option<Vec<ItemType>>, max_rate: u16) -> Self {
        Self {
            item_limit,
            item_filter,
            buffer: None,
            max_rate: max_rate.max(1),
        }
    }

    fn max_rate(&self) -> u16 {
        self.max_rate
    }

    fn set_max_rate(&mut self, rate: u16) {
        self.max_rate = rate.max(1);
    }

    /// Ticks until this buffer would underflow at max consumption rate.
    /// Returns 0 if the buffer is already empty.
    fn ticks_until_empty(&self) -> Ticks {
        let level = self.buffered_item_count();
        if level == 0 {
            return 0;
        }
        (level.div_ceil(self.max_rate)) as Ticks
    }

    /// Ticks until this buffer would overflow at max production rate.
    /// Returns 0 if the buffer is already full.
    fn ticks_until_full(&self) -> Ticks {
        let headroom = self.max_acceptable_item_count();
        if headroom == 0 {
            return 0;
        }
        (headroom.div_ceil(self.max_rate)) as Ticks
    }

    fn item_filter(&self) -> Option<&[ItemType]> {
        self.item_filter.as_deref()
    }

    fn buffered_item_count(&self) -> u16 {
        self.buffer
            .as_ref()
            .map(|stack| stack.item_count)
            .unwrap_or(0)
    }

    fn is_empty(&self) -> bool {
        self.buffer.is_none()
    }

    fn current_item_type(&self) -> Option<ItemType> {
        self.buffer.as_ref().map(|stack| stack.item_type)
    }

    fn can_take_item_type(&self, item_type: ItemType) -> bool {
        if let Some(filter) = &self.item_filter
            && !filter.contains(&item_type)
        {
            return false;
        }

        if let Some(buffer) = &self.buffer {
            return buffer.item_type == item_type && buffer.item_count < self.item_limit;
        }

        true
    }

    fn can_take_item_count(&self, item_count: u16) -> bool {
        if let Some(buffer) = &self.buffer {
            return (buffer.item_count + item_count) <= self.item_limit;
        }

        item_count <= self.item_limit
    }

    fn can_accept_stack(&self, stack: &Stack) -> bool {
        if let Some(filter) = &self.item_filter
            && !filter.contains(&stack.item_type)
        {
            return false;
        }

        let stack_items = stack.item_count as u32 * stack.multiplicity;
        if stack_items == 0 {
            return true;
        }

        match &self.buffer {
            None => stack_items <= self.item_limit as u32,
            Some(existing) => {
                if existing.item_type != stack.item_type {
                    return false;
                }

                let total = existing.item_count as u32 + stack_items;
                total <= self.item_limit as u32
            }
        }
    }

    fn accept_stack(&mut self, stack: &Stack) -> bool {
        if !self.can_accept_stack(stack) {
            return false;
        }

        let total_items = stack.item_count as u32 * stack.multiplicity;
        match self.buffer.as_mut() {
            Some(existing) => {
                existing.item_count += total_items as u16;
            }
            None => {
                let mut buffer = stack.clone();
                buffer.item_count = total_items as u16;
                buffer.multiplicity = 1;
                self.buffer = Some(buffer);
            }
        }

        true
    }

    fn inc_item_count(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        if let Some(filter) = &self.item_filter
            && !filter.contains(&item_type)
        {
            return item_count;
        }

        let buffer = if let Some(buffer) = self.buffer.as_mut() {
            if buffer.item_type != item_type {
                return item_count;
            }
            buffer
        } else {
            self.buffer = Some(Stack {
                item_type,
                item_count: 0,
                multiplicity: 1,
            });
            self.buffer.as_mut().expect("buffer just initialized")
        };

        let current = buffer.item_count;
        let allowed = self.item_limit - current;
        let amount_to_add = item_count.min(allowed);
        buffer.item_count += amount_to_add;
        item_count - amount_to_add
    }

    fn dec_item_count(&mut self, item_count: u16) -> u16 {
        let buffer = if let Some(buffer) = self.buffer.as_mut() {
            buffer
        } else {
            return item_count;
        };

        let current = buffer.item_count;
        let amount_to_remove = item_count.min(current);
        buffer.item_count -= amount_to_remove;

        if buffer.item_count == 0 {
            self.buffer = None;
        }

        item_count - amount_to_remove
    }

    fn max_acceptable_item_count(&self) -> u16 {
        if let Some(buffer) = &self.buffer {
            self.item_limit - buffer.item_count
        } else {
            self.item_limit
        }
    }

    fn max_acceptable_stacks(&self, stack: &Stack) -> u32 {
        if stack.multiplicity != 1 {
            return 0;
        }

        if let Some(filter) = &self.item_filter
            && !filter.contains(&stack.item_type)
        {
            return 0;
        }

        let per_stack_items = stack.item_count as u32;
        if per_stack_items == 0 {
            return u32::MAX;
        }

        match &self.buffer {
            None => {
                let limit = self.item_limit as u32;
                if per_stack_items > limit {
                    0
                } else {
                    limit / per_stack_items
                }
            }
            Some(existing) => {
                if existing.item_type != stack.item_type {
                    return 0;
                }

                let limit = self.item_limit as u32;
                if existing.item_count as u32 >= limit {
                    return 0;
                }

                let remaining = limit - existing.item_count as u32;
                remaining / per_stack_items
            }
        }
    }
}

pub trait Connection {
    fn item_limit(&self) -> u16;
    fn item_filter(&self) -> Option<&[ItemType]>;
    fn set_item_filter(&mut self, filter: Option<Vec<ItemType>>);
    fn buffered_item_count(&self) -> u16;
    fn is_empty(&self) -> bool;
    fn current_item_type(&self) -> Option<ItemType>;
    fn can_take_item_type(&self, item_type: ItemType) -> bool;
    fn can_take_item_count(&self, item_count: u16) -> bool;
    fn can_accept_stack(&self, stack: &Stack) -> bool;
    fn accept_stack(&mut self, stack: &Stack) -> bool;
    fn inc_item_count(&mut self, item_type: ItemType, item_count: u16) -> u16;
    fn dec_item_count(&mut self, item_count: u16) -> u16;
    fn max_acceptable_item_count(&self) -> u16;
    fn max_acceptable_stacks(&self, stack: &Stack) -> u32;
}

#[derive(Debug, Clone)]
pub struct BufferedInputConnection {
    state: ConnectionState,
}

impl BufferedInputConnection {
    pub fn new(item_limit: u16, item_filter: Option<Vec<ItemType>>) -> Self {
        Self {
            state: ConnectionState::new(item_limit, item_filter),
        }
    }

    pub fn with_rate(item_limit: u16, item_filter: Option<Vec<ItemType>>, max_rate: u16) -> Self {
        Self {
            state: ConnectionState::with_rate(item_limit, item_filter, max_rate),
        }
    }

    pub fn max_rate(&self) -> u16 {
        self.state.max_rate()
    }

    pub fn set_max_rate(&mut self, rate: u16) {
        self.state.set_max_rate(rate);
    }

    /// Ticks until this buffer would underflow at max consumption rate.
    pub fn ticks_until_empty(&self) -> Ticks {
        self.state.ticks_until_empty()
    }

    /// Ticks until this buffer would overflow at max production rate.
    pub fn ticks_until_full(&self) -> Ticks {
        self.state.ticks_until_full()
    }
}

impl Connection for BufferedInputConnection {
    fn item_limit(&self) -> u16 {
        self.state.item_limit
    }

    fn item_filter(&self) -> Option<&[ItemType]> {
        self.state.item_filter()
    }

    fn set_item_filter(&mut self, filter: Option<Vec<ItemType>>) {
        self.state.item_filter = filter;
    }

    fn buffered_item_count(&self) -> u16 {
        self.state.buffered_item_count()
    }

    fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    fn current_item_type(&self) -> Option<ItemType> {
        self.state.current_item_type()
    }

    fn can_take_item_type(&self, item_type: ItemType) -> bool {
        self.state.can_take_item_type(item_type)
    }

    fn can_take_item_count(&self, item_count: u16) -> bool {
        self.state.can_take_item_count(item_count)
    }

    fn can_accept_stack(&self, stack: &Stack) -> bool {
        self.state.can_accept_stack(stack)
    }

    fn accept_stack(&mut self, stack: &Stack) -> bool {
        self.state.accept_stack(stack)
    }

    fn inc_item_count(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        self.state.inc_item_count(item_type, item_count)
    }

    fn dec_item_count(&mut self, item_count: u16) -> u16 {
        self.state.dec_item_count(item_count)
    }

    fn max_acceptable_item_count(&self) -> u16 {
        self.state.max_acceptable_item_count()
    }

    fn max_acceptable_stacks(&self, stack: &Stack) -> u32 {
        self.state.max_acceptable_stacks(stack)
    }
}

impl Buffer for BufferedInputConnection {
    fn buffer_push(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        self.state.inc_item_count(item_type, item_count)
    }

    fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<Stack> {
        if max_stacks == 0 || stack_size == 0 {
            return Vec::new();
        }

        let mut result = Vec::new();
        let mut stacks_remaining = max_stacks;

        while stacks_remaining > 0 {
            let available = self.state.buffered_item_count();
            if available == 0 {
                break;
            }

            let item_type = match self.state.current_item_type() {
                Some(t) => t,
                None => break,
            };

            let to_take = available.min(stack_size);
            let leftover = self.state.dec_item_count(to_take);
            let taken = to_take - leftover;

            if taken > 0 {
                result.push(Stack {
                    item_type,
                    item_count: taken,
                    multiplicity: 1,
                });
                stacks_remaining -= 1;
            } else {
                break;
            }
        }

        result
    }
}

#[derive(Debug, Clone)]
pub struct BufferedOutputConnection {
    state: ConnectionState,
    output_stack_size: u16,
}

impl BufferedOutputConnection {
    pub fn new(
        item_limit: u16,
        output_stack_size: u16,
        item_filter: Option<Vec<ItemType>>,
    ) -> Self {
        debug_assert!(output_stack_size > 0, "output stack size must be non-zero");

        Self {
            state: ConnectionState::new(item_limit, item_filter),
            output_stack_size,
        }
    }

    pub fn with_rate(
        item_limit: u16,
        output_stack_size: u16,
        item_filter: Option<Vec<ItemType>>,
        max_rate: u16,
    ) -> Self {
        debug_assert!(output_stack_size > 0, "output stack size must be non-zero");

        Self {
            state: ConnectionState::with_rate(item_limit, item_filter, max_rate),
            output_stack_size,
        }
    }

    pub fn output_stack_size(&self) -> u16 {
        self.output_stack_size
    }

    pub fn max_rate(&self) -> u16 {
        self.state.max_rate()
    }

    pub fn set_max_rate(&mut self, rate: u16) {
        self.state.set_max_rate(rate);
    }

    /// Ticks until this buffer would underflow at max consumption rate.
    pub fn ticks_until_empty(&self) -> Ticks {
        self.state.ticks_until_empty()
    }

    /// Ticks until this buffer would overflow at max production rate.
    pub fn ticks_until_full(&self) -> Ticks {
        self.state.ticks_until_full()
    }

    pub fn take_output_batch(&mut self, max_stacks: u32) -> Option<OutputBatch> {
        if max_stacks == 0 {
            return None;
        }

        let buffer = self.state.buffer.as_ref()?;
        if buffer.item_count == 0 {
            return None;
        }

        let output_size = self.output_stack_size as u32;
        let mut items_available = buffer.item_count as u32;
        let mut slots_remaining = max_stacks;

        let mut full_stack_count = 0u32;
        if output_size > 0 {
            let possible_full = items_available / output_size;
            full_stack_count = possible_full.min(slots_remaining);
            items_available -= full_stack_count * output_size;
            slots_remaining -= full_stack_count;
        }

        let mut partial_stack_items = 0u16;
        if slots_remaining > 0 && items_available > 0 {
            partial_stack_items = items_available as u16;
        }

        if full_stack_count == 0 && partial_stack_items == 0 {
            return None;
        }

        let consumed_items = (full_stack_count * output_size) + partial_stack_items as u32;

        let full_stack = if full_stack_count > 0 {
            Some(Stack {
                item_type: buffer.item_type,
                item_count: self.output_stack_size,
                multiplicity: full_stack_count,
            })
        } else {
            None
        };

        let partial_stack = if partial_stack_items > 0 {
            Some(Stack {
                item_type: buffer.item_type,
                item_count: partial_stack_items,
                multiplicity: 1,
            })
        } else {
            None
        };

        let remaining = buffer.item_count as u32 - consumed_items;
        if remaining == 0 {
            self.state.buffer = None;
        } else if let Some(existing) = self.state.buffer.as_mut() {
            existing.item_count = remaining as u16;
        }

        Some(OutputBatch {
            full_stack,
            partial_stack,
        })
    }

    pub fn peek_next_output(&self) -> Option<Stack> {
        let buffer = self.state.buffer.as_ref()?;
        let count = buffer.item_count.min(self.output_stack_size);

        if count == 0 {
            return None;
        }

        Some(Stack {
            item_type: buffer.item_type,
            item_count: count,
            multiplicity: 1,
        })
    }

    pub fn take_next_output(&mut self) -> Option<Stack> {
        let count;
        {
            let buffer = self.state.buffer.as_ref()?;
            if buffer.item_count == 0 {
                return None;
            }
            count = buffer.item_count.min(self.output_stack_size);
        }

        let mut buffer = self.state.buffer.take().expect("buffer existed");
        let emitted = Stack {
            item_type: buffer.item_type,
            item_count: count,
            multiplicity: 1,
        };

        buffer.item_count -= count;
        if buffer.item_count > 0 {
            buffer.multiplicity = 1;
            self.state.buffer = Some(buffer);
        }

        Some(emitted)
    }
}

impl Connection for BufferedOutputConnection {
    fn item_limit(&self) -> u16 {
        self.state.item_limit
    }

    fn item_filter(&self) -> Option<&[ItemType]> {
        self.state.item_filter()
    }

    fn set_item_filter(&mut self, filter: Option<Vec<ItemType>>) {
        self.state.item_filter = filter;
    }

    fn buffered_item_count(&self) -> u16 {
        self.state.buffered_item_count()
    }

    fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    fn current_item_type(&self) -> Option<ItemType> {
        self.state.current_item_type()
    }

    fn can_take_item_type(&self, item_type: ItemType) -> bool {
        self.state.can_take_item_type(item_type)
    }

    fn can_take_item_count(&self, item_count: u16) -> bool {
        self.state.can_take_item_count(item_count)
    }

    fn can_accept_stack(&self, stack: &Stack) -> bool {
        self.state.can_accept_stack(stack)
    }

    fn accept_stack(&mut self, stack: &Stack) -> bool {
        self.state.accept_stack(stack)
    }

    fn inc_item_count(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        self.state.inc_item_count(item_type, item_count)
    }

    fn dec_item_count(&mut self, item_count: u16) -> u16 {
        self.state.dec_item_count(item_count)
    }

    fn max_acceptable_item_count(&self) -> u16 {
        self.state.max_acceptable_item_count()
    }

    fn max_acceptable_stacks(&self, stack: &Stack) -> u32 {
        self.state.max_acceptable_stacks(stack)
    }
}

impl Buffer for BufferedOutputConnection {
    fn buffer_push(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        self.state.inc_item_count(item_type, item_count)
    }

    fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<Stack> {
        if max_stacks == 0 || stack_size == 0 {
            return Vec::new();
        }

        let mut result = Vec::new();
        let mut stacks_remaining = max_stacks;

        // Use the configured output_stack_size, but cap at requested stack_size
        let effective_stack_size = self.output_stack_size.min(stack_size);

        while stacks_remaining > 0 {
            let available = self.state.buffered_item_count();
            if available == 0 {
                break;
            }

            let item_type = match self.state.current_item_type() {
                Some(t) => t,
                None => break,
            };

            let to_take = available.min(effective_stack_size);
            let leftover = self.state.dec_item_count(to_take);
            let taken = to_take - leftover;

            if taken > 0 {
                result.push(Stack {
                    item_type,
                    item_count: taken,
                    multiplicity: 1,
                });
                stacks_remaining -= 1;
            } else {
                break;
            }
        }

        result
    }
}

#[derive(Debug, Clone)]
pub struct OutputBatch {
    pub full_stack: Option<Stack>,
    pub partial_stack: Option<Stack>,
}

impl OutputBatch {
    pub fn num_stacks(&self) -> u32 {
        let mut used = 0;
        if let Some(full) = &self.full_stack {
            used += full.multiplicity;
        }
        if self.partial_stack.is_some() {
            used += 1;
        }
        used
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_stack(item_type: u16, count: u16) -> Stack {
        Stack::new(item_type, count)
    }

    #[test]
    fn accept_stack_respects_limit_and_type_for_output() {
        let mut connection = BufferedInputConnection::new(10, None);

        let stack_a = sample_stack(1, 6);
        let stack_a_small = sample_stack(1, 4);
        let stack_b = sample_stack(2, 1);

        assert!(connection.accept_stack(&stack_a));
        assert_eq!(connection.buffered_item_count(), 6);

        assert!(connection.accept_stack(&stack_a_small));
        assert_eq!(connection.buffered_item_count(), 10);

        assert!(!connection.accept_stack(&sample_stack(1, 1)));
        assert!(!connection.accept_stack(&stack_b));
    }

    #[test]
    fn item_filter_blocks_disallowed_items_for_input() {
        let mut connection = BufferedOutputConnection::new(5, 3, Some(vec![1]));

        assert!(connection.accept_stack(&sample_stack(1, 2)));
        assert_eq!(connection.buffered_item_count(), 2);
        assert!(!connection.accept_stack(&sample_stack(2, 1)));
    }

    #[test]
    fn inc_item_count_respects_item_filter() {
        let mut connection = BufferedInputConnection::new(5, Some(vec![1]));

        let leftover = connection.inc_item_count(2, 3);
        assert_eq!(leftover, 3);
        assert_eq!(connection.buffered_item_count(), 0);
    }

    #[test]
    fn can_take_item_type_considers_existing_buffer_type_with_filter() {
        let mut connection = BufferedOutputConnection::new(5, 3, Some(vec![1, 2]));
        connection.inc_item_count(1, 2);

        assert!(!connection.can_take_item_type(2));
        assert!(connection.can_take_item_type(1));
    }

    #[test]
    fn accept_stack_counts_multiplicity() {
        let mut connection = BufferedInputConnection::new(10, None);
        let mut stack = sample_stack(1, 2);
        stack.multiplicity = 3;

        assert!(connection.accept_stack(&stack));
        assert_eq!(connection.buffered_item_count(), 6);
    }

    #[test]
    fn ticks_until_empty_rounds_up() {
        let mut connection = BufferedInputConnection::with_rate(10, None, 4);
        connection.inc_item_count(1, 1);

        assert_eq!(connection.ticks_until_empty(), 1);
        assert_eq!(
            BufferedInputConnection::with_rate(10, None, 4).ticks_until_empty(),
            0
        );
    }

    #[test]
    fn ticks_until_full_rounds_up() {
        let mut connection = BufferedOutputConnection::with_rate(10, 1, None, 4);
        assert_eq!(connection.ticks_until_full(), 3);

        connection.inc_item_count(1, 10);
        assert_eq!(connection.ticks_until_full(), 0);
    }

    #[test]
    fn taking_output_consumes_items() {
        let mut connection = BufferedOutputConnection::new(6, 2, None);
        assert!(connection.accept_stack(&sample_stack(3, 5)));

        let first = connection.take_next_output().expect("stack available");
        assert_eq!(first.item_type, 3);
        assert_eq!(first.item_count, 2);
        assert_eq!(connection.buffered_item_count(), 3);

        let second = connection.take_next_output().expect("stack available");
        assert_eq!(second.item_count, 2);
        assert_eq!(connection.buffered_item_count(), 1);

        let third = connection.take_next_output().expect("stack available");
        assert_eq!(third.item_count, 1);
        assert!(connection.is_empty());
    }
}
