use crate::logistics::{Belt, Stack};
use crate::types::Runnable;

/// A splitter that interacts directly with belts instead of intermediate buffers.
/// Belts are grouped into priority and round-robin (RR) sets for both inputs and outputs.
/// Priority groups are processed greedily in order, while RR groups advance internal indices
/// to maintain round-robin fairness between ticks.
///
/// The splitter holds mutable references to belts and is tied to their lifetime.
#[derive(Debug)]
pub struct Splitter<'a> {
    priority_inputs: Vec<&'a mut Belt>,
    rr_inputs: Vec<&'a mut Belt>,
    priority_outputs: Vec<&'a mut Belt>,
    rr_outputs: Vec<&'a mut Belt>,
    input_rr_index: usize,
    output_rr_index: usize,
}

impl<'a> Splitter<'a> {
    /// Creates a new splitter with the given belt references.
    pub fn new(
        priority_inputs: Vec<&'a mut Belt>,
        rr_inputs: Vec<&'a mut Belt>,
        priority_outputs: Vec<&'a mut Belt>,
        rr_outputs: Vec<&'a mut Belt>,
    ) -> Self {
        Self {
            priority_inputs,
            rr_inputs,
            priority_outputs,
            rr_outputs,
            input_rr_index: 0,
            output_rr_index: 0,
        }
    }

    /// Creates a new splitter with the given belt references and initial round-robin indices.
    /// This is used when restoring a splitter's state from a previous run.
    pub fn new_with_indices(
        priority_inputs: Vec<&'a mut Belt>,
        rr_inputs: Vec<&'a mut Belt>,
        priority_outputs: Vec<&'a mut Belt>,
        rr_outputs: Vec<&'a mut Belt>,
        input_rr_index: usize,
        output_rr_index: usize,
    ) -> Self {
        Self {
            priority_inputs,
            rr_inputs,
            priority_outputs,
            rr_outputs,
            input_rr_index,
            output_rr_index,
        }
    }

    /// Returns the current round-robin indices (input, output).
    pub fn rr_indices(&self) -> (usize, usize) {
        (self.input_rr_index, self.output_rr_index)
    }

    /// Runs a single tick of the splitter. Only the belt ends are touched: items are read from
    /// the head of input belts and appended to the tail of output belts.
    /// Priority inputs feed priority outputs first, then RR outputs. Round-robin inputs fill
    /// any remaining priority outputs before participating in RR distribution.
    fn run_once(&mut self) {
        if self.rr_inputs.is_empty() {
            self.input_rr_index = 0;
        } else if self.input_rr_index >= self.rr_inputs.len() {
            self.input_rr_index %= self.rr_inputs.len();
        }

        if self.rr_outputs.is_empty() {
            self.output_rr_index = 0;
        } else if self.output_rr_index >= self.rr_outputs.len() {
            self.output_rr_index %= self.rr_outputs.len();
        }

        self.drain_priority_inputs();
        self.drain_rr_inputs_to_priority();
        self.drain_rr_inputs_to_rr();
    }

    fn drain_priority_inputs(&mut self) {
        // Process priority inputs one at a time to work around borrow checker
        for input_idx in 0..self.priority_inputs.len() {
            loop {
                let Some((stack, _)) = self.priority_inputs[input_idx].peek_front_stack() else {
                    break;
                };

                if !self.try_assign_full(&stack) {
                    break;
                }

                let removed = self.priority_inputs[input_idx].remove_item();
                debug_assert!(removed.is_some());
            }
        }
    }

    fn drain_rr_inputs_to_priority(&mut self) {
        if self.priority_outputs.is_empty() {
            return;
        }

        let mut progress = true;
        while progress {
            progress = false;
            for input_idx in 0..self.rr_inputs.len() {
                loop {
                    let Some((stack, _)) = self.rr_inputs[input_idx].peek_front_stack() else {
                        break;
                    };

                    if !self.try_assign_priority(&stack) {
                        break;
                    }

                    let removed = self.rr_inputs[input_idx].remove_item();
                    debug_assert!(removed.is_some());
                    progress = true;
                }
            }
        }
    }

    fn drain_rr_inputs_to_rr(&mut self) {
        let input_len = self.rr_inputs.len();
        if input_len == 0 || self.rr_outputs.is_empty() {
            return;
        }

        if self.input_rr_index >= input_len {
            self.input_rr_index %= input_len;
        }

        let mut progress = true;
        while progress {
            progress = false;

            for _ in 0..input_len {
                let idx = self.input_rr_index;

                let assigned = if let Some((stack, _)) = self.rr_inputs[idx].peek_front_stack() {
                    self.try_assign_rr(&stack)
                } else {
                    false
                };

                if assigned {
                    let removed = self.rr_inputs[idx].remove_item();
                    debug_assert!(removed.is_some());
                    progress = true;
                }

                self.input_rr_index = (self.input_rr_index + 1) % input_len;
            }
        }
    }

    fn try_assign_full(&mut self, stack: &Stack) -> bool {
        if self.try_assign_priority(stack) {
            return true;
        }

        self.try_assign_rr(stack)
    }

    fn try_assign_priority(&mut self, stack: &Stack) -> bool {
        let item_type = stack.item_type;
        let item_count = stack.item_count;

        for output in self.priority_outputs.iter_mut() {
            if output.add_item(Stack::new(item_type, item_count)) {
                return true;
            }
        }

        false
    }

    fn try_assign_rr(&mut self, stack: &Stack) -> bool {
        let len = self.rr_outputs.len();
        if len == 0 {
            return false;
        }

        if self.output_rr_index >= len {
            self.output_rr_index %= len;
        }

        let item_type = stack.item_type;
        let item_count = stack.item_count;

        for offset in 0..len {
            let idx = (self.output_rr_index + offset) % len;
            if self.rr_outputs[idx].add_item(Stack::new(item_type, item_count)) {
                self.output_rr_index = (idx + 1) % len;
                return true;
            }
        }

        false
    }
}

impl Runnable for Splitter<'_> {
    /// Advances the splitter by a single tick.
    /// Belts need to be run separately - without running the belts, no new items
    /// will arrive at the splitter inputs, and no items will be moved along the
    /// belts after being output by the splitter.
    fn run(&mut self) {
        self.run_once();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ITEM_WIDTH;

    fn stack(item_type: u16, item_count: u16) -> Stack {
        Stack::new(item_type, item_count)
    }

    #[test]
    fn priority_input_to_priority_output() {
        let mut input = Belt::new(ITEM_WIDTH, 1);
        let mut output = Belt::new(ITEM_WIDTH * 2, 1);

        assert!(input.add_item(stack(10, 3)));

        let mut splitter = Splitter::new(vec![&mut input], vec![], vec![&mut output], vec![]);

        splitter.run();

        drop(splitter);

        assert!(input.is_empty());
        assert_eq!(output.item_count(), 1);
    }

    #[test]
    fn priority_input_round_robins_outputs() {
        let mut input_a = Belt::new(ITEM_WIDTH, 1);
        let mut input_b = Belt::new(ITEM_WIDTH, 1);
        let mut output_a = Belt::new(ITEM_WIDTH, 1);
        let mut output_b = Belt::new(ITEM_WIDTH, 1);

        // Use two priority inputs, each with one item at the front
        assert!(input_a.add_item(stack(1, 1)));
        assert!(input_b.add_item(stack(1, 1)));

        {
            let mut splitter = Splitter::new(
                vec![&mut input_a, &mut input_b],
                vec![],
                vec![],
                vec![&mut output_a, &mut output_b],
            );

            splitter.run();
        }

        assert!(input_a.is_empty());
        assert!(input_b.is_empty());
        assert_eq!(output_a.item_count(), 1);
        assert_eq!(output_b.item_count(), 1);
    }

    #[test]
    fn rr_inputs_fill_priority_outputs_first() {
        let mut input_a = Belt::new(ITEM_WIDTH, 1);
        let mut input_b = Belt::new(ITEM_WIDTH, 1);
        let mut priority_output_a = Belt::new(ITEM_WIDTH, 1);
        let mut priority_output_b = Belt::new(ITEM_WIDTH, 1);

        assert!(input_a.add_item(stack(5, 1)));
        assert!(input_b.add_item(stack(5, 1)));

        {
            let mut splitter = Splitter::new(
                vec![],
                vec![&mut input_a, &mut input_b],
                vec![&mut priority_output_a, &mut priority_output_b],
                vec![],
            );

            splitter.run();
        }

        assert!(input_a.is_empty());
        assert!(input_b.is_empty());
        assert_eq!(priority_output_a.item_count(), 1);
        assert_eq!(priority_output_b.item_count(), 1);
    }

    #[test]
    fn rr_inputs_round_robin_to_rr_outputs() {
        let mut input_a = Belt::new(ITEM_WIDTH, 1);
        let mut input_b = Belt::new(ITEM_WIDTH, 1);
        let mut rr_output_a = Belt::new(ITEM_WIDTH, 1);
        let mut rr_output_b = Belt::new(ITEM_WIDTH, 1);

        assert!(input_a.add_item(stack(7, 2)));
        assert!(input_b.add_item(stack(7, 2)));

        {
            let mut splitter = Splitter::new(
                vec![],
                vec![&mut input_a, &mut input_b],
                vec![],
                vec![&mut rr_output_a, &mut rr_output_b],
            );

            splitter.run();
        }

        assert!(input_a.is_empty());
        assert!(input_b.is_empty());
        assert_eq!(rr_output_a.item_count(), 1);
        assert_eq!(rr_output_b.item_count(), 1);
    }

    #[test]
    fn input_stalls_when_outputs_full() {
        let mut input = Belt::new(ITEM_WIDTH, 1);
        let mut output = Belt::new(ITEM_WIDTH, 1);

        assert!(input.add_item(stack(3, 2)));
        assert!(output.add_item(stack(3, 2)));

        {
            let mut splitter = Splitter::new(vec![&mut input], vec![], vec![&mut output], vec![]);

            splitter.run();
        }

        assert_eq!(input.item_count(), 1);
        assert_eq!(output.item_count(), 1);
    }
}
