# Safe Borrowing Patterns

**Never use `unsafe` for multiple mutable borrows.** Use these safe patterns:

## Multiple indices from a Vec/slice
Use `split_at_mut` iteratively:
```rust
let mut indices = [(2, Tag::A), (5, Tag::B), (7, Tag::C)];
indices.sort_by_key(|(idx, _)| *idx);

let mut remaining = slice;
let mut offset = 0;
for (idx, tag) in indices {
    let local_idx = idx - offset;
    let (left, right) = remaining.split_at_mut(local_idx + 1);
    let item_ref = &mut left[local_idx];
    // use item_ref...
    remaining = right;
    offset = idx + 1;
}
```

## Connection pairs from FactoryArrays
Use the dedicated `connection_pair_mut` method:
```rust
let (output_conn, input_conn) = factory_arrays.connection_pair_mut(
    from_id, from_index,
    to_id, to_index,
);
```

## Destructure before closure for disjoint field borrows
Rust's borrow checker doesn't do field-level tracking through `self` inside closures. Destructure fields into separate references before the closure:
```rust
// BAD: borrow checker sees &mut self captured by closure
self.map.retain(|_, v| {
    self.other_field.do_something(v); // ERROR: cannot borrow self
    true
});

// GOOD: destructure first, closure captures disjoint fields
let other_field = &mut self.other_field;
self.map.retain(|_, v| {
    other_field.do_something(v); // OK: disjoint borrow
    true
});
```
