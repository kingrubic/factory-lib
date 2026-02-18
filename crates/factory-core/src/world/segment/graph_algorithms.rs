//! Graph algorithms for execution order computation.
//!
//! Contains Tarjan's SCC algorithm and condensation DAG analysis used
//! for computing batch execution order.

use std::collections::HashSet;

/// Tarjan's algorithm for finding strongly connected components.
///
/// Returns SCCs in reverse topological order (sinks first).
///
/// Uses an iterative implementation with an explicit call stack to avoid
/// O(V) recursion depth that could overflow on large segments.
pub(crate) fn tarjan_scc(graph: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = graph.len();
    let mut index_counter: usize = 0;
    let mut stack: Vec<usize> = Vec::new();
    let mut on_stack = vec![false; n];
    let mut index = vec![usize::MAX; n];
    let mut lowlink = vec![usize::MAX; n];
    let mut sccs: Vec<Vec<usize>> = Vec::new();

    // Explicit call stack: (vertex, neighbor_index).
    // When neighbor_index == 0, the vertex is being visited for the first time.
    // When neighbor_index > 0, we're resuming after a recursive call returned.
    let mut call_stack: Vec<(usize, usize)> = Vec::new();

    for root in 0..n {
        if index[root] != usize::MAX {
            continue;
        }

        // Start iterative DFS from root
        call_stack.push((root, 0));

        while let Some(&mut (v, ref mut ni)) = call_stack.last_mut() {
            if *ni == 0 {
                // First visit: initialize vertex
                index[v] = index_counter;
                lowlink[v] = index_counter;
                index_counter += 1;
                stack.push(v);
                on_stack[v] = true;
            }

            if *ni < graph[v].len() {
                let w = graph[v][*ni];
                *ni += 1;

                if index[w] == usize::MAX {
                    // Tree edge: "recurse" into w
                    call_stack.push((w, 0));
                } else if on_stack[w] {
                    // Back edge: update lowlink
                    lowlink[v] = lowlink[v].min(index[w]);
                }
            } else {
                // All neighbors processed: check if v is an SCC root
                if lowlink[v] == index[v] {
                    let mut scc = Vec::new();
                    loop {
                        let w = stack.pop().unwrap();
                        on_stack[w] = false;
                        scc.push(w);
                        if w == v {
                            break;
                        }
                    }
                    sccs.push(scc);
                }

                // Pop this frame and propagate lowlink to parent
                call_stack.pop();
                if let Some(&(parent, _)) = call_stack.last() {
                    lowlink[parent] = lowlink[parent].min(lowlink[v]);
                }
            }
        }
    }

    sccs
}

/// Result of SCC analysis on the condensation DAG.
///
/// Contains all the information needed for both execution order flattening
/// and batch schedule construction, computed in a single BFS traversal.
pub(crate) struct SccAnalysis {
    /// Mapping from vertex index to SCC index.
    pub vertex_to_scc: Vec<usize>,
    /// Topologically sorted SCC indices (deterministic by min vertex ID).
    pub sorted_sccs: Vec<usize>,
    /// Layer index for each SCC (longest-path from sources).
    pub scc_layers: Vec<usize>,
}

/// Analyzes the SCC condensation DAG in a single BFS traversal.
///
/// Builds the condensation DAG once, then runs a modified Kahn's algorithm
/// that simultaneously computes:
/// - Topological order of SCCs (deterministic by minimum vertex ID)
/// - Layer assignment for each SCC (longest-path from sources)
///
/// Returns `None` if there are no SCCs (empty graph).
pub(crate) fn analyze_scc_dag(graph: &[Vec<usize>], sccs: &[Vec<usize>]) -> Option<SccAnalysis> {
    if sccs.is_empty() {
        return None;
    }

    use std::collections::VecDeque;

    let scc_count = sccs.len();

    // 1. Build vertex_to_scc mapping (once)
    let mut vertex_to_scc = vec![0usize; graph.len()];
    for (scc_idx, scc) in sccs.iter().enumerate() {
        for &v in scc {
            vertex_to_scc[v] = scc_idx;
        }
    }

    // 2. Build condensation DAG and predecessor list (once)
    let mut dag: Vec<HashSet<usize>> = vec![HashSet::new(); scc_count];
    let mut preds: Vec<Vec<usize>> = vec![Vec::new(); scc_count];
    for (v, neighbors) in graph.iter().enumerate() {
        let v_scc = vertex_to_scc[v];
        for &w in neighbors {
            let w_scc = vertex_to_scc[w];
            if v_scc != w_scc && dag[v_scc].insert(w_scc) {
                preds[w_scc].push(v_scc);
            }
        }
    }

    // 3. Compute in-degrees
    let mut in_degree = vec![0usize; scc_count];
    for succs in &dag {
        for &s in succs {
            in_degree[s] += 1;
        }
    }

    // 4. Single Kahn's traversal: emit topological order + compute layers
    let mut scc_layers = vec![0usize; scc_count];
    let mut sorted_sccs = Vec::with_capacity(scc_count);

    // Initialize queue with sources, sorted by min vertex for determinism
    let mut queue: VecDeque<usize> = (0..scc_count).filter(|&i| in_degree[i] == 0).collect();
    let mut queue_vec: Vec<usize> = queue.drain(..).collect();
    queue_vec.sort_by_key(|&scc_idx| sccs[scc_idx].iter().min().copied().unwrap_or(usize::MAX));
    queue = queue_vec.into_iter().collect();

    while let Some(scc_idx) = queue.pop_front() {
        sorted_sccs.push(scc_idx);

        // Layer = 1 + max(predecessor layers)
        // Since we process in topological order, all predecessors are already finalized
        if let Some(max_pred) = preds[scc_idx].iter().map(|&p| scc_layers[p]).max() {
            scc_layers[scc_idx] = max_pred + 1;
        }

        // Collect successors and sort for determinism
        let mut successors: Vec<usize> = dag[scc_idx].iter().copied().collect();
        successors
            .sort_by_key(|&succ_scc| sccs[succ_scc].iter().min().copied().unwrap_or(usize::MAX));

        for succ_scc in successors {
            in_degree[succ_scc] -= 1;
            if in_degree[succ_scc] == 0 {
                // Insert in sorted position for determinism
                let insert_pos = queue
                    .iter()
                    .position(|&q_scc| {
                        sccs[q_scc].iter().min().copied().unwrap_or(usize::MAX)
                            > sccs[succ_scc].iter().min().copied().unwrap_or(usize::MAX)
                    })
                    .unwrap_or(queue.len());
                queue.insert(insert_pos, succ_scc);
            }
        }
    }

    Some(SccAnalysis {
        vertex_to_scc,
        sorted_sccs,
        scc_layers,
    })
}
