//! GH #157 (follow-up reshape) — `Universe::for_each_segment_parallel`.
//!
//! The parallel-visit seam scopes work **per segment** and owns the
//! segment→worker partition (the same one as the wave), so consumers
//! get the wave's cache affinity by construction instead of
//! duplicating the partition by caller discipline. Pins:
//!
//! 1. every segment is visited exactly once per call;
//! 2. per-segment thread assignment is STICKY across calls (segment X
//!    always lands on the same OS thread — the affinity contract);
//! 3. the assignment follows the shared partition: segments in the
//!    same bin share a thread, segments in different bins do not
//!    (2 workers, both bins populated).

use std::collections::HashMap;
use std::sync::Mutex;
use std::thread::{self, ThreadId};

use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_types::SegmentId;

#[test]
fn for_each_segment_parallel_visits_once_with_sticky_wave_affinity() {
    const WORKERS: usize = 2;
    const SEGMENTS: usize = 8;
    const CALLS: usize = 6;

    let mut universe = Universe::new_with_threads(WORKERS);
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let mut ids: Vec<SegmentId> = Vec::with_capacity(SEGMENTS);
    for _ in 0..SEGMENTS {
        ids.push(
            universe
                .add_segment(world, SegmentBuilder::new().build())
                .expect("add segment"),
        );
    }

    let observed: Mutex<HashMap<SegmentId, Vec<ThreadId>>> = Mutex::new(HashMap::new());
    for _ in 0..CALLS {
        let visited_this_call: Mutex<Vec<SegmentId>> = Mutex::new(Vec::new());
        universe.for_each_segment_parallel(&|id, _segment| {
            visited_this_call.lock().unwrap().push(id);
            observed
                .lock()
                .unwrap()
                .entry(id)
                .or_default()
                .push(thread::current().id());
        });

        // 1. Exactly-once coverage per call.
        let mut visited = visited_this_call.into_inner().unwrap();
        visited.sort();
        let mut expected = ids.clone();
        expected.sort();
        assert_eq!(
            visited, expected,
            "every segment must be visited exactly once per call"
        );
    }

    let observed = observed.into_inner().unwrap();

    // 2. Stickiness: each segment's thread history is constant.
    let mut thread_for_segment: HashMap<SegmentId, ThreadId> = HashMap::new();
    for (&id, history) in &observed {
        assert_eq!(history.len(), CALLS, "segment {id:?}: missing samples");
        let first = history[0];
        assert!(
            history.iter().all(|&t| t == first),
            "segment {id:?} migrated threads across calls: {history:?}"
        );
        thread_for_segment.insert(id, first);
    }

    // 3. Partition consistency: same bin ⇔ same thread (the seam's
    //    bins are `idx % worker_count`, shared with the wave — pinned
    //    here through the observable thread assignment, not by naming
    //    the partition in the test).
    for &a in &ids {
        for &b in &ids {
            let same_bin = a.idx() % WORKERS == b.idx() % WORKERS;
            let same_thread = thread_for_segment[&a] == thread_for_segment[&b];
            assert_eq!(
                same_bin, same_thread,
                "partition mismatch for {a:?} vs {b:?}: same_bin={same_bin}, \
                 same_thread={same_thread}"
            );
        }
    }
}
