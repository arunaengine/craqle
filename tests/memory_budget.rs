//! Checks the memory of many live default stores, and of the query index with long texts.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

#[cfg(feature = "sqlite")]
#[allow(dead_code)]
#[path = "../benches/allocation.rs"]
mod allocation;

use craqle::CraqleNode;

#[test]
fn many_default_stores() {
    let directory = tempfile::tempdir().unwrap();
    let nodes = (0..40)
        .map(|index| CraqleNode::open(directory.path().join(index.to_string())).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(nodes.len(), 40);
}

#[cfg(feature = "sqlite")]
mod long_texts {
    use std::path::Path;
    use std::process::Command;

    use craqle::commonstorage::{Database, DatabaseKind, OpenOptions};
    use craqle::{
        AllowAllAuthorizer, CraqleNode, CraqleOptions, CraqleRequestDurability, EncodedTerm,
        GraphId, MaterializedQuadChange, QuadWrite, SearchStorage, SharedStore,
    };

    use crate::allocation::AllocationInterval;

    const TERMS: usize = 128;
    const TEXT_BYTES: usize = 128 * 1_024;
    const ALONE: &str = "CRAQLE_MEMORY_ALONE";

    fn open_database(folder: &Path) -> Database {
        let kind = DatabaseKind::Sqlite;
        Database::open(kind, folder.join("rows"), OpenOptions::default()).unwrap()
    }

    fn open_node(database: &Database) -> CraqleNode {
        let shared = SharedStore {
            database: database.clone(),
            prefix: "graphs/",
            search_folder: Path::new("unused"),
        };
        let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
        CraqleNode::open_shared(shared, options).unwrap()
    }

    fn long_quad(graph: &GraphId, index: usize) -> MaterializedQuadChange {
        let term = |name: &str| EncodedTerm(format!("<urn:test:{name}>"));
        MaterializedQuadChange::Insert {
            graph: graph.clone(),
            subject: term("subject"),
            predicate: term("predicate"),
            object: EncodedTerm(format!("\"{index} {}\"", "x".repeat(TEXT_BYTES))),
        }
    }

    /// An opening settles a deletion whose terms have long texts, for which it needs only their ids.
    #[test]
    fn deletion_spares_memory() {
        if std::env::var_os(ALONE).is_none() {
            // The counter counts for a whole process, so the check gets one of its own.
            let mut child = Command::new(std::env::current_exe().unwrap());
            child.args(["long_texts::deletion_spares_memory", "--exact"]);
            assert!(child.env(ALONE, "1").status().unwrap().success());
            return;
        }
        let folder = tempfile::tempdir().unwrap();
        let graph = GraphId::new("urn:test:long-texts");
        let database = open_database(folder.path());
        let node = open_node(&database);
        for index in 0..TERMS {
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            let write = QuadWrite {
                graph: &graph,
                changes: vec![long_quad(&graph, index)],
                durability: CraqleRequestDurability::WalAlreadyDurable,
                actor: None,
            };
            let mut writer = change.stage(&mut tx);
            writer.apply_changes(&AllowAllAuthorizer, write).unwrap();
            tx.commit().unwrap();
            let _ = change.publish();
        }
        node.wait_query_index().unwrap();
        let mut change = node.begin_change([graph.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        let mut writer = change.stage(&mut tx);
        writer.delete_graph(&AllowAllAuthorizer, &graph).unwrap();
        // Without the node nobody settles the deletion, and the close takes the rows out of memory.
        drop(node);
        tx.commit().unwrap();
        drop(change);
        database.close().unwrap();

        let database = open_database(folder.path());
        let interval = AllocationInterval::begin();
        let node = open_node(&database);
        let peak = interval.finish().peak_delta_bytes;
        assert!(!node.contains_graph(&graph).unwrap());
        assert!(peak < TERMS * TEXT_BYTES / 2, "{peak} bytes at once");
    }
}
