//! Compares metadata persistence costs under Fjall durability policies.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

#[path = "../support.rs"]
mod support;

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::{Duration, Instant};

    use commonstorage::{
        Database, DatabaseKind, Durability, Keyspace, KeyspaceOptions, OpenOptions,
    };
    use craqle::*;

    use crate::support::{env_usize, public_policy, writer_auth};

    #[test]
    #[ignore = "diagnostic probe for Craqle/Fjall durability policy latency"]
    fn durability_metadata_probe() {
        let samples = env_usize("CRAQLE_FJALL_DURABILITY_PROBE_SAMPLES", 5);
        let subwrites = env_usize("CRAQLE_FJALL_DURABILITY_PROBE_SUBWRITES", 4);
        assert!(samples > 0, "samples must be > 0");
        assert!(subwrites > 0, "subwrites must be > 0");

        let root = probe_tempdir("craqle-fjall-durability-probe");

        let node_dir = root.path().join("craqle-node");
        let node = CraqleNode::open(&node_dir).unwrap();
        probe_metadata_ops("craqle-node-central-syncdata", &node, samples);

        probe_fjall(LowProbe {
            label: "low-level-syncall-per-subwrite",
            path: &root.path().join("low-level-syncall"),
            samples,
            subwrites,
            subwrite_persist: Durability::SyncAll,
            central_persist: None,
        });
        probe_fjall(LowProbe {
            label: "low-level-buffer-no-central-persist",
            path: &root.path().join("low-level-buffer-no-persist"),
            samples,
            subwrites,
            subwrite_persist: Durability::Buffer,
            central_persist: None,
        });
        probe_fjall(LowProbe {
            label: "low-level-buffer-central-syncdata",
            path: &root.path().join("low-level-buffer-syncdata"),
            samples,
            subwrites,
            subwrite_persist: Durability::Buffer,
            central_persist: Some(Durability::SyncData),
        });
    }

    fn probe_metadata_ops(label: &str, node: &CraqleNode, samples: usize) {
        let writer = writer_auth();
        let mut create_latencies = Vec::with_capacity(samples);
        let mut policy_latencies = Vec::with_capacity(samples);

        for sample in 0..samples {
            let graph = GraphId::new(&format!("urn:perf:fjall-durability:crate:{sample}"));

            let create_start = Instant::now();
            node.create_crate(
                &writer,
                CreateCrateRequest::new(
                    graph.clone(),
                    format!("Fjall Durability Probe {sample}"),
                    "Craqle metadata durability policy probe",
                    "2026-01-01",
                    Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                    public_policy(),
                ),
            )
            .unwrap();
            create_latencies.push(create_start.elapsed());

            let policy = GraphPolicy {
                public: sample % 2 == 0,
                permission_paths: vec!["/tests/public".to_string()],
            };
            let policy_start = Instant::now();
            node.set_graph_policy(&writer, &graph, policy).unwrap();
            policy_latencies.push(policy_start.elapsed());
        }

        println!(
            "{label}: {}, {}",
            format_latency_stats("create_crate", &create_latencies),
            format_latency_stats("set_graph_policy", &policy_latencies),
        );
    }

    struct LowProbe<'a> {
        label: &'a str,
        path: &'a Path,
        samples: usize,
        subwrites: usize,
        subwrite_persist: Durability,
        central_persist: Option<Durability>,
    }

    fn probe_fjall(req: LowProbe<'_>) {
        let LowProbe {
            label,
            path,
            samples,
            subwrites,
            subwrite_persist,
            central_persist,
        } = req;
        let options = OpenOptions::new().transactions(false);
        let db = Database::open(DatabaseKind::default(), path, options).unwrap();
        let graphs = db.keyspace("graphs", KeyspaceOptions::default()).unwrap();
        let log = db.keyspace("log", KeyspaceOptions::default()).unwrap();
        let mut latencies = Vec::with_capacity(samples);

        for sample in 0..samples {
            let start = Instant::now();
            for subwrite in 0..subwrites {
                commit_metadata_subwrite(&db, &graphs, &log, sample, subwrite, subwrite_persist);
            }
            if let Some(mode) = central_persist {
                db.sync(mode).unwrap();
            }
            latencies.push(start.elapsed());
        }

        println!(
            "{label}: subwrites={}, {}",
            subwrites,
            format_latency_stats("logical_op", &latencies),
        );
    }

    fn commit_metadata_subwrite(
        db: &Database,
        graphs: &Keyspace,
        log: &Keyspace,
        sample: usize,
        subwrite: usize,
        persist_mode: Durability,
    ) {
        let mut batch = db.batch().durability(persist_mode);
        let sequence = ((sample as u64) << 32) | subwrite as u64;
        batch.insert(
            graphs,
            format!("graph-policy:{sample:08}:{subwrite:02}"),
            format!("public=true;path=/tests/public;seq={sequence}"),
        );
        batch.insert(
            log,
            sequence.to_be_bytes(),
            format!("metadata-op:{sequence}"),
        );
        batch.commit().unwrap();
    }

    fn probe_tempdir(prefix: &str) -> tempfile::TempDir {
        match std::env::var_os("CRAQLE_FJALL_DURABILITY_PROBE_ROOT") {
            Some(root) => tempfile::Builder::new()
                .prefix(prefix)
                .tempdir_in(root)
                .unwrap(),
            None => tempfile::Builder::new().prefix(prefix).tempdir().unwrap(),
        }
    }

    fn format_latency_stats(label: &str, values: &[Duration]) -> String {
        if values.is_empty() {
            return format!("{label}: n=0");
        }

        let mut sorted = values.to_vec();
        sorted.sort_unstable();
        let p50 = sorted[sorted.len() / 2];
        let p95 = sorted[((sorted.len() * 95) / 100).min(sorted.len() - 1)];
        let max = *sorted.last().unwrap();
        let avg = sorted.iter().sum::<Duration>() / sorted.len() as u32;
        format!(
            "{label}: n={}, avg={avg:?}, p50={p50:?}, p95={p95:?}, max={max:?}",
            sorted.len()
        )
    }
}
