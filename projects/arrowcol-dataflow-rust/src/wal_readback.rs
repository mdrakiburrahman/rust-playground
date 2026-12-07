//! Startup readback of every durable buffer's effective WAL settings.
//!
//! Each `durable_buffer` instance is reported as `arrowcol_wal_effective_config`
//! records on stderr: one `instance` record, then the `aggregate` of every
//! instance reported so far with the weakest durability class. Storage paths
//! are never reported.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

use otel_arrow_dfe_config::engine::{OtelDataflowSpec, ResolvedPipelineConfig};
use otel_arrow_dfe_config::policy::CoreAllocationStrategy;
use otel_arrow_dfe_core_nodes::processors::durable_buffer_processor::{
    DURABLE_BUFFER_URN, DurableBufferConfig, OtlpHandling, SizeCapPolicy,
};
use serde_json::{Value, json};

const RECORD_PREFIX: &str = "arrowcol_wal_effective_config";

/// Bootstrap pipelines are the controller's first deployment generation.
const STARTUP_GENERATION: u64 = 0;

/// Writes the readback for the accepted configuration to stderr.
///
/// # Errors
/// Returns an error when a durable buffer config does not deserialize, two
/// instances share an identity, or stderr cannot be written.
pub(crate) fn write_startup_readback(spec: &OtelDataflowSpec) -> Result<(), Box<dyn std::error::Error>> {
    let lines = readback_lines(spec, || {
        let mut available: Vec<usize> = core_affinity::get_core_ids()
            .ok_or("WAL effective config: CPU cores are not detectable")?
            .into_iter()
            .map(|core| core.id)
            .collect();
        available.sort_unstable();
        Ok(available)
    })?;
    if lines.is_empty() {
        return Ok(());
    }
    let mut stderr = std::io::stderr().lock();
    lines
        .iter()
        .try_for_each(|line| writeln!(stderr, "{line}"))
        .and_then(|()| stderr.flush())
        .map_err(|error| format!("write WAL effective config: {error}").into())
}

/// Builds the readback records for every durable buffer on every core it will run on.
///
/// `available_cores` is only consulted when the configuration has a durable buffer.
fn readback_lines(
    spec: &OtelDataflowSpec,
    available_cores: impl FnOnce() -> Result<Vec<usize>, String>,
) -> Result<Vec<String>, String> {
    let (_, pipelines, _) = spec.resolve().into_parts();
    let has_durable_buffer = pipelines.iter().any(|pipeline| {
        pipeline
            .pipeline
            .node_iter()
            .any(|(_, node)| node.r#type.as_ref() == DURABLE_BUFFER_URN)
    });
    if !has_durable_buffer {
        return Ok(Vec::new());
    }
    let placements = core_placements(&pipelines, &available_cores()?);
    let mut registry = Registry::default();
    let mut lines = Vec::new();
    for (pipeline, cores) in pipelines.iter().zip(&placements) {
        let mut buffers: Vec<_> = pipeline
            .pipeline
            .node_iter()
            .filter(|(_, node)| node.r#type.as_ref() == DURABLE_BUFFER_URN)
            .collect();
        buffers.sort_by(|(left, _), (right, _)| left.as_ref().cmp(right.as_ref()));
        for (node_id, node) in buffers {
            let config: DurableBufferConfig = serde_json::from_value(node.config.clone()).map_err(|error| {
                format!(
                    "WAL effective config for {}:{}:{}: {error}",
                    pipeline.pipeline_group_id.as_ref(),
                    pipeline.pipeline_id.as_ref(),
                    node_id.as_ref()
                )
            })?;
            for &core_id in cores {
                let instance_id = format!(
                    "{}:{}:{}:{core_id}",
                    pipeline.pipeline_group_id.as_ref(),
                    pipeline.pipeline_id.as_ref(),
                    node_id.as_ref()
                );
                let class = durability_class(&config);
                let instance = instance_record(&config, &instance_id, STARTUP_GENERATION, core_id, cores.len(), class);
                lines.extend(registry.record(STARTUP_GENERATION, instance_id, instance, class)?);
            }
        }
    }
    Ok(lines)
}

/// Mirrors the controller's startup placement: `core_set` pipelines reserve their
/// cores first, `core_count` pipelines then take the lowest unreserved cores, and
/// `all_cores` pipelines share every core.
fn core_placements(pipelines: &[ResolvedPipelineConfig], available: &[usize]) -> Vec<Vec<usize>> {
    let mut reserved = BTreeSet::new();
    let mut placements = vec![Vec::new(); pipelines.len()];
    for (placement, pipeline) in placements.iter_mut().zip(pipelines) {
        let allocation = &pipeline.policies.resources.core_allocation;
        if allocation.strategy == CoreAllocationStrategy::CoreSet {
            *placement = available
                .iter()
                .copied()
                .filter(|core| {
                    allocation
                        .set
                        .iter()
                        .flatten()
                        .any(|range| range.start <= *core && *core <= range.end)
                })
                .collect();
            reserved.extend(placement.iter().copied());
        }
    }
    for (placement, pipeline) in placements.iter_mut().zip(pipelines) {
        let allocation = &pipeline.policies.resources.core_allocation;
        let free = available.iter().copied().filter(|core| !reserved.contains(core));
        *placement = match (&allocation.strategy, allocation.count) {
            (CoreAllocationStrategy::CoreSet, _) => continue,
            (CoreAllocationStrategy::AllCores, _) => available.to_vec(),
            (CoreAllocationStrategy::CoreCount, Some(count)) if count > 0 => free.take(count).collect(),
            (CoreAllocationStrategy::CoreCount, _) => free.collect(),
        };
        if allocation.strategy == CoreAllocationStrategy::CoreCount {
            reserved.extend(placement.iter().copied());
        }
    }
    placements
}

/// The weakest delivery guarantee a durable buffer config implies.
fn durability_class(config: &DurableBufferConfig) -> &'static str {
    if config.max_age.is_some() || config.size_cap_policy == SizeCapPolicy::DropOldest {
        "lossy_eviction"
    } else if !config.wal_flush_interval.is_zero() {
        "fsync_batched"
    } else {
        "durable"
    }
}

fn durability_rank(class: &str) -> u8 {
    match class {
        "durable" => 0,
        "fsync_batched" => 1,
        "lossy_eviction" => 2,
        _ => u8::MAX,
    }
}

fn instance_record(
    config: &DurableBufferConfig,
    instance_id: &str,
    generation: u64,
    core_id: usize,
    num_cores: usize,
    class: &'static str,
) -> Value {
    json!({
        "instance_id": instance_id,
        "deployment_generation": generation,
        "core_id": core_id,
        "num_cores": num_cores,
        "wal_flush_interval_ns": config.wal_flush_interval.as_nanos().to_string(),
        "retention_size_cap_bytes": config.size_cap_bytes(),
        "per_core_retention_size_cap_bytes": config.size_cap_bytes() / num_cores.max(1) as u64,
        "max_age_ns": config.max_age.map(|duration| duration.as_nanos().to_string()),
        "size_cap_policy": match config.size_cap_policy {
            SizeCapPolicy::Backpressure => "backpressure",
            SizeCapPolicy::DropOldest => "drop_oldest",
        },
        "poll_interval_ns": config.poll_interval.as_nanos().to_string(),
        "otlp_handling": match config.otlp_handling {
            OtlpHandling::PassThrough => "pass_through",
            OtlpHandling::ConvertToArrow => "convert_to_arrow",
        },
        "max_segment_open_duration_ns": config.max_segment_open_duration.as_nanos().to_string(),
        "initial_retry_interval_ns": config.initial_retry_interval.as_nanos().to_string(),
        "max_retry_interval_ns": config.max_retry_interval.as_nanos().to_string(),
        "retry_multiplier": config.retry_multiplier,
        "max_in_flight": config.max_in_flight,
        "durability_class": class,
    })
}

/// Reported instances keyed by deployment generation and identity.
#[derive(Default)]
struct Registry(BTreeMap<(u64, String), (Value, &'static str)>);

impl Registry {
    /// Registers one instance and returns its record followed by the generation's aggregate.
    fn record(
        &mut self,
        generation: u64,
        instance_id: String,
        instance: Value,
        class: &'static str,
    ) -> Result<[String; 2], String> {
        if self
            .0
            .insert((generation, instance_id), (instance.clone(), class))
            .is_some()
        {
            return Err("duplicate WAL effective config instance identity".to_owned());
        }
        let current = || {
            self.0
                .iter()
                .filter(move |((instance_generation, _), _)| *instance_generation == generation)
        };
        let instances: Vec<Value> = current().map(|(_, (instance, _))| instance.clone()).collect();
        let weakest = current()
            .map(|(_, (_, class))| *class)
            .max_by_key(|class| durability_rank(class))
            .unwrap_or("durable");
        let aggregate = json!({
            "kind": "aggregate",
            "deployment_generation": generation,
            "instance_count": instances.len(),
            "instances": instances,
            "durability_class": weakest,
        });
        Ok([
            format!(
                "{RECORD_PREFIX} {}",
                json!({ "kind": "instance", "instance": instance })
            ),
            format!("{RECORD_PREFIX} {aggregate}"),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(cores: &str, buffers: &[(&str, &str)]) -> Result<OtelDataflowSpec, Box<dyn std::error::Error>> {
        let mut nodes = String::from("          flight:\n            type: receiver:arrow_flight\n");
        let mut connections = String::new();
        let mut previous = "flight".to_owned();
        for (name, config) in buffers {
            nodes.push_str(&format!(
                "          {name}:\n            type: processor:durable_buffer\n            config: {config}\n"
            ));
            connections.push_str(&format!("          - from: {previous}\n            to: {name}\n"));
            previous = (*name).to_owned();
        }
        nodes.push_str("          delta:\n            type: exporter:arrow_deltalake\n");
        connections.push_str(&format!("          - from: {previous}\n            to: delta\n"));
        Ok(OtelDataflowSpec::from_yaml(&format!(
            "version: otel_dataflow/v1\npolicies:\n  resources:\n    core_allocation: {cores}\ngroups:\n  arrowcol:\n    pipelines:\n      ingest:\n        nodes:\n{nodes}        connections:\n{connections}"
        ))?)
    }

    fn records(lines: &[String]) -> Result<Vec<Value>, serde_json::Error> {
        lines
            .iter()
            .map(|line| serde_json::from_str(line.trim_start_matches("arrowcol_wal_effective_config ")))
            .collect()
    }

    // Scenario: two durable buffers with batched fsync and drop-oldest retention run on two cores.
    // Guarantees: each instance is reported once per core with the prototype identity and fields, no path,
    // and the last aggregate covers every instance with the weakest class.
    #[test]
    fn readback_reports_every_instance_and_the_weakest_class() -> Result<(), Box<dyn std::error::Error>> {
        let spec = spec(
            "{type: core_count, count: 2}",
            &[
                (
                    "wal",
                    r#"{path: /secret/wal, wal_flush_interval: 25ms, retention_size_cap: "4 GiB"}"#,
                ),
                (
                    "wal2",
                    "{path: /secret/wal2, wal_flush_interval: 0s, size_cap_policy: drop_oldest}",
                ),
            ],
        )?;
        let lines = readback_lines(&spec, || Ok(vec![0, 1, 2, 3]))?;
        assert!(
            lines
                .iter()
                .all(|line| line.starts_with("arrowcol_wal_effective_config {"))
        );
        assert!(lines.iter().all(|line| !line.contains("/secret")));
        let records = records(&lines)?;
        assert_eq!(records.len(), 8);
        let first = &records[0];
        assert_eq!(first["kind"], "instance");
        assert_eq!(
            first["instance"],
            json!({
                "instance_id": "arrowcol:ingest:wal:0",
                "deployment_generation": 0,
                "core_id": 0,
                "num_cores": 2,
                "wal_flush_interval_ns": "25000000",
                "retention_size_cap_bytes": 4_294_967_296_u64,
                "per_core_retention_size_cap_bytes": 2_147_483_648_u64,
                "max_age_ns": null,
                "size_cap_policy": "backpressure",
                "poll_interval_ns": first["instance"]["poll_interval_ns"],
                "otlp_handling": "pass_through",
                "max_segment_open_duration_ns": first["instance"]["max_segment_open_duration_ns"],
                "initial_retry_interval_ns": first["instance"]["initial_retry_interval_ns"],
                "max_retry_interval_ns": first["instance"]["max_retry_interval_ns"],
                "retry_multiplier": first["instance"]["retry_multiplier"],
                "max_in_flight": first["instance"]["max_in_flight"],
                "durability_class": "fsync_batched",
            })
        );
        assert_eq!(records[1]["kind"], "aggregate");
        assert_eq!(records[1]["instance_count"], 1);
        assert_eq!(records[1]["durability_class"], "fsync_batched");
        let last = &records[7];
        assert_eq!(last["instance_count"], 4);
        assert_eq!(last["durability_class"], "lossy_eviction");
        let identities: Vec<_> = last["instances"]
            .as_array()
            .ok_or("instances")?
            .iter()
            .map(|instance| instance["instance_id"].clone())
            .collect();
        assert_eq!(
            identities,
            [
                "arrowcol:ingest:wal2:0",
                "arrowcol:ingest:wal2:1",
                "arrowcol:ingest:wal:0",
                "arrowcol:ingest:wal:1"
            ]
        );
        Ok(())
    }

    // Scenario: buffers flush on every append, batch fsyncs, or may evict data by age or size.
    // Guarantees: eviction outranks batched fsync, which outranks a per-append fsync.
    #[test]
    fn durability_class_follows_loss_precedence() -> Result<(), serde_json::Error> {
        for (config, class) in [
            (json!({"path": "/w", "wal_flush_interval": "0s"}), "durable"),
            (json!({"path": "/w", "wal_flush_interval": "25ms"}), "fsync_batched"),
            (
                json!({"path": "/w", "wal_flush_interval": "0s", "max_age": "1h"}),
                "lossy_eviction",
            ),
            (
                json!({"path": "/w", "wal_flush_interval": "25ms", "size_cap_policy": "drop_oldest"}),
                "lossy_eviction",
            ),
        ] {
            let config: DurableBufferConfig = serde_json::from_value(config)?;
            assert_eq!(durability_class(&config), class);
        }
        Ok(())
    }

    // Scenario: pipelines use explicit core sets, core counts and all cores.
    // Guarantees: identities use the cores the controller selects on a host without NUMA packing.
    #[test]
    fn placement_follows_controller_reservation_order() -> Result<(), Box<dyn std::error::Error>> {
        let set = spec("{type: core_set, set: [{start: 2, end: 3}]}", &[("wal", "{path: /w}")])?;
        let (_, pipelines, _) = set.resolve().into_parts();
        assert_eq!(core_placements(&pipelines, &[0, 1, 2, 3]), [vec![2, 3]]);
        let all = spec("{type: all_cores}", &[("wal", "{path: /w}")])?;
        let (_, pipelines, _) = all.resolve().into_parts();
        assert_eq!(core_placements(&pipelines, &[0, 1, 2]), [vec![0, 1, 2]]);
        let count = spec("{type: core_count, count: 0}", &[("wal", "{path: /w}")])?;
        let (_, pipelines, _) = count.resolve().into_parts();
        assert_eq!(core_placements(&pipelines, &[4, 5]), [vec![4, 5]]);
        Ok(())
    }

    // Scenario: the configuration has no durable buffer, on a host where core detection would fail.
    // Guarantees: no WAL record is written and startup does not depend on core detection.
    #[test]
    fn config_without_durable_buffer_reports_nothing() -> Result<(), Box<dyn std::error::Error>> {
        let spec = spec("{type: core_count, count: 1}", &[])?;
        assert!(readback_lines(&spec, || Err("cores were queried".to_owned()))?.is_empty());
        Ok(())
    }

    // Scenario: the same instance identity is reported twice in one deployment generation.
    // Guarantees: the duplicate is rejected instead of replacing the first record, while a new generation may reuse it.
    #[test]
    fn duplicate_identity_is_rejected() -> Result<(), String> {
        let mut registry = Registry::default();
        registry.record(0, "g:p:wal:0".to_owned(), json!({}), "durable")?;
        let error = registry.record(0, "g:p:wal:0".to_owned(), json!({}), "durable").err();
        assert_eq!(
            error.as_deref(),
            Some("duplicate WAL effective config instance identity")
        );
        registry.record(1, "g:p:wal:0".to_owned(), json!({}), "durable")?;
        Ok(())
    }
}
