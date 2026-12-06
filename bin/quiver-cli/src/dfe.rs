//! DFE pluggable-Arrow bundle metadata and a Quiver bundle writer.

use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use arrow::record_batch::RecordBatch;
use arrowcol_catalog::{CatalogSchemaVersion, SchemaVersion};
use arrowcol_dataflow_components::{ArrowcolBatchEnvelope, encode_record_batch};
use arrowcol_protocol::{CollectorInstanceId, FencingToken, LeaseId, TableIdentity};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use otel_arrow_dfe_quiver::record_bundle::{BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId};
use serde::Deserialize;

const MAGIC: [u8; 4] = *b"QPA\x01";
const REPRESENTATION: &str = "arrowcol.flight";
const SIGNAL_LOGS: u8 = 0;
const ROOT_SLOT: u16 = 46;
#[cfg(test)]
const ROOT_TABLE_ID: u32 = 0;
const SCHEMA_ID_PREFIX: &str = "arrowcol.flight.v1:";

#[derive(Clone, Debug)]
pub(crate) struct ManifestTable {
    pub(crate) slot: u16,
    pub(crate) table_id: u32,
    pub(crate) fingerprint: [u8; 32],
    pub(crate) schema_id: String,
}

#[derive(Clone, Debug)]
pub(crate) struct DfeManifest {
    pub(crate) representation: String,
    pub(crate) major: u16,
    pub(crate) minor: u16,
    pub(crate) signal: u8,
    pub(crate) root_items: u64,
    pub(crate) tables: Vec<ManifestTable>,
}

impl DfeManifest {
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let id = self.representation.as_bytes();
        let id_len = u16::try_from(id.len()).context("representation ID is too long")?;
        let table_count = u8::try_from(self.tables.len()).context("too many tables in DFE manifest")?;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&id_len.to_le_bytes());
        bytes.extend_from_slice(id);
        bytes.extend_from_slice(&self.major.to_le_bytes());
        bytes.extend_from_slice(&self.minor.to_le_bytes());
        bytes.push(self.signal);
        bytes.extend_from_slice(&self.root_items.to_le_bytes());
        bytes.push(table_count);
        for table in &self.tables {
            bytes.extend_from_slice(&table.slot.to_le_bytes());
            bytes.extend_from_slice(&table.table_id.to_le_bytes());
            bytes.extend_from_slice(&table.fingerprint);
            let schema_id = table.schema_id.as_bytes();
            let len = u32::try_from(schema_id.len()).context("schema ID is too long")?;
            bytes.extend_from_slice(&len.to_le_bytes());
            bytes.extend_from_slice(schema_id);
        }
        Ok(bytes)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let mut reader = Reader { bytes, position: 0 };
        if reader.take(MAGIC.len())? != MAGIC {
            bail!("unsupported Quiver bundle metadata format");
        }
        let id_len = usize::from(reader.u16()?);
        let representation = std::str::from_utf8(reader.take(id_len)?)?.to_owned();
        let major = reader.u16()?;
        let minor = reader.u16()?;
        let signal = reader.u8()?;
        let root_items = reader.u64()?;
        let table_count = usize::from(reader.u8()?);
        if table_count > 12 {
            bail!("DFE manifest has {table_count} tables; maximum is 12");
        }
        let mut tables = Vec::with_capacity(table_count);
        for _ in 0..table_count {
            let slot = reader.u16()?;
            let table_id = reader.u32()?;
            let mut fingerprint = [0; 32];
            fingerprint.copy_from_slice(reader.take(32)?);
            let schema_len = usize::try_from(reader.u32()?).context("schema ID length overflow")?;
            let schema_id = std::str::from_utf8(reader.take(schema_len)?)?.to_owned();
            tables.push(ManifestTable {
                slot,
                table_id,
                fingerprint,
                schema_id,
            });
        }
        if reader.position != bytes.len() {
            bail!("DFE manifest has trailing bytes");
        }
        Ok(Self {
            representation,
            major,
            minor,
            signal,
            root_items,
            tables,
        })
    }

    pub(crate) fn table_summary(&self) -> String {
        self.tables
            .iter()
            .map(|table| {
                decode_envelope(&table.schema_id).map_or_else(
                    || format!("table {}", table.table_id),
                    |envelope| format!("{} v{}", envelope.table, envelope.target_schema_version.get()),
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[derive(Deserialize)]
struct EnvelopeSummary {
    table: TableIdentity,
    target_schema_version: SchemaVersion,
}

fn decode_envelope(schema_id: &str) -> Option<EnvelopeSummary> {
    let encoded = schema_id.strip_prefix(SCHEMA_ID_PREFIX)?;
    let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    let metadata: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let envelope = metadata.get("envelope").unwrap_or(&metadata);
    serde_json::from_value(envelope.clone()).ok()
}

pub(crate) fn schema_description(schema_id: &str) -> Option<(String, u64)> {
    decode_envelope(schema_id).map(|envelope| (envelope.table.to_string(), envelope.target_schema_version.get()))
}

pub(crate) struct DfeRecordBundle {
    batch: RecordBatch,
    descriptor: BundleDescriptor,
    metadata: Vec<u8>,
    fingerprint: [u8; 32],
    ingestion_time: SystemTime,
}

impl DfeRecordBundle {
    pub(crate) fn new(schema: &CatalogSchemaVersion, batch: RecordBatch) -> Result<Self> {
        let fingerprint = *schema.fingerprint().as_bytes();
        let envelope = ArrowcolBatchEnvelope {
            publication_id: None,
            ingested_at_ms: None,
            table: schema.identity().clone(),
            source_schema_version: schema.version(),
            target_schema_version: schema.version(),
            lease_id: LeaseId::new(),
            holder_instance_id: CollectorInstanceId::new(),
            fencing_token: FencingToken::new(1)?,
            instance_key: "quiver-cli".to_owned(),
        };
        let records = encode_record_batch(envelope, batch)?;
        let version = records.representation().version();
        let (_, _, _, mut tables, _) = records.into_parts();
        let (table_id, schema_id, _, batches) =
            tables.pop().context("Arrowcol encoder returned no table")?.into_parts();
        let Ok([batch]) = <[RecordBatch; 1]>::try_from(batches) else {
            bail!("Arrowcol encoder returned other than one batch");
        };
        let metadata = DfeManifest {
            representation: REPRESENTATION.to_owned(),
            major: version.major(),
            minor: version.minor(),
            signal: SIGNAL_LOGS,
            root_items: u64::try_from(batch.num_rows())?,
            tables: vec![ManifestTable {
                slot: ROOT_SLOT,
                table_id,
                fingerprint,
                schema_id: schema_id.as_str().to_owned(),
            }],
        }
        .encode()?;
        let descriptor = BundleDescriptor::new(vec![SlotDescriptor::new(SlotId::new(ROOT_SLOT), "PluggableArrow")]);
        Ok(Self {
            batch,
            descriptor,
            metadata,
            fingerprint,
            ingestion_time: SystemTime::now(),
        })
    }
}

impl RecordBundle for DfeRecordBundle {
    fn descriptor(&self) -> &BundleDescriptor {
        &self.descriptor
    }

    fn ingestion_time(&self) -> SystemTime {
        self.ingestion_time
    }

    fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
        (slot.raw() == ROOT_SLOT).then_some(PayloadRef {
            schema_fingerprint: self.fingerprint,
            batch: &self.batch,
        })
    }

    fn item_count(&self) -> u64 {
        u64::try_from(self.batch.num_rows()).unwrap_or(u64::MAX)
    }

    fn byte_count(&self) -> Option<u64> {
        u64::try_from(self.batch.get_array_memory_size()).ok()
    }

    fn metadata(&self) -> Option<&[u8]> {
        Some(&self.metadata)
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl Reader<'_> {
    fn take(&mut self, len: usize) -> Result<&[u8]> {
        let end = self.position.checked_add(len).context("manifest length overflow")?;
        let value = self.bytes.get(self.position..end).context("truncated DFE manifest")?;
        self.position = end;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into()?))
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Result;

    use super::*;

    #[test]
    fn manifest_matches_the_dfe_pluggable_arrow_wire_format() -> Result<()> {
        let manifest = DfeManifest {
            representation: REPRESENTATION.to_owned(),
            major: 1,
            minor: 1,
            signal: SIGNAL_LOGS,
            root_items: 3,
            tables: vec![ManifestTable {
                slot: ROOT_SLOT,
                table_id: ROOT_TABLE_ID,
                fingerprint: [7; 32],
                schema_id: "arrowcol.flight.v1:abc".to_owned(),
            }],
        };
        let encoded = manifest.encode()?;
        assert_eq!(&encoded[..4], b"QPA\x01");
        assert_eq!(DfeManifest::decode(&encoded)?.tables[0].fingerprint, [7; 32]);
        assert!(DfeManifest::decode(&encoded[..encoded.len() - 1]).is_err());
        Ok(())
    }

    #[test]
    fn summary_rejects_malformed_present_wrapper_even_with_valid_flat_fields() -> Result<()> {
        let flat = serde_json::json!({
            "table": {"catalog": "c", "schema": "s", "table": "legacy"},
            "target_schema_version": 1
        });
        let schema_id = format!(
            "{SCHEMA_ID_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&flat)?)
        );
        assert_eq!(schema_description(&schema_id), Some(("c.s.legacy".to_owned(), 1)));
        for wrapper in [
            serde_json::Value::Null,
            serde_json::json!({}),
            serde_json::json!({"table": flat["table"], "target_schema_version": "invalid"}),
        ] {
            let mut mixed = flat.clone();
            mixed["envelope"] = wrapper;
            let schema_id = format!(
                "{SCHEMA_ID_PREFIX}{}",
                URL_SAFE_NO_PAD.encode(serde_json::to_vec(&mixed)?)
            );
            assert!(schema_description(&schema_id).is_none());
        }
        Ok(())
    }

    #[test]
    fn summary_prefers_present_valid_wrapper_over_conflicting_flat_fields() -> Result<()> {
        let metadata = serde_json::json!({
            "table": {"catalog": "c", "schema": "s", "table": "legacy"},
            "target_schema_version": 1,
            "envelope": {
                "table": {"catalog": "c", "schema": "s", "table": "current"},
                "target_schema_version": 2
            }
        });
        let schema_id = format!(
            "{SCHEMA_ID_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&metadata)?)
        );
        assert_eq!(schema_description(&schema_id), Some(("c.s.current".to_owned(), 2)));
        Ok(())
    }

    #[tokio::test]
    async fn generated_bundle_decodes_through_the_dfe_envelope_decoder() -> Result<()> {
        use anyhow::Context;
        use arrowcol_dataflow_components::{arrowcol_flight_representation, decode_record_set};
        use otel_arrow_dfe_config::SignalType;
        use otel_arrow_dfe_pdata::{PdataArrowRecordSet, PdataArrowTable, PdataSchemaId, SchemaFingerprint};

        let table = crate::data::BenchmarkTable::load("memory", crate::data::DEFAULT_TABLE).await?;
        let batch = crate::data::read_csv(&table.arrow, None, 128)?
            .into_iter()
            .next()
            .context("catalog CSV produced no batch")?;
        let bundle = DfeRecordBundle::new(&table.schema, batch)?;
        let manifest = DfeManifest::decode(bundle.metadata().context("missing DFE manifest")?)?;
        let manifest_table = manifest.tables.first().context("missing DFE table")?;
        let version = arrowcol_flight_representation().version();
        assert_eq!((manifest.major, manifest.minor), (version.major(), version.minor()));
        assert_eq!(
            schema_description(&manifest_table.schema_id),
            Some((table.schema.identity().to_string(), table.schema.version().get()))
        );
        let metadata: serde_json::Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD.decode(
                manifest_table
                    .schema_id
                    .strip_prefix(SCHEMA_ID_PREFIX)
                    .context("missing schema prefix")?,
            )?,
        )?;
        assert!(metadata.get("client_send_observation").is_none());
        let legacy_schema_id = format!(
            "{SCHEMA_ID_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&metadata["envelope"])?)
        );
        assert_eq!(
            schema_description(&legacy_schema_id),
            schema_description(&manifest_table.schema_id)
        );
        let payload = bundle
            .payload(SlotId::new(ROOT_SLOT))
            .context("missing pluggable-Arrow payload")?;
        let pdata_table = PdataArrowTable::new(
            manifest_table.table_id,
            PdataSchemaId::from(manifest_table.schema_id.clone()),
            SchemaFingerprint::new(manifest_table.fingerprint),
            payload.batch.clone(),
        )?;
        let records = PdataArrowRecordSet::new(
            arrowcol_flight_representation(),
            SignalType::Logs,
            usize::try_from(manifest.root_items)?,
            [pdata_table],
        )?;
        let decoded = decode_record_set(records)?;
        let decoded = decoded.first().context("DFE decoder returned no tables")?;
        assert_eq!(&decoded.envelope.table, table.schema.identity());
        assert_eq!(decoded.envelope.target_schema_version, table.schema.version());
        assert_eq!(decoded.batch.num_rows(), 128);
        assert!(decoded.trusted_client_send_observation().is_none());
        Ok(())
    }
}
