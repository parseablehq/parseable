/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *
 */

use std::{
    collections::BTreeMap,
    fmt::Debug,
    path::Path,
    sync::{Arc, LazyLock, RwLock},
};

use arrow_schema::{Schema, SchemaRef};
use datafusion::{
    catalog::Session,
    datasource::{file_format::FileFormat, physical_plan::FileSource},
    error::DataFusionError,
    execution::object_store::ObjectStoreUrl,
    physical_plan::PhysicalExpr,
};

use crate::{
    catalog::manifest,
    parseable::{
        StagingError,
        streams::{ConversionRecordReader, Stream},
    },
};
pub mod parquet_data_format;

use parquet_data_format::ParquetDataFormat;

/// DataFusion format and file source for one scan.
pub type ScanComponents = (Arc<dyn FileFormat>, Arc<dyn FileSource>);

/// Record batches handed to [`DataFormat::write_batches`], in output order.
pub type BatchIter =
    Box<dyn Iterator<Item = Result<arrow_array::RecordBatch, arrow_schema::ArrowError>> + Send>;

/// Local batches consumed by the field statistics collector.
pub type FieldStatsReader = Box<dyn arrow_array::RecordBatchReader>;

/// Id of the data format every build can read and write.
pub const DEFAULT_DATA_FORMAT: &str = ParquetDataFormat::EXTENSION;

/// What a [`DataFormat`] needs to know to write one file.
pub struct WriteContext<'a> {
    /// Stream the file belongs to.
    pub stream: &'a Stream,
    /// Schema every batch is adapted to.
    pub schema: &'a Arc<Schema>,
    pub time_partition: Option<&'a String>,
    pub custom_partition: Option<&'a String>,
}

/// The columnar file format a dataset's staged Arrow is converted into.
///
/// `Stream` owns grouping, parallelism, the `.part` file lifecycle and Arrow
/// cleanup; an implementation only encodes batches to a file. The enterprise
/// compactor encodes through [`DataFormat::write_batches`] too, so staged and
/// compacted files get the same writer settings.
pub trait DataFormat: Debug + Send + Sync + 'static {
    /// File extension of written files, without the dot. Also the format's
    /// id in the registry and in dataset metadata.
    fn extension(&self) -> &'static str;

    /// Open a local file on the blocking thread that consumes its batches.
    fn field_stats_reader(&self, path: &Path) -> anyhow::Result<FieldStatsReader>;

    /// Like [`DataFormat::field_stats_reader`], decoding only those of
    /// `columns` the file has. Rows come in the same order.
    fn projected_reader(&self, path: &Path, columns: &[String])
    -> anyhow::Result<FieldStatsReader>;

    /// Whether a finished file in staging is readable and safe to upload.
    /// Writers rename `.part` files only after a complete write, so the
    /// default trusts any file with the format's extension.
    fn is_valid_file(&self, _path: &Path, _stream_name: &str) -> bool {
        true
    }

    /// DataFusion format and source for scanning this format's files of a
    /// dataset with `schema` from the store at `object_store_url`, pushing
    /// `predicate` into the scan. Scans must
    /// produce `schema`'s types exactly. Callers build the scan config and
    /// call `create_physical_plan` on the returned format, which is where
    /// format options take effect.
    fn scan_components(
        &self,
        state: &dyn Session,
        object_store_url: &ObjectStoreUrl,
        schema: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
    ) -> Result<ScanComponents, DataFusionError>;

    /// Builds the manifest entry for a written file at `fs_path`, to be
    /// stored at `object_store_path`.
    fn manifest_file(
        &self,
        object_store_path: String,
        fs_path: &Path,
    ) -> anyhow::Result<manifest::File>;

    /// Encodes `batches` to `path` with the format's own writer settings
    /// (for metric datasets, the per-block `metric_name` sort).
    ///
    /// - `Ok(true)`: written and valid.
    /// - `Ok(false)`: output invalid or empty; the caller removes it.
    /// - `Err(StagingError::Arrow)`: a source batch failed to decode.
    /// - Any other `Err` is propagated.
    fn write_batches(
        &self,
        path: &Path,
        batches: BatchIter,
        ctx: &WriteContext<'_>,
    ) -> Result<bool, StagingError>;

    /// Writes one staging conversion group to `part_path`: newest-first for
    /// logs, source order for metrics. Same result contract as
    /// [`DataFormat::write_batches`]; on `Err(StagingError::Arrow)` the
    /// caller finds and drops the bad Arrow file.
    fn write_group(
        &self,
        part_path: &Path,
        reader: ConversionRecordReader,
        ctx: &WriteContext<'_>,
    ) -> Result<bool, StagingError> {
        let batches = reader.merged_iter(ctx.schema.clone(), ctx.time_partition.cloned());
        self.write_batches(part_path, batches, ctx)
    }
}

static REGISTRY: LazyLock<RwLock<BTreeMap<&'static str, Arc<dyn DataFormat>>>> =
    LazyLock::new(|| {
        let parquet: Arc<dyn DataFormat> = Arc::new(ParquetDataFormat);
        RwLock::new(BTreeMap::from([(parquet.extension(), parquet)]))
    });

#[derive(Debug, thiserror::Error)]
#[error("Unknown data format '{id}', expected one of: {}", .known.join(", "))]
pub struct UnknownDataFormat {
    pub id: String,
    pub known: Vec<&'static str>,
}

/// Makes `format` selectable by its id. Call before datasets load.
pub fn register(format: Arc<dyn DataFormat>) {
    REGISTRY
        .write()
        .expect("data format registry poisoned")
        .insert(format.extension(), format);
}

/// Looks up a registered data format by id.
pub fn resolve(id: &str) -> Result<Arc<dyn DataFormat>, UnknownDataFormat> {
    let registry = REGISTRY.read().expect("data format registry poisoned");
    registry.get(id).cloned().ok_or_else(|| UnknownDataFormat {
        id: id.to_string(),
        known: registry.keys().copied().collect(),
    })
}

/// Ids of every registered data format.
pub fn registered_ids() -> Vec<&'static str> {
    REGISTRY
        .read()
        .expect("data format registry poisoned")
        .keys()
        .copied()
        .collect()
}

/// Checks `P_DATA_FORMAT` names a registered format. Call at startup,
/// after every format is registered.
pub fn validate_default(id: &str) -> Result<(), UnknownDataFormat> {
    resolve(&normalize(id)).map(|_| ())
}

/// Data format of this deployment's user datasets, from `P_DATA_FORMAT`.
pub fn deployment_data_format() -> String {
    normalize(&crate::parseable::PARSEABLE.options.data_format)
}

fn normalize(id: &str) -> String {
    let id = id.trim();
    if id.is_empty() {
        default_data_format_id()
    } else {
        id.to_ascii_lowercase()
    }
}

pub fn default_data_format_id() -> String {
    DEFAULT_DATA_FORMAT.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parquet_is_always_registered() {
        assert_eq!(resolve("parquet").unwrap().extension(), "parquet");
    }

    #[test]
    fn unknown_id_lists_known_formats() {
        let err = resolve("nope").unwrap_err();
        assert!(err.known.contains(&"parquet"));
        assert!(err.to_string().contains("parquet"));
    }
}
