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

use std::{path::Path, sync::Arc};

use arrow_schema::SchemaRef;
use datafusion::{
    catalog::Session, error::DataFusionError, execution::object_store::ObjectStoreUrl,
    physical_plan::PhysicalExpr,
};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};

use crate::{
    catalog::{create_from_parquet_file, manifest},
    parseable::{StagingError, streams::Stream},
    query::stream_schema_provider::parquet_scan_components,
};

use super::{BatchIter, DataFormat, FieldStatsReader, ScanComponents, WriteContext};

/// Default data format: Parquet.
#[derive(Debug, Default)]
pub struct ParquetDataFormat;

impl ParquetDataFormat {
    pub const EXTENSION: &'static str = "parquet";
}

impl DataFormat for ParquetDataFormat {
    fn extension(&self) -> &'static str {
        Self::EXTENSION
    }

    fn field_stats_reader(&self, path: &Path) -> anyhow::Result<FieldStatsReader> {
        let file = std::fs::File::open(path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
        Ok(Box::new(reader))
    }

    fn projected_reader(
        &self,
        path: &Path,
        columns: &[String],
    ) -> anyhow::Result<FieldStatsReader> {
        let file = std::fs::File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let roots: Vec<usize> = builder
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| columns.contains(field.name()))
            .map(|(i, _)| i)
            .collect();
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
        Ok(Box::new(builder.with_projection(mask).build()?))
    }

    fn scan_components(
        &self,
        state: &dyn Session,
        _object_store_url: &ObjectStoreUrl,
        schema: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
    ) -> Result<ScanComponents, DataFusionError> {
        let (format, source) = parquet_scan_components(schema, predicate, state);
        Ok((Arc::new(format), Arc::new(source)))
    }

    fn is_valid_file(&self, path: &Path, stream_name: &str) -> bool {
        Stream::is_valid_parquet_file(path, stream_name)
    }

    fn manifest_file(
        &self,
        object_store_path: String,
        fs_path: &Path,
    ) -> anyhow::Result<manifest::File> {
        create_from_parquet_file(object_store_path, fs_path)
    }

    fn write_batches(
        &self,
        path: &Path,
        batches: BatchIter,
        ctx: &WriteContext<'_>,
    ) -> Result<bool, StagingError> {
        ctx.stream.write_parquet_batches(path, batches, ctx)
    }
}
