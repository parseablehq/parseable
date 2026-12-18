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

use std::sync::PoisonError;

use crate::{parseable::StreamNotFound, tenants::TenantNotFound};

pub mod reader;
pub mod writer;

#[derive(Debug, thiserror::Error)]
pub enum StagingError {
    #[error("Unable to create recordbatch stream")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("Could not generate parquet file")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("IO Error {0}")]
    ObjectStorage(#[from] std::io::Error),
    #[error("Could not generate parquet file")]
    Create,
    #[error("{0}")]
    StreamNotFound(#[from] StreamNotFound),
    #[error("{0}")]
    TenantNotFound(#[from] TenantNotFound),
    #[error("{0}")]
    PoisonError(#[from] PoisonError<String>),
    #[error("Dataset {0} is being deleted")]
    StreamDeleting(String),
    #[error("JSON Error {0}")]
    Json(#[from] serde_json::Error),
    #[error("Queued ingestion write failed: {0}")]
    QueuedWrite(String),
    #[error("Data format write failed: {0}")]
    DataFormat(String),
}
