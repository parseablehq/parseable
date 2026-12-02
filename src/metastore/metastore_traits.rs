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
 */

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use arrow_schema::Schema;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use erased_serde::Serialize as ErasedSerialize;
use tonic::async_trait;
use ulid::Ulid;

use crate::{
    alerts::{
        alert_structs::{AlertStateEntry, MTTRHistory},
        outbound_http_policy::AlertTargetPolicyConfig,
        target::Target,
    },
    catalog::manifest::Manifest,
    handlers::http::modal::NodeType,
    metastore::MetastoreError,
    option::Mode,
    users::filters::Filter,
};

pub use crate::storage::object_storage::{
    ConditionalMetadataError, MetadataVersion, MetadataWriteCondition, VersionedMetadata,
};

/// A metastore is a logically separated compartment to store metadata for Parseable.
///
/// Before this, the object store (be it S3, local store, azure) was being used as a metastore. With this trait, we do not
/// need different methods for different kinds of metadata.
#[async_trait]
pub trait Metastore: std::fmt::Debug + Send + Sync {
    /// Optional SQL batch; the default performs no requests.
    async fn manifest_batch(
        &self,
        _paths: &[String],
        _tenant: &Option<String>,
    ) -> Result<Option<HashMap<String, Option<Manifest>>>, MetastoreError> {
        Ok(None)
    }
    /// Batch reads with shared ownership of validated, decoded manifests.
    async fn manifest_batch_shared(
        &self,
        paths: &[String],
        tenant: &Option<String>,
    ) -> Result<Option<HashMap<String, Option<Arc<Manifest>>>>, MetastoreError> {
        Ok(self.manifest_batch(paths, tenant).await?.map(|batch| {
            batch
                .into_iter()
                .map(|(path, value)| (path, value.map(Arc::new)))
                .collect()
        }))
    }

    async fn get_manifest_shared(
        &self,
        stream: &str,
        lower: DateTime<Utc>,
        upper: DateTime<Utc>,
        url: Option<String>,
        tenant: &Option<String>,
    ) -> Result<Option<Arc<Manifest>>, MetastoreError> {
        Ok(self
            .get_manifest(stream, lower, upper, url, tenant)
            .await?
            .map(Arc::new))
    }
    /// SQL-only partition inventory for retention recovery.
    async fn metadata_dates(
        &self,
        _stream: &str,
        _tenant: &Option<String>,
    ) -> Result<Vec<String>, MetastoreError> {
        Ok(Vec::new())
    }
    async fn initiate_connection(&self) -> Result<(), MetastoreError>;
    async fn get_objects(
        &self,
        parent_path: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Bytes>, MetastoreError>;

    /// keystone
    async fn get_keystones(&self) -> Result<HashMap<String, Vec<Bytes>>, MetastoreError>;
    async fn put_keystone(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_keystone(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// conversations
    async fn get_conversations(&self) -> Result<HashMap<String, Vec<Bytes>>, MetastoreError>;
    async fn put_conversation(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_conversation(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// alerts
    async fn get_alerts(&self) -> Result<HashMap<String, Vec<Bytes>>, MetastoreError>;
    async fn put_alert(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_alert(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// alerts state
    async fn get_alert_states(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<AlertStateEntry>, MetastoreError>;
    async fn get_alert_state_entry(
        &self,
        alert_id: &Ulid,
        tenant_id: &Option<String>,
    ) -> Result<Option<AlertStateEntry>, MetastoreError>;
    async fn put_alert_state(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_alert_state(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// mttr history
    async fn get_mttr_history(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Option<MTTRHistory>, MetastoreError>;
    async fn put_mttr_history(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// llmconfig
    async fn get_llmconfigs(&self) -> Result<HashMap<String, Vec<Bytes>>, MetastoreError>;
    async fn put_llmconfig(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_llmconfig(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// targets
    async fn get_targets(&self) -> Result<HashMap<String, Vec<Target>>, MetastoreError>;
    async fn put_target(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_target(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    /// outbound_policy
    async fn get_outbound_policies(
        &self,
    ) -> Result<HashMap<String, AlertTargetPolicyConfig>, MetastoreError>;
    async fn put_outbound_policy(
        &self,
        tenant_id: &Option<String>,
        policy: &AlertTargetPolicyConfig,
    ) -> Result<(), MetastoreError>;
    /// dashboards
    /// The caller constructs this tenant-prefixed path from trusted server fields.
    async fn get_dashboard_versioned(
        &self,
        _path: &str,
        _tenant_id: &Option<String>,
    ) -> Result<Option<VersionedMetadata>, ConditionalMetadataError> {
        Err(ConditionalMetadataError::Unsupported(
            "versioned dashboard GET".into(),
        ))
    }
    async fn put_dashboard_conditional(
        &self,
        _path: &str,
        _bytes: Bytes,
        _condition: MetadataWriteCondition,
        _tenant_id: &Option<String>,
    ) -> Result<MetadataVersion, ConditionalMetadataError> {
        Err(ConditionalMetadataError::Unsupported(
            "conditional dashboard PUT".into(),
        ))
    }
    async fn delete_dashboard_conditional(
        &self,
        _path: &str,
        _version: MetadataVersion,
        _tenant_id: &Option<String>,
    ) -> Result<(), ConditionalMetadataError> {
        Err(ConditionalMetadataError::Unsupported(
            "conditional dashboard DELETE".into(),
        ))
    }
    async fn get_dashboards(&self) -> Result<HashMap<String, Vec<Bytes>>, MetastoreError>;
    async fn get_tenant_dashboards(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Bytes>, MetastoreError> {
        Ok(self
            .get_dashboards()
            .await?
            .remove(
                tenant_id
                    .as_deref()
                    .unwrap_or(crate::parseable::DEFAULT_TENANT),
            )
            .unwrap_or_default())
    }

    async fn put_dashboard(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_dashboard(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// chats
    async fn get_chats(
        &self,
    ) -> Result<DashMap<String, DashMap<String, Vec<Bytes>>>, MetastoreError>;
    async fn put_chat(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_chat(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// filters
    async fn get_filters(&self) -> Result<HashMap<String, Vec<Filter>>, MetastoreError>;
    async fn put_filter(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    /// Remove obsolete copies after the destination has been durably written.
    async fn reconcile_filter(
        &self,
        filter: &Filter,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_filter(
        &self,
        filter: &Filter,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// stream metadata
    /// `get_base` when set to true, will fetch the stream.json present at the base of
    /// the stream (independent of Mode of server)
    ///
    /// Otherwise the metastore will fetch whichever file is relevant to the current server mode
    async fn get_stream_json(
        &self,
        stream_name: &str,
        get_base: bool,
        tenant_id: &Option<String>,
        is_migration: bool,
    ) -> Result<Bytes, MetastoreError>;
    async fn put_stream_json(
        &self,
        obj: &dyn MetastoreObject,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    /// This function will fetch multiple stream jsons
    ///
    /// If mode is set to `Some(Ingest)`, then it will fetch all the ingestor stream jsons for the given stream
    ///
    /// If set to `None`, it will fetch all the stream jsons present in that stream
    async fn get_all_stream_jsons(
        &self,
        stream_name: &str,
        mode: Option<Mode>,
        tenant_id: &Option<String>,
        is_migration: bool,
    ) -> Result<Vec<Bytes>, MetastoreError>;

    /// Fetch manifests only for the explicitly requested date keys
    /// (e.g. `["date=2026-05-12"]`). Skips the top-level LIST to discover
    /// dates — callers must already know which dates to query (e.g. via
    /// the local hot-tier dir + a single object-store LIST when needed).
    async fn get_manifest_files_for_dates(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
        dates: &[String],
    ) -> Result<BTreeMap<String, Vec<Manifest>>, MetastoreError>;
    async fn get_manifest(
        &self,
        stream_name: &str,
        lower_bound: DateTime<Utc>,
        upper_bound: DateTime<Utc>,
        manifest_url: Option<String>,
        tenant_id: &Option<String>,
    ) -> Result<Option<Manifest>, MetastoreError>;
    /// Takes a concrete `&Manifest` rather than `&dyn MetastoreObject` because
    /// manifests have their own encoding (see `catalog::manifest::encode_manifest`)
    /// and must not go through the generic JSON path used by other metadata.
    async fn put_manifest(
        &self,
        manifest: &Manifest,
        stream_name: &str,
        lower_bound: DateTime<Utc>,
        upper_bound: DateTime<Utc>,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_manifest(
        &self,
        stream_name: &str,
        lower_bound: DateTime<Utc>,
        upper_bound: DateTime<Utc>,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn get_manifest_path(
        &self,
        stream_name: &str,
        lower_bound: DateTime<Utc>,
        upper_bound: DateTime<Utc>,
        tenant_id: &Option<String>,
    ) -> Result<String, MetastoreError>;

    /// schema
    /// This function will fetch all schemas for the given stream
    async fn get_all_schemas(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Schema>, MetastoreError>;
    /// Fetch the schema union and publish it only if the canonical schema lags.
    async fn refresh_schema(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
        schema_file: &str,
    ) -> Result<Schema, MetastoreError>;
    async fn get_schema(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<Bytes, MetastoreError>;
    async fn put_schema(
        &self,
        obj: Schema,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;

    /// parseable metadata
    async fn get_parseable_metadata(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Option<Bytes>, MetastoreError>;
    async fn get_ingestor_metadata(&self) -> Result<Vec<Bytes>, MetastoreError>;
    async fn put_parseable_metadata(
        &self,
        obj: &dyn MetastoreObject,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    async fn delete_tenant(&self, tenant_id: &str) -> Result<(), MetastoreError>;
    // async fn put_tenant_metadata(&self, obj: &dyn MetastoreObject) -> Result<(), MetastoreError>;

    /// node metadata
    async fn get_node_metadata(
        &self,
        node_type: NodeType,
        tenant_id: &Option<String>,
    ) -> Result<Vec<Bytes>, MetastoreError>;
    async fn delete_node_metadata(
        &self,
        domain_name: &str,
        node_type: NodeType,
    ) -> Result<bool, MetastoreError>;
    async fn put_node_metadata(&self, obj: &dyn MetastoreObject) -> Result<(), MetastoreError>;
    /// Backend health probe; object storage preserves its historical HEAD check.
    async fn check_health(&self, tenant_id: &Option<String>) -> Result<(), MetastoreError>;
    /// Time a metadata read, including failed reads, for the startup banner.
    async fn read_latency(&self, tenant_id: &Option<String>) -> std::time::Duration;
    /// Preserve backend-specific stream existence rules without reading bucket metadata at callers.
    async fn stream_exists(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<bool, MetastoreError>;
    /// Whether deletion has begun and lazy loading must be suppressed.
    async fn is_stream_deleting(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<bool, MetastoreError>;
    /// Remove stream metadata and its data, preserving the backend's deletion order.
    async fn delete_stream(
        &self,
        stream_name: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    /// Delete a physical date partition together with its manifest metadata.
    /// Snapshot removal is performed by the caller before this operation.
    async fn delete_stream_partition(
        &self,
        stream_name: &str,
        date: &str,
        tenant_id: &Option<String>,
    ) -> Result<(), MetastoreError>;
    /// Discovery candidates, including invalid entries which startup historically cleans up.
    async fn list_tenant_candidates(&self) -> Result<Vec<String>, MetastoreError>;
    async fn list_streams(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<HashSet<String>, MetastoreError>;
}

/// This trait allows a struct to get treated as a Metastore Object
///
/// A metastore object can be anything like configurations, user preferences, etc. Basically
/// anything that  has a defined structure can possibly be treated as an object.
pub trait MetastoreObject: ErasedSerialize + Sync {
    fn get_object_path(&self) -> String;
    fn get_object_id(&self) -> String;
}

// This macro makes the trait dyn-compatible
erased_serde::serialize_trait_object!(MetastoreObject);
