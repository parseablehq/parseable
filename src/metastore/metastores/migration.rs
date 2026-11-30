//! Offline document transfer. Bodies are processed one at a time; inventories hold keys only.
use super::postgres_documents::PostgresDocuments;
use crate::storage::{ObjectStorage, ObjectStorageError};
use anyhow::{Context, ensure};
use bytes::Bytes;
use relative_path::RelativePath;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) type InventoryDocument = (
    String,
    (String, &'static str),
    chrono::DateTime<chrono::Utc>,
);

pub const PAIR: &str = ".parseable/postgres-metastore-id";
pub const BUSY: &str = ".parseable/metastore-migration";

fn migration_help_requested() -> bool {
    std::env::args().any(|a| a == "--metadata-migration" || a.starts_with("--metadata-migration="))
}

#[derive(clap::Args, Debug, Default)]
pub struct MigrationOptions {
    /// Offline operation; requires the server and all other writers to be stopped.
    #[arg(long, value_enum)]
    pub metadata_migration: Option<Action>,
    #[arg(long, hide = !migration_help_requested(), requires = "metadata_migration")]
    pub acknowledge_server_stopped: bool,
    #[arg(
        long = "dry-run",
        visible_alias = "migration-dry-run",
        hide = !migration_help_requested(), requires = "metadata_migration"
    )]
    pub migration_dry_run: bool,
    /// Retired broad override; use the explicit bucket-change override instead.
    #[arg(long, hide = !migration_help_requested(), requires = "metadata_migration")]
    pub migration_force: bool,
    /// Explicitly authorize overwriting metadata changed by bucket writers since import.
    #[arg(long, hide = !migration_help_requested(), requires = "metadata_migration")]
    pub overwrite_bucket_changes_since_import: bool,
    #[arg(
        long,
        hide = !migration_help_requested(), requires = "metadata_migration",
        conflicts_with = "migration_dry_run"
    )]
    pub abort: bool,
    /// Permit missing snapshot manifests during import, retaining the dangling reference.
    #[arg(long, hide = !migration_help_requested(), requires = "metadata_migration")]
    pub allow_dangling_snapshot_references: bool,
    /// Explicitly exclude non-Parseable bucket prefixes (e.g. shared-bucket sibling apps)
    /// from the migration inventory. Repeatable.
    #[arg(long, hide = !migration_help_requested(), requires = "metadata_migration")]
    pub ignore_prefix: Vec<String>,
    #[cfg(test)]
    #[arg(skip)]
    pub injected_failure: Option<&'static str>,
}
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Import,
    Export,
    Verify,
}

pub async fn optional(store: &dyn ObjectStorage, key: &str) -> anyhow::Result<Option<Bytes>> {
    match store.get_object(RelativePath::new(key), &None).await {
        Ok(b) => Ok(Some(b)),
        Err(ObjectStorageError::NoSuchKey(_)) => Ok(None),
        Err(ObjectStorageError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
pub(crate) fn recovery_override(value: Option<&str>, id: &[u8]) -> bool {
    value.is_some_and(|v| v.as_bytes() == id)
}
pub async fn guard(store: &dyn ObjectStorage, postgres: bool) -> anyhow::Result<()> {
    ensure!(
        optional(store, BUSY).await?.is_none(),
        "offline metadata migration incomplete; stop all writers and rerun the migration command"
    );
    if let Some(id) = optional(store, PAIR).await?
        && !postgres
    {
        ensure!(
            recovery_override(
                std::env::var("P_ALLOW_PAIRED_BUCKET").ok().as_deref(),
                id.as_ref()
            ),
            "bucket paired with PostgreSQL; object-store metadata is stale. Export first, or explicitly set P_ALLOW_PAIRED_BUCKET=<pairing-id> for disaster recovery"
        );
    }
    Ok(())
}

pub fn digest(body: &[u8]) -> String {
    format!("{:x}", Sha256::digest(body))
}

pub(crate) use super::document_metastore::document_scope;

pub(crate) fn stream_references(body: &[u8]) -> anyhow::Result<Vec<String>> {
    let value: serde_json::Value = serde_json::from_slice(body)?;
    if matches!(value["version"].as_str(), Some("v1" | "v2" | "v3")) {
        let list = value
            .pointer("/snapshot/manifest_list")
            .and_then(|v| v.as_array());
        return list
            .into_iter()
            .flatten()
            .map(|v| {
                v["manifest_path"]
                    .as_str()
                    .map(str::to_owned)
                    .context("legacy snapshot has invalid manifest path")
            })
            .collect();
    }
    let config: crate::storage::ObjectStoreFormat = serde_json::from_value(value)?;
    Ok(config
        .snapshot
        .manifest_list
        .into_iter()
        .map(|m| m.manifest_path)
        .collect())
}

/// An explicit default-tenant prefix is an alias only for tenant-shaped
/// metadata (not for a default stream actually named DEFAULT_TENANT).
pub(crate) fn canonical_key(key: &str) -> &str {
    let Some(rest) = key.strip_prefix("DEFAULT_TENANT/") else {
        return key;
    };
    let parts: Vec<_> = rest.split('/').collect();
    if parts.first().is_some_and(|p| {
        p.starts_with('.') && *p != ".stream" && *p != ".schema" && *p != ".stream.json"
    }) || parts.get(1).is_some_and(|p| {
        *p == ".stream"
            || p.contains(".schema")
            || p.ends_with("stream.json")
            || p.starts_with("date=")
    }) {
        rest
    } else {
        key
    }
}

// Keep bytes unchanged unless a legacy explicit default-tenant locator must
// follow its document to the canonical namespace. Unknown JSON fields survive.
pub(crate) fn import_body(
    store: &dyn ObjectStorage,
    key: &str,
    body: &Bytes,
) -> anyhow::Result<Bytes> {
    if !key.ends_with("stream.json") {
        return Ok(body.clone());
    }
    let mut value: serde_json::Value = serde_json::from_slice(body)?;
    let base = store.absolute_url(RelativePath::new(""));
    let mut changed = false;
    if let Some(items) = value
        .pointer_mut("/snapshot/manifest_list")
        .and_then(|v| v.as_array_mut())
    {
        for item in items {
            if let Some(path) = item.get("manifest_path").and_then(|v| v.as_str()) {
                let relative = path
                    .strip_prefix(base.as_ref())
                    .and_then(|s| s.strip_prefix('/'))
                    .unwrap_or(path);
                let canonical = canonical_key(relative);
                if canonical != relative {
                    let replacement = if relative != path {
                        format!("{base}/{canonical}")
                    } else {
                        canonical.to_owned()
                    };
                    item["manifest_path"] = replacement.into();
                    changed = true;
                }
            }
        }
    }
    Ok(if changed {
        Bytes::from(serde_json::to_vec(&value)?)
    } else {
        body.clone()
    })
}

pub(crate) async fn validate(
    store: &dyn ObjectStorage,
    key: &str,
    body: &Bytes,
) -> anyhow::Result<()> {
    if key.ends_with("manifest.json") {
        crate::catalog::manifest::decode_manifest(body)?;
    } else if key.ends_with("stream.json") {
        for manifest_path in stream_references(body).with_context(|| key.to_owned())? {
            let bytes = store
                .get_object(RelativePath::new(&manifest_path), &None)
                .await
                .with_context(|| format!("{key}: missing manifest {manifest_path}"))?;
            crate::catalog::manifest::decode_manifest(&bytes)?;
        }
    } else if key.contains(".schema") {
        serde_json::from_slice::<arrow_schema::Schema>(body).with_context(|| key.to_owned())?;
    } else {
        serde_json::from_slice::<serde_json::Value>(body).with_context(|| key.to_owned())?;
    }
    ensure!(
        !key.ends_with(".deleting") && !key.contains(".tombstones/"),
        "unfinished deletion: {key}"
    );
    Ok(())
}

pub(crate) fn normalized_ignore_prefixes(opts: &MigrationOptions) -> anyhow::Result<Vec<String>> {
    opts.ignore_prefix
        .iter()
        .map(|raw| {
            let trimmed = raw.trim().trim_start_matches('/');
            ensure!(!trimmed.is_empty(), "--ignore-prefix cannot be empty");
            let normalized = if trimmed.ends_with('/') {
                trimmed.to_owned()
            } else {
                format!("{trimmed}/")
            };
            let first = normalized.split('/').next().unwrap_or("");
            ensure!(
                !matches!(
                    first,
                    ".parseable"
                        | ".keystone"
                        | ".users"
                        | ".alerts"
                        | ".targets"
                        | ".settings"
                        | ".correlations"
                        | ".dashboard-titles"
                        | ".dashboard-locators"
                        | ".dashboard-locations"
                ),
                "--ignore-prefix cannot exclude Parseable system metadata prefix: {normalized}"
            );
            Ok(normalized)
        })
        .collect()
}

/// True when `key` lies beneath any normalized `--ignore-prefix`.
pub(crate) fn ignored_by(key: &str, prefixes: &[String]) -> bool {
    prefixes.iter().any(|p| key.starts_with(p.as_str()))
}

fn known_hidden_component(component: &str) -> bool {
    matches!(
        component,
        ".parseable"
            | ".keystone"
            | ".users"
            | ".alerts"
            | ".targets"
            | ".settings"
            | ".correlations"
            | ".stream"
            | ".dashboard-titles"
            | ".dashboard-locators"
            | ".dashboard-locations"
            | ".parseable.json"
            | ".schema"
            | ".stream.json"
    ) || component.starts_with(".ingestor.")
        || component.starts_with(".querier.")
}

/// A key the migration would transfer as Parseable metadata (stream, schema,
/// manifest, tenant or user document). Sibling-app keys whose hidden components
/// Parseable does not own are not recognized.
pub(crate) fn is_parseable_metadata(key: &str) -> bool {
    document_scope(key).is_some()
        && key
            .split('/')
            .filter(|p| p.starts_with('.'))
            .all(known_hidden_component)
}

/// Removes keys under `--ignore-prefix`, refusing any exclusion that would
/// silently drop recognized Parseable metadata (a stream, tenant or user
/// document). Returns the kept inventory and the number of ignored keys.
pub(crate) fn apply_ignore_prefixes<T>(
    inventory: Vec<(String, T)>,
    prefixes: &[String],
) -> anyhow::Result<(Vec<(String, T)>, usize)> {
    if prefixes.is_empty() {
        return Ok((inventory, 0));
    }
    let mut kept = Vec::with_capacity(inventory.len());
    let mut ignored = 0usize;
    let mut covered = Vec::new();
    for (key, value) in inventory {
        if ignored_by(&key, prefixes) {
            ignored += 1;
            if is_parseable_metadata(&key) {
                covered.push(key);
            }
        } else {
            kept.push((key, value));
        }
    }
    for key in covered.iter().take(100) {
        eprintln!("IGNORE-PREFIX covers Parseable metadata key={key}");
    }
    ensure!(
        covered.is_empty(),
        "--ignore-prefix covers {} recognized Parseable metadata keys (first 100 shown, e.g. {}); exclude only non-Parseable prefixes",
        covered.len(),
        covered.first().map(String::as_str).unwrap_or_default()
    );
    Ok((kept, ignored))
}

pub async fn run(
    store: Arc<dyn ObjectStorage>,
    db: &PostgresDocuments,
    opts: &MigrationOptions,
) -> anyhow::Result<()> {
    let action = opts.metadata_migration.context("missing operation")?;
    ensure!(
        !opts.migration_force,
        "--migration-force is retired: normal rollback needs no flag; to overwrite metadata changed by bucket writers use --overwrite-bucket-changes-since-import after backup"
    );
    ensure!(
        opts.acknowledge_server_stopped,
        "requires --acknowledge-server-stopped; stop ALL servers and writers first"
    );
    eprintln!("OFFLINE migration: all servers must remain stopped. No writer fencing exists.");
    #[cfg(test)]
    eprintln!(
        "TEST transfer: action={action:?} dry_run={} abort={} injection={:?}",
        opts.migration_dry_run, opts.abort, opts.injected_failure
    );

    let mut transfer_lock = db.transfer_lock().await?;
    db.migration_preflight(store.as_ref(), opts).await?;
    if opts.abort {
        return db
            .abort_migration(store.as_ref(), action, &transfer_lock)
            .await;
    }
    let ignored_prefixes = normalized_ignore_prefixes(opts)?;
    let (inventory, ignored_count) =
        apply_ignore_prefixes(store.metadata_inventory().await?, &ignored_prefixes)?;
    if ignored_count > 0 {
        eprintln!("ignored keys under --ignore-prefix: {ignored_count}");
    }
    let mut skipped = 0;
    for (key, _) in &inventory {
        if document_scope(key).is_none() {
            skipped += 1;
            eprintln!("skipped key={key}");
        }
        if key.starts_with(".parseable-metadata-locks/") && key.ends_with(".lock") {
            continue;
        }
        for component in key.split('/').filter(|p| p.starts_with('.')) {
            ensure!(
                known_hidden_component(component),
                "unknown hidden metadata key: {key}"
            );
        }
    }
    eprintln!("skipped keys: {skipped}");
    let keys: Vec<_> = inventory
        .iter()
        .filter_map(|(k, modified)| document_scope(k).map(|scope| (k.clone(), scope, *modified)))
        .collect();
    let canonical: std::collections::HashSet<_> =
        keys.iter().map(|(key, _, _)| canonical_key(key)).collect();
    ensure!(
        action != Action::Import || canonical.len() == keys.len(),
        "duplicate metadata keys after default-tenant normalization"
    );
    let mut counts = BTreeMap::<(String, String), (usize, usize)>::new();
    use futures::{StreamExt, TryStreamExt};
    let statistics: Vec<_> = futures::stream::iter(&keys)
        .map(|(key, (tenant, kind), modified)| {
            let store = &store;
            async move {
                let body = store.get_object(RelativePath::new(key), &None).await?;
                if action != Action::Export {
                    match validate(store.as_ref(), key, &body).await {
                        Err(e)
                            if opts.allow_dangling_snapshot_references
                                && e.to_string().contains("missing manifest") =>
                        {
                            eprintln!("OVERRIDE dangling snapshot reference: {e:#}")
                        }
                        result => result?,
                    }
                }
                if chrono::Utc::now()
                    .signed_duration_since(*modified)
                    .num_seconds()
                    < 120
                {
                    eprintln!("WARNING recently modified metadata (possible active writer): {key}");
                }
                println!(
                    "bucket tenant={tenant:?} kind={kind} key={key} bytes={} sha256={}",
                    body.len(),
                    digest(&body)
                );
                Ok::<_, anyhow::Error>(((tenant.clone(), kind.to_string()), body.len()))
            }
        })
        .buffer_unordered(16)
        .try_collect()
        .await?;
    for (scope, bytes) in statistics {
        let count = counts.entry(scope).or_default();
        count.0 += 1;
        count.1 += bytes;
    }
    eprintln!("counts by (tenant, kind): {counts:?}");
    // Dry-run never bootstraps SQL or writes a bucket marker.
    if opts.migration_dry_run {
        if action == Action::Export {
            let client = db.client().await?;
            db.export_preflight(&client, store.as_ref(), opts, &keys)
                .await?;
        }
        transfer_lock.batch_execute("SELECT 1").await?;
        return Ok(());
    }
    transfer_lock.batch_execute("SELECT 1").await?;
    db.migrate(store, opts, &keys, &mut transfer_lock).await
}

pub(crate) fn failure_point(opts: &MigrationOptions, step: &str) -> anyhow::Result<()> {
    #[cfg(test)]
    anyhow::ensure!(
        opts.injected_failure != Some(step),
        "injected failure: {step}"
    );
    #[cfg(not(test))]
    let _ = (opts, step);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{metastore::metastores::postgres_metastore::PostgresOptions, storage::LocalFS};

    #[test]
    fn recovery_overrides_require_exact_backend_id() {
        for value in [
            None,
            Some("true"),
            Some("false"),
            Some(""),
            Some("another-backend"),
        ] {
            assert!(!recovery_override(value, b"backend"));
        }
        assert!(recovery_override(Some("backend"), b"backend"));
    }
    fn ignore(prefixes: &[&str]) -> Vec<String> {
        normalized_ignore_prefixes(&MigrationOptions {
            ignore_prefix: prefixes.iter().map(|p| p.to_string()).collect(),
            ..Default::default()
        })
        .unwrap()
    }

    fn inventory(keys: &[&str]) -> Vec<(String, ())> {
        keys.iter().map(|k| (k.to_string(), ())).collect()
    }

    #[test]
    fn ignore_prefix_refuses_to_drop_a_stream() {
        let prefixes = ignore(&["logs"]);
        let err = apply_ignore_prefixes(
            inventory(&["logs/.stream.json", ".parseable.json"]),
            &prefixes,
        )
        .unwrap_err();
        assert!(err.to_string().contains("logs/.stream.json"), "{err:#}");
        for key in [
            "logs/.stream/.stream.json",
            "logs/.stream/.schema",
            "logs/date=2026-01-01/ingestor.node.manifest.json",
        ] {
            assert!(
                apply_ignore_prefixes(inventory(&[key]), &prefixes).is_err(),
                "{key}"
            );
        }
    }

    #[test]
    fn ignore_prefix_refuses_to_drop_tenant_documents() {
        let prefixes = ignore(&["tenant/.users"]);
        let err = apply_ignore_prefixes(
            inventory(&[
                "tenant/.users/owner/.dashboard-titles/key.json",
                "tenant/.users/owner/filters/one.json",
                "logs/.stream.json",
            ]),
            &prefixes,
        )
        .unwrap_err();
        assert!(err.to_string().contains("2 recognized"), "{err:#}");
        assert!(
            apply_ignore_prefixes(inventory(&["tenant/.parseable.json"]), &ignore(&["tenant"]))
                .is_err()
        );
    }

    #[test]
    fn ignore_prefix_drops_unrelated_sibling_prefix() {
        let (kept, ignored) = apply_ignore_prefixes(
            inventory(&[
                ".parseable.json",
                "logs/.stream.json",
                "sibling/.config",
                "sibling/nested/.state",
                "sibling/data.json",
                "siblings/.stream.json",
            ]),
            &ignore(&["sibling"]),
        )
        .unwrap();
        assert_eq!(ignored, 3);
        assert_eq!(
            kept.into_iter().map(|(k, _)| k).collect::<Vec<_>>(),
            [
                ".parseable.json",
                "logs/.stream.json",
                "siblings/.stream.json"
            ]
        );
        assert!(ignored_by("sibling/a", &ignore(&["/sibling/"])));
        assert!(!ignored_by("siblings/a", &ignore(&["sibling"])));
    }

    #[tokio::test]
    async fn export_refuses_destinations_under_ignore_prefix() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("P_TEST_POSTGRES_URL") else {
            eprintln!("SKIP export ignore-prefix: P_TEST_POSTGRES_URL unset");
            return Ok(());
        };
        let root = tempfile::tempdir()?;
        let storage: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(root.path().to_owned()));
        let admin = PostgresDocuments::new(
            &PostgresOptions {
                metastore_postgres_url: Some(url.clone()),
                ..Default::default()
            },
            "ignore".into(),
            storage.clone(),
        )?;
        let database = format!("ignore_{}", uuid::Uuid::new_v4().simple());
        admin
            .client()
            .await?
            .batch_execute(&format!("CREATE DATABASE {database}"))
            .await?;
        let result = async {
            let mut url = url::Url::parse(&url)?;
            url.set_path(&database);
            let db = PostgresDocuments::new(
                &PostgresOptions {
                    metastore_postgres_url: Some(url.to_string()),
                    ..Default::default()
                },
                "ignore".into(),
                storage.clone(),
            )?;
            let key = "logs/.stream/.stream.json";
            let body = Bytes::from(serde_json::to_vec(
                &crate::storage::ObjectStoreFormat::default(),
            )?);
            storage
                .put_object(RelativePath::new(key), body.clone(), &None)
                .await?;
            let mut command = MigrationOptions {
                metadata_migration: Some(Action::Import),
                acknowledge_server_stopped: true,
                ..Default::default()
            };
            run(storage.clone(), &db, &command).await?;
            // Hide the bucket copy so only SQL knows the stream; the bucket inventory
            // check cannot catch the overlap and export would recreate the object.
            storage.delete_object(RelativePath::new(key), &None).await?;
            command.metadata_migration = Some(Action::Export);
            command.overwrite_bucket_changes_since_import = true;
            command.ignore_prefix = vec!["logs".into()];
            for dry_run in [true, false] {
                command.migration_dry_run = dry_run;
                let err = run(storage.clone(), &db, &command).await.unwrap_err();
                assert!(
                    format!("{err:#}").contains("SQL export destinations"),
                    "dry_run={dry_run}: {err:#}"
                );
                assert!(
                    optional(storage.as_ref(), key).await?.is_none(),
                    "dry_run={dry_run}"
                );
                assert!(
                    optional(storage.as_ref(), BUSY).await?.is_none(),
                    "dry_run={dry_run}"
                );
            }
            command.ignore_prefix = vec!["sibling".into()];
            run(storage.clone(), &db, &command).await?;
            assert_eq!(
                storage.get_object(RelativePath::new(key), &None).await?,
                body
            );
            anyhow::Ok(())
        }
        .await;
        admin
            .client()
            .await?
            .batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
            .await?;
        result
    }

    #[test]
    fn inventory_scope_preserves_all_document_namespaces() {
        assert_eq!(
            canonical_key("DEFAULT_TENANT/logs/.ingestor.node.schema"),
            "logs/.ingestor.node.schema"
        );
        assert_eq!(
            canonical_key("DEFAULT_TENANT/logs/.ingestor.node.stream.json"),
            "logs/.ingestor.node.stream.json"
        );
        for (key, tenant, kind) in [
            (".parseable.json", "", "document"),
            ("logs/.stream.json", "", "stream"),
            ("logs/.schema", "", "schema"),
            ("tenant/logs/.stream.json", "tenant", "stream"),
            ("tenant/logs/.schema", "tenant", "schema"),
            ("tenant/.parseable.json", "tenant", "document"),
            ("logs/.stream/.ingestor.node.stream.json", "", "stream"),
            (
                "tenant/logs/.stream/.ingestor.node.schema",
                "tenant",
                "schema",
            ),
            (
                "tenant/logs/date=2026-01-01/ingestor.node.manifest.json",
                "tenant",
                "manifest",
            ),
            (
                "logs/date=2026-01-01/ingestor.node.manifest.json",
                "",
                "manifest",
            ),
            (
                "tenant/.users/owner/.dashboard-titles/key.json",
                "tenant",
                "document",
            ),
            (".parseable/ingestor.node.json", "", "document"),
        ] {
            assert_eq!(
                document_scope(key),
                Some((tenant.to_owned(), kind)),
                "{key}"
            );
        }
        for key in [PAIR, BUSY, "logs/date=2026-01-01/data.parquet"] {
            assert!(document_scope(key).is_none());
        }
    }

    #[tokio::test]
    async fn invalid_stream_and_missing_snapshot_manifest_fail_before_writes() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalFS::new(root.path().to_owned());
        assert!(
            validate(
                &store,
                "logs/.stream/.stream.json",
                &Bytes::from_static(b"{}")
            )
            .await
            .is_err()
        );
        let mut config = crate::storage::ObjectStoreFormat::default();
        config
            .snapshot
            .manifest_list
            .push(crate::catalog::snapshot::ManifestItem {
                manifest_path: "logs/date=2026-01-01/ingestor.missing.manifest.json".into(),
                time_lower_bound: chrono::Utc::now(),
                time_upper_bound: chrono::Utc::now(),
                events_ingested: 0,
                ingestion_size: 0,
                storage_size: 0,
            });
        assert!(
            validate(
                &store,
                "logs/.stream/.stream.json",
                &Bytes::from(serde_json::to_vec(&config).unwrap())
            )
            .await
            .is_err()
        );
        assert!(
            validate(
                &store,
                ".users/owner/filters/broken.json",
                &Bytes::from_static(b"not-json")
            )
            .await
            .is_err()
        );
        assert!(optional(&store, BUSY).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn minio_metadata_inventory_encoding_and_scale() -> anyhow::Result<()> {
        let Ok(endpoint) = std::env::var("P_TEST_REVIEW_S3_URL") else {
            eprintln!("SKIP MinIO inventory: P_TEST_REVIEW_S3_URL unset");
            return Ok(());
        };
        if std::env::var_os("P_MINIO_INVENTORY_CHILD").is_none() {
            let output=std::process::Command::new(std::env::current_exe()?).args(["--exact","metastore::metastores::migration::tests::minio_metadata_inventory_encoding_and_scale","--nocapture"]).env("P_MINIO_INVENTORY_CHILD","1").output()?;
            anyhow::ensure!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout).to_string()
                    + &String::from_utf8_lossy(&output.stderr)
            );
            return Ok(());
        }
        use crate::storage::ObjectStorageProvider;
        use clap::Parser;
        #[derive(clap::Parser)]
        struct Args {
            #[command(flatten)]
            storage: crate::storage::S3Config,
        }
        let provider = Args::parse_from([
            "test",
            "--endpoint-url",
            &endpoint,
            "--region",
            "us-east-1",
            "--bucket-name",
            "review",
            "--access-key-id",
            "minioadmin",
            "--secret-key",
            "minioadmin",
        ])
        .storage;
        let store = provider.construct_client();
        let date = format!("date=2026-01-01-{}", uuid::Uuid::new_v4().simple());
        let manifest_key = format!("café/{date}/manifest.json");
        for key in [
            "café/.stream/.schema",
            ".users/auth0|é/filters/one.json",
            manifest_key.as_str(),
        ] {
            store
                .put_object(RelativePath::new(key), Bytes::from_static(b"{}"), &None)
                .await?;
        }
        let counter = || {
            crate::metrics::STORAGE_REQUEST_RESPONSE_TIME
                .with_label_values(&["s3", "LIST_DELIM", "200"])
                .get_sample_count()
        };
        let n = counter();
        let before = store.metadata_inventory().await?;
        let requests = counter() - n;
        for i in 0..100 {
            store
                .put_object(
                    RelativePath::new(&format!("café/{date}/hour=00/minute={i}/data.parquet")),
                    Bytes::new(),
                    &None,
                )
                .await?;
        }
        let n = counter();
        let after = store.metadata_inventory().await?;
        assert_eq!(
            requests,
            counter() - n,
            "parquet files must not add inventory requests"
        );
        assert_eq!(before, after);
        for expected in [
            "café/.stream/.schema",
            ".users/auth0|é/filters/one.json",
            manifest_key.as_str(),
        ] {
            assert!(
                after.iter().any(|(key, _)| key == expected),
                "inventory missing {expected}"
            );
        }
        for (key, _) in after {
            store.get_object(RelativePath::new(&key), &None).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn dangling_import_can_be_exported_with_the_same_override() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("P_TEST_POSTGRES_URL") else {
            eprintln!("SKIP dangling import/export: P_TEST_POSTGRES_URL unset");
            return Ok(());
        };
        let root = tempfile::tempdir()?;
        let storage: Arc<dyn ObjectStorage> = Arc::new(LocalFS::new(root.path().to_owned()));
        let admin = PostgresDocuments::new(
            &PostgresOptions {
                metastore_postgres_url: Some(url.clone()),
                ..Default::default()
            },
            "dangling".into(),
            storage.clone(),
        )?;
        let database = format!("dangling_{}", uuid::Uuid::new_v4().simple());
        admin
            .client()
            .await?
            .batch_execute(&format!("CREATE DATABASE {database}"))
            .await?;
        let result = async {
            let mut url = url::Url::parse(&url)?;
            url.set_path(&database);
            let db = PostgresDocuments::new(&PostgresOptions { metastore_postgres_url: Some(url.to_string()), ..Default::default() }, "dangling".into(), storage.clone())?;
            let body = Bytes::from_static(br#"{"version":"v3","snapshot":{"manifest_list":[{"manifest_path":"logs/date=2026-01-01/missing.manifest.json"}]}}"#);
            storage.put_object(RelativePath::new("logs/.stream/.stream.json"), body.clone(), &None).await?;
            let mut command = MigrationOptions { metadata_migration: Some(Action::Import), acknowledge_server_stopped: true, ..Default::default() };
            assert!(run(storage.clone(), &db, &command).await.is_err());
            command.allow_dangling_snapshot_references = true;
            run(storage.clone(), &db, &command).await?;
            command.metadata_migration = Some(Action::Export);
            command.migration_dry_run = true;
            command.allow_dangling_snapshot_references = false;
            assert!(run(storage.clone(), &db, &command).await.is_err());
            command.allow_dangling_snapshot_references = true;
            run(storage.clone(), &db, &command).await?;
            command.migration_dry_run = false;
            run(storage.clone(), &db, &command).await?;
            assert_eq!(storage.get_object(RelativePath::new("logs/.stream/.stream.json"), &None).await?, body);
            storage.check_migration_guard().await?;
            anyhow::Ok(())
        }.await;
        admin
            .client()
            .await?
            .batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
            .await?;
        result
    }

    #[tokio::test]
    async fn migration_round_trip_postgres() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("P_TEST_POSTGRES_URL") else {
            eprintln!("skip migration PostgreSQL test: P_TEST_POSTGRES_URL unset");
            return Ok(());
        };
        let root = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStorage> =
            if let Ok(endpoint) = std::env::var("P_TEST_REVIEW_S3_URL") {
                use crate::storage::ObjectStorageProvider;
                use clap::Parser;
                #[derive(clap::Parser)]
                struct Args {
                    #[command(flatten)]
                    storage: crate::storage::S3Config,
                }
                Args::parse_from([
                    "test",
                    "--endpoint-url",
                    &endpoint,
                    "--region",
                    "us-east-1",
                    "--bucket-name",
                    "migration-unit",
                    "--access-key-id",
                    "minioadmin",
                    "--secret-key",
                    "minioadmin",
                ])
                .storage
                .construct_client()
            } else {
                eprintln!("SKIP MinIO round trip: P_TEST_REVIEW_S3_URL unset; exercising LocalFS");
                Arc::new(LocalFS::new(root.path().to_owned()))
            };
        let options = PostgresOptions {
            metastore_postgres_url: Some(url.clone()),
            metastore_postgres_statement_timeout_ms: 30000,
            ..Default::default()
        };
        let admin = PostgresDocuments::new(&options, "test".into(), store.clone())?;
        let schema = format!("migration_{}", uuid::Uuid::new_v4().simple());
        admin
            .client()
            .await?
            .batch_execute(&format!("CREATE DATABASE {schema}"))
            .await?;
        let result = async {
            let mut url = url::Url::parse(&url)?;
            url.set_path(&format!("/{schema}"));
            let opts = PostgresOptions {
                metastore_postgres_url: Some(url.to_string()),
                metastore_postgres_pool_size: 1,
                metastore_postgres_statement_timeout_ms: 30000,
                ..Default::default()
            };
            let db = PostgresDocuments::new(&opts, "test".into(), store.clone())?;
            let plain = Bytes::from(serde_json::to_vec(
                &crate::catalog::manifest::Manifest::default(),
            )?);
            let compressed = crate::catalog::manifest::encode_manifest(
                &crate::catalog::manifest::Manifest::default(),
            )?;
            let mut documents = vec![
                (
                    ".parseable.json".to_owned(),
                    Bytes::from_static(b"{ \"users\":[], \"roles\":{} }\n"),
                ),
                (
                    "café/date=2026-01-01/ingestor.one.manifest.json".into(),
                    plain,
                ),
                (
                    "tenant/logs/date=2026-01-01/ingestor.two.manifest.json".into(),
                    compressed,
                ),
            ];
            let mut config = crate::storage::ObjectStoreFormat::default();
            config
                .snapshot
                .manifest_list
                .push(crate::catalog::snapshot::ManifestItem {
                    manifest_path: if store.store_url().scheme() == "file" {
                        store
                            .absolute_url(RelativePath::new(&documents[1].0))
                            .to_string()
                    } else {
                        documents[1].0.clone()
                    },
                    time_lower_bound: chrono::Utc::now(),
                    time_upper_bound: chrono::Utc::now(),
                    events_ingested: 0,
                    ingestion_size: 0,
                    storage_size: 0,
                });
            documents.push((
                "café/.stream/.ingestor.one.stream.json".into(),
                Bytes::from(serde_json::to_vec(&config)?),
            ));
            for prefix in [
                ".users/auth0|é/dashboards",
                ".users/owner/filters",
                ".alerts",
                ".targets",
                ".settings",
                ".parseable",
                ".correlations",
                ".keystone",
            ] {
                for tenant in ["", "tenant/"] {
                    documents.push((
                        format!("{tenant}{prefix}/fixture.json"),
                        Bytes::from_static(b"{\"unknown\":true} \n"),
                    ));
                }
            }
            documents.push((
                "DEFAULT_TENANT/alias/.stream/.stream.json".into(),
                Bytes::from_static(br#"{"version":"v3","snapshot":{"manifest_list":[{"manifest_path":"DEFAULT_TENANT/alias/date=2026-01-01/manifest.json"}]}}"#),
            ));
            documents.push((
                "DEFAULT_TENANT/alias/date=2026-01-01/manifest.json".into(),
                crate::catalog::manifest::encode_manifest(
                    &crate::catalog::manifest::Manifest::default(),
                )?,
            ));
            for (key, body) in &documents {
                store
                    .put_object(RelativePath::new(key), body.clone(), &None)
                    .await?;
            }
            let mut command = MigrationOptions {
                metadata_migration: Some(Action::Import),
                acknowledge_server_stopped: true,
                migration_dry_run: true,
                migration_force: false,
                ..Default::default()
            };
            let pinned_options = PostgresOptions {
                metastore_postgres_id: Some("wrong-id".into()),
                ..opts.clone()
            };
            let pinned = PostgresDocuments::new(&pinned_options, "test".into(), store.clone())?;
            assert!(
                run(store.clone(), &pinned, &command)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("pinned backend")
            );
            let lock = db.transfer_lock().await?;
            assert!(
                run(store.clone(), &db, &command)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("another offline")
            );
            command.abort = true;
            assert!(run(store.clone(), &db, &command).await.unwrap_err().to_string().contains("another offline"));
            command.abort = false;
            drop(lock);
            run(store.clone(), &db, &command).await?;
            assert!(optional(store.as_ref(), PAIR).await?.is_none());
            command.migration_dry_run = false;
            command.injected_failure = Some("marker");
            assert!(run(store.clone(), &db, &command).await.is_err());
            command.abort = true;
            run(store.clone(), &db, &command).await?;
            store.check_migration_guard().await?;
            command.abort = false;
            for step in [
                "marker",
                "spool",
                "lock-loss",
                "import-before-commit",
                "import-commit",
                "paired",
            ] {
                command.injected_failure = Some(step);
                assert!(run(store.clone(), &db, &command).await.is_err(), "{step}");
                if step == "spool" {
                    let id: String = db.client().await?.query_one("SELECT id FROM parseable_backend", &[]).await?.get(0);
                    let spool = std::env::current_dir()?.join(format!(".parseable-migration-spool-{id}"));
                    #[cfg(unix)] {
                        use std::os::unix::fs::PermissionsExt;
                        assert_eq!(std::fs::metadata(&spool)?.permissions().mode() & 0o777, 0o700);
                    }
                    std::fs::write(spool.join("stale"), b"private RBAC metadata")?;
                    command.abort = true;
                    run(store.clone(), &db, &command).await?;
                    assert!(!spool.exists(), "abort must clean stale private spools under the transfer lock");
                    command.abort = false;
                }
                if step == "lock-loss" {
                    assert_eq!(db.client().await?.query_one("SELECT count(*) FROM parseable_documents", &[]).await?.get::<_, i64>(0), 0);
                    assert!(optional(store.as_ref(), PAIR).await?.is_none());
                    command.abort = true;
                    run(store.clone(), &db, &command).await?;
                    command.abort = false;
                }
                if step == "import-commit" {
                    command.abort = true;
                    run(store.clone(), &db, &command).await?;
                    assert_eq!(
                        db.client()
                            .await?
                            .query_one("SELECT count(*) FROM parseable_documents", &[])
                            .await?
                            .get::<_, i64>(0),
                        0
                    );
                    command.abort = false;
                }
            }
            command.injected_failure = None;
            command.abort = true;
            assert!(
                run(store.clone(), &db, &command).await.is_err(),
                "committed import cannot abort"
            );
            command.abort = false;
            run(store.clone(), &db, &command).await?;
            assert!(store.check_migration_guard().await.is_err());
            assert!(run(store.clone(), &db, &command).await.is_err());
            command.metadata_migration = Some(Action::Verify);
            run(store.clone(), &db, &command).await?;
            let alias = "DEFAULT_TENANT/alias/date=2026-01-01/manifest.json";
            assert!(db.get_object(RelativePath::new(alias), &None).await.is_ok());
            assert_eq!(db.manifest_batch(&[alias.to_owned()], &None).await?.len(), 1);
            command.metadata_migration = Some(Action::Export);
            command.migration_dry_run = true;
            run(store.clone(), &db, &command).await?;
            let original = store
                .get_object(RelativePath::new(&documents[0].0), &None)
                .await?;
            store
                .delete_object(RelativePath::new(&documents[0].0), &None)
                .await?;
            assert!(
                run(store.clone(), &db, &command).await.is_err(),
                "deleted imported key must conflict even in dry run"
            );
            command.overwrite_bucket_changes_since_import = true;
            run(store.clone(), &db, &command).await?;
            assert!(
                optional(store.as_ref(), &documents[0].0).await?.is_none(),
                "dry run must not restore key"
            );
            store
                .put_object(RelativePath::new(&documents[0].0), original, &None)
                .await?;
            let extra = ".users/owner/filters/after-import.json";
            store
                .put_object(RelativePath::new(extra), Bytes::from_static(b"{}"), &None)
                .await?;
            command.overwrite_bucket_changes_since_import = false;
            assert!(run(store.clone(), &db, &command).await.is_err());
            command.overwrite_bucket_changes_since_import = true;
            run(store.clone(), &db, &command).await?;
            assert!(optional(store.as_ref(), extra).await?.is_some());
            store.delete_object(RelativePath::new(extra), &None).await?;
            command.overwrite_bucket_changes_since_import = false;
            db.client()
                .await?
                .batch_execute(
                    "ALTER TABLE parseable_import_digests RENAME TO saved_import_digests",
                )
                .await?;
            // Equal bodies need no baseline, but any changed body does.
            db.put_object(
                RelativePath::new(&documents[0].0),
                Bytes::from_static(b"{}"),
                &None,
            )
            .await?;
            assert!(run(store.clone(), &db, &command).await.is_err());
            command.overwrite_bucket_changes_since_import = true;
            run(store.clone(), &db, &command).await?;
            db.put_object(
                RelativePath::new(&documents[0].0),
                documents[0].1.clone(),
                &None,
            )
            .await?;
            db.client()
                .await?
                .batch_execute(
                    "ALTER TABLE saved_import_digests RENAME TO parseable_import_digests",
                )
                .await?;
            command.overwrite_bucket_changes_since_import = false;
            let stream_key = documents
                .iter()
                .find(|(key, _)| key.ends_with("stream.json"))
                .unwrap()
                .0
                .clone();
            let mut dangling = config.clone();
            dangling.snapshot.manifest_list[0].manifest_path =
                "café/date=2026-01-01/missing.manifest.json".into();
            db.put_object(
                RelativePath::new(&stream_key),
                Bytes::from(serde_json::to_vec(&dangling)?),
                &None,
            )
            .await?;
            assert!(run(store.clone(), &db, &command).await.is_err());
            command.allow_dangling_snapshot_references = true;
            run(store.clone(), &db, &command).await?;
            db.put_object(
                RelativePath::new(&stream_key),
                documents
                    .iter()
                    .find(|(k, _)| k == &stream_key)
                    .unwrap()
                    .1
                    .clone(),
                &None,
            )
            .await?;
            command.allow_dangling_snapshot_references = false;
            command.migration_dry_run = false;
            // Simulate crash after committed import, before marker cleanup.
            let id = optional(store.as_ref(), PAIR).await?.unwrap();
            store
                .put_object(
                    RelativePath::new(BUSY),
                    Bytes::from(format!("Import:{}", std::str::from_utf8(&id)?)),
                    &None,
                )
                .await?;
            command.metadata_migration = Some(Action::Import);
            run(store.clone(), &db, &command).await?;
            // Invalid SQL documents must fail before a marker or destination write.
            db.put_object(
                RelativePath::new("broken/.stream/.deleting"),
                Bytes::new(),
                &None,
            )
            .await?;
            command.metadata_migration = Some(Action::Export);
            assert!(run(store.clone(), &db, &command).await.is_err());
            assert!(optional(store.as_ref(), BUSY).await?.is_none());
            db.delete_object(RelativePath::new("broken/.stream/.deleting"), &None)
                .await?;
            // Bucket writers require explicit overwrite acknowledgement on export.
            store
                .put_object(
                    RelativePath::new(&documents[0].0),
                    Bytes::from_static(b"changed"),
                    &None,
                )
                .await?;
            command.metadata_migration = Some(Action::Export);
            assert!(run(store.clone(), &db, &command).await.is_err());
            // Restore the imported bucket body; SQL edits must then export without force.
            store
                .put_object(
                    RelativePath::new(&documents[0].0),
                    documents[0].1.clone(),
                    &None,
                )
                .await?;
            documents[0].1 = Bytes::from_static(b"{\"users\":[],\"roles\":{},\"updated\":true}");
            db.put_object(
                RelativePath::new(&documents[0].0),
                documents[0].1.clone(),
                &None,
            )
            .await?;
            let deleted_index = documents.iter().position(|(key, _)| key == "tenant/.correlations/fixture.json").unwrap();
            let deleted = documents.remove(deleted_index).0;
            let deleted_tenant = document_scope(&deleted).unwrap().0;
            db.delete_object(
                RelativePath::new(canonical_key(&deleted)),
                &Some(deleted_tenant),
            )
            .await?;
            // Exercise the actual destructive override, with multiple conflicts.
            store.put_object(RelativePath::new(extra), Bytes::from_static(b"{}"), &None).await?;
            store.put_object(RelativePath::new(&documents[0].0), Bytes::from_static(b"{\"external\":true}"), &None).await?;
            command.migration_dry_run = true;
            let conflicts = run(store.clone(), &db, &command).await.unwrap_err();
            assert!(conflicts.to_string().contains("2 bucket conflicts"), "{conflicts:#}");
            command.migration_dry_run = false;
            command.overwrite_bucket_changes_since_import = true;
            for step in [
                "marker",
                "export-state",
                "object-write",
                "bucket-delete",
                "pair-removed",
            ] {
                command.injected_failure = Some(step);
                assert!(run(store.clone(), &db, &command).await.is_err(), "{step}");
                command.abort = true;
                if step == "marker" {
                    run(store.clone(), &db, &command).await?;
                    let restarted = PostgresDocuments::new(&opts, "test".into(), store.clone())?;
                    restarted.check(&None).await?;
                } else {
                    assert!(
                        run(store.clone(), &db, &command).await.is_err(),
                        "export after {step} cannot abort"
                    );
                }
                command.abort = false;
            }
            command.injected_failure = None;
            run(store.clone(), &db, &command).await?;
            assert!(optional(store.as_ref(), PAIR).await?.is_none());
            store.check_migration_guard().await?;
            assert!(optional(store.as_ref(), &deleted).await?.is_none());
            assert!(optional(store.as_ref(), extra).await?.is_none(), "override must remove bucket-only keys");
            for (key, body) in documents {
                assert_eq!(
                    store
                        .get_object(RelativePath::new(canonical_key(&key)), &None)
                        .await?,
                    import_body(store.as_ref(), &key, &body)?,
                    "byte-for-byte round trip (canonical default locator): {key}"
                );
            }
            command.metadata_migration = Some(Action::Verify);
            run(store.clone(), &db, &command).await?;
            assert!(
                db.check(&None).await.is_err(),
                "exported database must not auto-pair"
            );
            anyhow::Ok(())
        }
        .await;
        // The CI workflow runs this fixture repeatedly against one isolated
        // bucket. Remove both source aliases and canonical export keys.
        let cleanup = async {
            for (key, _) in store.metadata_inventory().await? {
                store.delete_object(RelativePath::new(&key), &None).await?;
            }
            anyhow::Ok(())
        }
        .await;
        let dropped = admin
            .client()
            .await?
            .batch_execute(&format!("DROP DATABASE {schema} WITH (FORCE)"))
            .await;
        result?;
        cleanup?;
        dropped?;
        Ok(())
    }
}
