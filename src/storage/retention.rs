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

use std::hash::Hash;
use std::num::NonZeroU32;
use std::sync::Mutex;
use std::time::Duration;

use clokwerk::AsyncScheduler;
use clokwerk::Job;
use clokwerk::TimeUnits;
use derive_more::Display;
use once_cell::sync::Lazy;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::{parseable::PARSEABLE, tenants::TENANT_METADATA};

type SchedulerHandle = JoinHandle<()>;

static SCHEDULER_HANDLER: Lazy<Mutex<Option<SchedulerHandle>>> = Lazy::new(|| Mutex::new(None));

pub fn load_retention_from_global() {
    info!("loading retention for all streams");
    init_scheduler();
}

pub fn init_scheduler() {
    info!("Setting up scheduler");
    let mut scheduler = AsyncScheduler::new();
    let func = move || async {
        //get retention every day at 12 am
        let tenants = if let Some(tenants) = PARSEABLE.list_tenants() {
            tenants.into_iter().map(Some).collect()
        } else {
            vec![None]
        };
        for tenant_id in tenants {
            if tenant_id
                .as_deref()
                .is_some_and(|tenant| TENANT_METADATA.is_workspace_suspended(tenant))
            {
                continue;
            }

            for stream_name in PARSEABLE.streams.list(&tenant_id) {
                match PARSEABLE.get_stream(&stream_name, &tenant_id) {
                    Ok(stream) => {
                        if let Some(config) = stream.get_retention() {
                            for Task { action, days, .. } in config.tasks.into_iter() {
                                match action {
                                    Action::Delete => {
                                        let stream_name = stream_name.clone();
                                        let id = tenant_id.clone();
                                        tokio::spawn(async move {
                                            action::delete(stream_name, u32::from(days), &id).await;
                                        });
                                    }
                                };
                            }
                        }
                    }
                    Err(err) => {
                        warn!("failed to load retention config for {stream_name} due to {err:?}")
                    }
                };
            }
        }
    };

    // Execute once on startup
    tokio::spawn(async move {
        func().await;
    });

    scheduler.every(1.day()).at("00:00").run(func);

    let scheduler_handler = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            scheduler.run_pending().await;
        }
    });

    *SCHEDULER_HANDLER.lock().unwrap() = Some(scheduler_handler);
    info!("Scheduler is initialized")
}

#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "Vec<TaskView>")]
#[serde(into = "Vec<TaskView>")]
pub struct Retention {
    pub tasks: Vec<Task>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Task {
    description: String,
    action: Action,
    days: NonZeroU32,
}

impl Task {
    pub fn new(description: String, mut days: u32) -> Self {
        if days.eq(&0) {
            days = 7;
            tracing::warn!(
                "Using default 7 days for retention since an invalid value of 0 was provided by the user"
            );
        }
        let days = NonZeroU32::new(days).unwrap();
        Self {
            description,
            days,
            action: Action::Delete,
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Display, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
enum Action {
    Delete,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct TaskView {
    description: String,
    action: Action,
    duration: String,
}

impl TryFrom<Vec<TaskView>> for Retention {
    type Error = String;

    fn try_from(task_view: Vec<TaskView>) -> Result<Self, Self::Error> {
        let mut set = Vec::with_capacity(2);
        let mut tasks = Vec::new();

        for task in task_view {
            let duration = task.duration;
            if !duration.ends_with('d') {
                return Err("missing 'd' suffix for duration value".to_string());
            }
            let Ok(days) = duration[0..duration.len() - 1].parse() else {
                return Err("could not convert duration to an unsigned number".to_string());
            };

            if u32::from(days) > 36500 {
                return Err(
                    "retention cannot be greater than 36500 days (approx 100 years)".to_string(),
                );
            }

            if set.contains(&task.action) {
                return Err(format!(
                    "Configuration contains two task both of action \"{}\"",
                    task.action
                ));
            } else {
                set.push(task.action)
            }

            tasks.push(Task {
                description: task.description,
                action: task.action,
                days,
            })
        }

        Ok(Retention { tasks })
    }
}

impl From<Retention> for Vec<TaskView> {
    fn from(value: Retention) -> Self {
        value
            .tasks
            .into_iter()
            .map(|task| {
                let duration = format!("{}d", task.days);
                TaskView {
                    description: task.description,
                    action: task.action,
                    duration,
                }
            })
            .collect()
    }
}

mod action {
    use crate::catalog::{ingestor_cleanup_reaches_tenant, remove_manifest_from_snapshot};
    use crate::option::Mode;
    use crate::parseable::PARSEABLE;
    use crate::tenants::TENANT_METADATA;
    use chrono::{Days, NaiveDate, Utc};
    use futures::{StreamExt, stream::FuturesUnordered};
    use itertools::Itertools;
    use tracing::{error, info};

    pub(super) async fn delete(stream_name: String, days: u32, tenant_id: &Option<String>) {
        if tenant_id
            .as_deref()
            .is_some_and(|tenant| TENANT_METADATA.is_workspace_suspended(tenant))
        {
            return;
        }

        // Deleting the data without pruning the ingestors' snapshots would leave
        // them listing deleted manifests, which breaks counts and stats for
        // those dates and can't be cleaned up later. Keep the data instead.
        if matches!(PARSEABLE.options.mode, Mode::Query | Mode::Prism)
            && !ingestor_cleanup_reaches_tenant(tenant_id)
        {
            error!(
                "Skipping retention for stream {stream_name} of tenant {tenant_id:?}: \
                 ingestor snapshots can't be cleaned up for this tenant yet"
            );
            return;
        }

        info!("running retention task - delete for stream={stream_name}");
        let store = PARSEABLE.storage.get_object_store();

        let retain_until = get_retain_until(Utc::now().date_naive(), days as u64);

        let mut dates = match store.list_dates(&stream_name, tenant_id).await {
            Ok(dates) => dates,
            Err(crate::storage::ObjectStorageError::NoSuchKey(_))
                if PARSEABLE.options.postgres.enabled() =>
            {
                Vec::new()
            }
            Err(crate::storage::ObjectStorageError::IoError(e))
                if PARSEABLE.options.postgres.enabled()
                    && e.kind() == std::io::ErrorKind::NotFound =>
            {
                Vec::new()
            }
            Err(_) => return,
        };
        match PARSEABLE
            .metastore
            .metadata_dates(&stream_name, tenant_id)
            .await
        {
            Ok(sql_dates) => dates.extend(sql_dates),
            Err(e) => {
                error!("retention SQL inventory failed: {e}");
                return;
            }
        }
        dates.sort();
        dates.dedup();
        dates.retain(|date| date.starts_with("date"));
        let dates_to_delete = dates
            .into_iter()
            .filter(|date| string_to_date(date) < retain_until)
            .collect_vec();
        let mut failed_deletions = std::collections::HashSet::new();
        let cleanup_dates = dates_to_delete
            .iter()
            .map(|date| string_to_date(date).format("%Y-%m-%d").to_string())
            .collect_vec();
        if !cleanup_dates.is_empty() {
            let delete_tasks = FuturesUnordered::new();
            if let Err(err) =
                remove_manifest_from_snapshot(&store, &stream_name, cleanup_dates, tenant_id).await
            {
                error!(
                    "Failed to update snapshot for retention cleanup (stream={}): {}. Aborting delete.",
                    stream_name, err
                );
                return;
            }

            for date in dates_to_delete {
                // The tenant's own data, not a same-named stream of the default tenant.
                let stream_name = &stream_name;
                delete_tasks.push(async move {
                    let result = PARSEABLE
                        .metastore
                        .delete_stream_partition(stream_name, &date, tenant_id)
                        .await;
                    (date, result)
                });
            }

            let res: Vec<_> = delete_tasks.collect().await;

            for (date, result) in res {
                if let Err(err) = result {
                    error!(%date, "Failed to run delete task {err:?}");
                    failed_deletions.insert(date);
                }
            }
        }

        if let Some(manager) = crate::hottier::GLOBAL_HOTTIER.get()
            && let Err(err) = manager
                .prune_retention_dates(&stream_name, tenant_id, retain_until, &failed_deletions)
                .await
        {
            error!(%stream_name, ?tenant_id, %err, "Failed to prune hot-tier retention partitions");
        }
    }

    fn get_retain_until(current_date: NaiveDate, days: u64) -> NaiveDate {
        current_date - Days::new(days)
    }

    fn string_to_date(date: &str) -> NaiveDate {
        let year = date[5..9].parse().unwrap();
        let month = date[10..12].parse().unwrap();
        let day = date[13..15].parse().unwrap();

        NaiveDate::from_ymd_opt(year, month, day).unwrap()
    }

    #[cfg(test)]
    mod tests {
        use chrono::{Datelike, NaiveDate};

        use super::get_retain_until;
        use super::string_to_date;

        #[test]
        fn test_time_from_string() {
            let value = "date=2000-01-01";
            let time = string_to_date(value);
            assert_eq!(time, NaiveDate::from_ymd_opt(2000, 1, 1).unwrap());
        }
        #[test]
        fn test_retain_day() {
            let current_date = NaiveDate::from_ymd_opt(2000, 1, 2).unwrap();
            let date = get_retain_until(current_date, 1);
            assert_eq!(date.day(), 1)
        }
    }
}
