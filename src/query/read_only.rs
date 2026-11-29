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

//! The read-only policy for caller-supplied SQL.
//!
//! Every place that accepts SQL from a caller (the HTTP query handlers, Flight
//! `do_get`, SQL alerts, counts, dashboards, traces, saved filters and the
//! tool executor) parses it with [`ReadOnlySql::parse`]. The statement is
//! parsed once, with the planner's own parser settings, and that one parsed
//! statement is what the caller is authorized against (its table references)
//! and what is planned. Anything that is not a read is refused here, before a
//! dataset is loaded, a stream is created or a peer is contacted.

use std::ops::ControlFlow;

use datafusion::common::TableReference;
use datafusion::config::SqlParserOptions;
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SQLOptions;
use datafusion::sql::parser::{DFParserBuilder, Statement as DFStatement};
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::ast::{
    Query as SqlQuery, SetExpr, Statement as SqlStatement, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::dialect_from_str;

use super::{DEFAULT_TENANT_SCHEMA, STREAM_CATALOG};

/// One caller-supplied statement that passed the read-only policy.
#[derive(Debug, Clone)]
pub struct ReadOnlySql {
    statement: DFStatement,
    tables: Vec<TableReference>,
}

impl ReadOnlySql {
    /// Parse `sql` as exactly one statement and apply the read-only policy.
    ///
    /// The parser settings are DataFusion's defaults, which are the ones the
    /// query session plans with (`Query::create_session_state` does not change
    /// them), so there is no second parse that could read the text
    /// differently.
    pub fn parse(sql: &str) -> Result<Self, anyhow::Error> {
        let options = SqlParserOptions::default();
        let dialect = dialect_from_str(options.dialect)
            .ok_or_else(|| anyhow::anyhow!("unsupported SQL dialect"))?;
        let mut statements = DFParserBuilder::new(sql)
            .with_dialect(dialect.as_ref())
            .with_recursion_limit(options.recursion_limit.get())
            .build()?
            .parse_statements()?;
        if statements.len() > 1 {
            return Err(not_read_only("multiple statements"));
        }
        let statement = statements
            .pop_front()
            .ok_or_else(|| anyhow::anyhow!("Failed to parse sql"))?;
        ensure_read_only_statement(&statement)?;
        let (tables, _) = resolve_table_references(&statement, options.enable_ident_normalization)?;
        Ok(Self { statement, tables })
    }

    /// Bare names of the tables the statement reads, CTE names excluded.
    pub fn stream_names(&self) -> Vec<String> {
        self.tables
            .iter()
            .map(|table| table.table().to_string())
            .collect()
    }

    /// Table names for a caller confined to one tenant.
    ///
    /// Each tenant is a schema in one shared catalog, and access is decided on
    /// the bare table name inside the caller's tenant. A reference qualified
    /// with another schema or catalog would pass that check and still be
    /// planned against the other tenant's table, so it is rejected here,
    /// before planning.
    pub fn stream_names_for_tenant(
        &self,
        tenant_id: &Option<String>,
    ) -> Result<Vec<String>, anyhow::Error> {
        let own_schema = tenant_id.as_deref().unwrap_or(DEFAULT_TENANT_SCHEMA);
        self.tables
            .iter()
            .map(|table| {
                let foreign_catalog = table.catalog().is_some_and(|c| c != STREAM_CATALOG);
                let foreign_schema = table.schema().is_some_and(|s| s != own_schema);
                if foreign_catalog || foreign_schema {
                    return Err(anyhow::anyhow!(
                        "table reference `{table}` is outside the caller's namespace"
                    ));
                }
                Ok(table.table().to_string())
            })
            .collect()
    }

    /// Refuses `EXPLAIN`. For SQL that is stored and scheduled rather than
    /// run for a caller who reads the answer: an alert evaluates the value a
    /// query returns, and `EXPLAIN` returns a plan (and with `ANALYZE` runs
    /// the query to do it).
    pub fn require_plain_query(self) -> Result<Self, anyhow::Error> {
        if matches!(self.statement, DFStatement::Explain(_)) {
            return Err(anyhow::anyhow!(
                "an alert query must be a plain query, found EXPLAIN"
            ));
        }
        Ok(self)
    }

    /// Plan the statement that was authorized, and check the plan again.
    pub async fn into_logical_plan(
        self,
        session_state: &SessionState,
    ) -> Result<LogicalPlan, DataFusionError> {
        // The planner resolves table names with the session's own settings.
        // They must give the references that were authorized, or the plan
        // could bind a table the caller was never checked for.
        if session_state.resolve_table_references(&self.statement)? != self.tables {
            return Err(DataFusionError::Plan(
                "the query session resolves table names differently from the SQL policy".to_owned(),
            ));
        }
        let plan = session_state.statement_to_plan(self.statement).await?;
        verify_read_only_plan(&plan)?;
        Ok(plan)
    }
}

fn not_read_only(found: impl std::fmt::Display) -> anyhow::Error {
    anyhow::anyhow!("only read-only SQL queries are allowed, found {found}")
}

/// The read-only policy, decided on the parsed statement.
///
/// Allowed: one query (`SELECT`, `WITH`, `VALUES`, set operations) or
/// `EXPLAIN [ANALYZE] [VERBOSE]` of one. `EXPLAIN` stays because it only
/// describes or runs the query it wraps and the `explain_query` tool depends
/// on it. Everything else is refused: DDL, DML, `COPY`, `SET`/`RESET`, `SHOW`
/// and `DESCRIBE` (which name tables outside the dataset check; a dataset's
/// schema is served by its schema endpoint), the `TABLE name` shorthand,
/// transaction and prepared-statement control, and any query that carries a
/// write inside it (`SELECT ... INTO`, or a data-modifying statement as a
/// CTE, subquery or set-operation branch).
///
/// SQL alerts are stricter: see [`ReadOnlySql::require_plain_query`].
pub fn ensure_read_only_statement(statement: &DFStatement) -> Result<(), anyhow::Error> {
    let query = match statement {
        DFStatement::Statement(statement) => statement.as_ref(),
        DFStatement::Explain(explain) => match explain.statement.as_ref() {
            DFStatement::Statement(statement) => statement.as_ref(),
            other => return Err(not_read_only(format!("EXPLAIN {}", statement_kind(other)))),
        },
        other => return Err(not_read_only(statement_kind(other))),
    };
    if !matches!(query, SqlStatement::Query(_)) {
        return Err(not_read_only(sql_statement_kind(query)));
    }
    match query.visit(&mut WriteFinder) {
        ControlFlow::Break(found) => Err(not_read_only(found)),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// Refuses a logical plan that contains DDL, DML, `COPY` or a session
/// statement anywhere, including under `EXPLAIN` and in subqueries. This is
/// the second check, on what will actually run; [`ensure_read_only_statement`]
/// is the first.
pub fn verify_read_only_plan(plan: &LogicalPlan) -> Result<(), DataFusionError> {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(plan)
}

/// Finds a write nested anywhere inside a query.
struct WriteFinder;

impl Visitor for WriteFinder {
    type Break = String;

    fn pre_visit_statement(&mut self, statement: &SqlStatement) -> ControlFlow<Self::Break> {
        // The root is a query; so must be anything parsed as a statement
        // beneath it.
        if matches!(statement, SqlStatement::Query(_)) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(sql_statement_kind(statement))
        }
    }

    fn pre_visit_query(&mut self, query: &SqlQuery) -> ControlFlow<Self::Break> {
        // Runs for every query in the tree: the root, CTEs, derived tables and
        // expression subqueries.
        match write_in_body(&query.body) {
            Some(found) => ControlFlow::Break(found),
            None => ControlFlow::Continue(()),
        }
    }
}

/// A query body is a tree of set operations. Nested parenthesized queries are
/// visited on their own by [`WriteFinder::pre_visit_query`].
fn write_in_body(body: &SetExpr) -> Option<String> {
    match body {
        SetExpr::Select(select) => select.into.as_ref().map(|_| "SELECT ... INTO".to_owned()),
        SetExpr::Query(_) | SetExpr::Values(_) => None,
        SetExpr::SetOperation { left, right, .. } => {
            write_in_body(left).or_else(|| write_in_body(right))
        }
        SetExpr::Insert(_) => Some("INSERT".to_owned()),
        SetExpr::Update(_) => Some("UPDATE".to_owned()),
        SetExpr::Delete(_) => Some("DELETE".to_owned()),
        SetExpr::Merge(_) => Some("MERGE".to_owned()),
        // `TABLE name`: the planner does not support it and the table it names
        // is not a relation the dataset check would see.
        SetExpr::Table(_) => Some("TABLE".to_owned()),
    }
}

fn statement_kind(statement: &DFStatement) -> String {
    match statement {
        DFStatement::Statement(statement) => sql_statement_kind(statement),
        DFStatement::CreateExternalTable(_) => "CREATE EXTERNAL TABLE".to_owned(),
        DFStatement::CopyTo(_) => "COPY".to_owned(),
        DFStatement::Explain(_) => "EXPLAIN".to_owned(),
        DFStatement::Reset(_) => "RESET".to_owned(),
    }
}

/// The leading keywords of a statement, for the error message. The statement
/// text is the caller's own, so nothing is disclosed by echoing its start.
fn sql_statement_kind(statement: &SqlStatement) -> String {
    let text = statement.to_string();
    // Keywords are printed in upper case; stop at the first identifier.
    let kind = text
        .split_whitespace()
        .take(2)
        .take_while(|word| word.chars().all(|c| c.is_ascii_uppercase()))
        .collect::<Vec<_>>()
        .join(" ");
    if kind.is_empty() {
        "an unsupported statement".to_owned()
    } else {
        kind
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Read shapes the policy must keep accepting, including the SQL the
    /// frontend, alerts, counts, PromQL translation, traces and the tool
    /// executor generate. (The policy accepts reads that name no table, such
    /// as `select 1`; what an endpoint does with one is its own business.)
    pub(crate) const READ_SHAPES: &[&str] = &[
        "select * from logs",
        "SELECT * FROM \"my-stream\" LIMIT 100",
        "select * from `my-stream` where `status code` = 500",
        "select count(*) from logs",
        "SELECT COUNT(*) AS total FROM logs WHERE level = 'error';",
        "select a.x, b.y from logs a join other b on a.id = b.id",
        "select * from logs where id in (select id from other where ok = true)",
        "select * from logs where exists (select 1 from other where other.id = logs.id)",
        "select (select max(x) from other) as m, x from logs",
        "with c as (select * from logs) select * from c",
        "with a as (select x from logs), b as (select x from a) select * from b join a on a.x = b.x",
        "with recursive r as (select 1 as n union all select n + 1 from r where n < 3) select * from r",
        "select x from logs union all select x from other",
        "select x from logs intersect select x from other",
        "select x from logs except select x from other",
        "(select x from logs) union (select x from other) order by x limit 10",
        "select * from (select x, row_number() over (partition by x order by p_timestamp desc) as rn from logs) t where rn = 1",
        "select * from (values (1, 'a'), (2, 'b')) as t(id, name)",
        "values (1), (2)",
        "select 1",
        "select * from generate_series(1, 3)",
        "select date_bin('1 minute', p_timestamp) as t, count(*) from logs group by 1 order by 1",
        "select \"update\", \"delete\", 'insert into x' as note from logs where msg like '%drop table%'",
        "select * from logs -- create view v as select 1",
        "select /* drop table logs */ * from logs",
        "explain select * from logs",
        "EXPLAIN VERBOSE select * from logs",
        "explain analyze select count(*) from logs",
        // tool executor: `bounded_tool_sql` and its `explain_query` wrapper
        "SELECT * FROM (select level, count(*) from logs group by level\n) AS \"__parseable_tool_result\" LIMIT 500",
        "EXPLAIN SELECT * FROM (select level from logs\n) AS \"__parseable_tool_result\" LIMIT 500",
        // counts with conditions (`CountsRequest::get_df_sql`)
        "SELECT DATE_BIN('1 minute', \"logs\".\"p_timestamp\", TIMESTAMP '1970-01-01 00:00:00+00') AS start_time, DATE_BIN('1 minute', \"logs\".\"p_timestamp\", TIMESTAMP '1970-01-01 00:00:00+00') + INTERVAL '1 minute' AS end_time, COUNT(*) as count FROM \"logs\" WHERE \"level\" = 'error' GROUP BY end_time,start_time ORDER BY end_time",
        // dataset stats (`build_stats_sql`)
        "WITH field_groups AS (SELECT field_name, COUNT(*) AS c FROM pstats WHERE dataset_name = 'logs' GROUP BY field_name ORDER BY field_name LIMIT 5 OFFSET 0) SELECT s.* FROM pstats s JOIN field_groups g ON s.field_name = g.field_name",
        // alerts: aggregate over a filtered stream, plain and grouped
        "SELECT COUNT(*) AS alert_value FROM \"logs\" WHERE \"level\" = 'error'",
        "SELECT \"host\", AVG(\"latency\") AS alert_value FROM \"logs\" GROUP BY \"host\"",
        // PromQL translation (`promql::fetch_samples`)
        "SELECT \"metric_name\", \"time_unix_nano\", \"value\" FROM \"otel-metrics\" WHERE CAST(\"time_unix_nano\" AS TIMESTAMP) >= to_timestamp_millis(1767225600000) AND CAST(\"time_unix_nano\" AS TIMESTAMP) < to_timestamp_millis(1767229200000) AND \"metric_name\" = 'http_requests_total' LIMIT 50001",
        // traces: quoted identifiers, CTEs, aggregates
        "WITH samples AS (SELECT \"metric_name\", \"p_timestamp\", \"value\", \"labels\" FROM \"otel-metrics\" WHERE \"metric_name\" = 'http_requests_total') SELECT \"labels\", MAX(\"value\") - MIN(\"value\") AS v FROM samples GROUP BY \"labels\"",
        "SELECT \"trace_id\", MIN(\"span_start_time_unix_nano\") AS started FROM \"otel-traces\" GROUP BY \"trace_id\" ORDER BY started DESC LIMIT 50",
    ];

    /// Statements that are not reads, at the root or nested.
    pub(crate) const WRITE_SHAPES: &[&str] = &[
        "create view v as select * from logs",
        "CREATE OR REPLACE VIEW v AS SELECT 1",
        "create table t as select * from logs",
        "create table t (a int)",
        "create external table t stored as parquet location '/tmp/x'",
        "create schema s",
        "create database d",
        "drop view v",
        "drop table logs",
        "drop schema public",
        "alter table logs add column a int",
        "truncate table logs",
        "insert into logs values (1)",
        "insert into logs select * from other",
        "update logs set a = 1",
        "delete from logs",
        "copy (select * from logs) to '/tmp/out.parquet'",
        "copy logs to '/tmp/out.csv'",
        "set datafusion.execution.batch_size = 1",
        "reset datafusion.execution.batch_size",
        "show tables",
        "show columns from logs",
        "show all",
        "describe logs",
        "describe other.logs",
        "begin",
        "commit",
        "prepare p as select 1",
        "execute p",
        "deallocate p",
        // more than one statement
        "select 1; create view v as select 1",
        "create view v as select 1; select 1",
        "select 1; select 2",
        // a write nested in a read
        "explain create view v as select * from logs",
        "explain analyze insert into logs values (1)",
        "EXPLAIN VERBOSE drop table logs",
        "explain copy (select 1) to '/tmp/x'",
        "explain explain select 1",
        "select * into t from logs",
        "select * from (select * into t from logs) s",
        "with c as (select * into t from logs) select * from c",
        "select * from logs union all select * into t from other",
        "select * from logs where x in (select x into t from other)",
        "with c as (insert into logs values (1) returning *) select * from c",
        "with c as (delete from logs returning *) select * from c",
        "with c as (update logs set a = 1 returning *) select * from c",
        "with c as (select 1) insert into logs select * from c",
        "table logs",
    ];

    #[test]
    fn read_shapes_are_accepted() {
        for sql in READ_SHAPES {
            let parsed = ReadOnlySql::parse(sql);
            assert!(parsed.is_ok(), "rejected: {sql}: {:?}", parsed.err());
        }
    }

    #[test]
    fn writes_are_refused_at_the_root_and_nested() {
        for sql in WRITE_SHAPES {
            assert!(ReadOnlySql::parse(sql).is_err(), "accepted: {sql}");
        }
    }

    #[test]
    fn refusal_names_the_statement() {
        for (sql, kind) in [
            ("create view v as select 1", "CREATE VIEW"),
            ("drop table logs", "DROP TABLE"),
            ("insert into logs values (1)", "INSERT INTO"),
            ("copy (select 1) to '/tmp/x'", "COPY"),
            ("select * into t from logs", "SELECT ... INTO"),
            ("select 1; select 2", "multiple statements"),
            ("explain copy (select 1) to '/tmp/x'", "EXPLAIN COPY"),
        ] {
            let error = ReadOnlySql::parse(sql).unwrap_err().to_string();
            assert!(
                error.contains("only read-only SQL queries are allowed") && error.contains(kind),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn table_references_come_from_the_statement_that_is_planned() {
        // Backticks are identifier quotes for the planner's dialect, so they
        // need no rewriting, and one inside a string literal stays data.
        let parsed = ReadOnlySql::parse("select '`not_a_table`' from `My Stream`").unwrap();
        assert_eq!(parsed.stream_names(), vec!["My Stream"]);

        // CTE names are not tables; the tables under them are.
        let parsed =
            ReadOnlySql::parse("with c as (select * from logs) select * from c join other on true")
                .unwrap();
        let mut names = parsed.stream_names();
        names.sort();
        assert_eq!(names, vec!["logs", "other"]);

        // The statement under EXPLAIN is the one whose tables are checked.
        let parsed = ReadOnlySql::parse("explain select * from other.logs").unwrap();
        assert_eq!(parsed.stream_names(), vec!["logs"]);
        assert!(
            parsed
                .stream_names_for_tenant(&Some("acme".to_owned()))
                .is_err()
        );
    }

    #[tokio::test]
    async fn plan_check_refuses_ddl_dml_and_statements() {
        use datafusion::prelude::SessionContext;

        let ctx = SessionContext::new();
        ctx.sql("create table logs (a int)").await.unwrap();
        let state = ctx.state();
        for sql in [
            "create view v as select * from logs",
            "create table t as select * from logs",
            "insert into logs values (1)",
            "set datafusion.execution.batch_size = 1",
            "explain create view v as select * from logs",
            "select * into t from logs",
        ] {
            // A statement the planner itself refuses is refused either way.
            if let Ok(plan) = state.create_logical_plan(sql).await {
                assert!(verify_read_only_plan(&plan).is_err(), "accepted: {sql}");
            }
            assert!(ReadOnlySql::parse(sql).is_err(), "accepted: {sql}");
        }
        let view = state
            .create_logical_plan("create view v as select * from logs")
            .await
            .unwrap();
        assert!(verify_read_only_plan(&view).is_err());
        for sql in [
            "select * from logs",
            "explain select * from logs",
            "explain analyze select * from logs",
            "with c as (select * from logs) select * from c union all select * from logs",
        ] {
            let plan = state.create_logical_plan(sql).await.unwrap();
            assert!(verify_read_only_plan(&plan).is_ok(), "rejected: {sql}");
            let plan = ReadOnlySql::parse(sql)
                .unwrap()
                .into_logical_plan(&state)
                .await
                .unwrap();
            assert!(verify_read_only_plan(&plan).is_ok(), "rejected: {sql}");
        }
        // Nothing above was allowed to change the catalog.
        assert!(!ctx.table_exist("v").unwrap());
        assert!(!ctx.table_exist("t").unwrap());
    }
}

/// The policy as each SQL entry point applies it: a statement that is not a
/// read is refused before a stream is loaded and before the catalog changes.
#[cfg(test)]
mod entry_point_tests {
    use std::sync::Arc;

    use chrono::{TimeDelta, Utc};
    use parking_lot::RwLock;
    use ulid::Ulid;

    use super::tests::{READ_SHAPES, WRITE_SHAPES};
    use crate::alerts::{alerts_utils::execute_alert_query, get_number_of_agg_exprs};
    use crate::handlers::http::query::{
        Query, get_records_and_fields, get_records_and_fields_for_authorized_query, query_internal,
    };
    use crate::parseable::{DEFAULT_TENANT, cold_load_attempted};
    use crate::query::{QUERY_SESSION, resolve_stream_names, resolve_stream_names_for_tenant};
    use crate::rbac::map::{
        EphemeralSession, ROLES, Roles, SESSIONS, SessionKey, Sessions, TEST_SERIAL, USER_GROUPS,
        USERS, UserGroups,
    };
    use crate::rbac::role::{Action, ParseableResourceType, Permission};
    use crate::tool_executor::{bounded_tool_sql, validate_tool_sql};
    use crate::utils::{time::TimeRange, user_auth_for_query};

    const START: &str = "2026-01-01T00:00:00Z";
    const END: &str = "2026-01-01T01:00:00Z";

    fn init() {
        crate::parseable::install_default_test_parseable();
        USERS.get_or_init(|| RwLock::new(crate::rbac::map::Users::default()));
        SESSIONS.get_or_init(|| RwLock::new(Sessions::default()));
        USER_GROUPS.get_or_init(|| RwLock::new(UserGroups::default()));
        ROLES.get_or_init(|| RwLock::new(Roles::default()));
    }

    /// A caller allowed to query every dataset, so a refusal below is the
    /// read-only policy and not a missing grant.
    fn reader_of_everything() -> SessionKey {
        SessionKey::Ephemeral(Arc::new(EphemeralSession {
            id: Ulid::new(),
            userid: format!("reader-{}", Ulid::new()).to_lowercase(),
            tenant: DEFAULT_TENANT.to_owned(),
            expires_at: Utc::now() + TimeDelta::minutes(5),
            permissions: vec![Permission::Resource(Action::Query, None)],
        }))
    }

    fn request(sql: &str) -> Query {
        Query {
            query: sql.to_owned(),
            start_time: START.to_owned(),
            end_time: END.to_owned(),
            send_null: false,
            fields: false,
            streaming: false,
            filter_tags: None,
        }
    }

    /// The catalog of the planner session every entry point plans against.
    fn catalog() -> Arc<dyn datafusion::catalog::CatalogProvider> {
        QUERY_SESSION
            .get_ctx()
            .catalog("datafusion")
            .expect("default catalog")
    }

    fn schema_exists(schema: &str) -> bool {
        catalog().schema(schema).is_some()
    }

    /// A caller who may query only `stream`.
    fn reader_of(stream: &str) -> SessionKey {
        SessionKey::Ephemeral(Arc::new(EphemeralSession {
            id: Ulid::new(),
            userid: format!("reader-{}", Ulid::new()).to_lowercase(),
            tenant: DEFAULT_TENANT.to_owned(),
            expires_at: Utc::now() + TimeDelta::minutes(5),
            permissions: vec![Permission::Resource(
                Action::Query,
                Some(ParseableResourceType::Stream(stream.to_owned())),
            )],
        }))
    }

    /// Every production path that plans or authorizes caller-supplied SQL.
    async fn assert_refused_at_every_entry_point(sql: &str) {
        let key = reader_of_everything();
        let time_range = TimeRange::parse_human_time(START, END).unwrap();
        // HTTP `/query`, dataset stats and the tools' query path
        assert!(
            query_internal(request(sql), &key, &None).await.is_err(),
            "query_internal accepted: {sql}"
        );
        // counts SQL, dashboards, traces
        assert!(
            get_records_and_fields(&request(sql), &key, &None)
                .await
                .is_err(),
            "get_records_and_fields accepted: {sql}"
        );
        // PromQL and query context
        assert!(
            get_records_and_fields_for_authorized_query(&request(sql), &[], &None)
                .await
                .is_err(),
            "authorized query accepted: {sql}"
        );
        // SQL alert creation and saved filters
        assert!(
            user_auth_for_query(&key, sql).await.is_err(),
            "user_auth_for_query accepted: {sql}"
        );
        assert!(
            resolve_stream_names(sql).is_err(),
            "resolve_stream_names accepted: {sql}"
        );
        assert!(
            resolve_stream_names_for_tenant(sql, &None).is_err(),
            "resolve_stream_names_for_tenant accepted: {sql}"
        );
        // SQL alert validation and evaluation
        assert!(
            get_number_of_agg_exprs(sql, &None).await.is_err(),
            "alert validation accepted: {sql}"
        );
        assert!(
            execute_alert_query(None, sql, &time_range, &None)
                .await
                .is_err(),
            "alert evaluation accepted: {sql}"
        );
        // the tool executor's `query_sql` and `explain_query`
        assert!(
            validate_tool_sql(sql).is_err(),
            "tool validator accepted: {sql}"
        );
        assert!(bounded_tool_sql(sql).is_err(), "tool SQL accepted: {sql}");
    }

    #[tokio::test]
    async fn writes_are_refused_at_every_entry_point_before_any_load_or_catalog_change() {
        let _serial = TEST_SERIAL.lock().await;
        init();

        let id = Ulid::new().to_string().to_lowercase();
        let schema = format!("s{id}");
        let source = format!("src{id}");
        let statements = [
            format!("create schema \"{schema}\""),
            format!("create view \"{schema}\".v as select * from \"{source}\""),
            format!("create view v{id} as select * from \"{source}\""),
            format!("create table t{id} as select * from \"{source}\""),
            format!("explain create view v{id} as select * from \"{source}\""),
            format!("select * into t{id} from \"{source}\""),
            format!("with c as (select * into t{id} from \"{source}\") select * from c"),
            format!("insert into \"{source}\" values (1)"),
            format!("delete from \"{source}\""),
            format!("drop table \"{source}\""),
            format!("copy (select * from \"{source}\") to 'out-{id}.csv'"),
            format!("describe \"{source}\""),
            format!("select * from \"{source}\"; create schema \"{schema}\""),
            "set datafusion.execution.batch_size = 1".to_owned(),
        ];
        for sql in &statements {
            assert_refused_at_every_entry_point(sql).await;
        }
        // No entry point got as far as loading the stream a statement named,
        // and nothing was added to the shared catalog.
        assert!(!cold_load_attempted(&source));
        assert!(!schema_exists(&schema));
        for table in [format!("v{id}"), format!("t{id}")] {
            assert!(!QUERY_SESSION.get_ctx().table_exist(table.as_str()).unwrap());
        }
        // The assertions above look at the catalog the entry points share: a
        // write that does reach that session shows up in it.
        let control = format!("control{id}");
        assert!(!schema_exists(&control));
        QUERY_SESSION
            .get_ctx()
            .sql(&format!("create schema \"{control}\""))
            .await
            .unwrap();
        assert!(schema_exists(&control));
        let _ = catalog().deregister_schema(&control, true);
        assert!(!std::path::Path::new(&format!("out-{id}.csv")).exists());

        for sql in WRITE_SHAPES {
            assert_refused_at_every_entry_point(sql).await;
        }
    }

    #[tokio::test]
    async fn denied_scoped_reader_is_refused_before_any_load() {
        let _serial = TEST_SERIAL.lock().await;
        init();
        let id = Ulid::new().to_string().to_lowercase();
        let granted = format!("granted{id}");
        let forbidden = format!("forbidden{id}");
        let key = reader_of(&granted);
        let time_range = TimeRange::parse_human_time(START, END).unwrap();

        for sql in [
            format!("select * from \"{forbidden}\""),
            format!("select count(*) from \"{forbidden}\""),
            format!("explain select * from \"{forbidden}\""),
            format!("with c as (select * from \"{forbidden}\") select count(*) from c"),
            format!("select 1 where exists (select 1 from \"{forbidden}\")"),
        ] {
            let error = query_internal(request(&sql), &key, &None)
                .await
                .err()
                .unwrap_or_else(|| panic!("query_internal served: {sql}"));
            assert!(
                error.to_string().contains("does not have access"),
                "{error}"
            );
            let error = get_records_and_fields(&request(&sql), &key, &None)
                .await
                .err()
                .unwrap_or_else(|| panic!("get_records_and_fields served: {sql}"));
            assert!(
                error.to_string().contains("does not have access"),
                "{error}"
            );
            assert!(user_auth_for_query(&key, &sql).await.is_err(), "{sql}");
            // A dataset the caller was not authorized for is not planned
            // either, whoever authorized the others.
            assert!(
                get_records_and_fields_for_authorized_query(
                    &request(&sql),
                    std::slice::from_ref(&granted),
                    &None
                )
                .await
                .is_err(),
                "{sql}"
            );
        }
        // The forbidden stream was never loaded, and nothing was planned.
        assert!(!cold_load_attempted(&forbidden));
        assert!(
            !crate::parseable::PARSEABLE
                .streams
                .contains(&forbidden, &None)
        );

        // The reader's own stream is loaded for it (it does not exist here).
        let own = format!("select * from \"{granted}\"");
        assert!(query_internal(request(&own), &key, &None).await.is_err());
        assert!(cold_load_attempted(&granted));

        // A stored alert's query is confined the same way when it runs.
        let foreign = format!("select count(*) from other.\"{forbidden}\"");
        assert!(
            execute_alert_query(None, &foreign, &time_range, &None)
                .await
                .is_err()
        );
        assert!(!cold_load_attempted(&forbidden));
    }

    #[tokio::test]
    async fn alert_sql_is_planned_by_the_query_session_and_must_be_a_plain_query() {
        let _serial = TEST_SERIAL.lock().await;
        init();
        let id = Ulid::new().to_string().to_lowercase();
        let stream = format!("alerts{id}");
        crate::parseable::PARSEABLE.get_or_create_stream(&stream, &None);
        let count = format!("select count(*) from \"{stream}\"");

        // The statement that was authorized is planned by the real session,
        // against Parseable's own catalog.
        let mut state = QUERY_SESSION.get_ctx().state();
        state.config_mut().options_mut().catalog.default_schema = "public".to_owned();
        let parsed = super::ReadOnlySql::parse(&count).unwrap();
        assert_eq!(parsed.stream_names(), vec![stream.clone()]);
        let plan = parsed.into_logical_plan(&state).await;
        assert!(plan.is_ok(), "{:?}", plan.err());
        let aggregates = get_number_of_agg_exprs(&count, &None).await;
        assert!(
            aggregates.is_ok(),
            "{:?}",
            aggregates.err().map(|e| e.to_string())
        );

        // EXPLAIN is a read, and the query endpoints accept it ...
        let time_range = TimeRange::parse_human_time(START, END).unwrap();
        for explain in [
            format!("explain {count}"),
            format!("explain analyze {count}"),
        ] {
            assert!(super::ReadOnlySql::parse(&explain).is_ok());
            // ... but an alert's query is not an EXPLAIN, at validation or
            // at evaluation.
            let error = get_number_of_agg_exprs(&explain, &None)
                .await
                .err()
                .unwrap_or_else(|| panic!("validation accepted: {explain}"));
            assert!(error.to_string().contains("plain query"), "{error}");
            let error = execute_alert_query(None, &explain, &time_range, &None)
                .await
                .err()
                .unwrap_or_else(|| panic!("evaluation accepted: {explain}"));
            assert!(error.to_string().contains("plain query"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_read_that_names_no_table_is_served_by_the_query_handler() {
        let _serial = TEST_SERIAL.lock().await;
        init();
        // No dataset is read, so no dataset grant is needed.
        let key = reader_of("some-other-stream");
        for (sql, expected) in [
            ("select 1 as one", serde_json::json!([{"one": 1}])),
            (
                "values (1), (2)",
                serde_json::json!([{"column1": 1}, {"column1": 2}]),
            ),
            (
                "SELECT * FROM (select 2 as two\n) AS \"__parseable_tool_result\" LIMIT 500",
                serde_json::json!([{"two": 2}]),
            ),
        ] {
            let response = query_internal(request(sql), &key, &None)
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert!(response.status().is_success(), "{sql}");
            let body = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            let rows: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(rows, expected, "{sql}");
        }

        // The streaming form of the same request.
        let mut streaming = request("select 1 as one");
        streaming.streaming = true;
        let response = query_internal(streaming, &key, &None)
            .await
            .unwrap_or_else(|error| panic!("streaming: {error}"));
        assert!(response.status().is_success());
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains("\"one\":1"), "{body}");
    }

    #[tokio::test]
    async fn reads_pass_the_shared_authorization_entry() {
        let _serial = TEST_SERIAL.lock().await;
        init();
        let key = reader_of_everything();
        for sql in READ_SHAPES {
            let result = user_auth_for_query(&key, sql).await;
            assert!(result.is_ok(), "rejected: {sql}: {:?}", result.err());
        }
    }

    #[tokio::test]
    async fn generated_sql_is_read_only() {
        use super::ReadOnlySql;
        use crate::storage::field_stats::build_stats_sql;

        // the tools' bounded query and its EXPLAIN form
        let bounded = bounded_tool_sql("select level, count(*) as c from logs group by level;")
            .expect("a plain select is a valid tool query");
        for sql in [bounded.clone(), format!("EXPLAIN {bounded}")] {
            let parsed = ReadOnlySql::parse(&sql);
            assert!(parsed.is_ok(), "rejected: {sql}: {:?}", parsed.err());
            assert_eq!(parsed.unwrap().stream_names(), vec!["logs"]);
        }
        // dataset statistics, with and without a field filter
        for sql in [
            build_stats_sql("logs", None, 0, 5),
            build_stats_sql(
                "logs",
                Some(&["level".to_owned(), "status".to_owned()]),
                10,
                5,
            ),
        ] {
            let parsed = ReadOnlySql::parse(&sql);
            assert!(parsed.is_ok(), "rejected: {sql}: {:?}", parsed.err());
        }
        // what Flight asks an ingestor for
        assert!(ReadOnlySql::parse("select * from \"my-stream\"").is_ok());
    }
}
