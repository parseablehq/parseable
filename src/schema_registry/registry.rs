/*
 * Parseable Server (C) 2022 - 2027 Parseable, Inc.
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

//! Pure (I/O free) write-once field registry and the resolution rule.

use std::collections::{HashMap, HashSet};

use arrow_schema::{DataType, Field};

use crate::event::format::get_datatype_suffix;

use super::protocol::{FieldResolution, Outcome};

/// Types that are the same column type for registry purposes.
pub fn normalize(data_type: &DataType) -> DataType {
    match data_type {
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        other => other.clone(),
    }
}

pub fn compatible(registered: &DataType, proposed: &DataType) -> bool {
    merge_compatible_types(registered, proposed)
        .is_some_and(|merged| normalize(&merged) == normalize(registered))
}

/// Returns the common type for two compatible columns.
///
/// Nested structs and lists may be inferred with only part of their eventual shape on one
/// ingestor. Arrow's field merge treats missing children and `Null` children as nullable, so
/// `{id: Utf8, title: Null}` and `{id: Utf8, title: Utf8}` remain one column rather than a
/// schema conflict. Scalar type changes still return `None` and use the normal rename path.
fn merge_compatible_types(registered: &DataType, proposed: &DataType) -> Option<DataType> {
    if normalize(registered) == normalize(proposed) {
        return Some(registered.clone());
    }

    let mut merged = Field::new("nested", registered.clone(), true);
    merged
        .try_merge(&Field::new("nested", proposed.clone(), true))
        .ok()?;
    Some(merged.data_type().clone())
}

/// Authoritative name -> type map of one stream. Scalar types are write-once; nested types may
/// widen when another ingestor contributes nullable or previously unseen children.
#[derive(Debug, Default, Clone)]
pub struct StreamRegistry {
    pub fields: HashMap<String, DataType>,
    pub version: u64,
    /// Columns that must never be renamed (time partition, custom partitions, p_* columns).
    pub reserved: HashSet<String>,
}

/// Result of resolving one request against a registry snapshot.
#[derive(Debug, Default)]
pub struct Resolution {
    pub resolutions: Vec<FieldResolution>,
    /// Names first registered or widened by this request, in update order.
    pub registered: Vec<(String, DataType)>,
}

impl StreamRegistry {
    /// Resolves `proposals` without mutating `self`. Deterministic: the answer is a pure
    /// function of the registry contents and the proposals, so retries are idempotent.
    pub fn resolve(&self, proposals: &[Field]) -> Resolution {
        let mut overlay: HashMap<String, DataType> = HashMap::new();
        let mut out = Resolution::default();
        // A rename target must not be a column the same files already carry, or renaming
        // would leave two columns with one name in a file (e.g. `a` and `a_utf8` together).
        let proposed_names: HashSet<&str> = proposals.iter().map(|f| f.name().as_str()).collect();
        // Nor may two proposals be renamed to the same column: a file carrying `a` and
        // `a_utf8` (both Utf8) next to registered `a_utf8: Boolean` would otherwise send
        // both to an existing `a_utf8_utf8`.
        let mut granted: HashSet<String> = HashSet::new();

        for proposal in proposals {
            let proposed = proposal.data_type();
            if proposed.is_null() {
                continue;
            }
            let original = proposal.name().to_string();
            let lookup = |name: &str, overlay: &HashMap<String, DataType>| {
                overlay.get(name).or_else(|| self.fields.get(name)).cloned()
            };
            let registry_type = lookup(&original, &overlay);

            let mut name = original.clone();
            let mut depth = 0;
            let resolution = loop {
                let taken_by_request = depth > 0
                    && (proposed_names.contains(name.as_str()) || granted.contains(&name));
                let existing = lookup(&name, &overlay);

                if !taken_by_request && existing.is_none() {
                    overlay.insert(name.clone(), proposed.clone());
                    out.registered.push((name.clone(), proposed.clone()));
                    break FieldResolution {
                        original_name: original.clone(),
                        proposed_type: proposed.clone(),
                        resolved_name: name.clone(),
                        data_type: proposed.clone(),
                        registry_type: Some(if depth == 0 {
                            proposed.clone()
                        } else {
                            registry_type.clone().expect("conflict implies registered")
                        }),
                        outcome: if depth == 0 {
                            Outcome::Accepted
                        } else {
                            Outcome::Renamed
                        },
                    };
                }

                if !taken_by_request
                    && let Some(existing) = &existing
                    && let Some(merged) = merge_compatible_types(existing, proposed)
                {
                    if &merged != existing {
                        overlay.insert(name.clone(), merged.clone());
                        out.registered.push((name.clone(), merged.clone()));
                    }
                    break FieldResolution {
                        original_name: original.clone(),
                        proposed_type: proposed.clone(),
                        resolved_name: name.clone(),
                        data_type: merged.clone(),
                        registry_type: Some(if depth == 0 {
                            merged
                        } else {
                            registry_type.clone().expect("conflict implies registered")
                        }),
                        outcome: if depth == 0 {
                            Outcome::Accepted
                        } else {
                            Outcome::AlreadyRenamed
                        },
                    };
                }

                // No depth limit: every step makes a longer name, and only finitely many
                // names are registered or proposed, so the chain always reaches a free one.
                // Types sharing a suffix (every list is `list`) chain one level per type.
                if self.reserved.contains(&original) {
                    break FieldResolution {
                        original_name: original.clone(),
                        proposed_type: proposed.clone(),
                        resolved_name: original.clone(),
                        data_type: proposed.clone(),
                        registry_type: registry_type.clone(),
                        outcome: Outcome::Unresolvable,
                    };
                }
                depth += 1;
                name = format!("{name}_{}", get_datatype_suffix(proposed));
            };
            if resolution.resolved_name != resolution.original_name {
                granted.insert(resolution.resolved_name.clone());
            }
            out.resolutions.push(resolution);
        }
        out
    }

    pub fn apply(&mut self, updates: &[(String, DataType)]) {
        if updates.is_empty() {
            return;
        }
        for (name, data_type) in updates {
            self.fields.insert(name.clone(), data_type.clone());
        }
        self.version += 1;
    }

    /// Seeds from an existing schema. The first type seen for a name wins; later conflicting
    /// types are returned so the caller can log them.
    pub fn seed<'a>(
        &mut self,
        fields: impl IntoIterator<Item = &'a Field>,
    ) -> Vec<(String, DataType, DataType)> {
        let mut conflicts = Vec::new();
        for field in fields {
            if field.data_type().is_null() {
                continue;
            }
            match self.fields.get(field.name()) {
                None => {
                    self.fields
                        .insert(field.name().clone(), field.data_type().clone());
                }
                Some(existing) => {
                    if let Some(merged) = merge_compatible_types(existing, field.data_type()) {
                        self.fields.insert(field.name().clone(), merged);
                    } else {
                        conflicts.push((
                            field.name().clone(),
                            existing.clone(),
                            field.data_type().clone(),
                        ));
                    }
                }
            }
        }
        conflicts
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use arrow_schema::TimeUnit;

    fn f(name: &str, t: DataType) -> Field {
        Field::new(name, t, true)
    }

    fn reg(fields: &[(&str, DataType)]) -> StreamRegistry {
        StreamRegistry {
            fields: fields
                .iter()
                .map(|(n, t)| (n.to_string(), t.clone()))
                .collect(),
            version: 1,
            reserved: HashSet::new(),
        }
    }

    fn nested_type(with_values: bool) -> DataType {
        let metadata = if with_values {
            DataType::Struct(vec![f("owner", DataType::Utf8), f("team", DataType::Utf8)].into())
        } else {
            DataType::Null
        };
        DataType::Struct(
            vec![
                f("id", DataType::Utf8),
                f(
                    "title",
                    if with_values {
                        DataType::Utf8
                    } else {
                        DataType::Null
                    },
                ),
                f("metadata", metadata),
            ]
            .into(),
        )
    }

    fn nested_list_type(with_values: bool) -> DataType {
        DataType::List(Arc::new(Field::new_list_field(
            DataType::Struct(
                vec![
                    f("name", DataType::Utf8),
                    f(
                        "attributes",
                        if with_values {
                            DataType::Struct(
                                vec![f("color", DataType::Utf8), f("size", DataType::Utf8)].into(),
                            )
                        } else {
                            DataType::Null
                        },
                    ),
                ]
                .into(),
            ),
            true,
        )))
    }

    #[test]
    fn unknown_field_is_registered() {
        let r = reg(&[]);
        let res = r.resolve(&[f("a", DataType::Int64)]);
        assert_eq!(res.resolutions[0].outcome, Outcome::Accepted);
        assert_eq!(res.resolutions[0].resolved_name, "a");
        assert_eq!(res.registered, vec![("a".to_string(), DataType::Int64)]);
    }

    #[test]
    fn same_type_is_accepted_without_registration() {
        let r = reg(&[("a", DataType::Int64)]);
        let res = r.resolve(&[f("a", DataType::Int64)]);
        assert_eq!(res.resolutions[0].outcome, Outcome::Accepted);
        assert!(res.registered.is_empty());
    }

    #[test]
    fn partial_nested_type_uses_existing_full_column() {
        // Ingestor 2 registered the populated shape first. Ingestor 1's empty children are
        // adapted to that shape instead of being written to `repository_struct`.
        let full = nested_type(true);
        let partial = nested_type(false);
        let r = reg(&[("repository", full.clone())]);
        let res = r.resolve(&[f("repository", partial)]);

        assert_eq!(res.resolutions[0].outcome, Outcome::Accepted);
        assert_eq!(res.resolutions[0].resolved_name, "repository");
        assert_eq!(res.resolutions[0].data_type, full);
        assert!(res.registered.is_empty());
    }

    #[test]
    fn full_nested_type_widens_existing_partial_column() {
        // The reverse arrival order updates the canonical nested shape without creating a
        // suffixed sibling. Applying the resolution makes the widened type durable.
        let partial = nested_type(false);
        let full = nested_type(true);
        let mut r = reg(&[("repository", partial)]);
        let res = r.resolve(&[f("repository", full.clone())]);

        assert_eq!(res.resolutions[0].outcome, Outcome::Accepted);
        assert_eq!(res.resolutions[0].resolved_name, "repository");
        assert_eq!(res.resolutions[0].data_type, full);
        assert_eq!(res.registered, vec![("repository".into(), full.clone())]);

        r.apply(&res.registered);
        assert_eq!(r.fields["repository"], full);
        assert!(!r.fields.contains_key("repository_struct"));
    }

    #[test]
    fn nested_list_children_widen_without_renaming_the_list() {
        let partial = nested_list_type(false);
        let full = nested_list_type(true);
        let mut r = reg(&[("items", partial)]);
        let res = r.resolve(&[f("items", full.clone())]);

        assert_eq!(res.resolutions[0].outcome, Outcome::Accepted);
        assert_eq!(res.resolutions[0].resolved_name, "items");
        r.apply(&res.registered);
        assert_eq!(r.fields["items"], full);
        assert!(!r.fields.contains_key("items_list_struct"));
    }

    #[test]
    fn seeding_merges_nested_types_from_multiple_ingestors() {
        let partial = f("repository", nested_type(false));
        let full = f("repository", nested_type(true));
        let mut r = StreamRegistry::default();

        assert!(r.seed([&partial, &full]).is_empty());
        assert_eq!(r.fields["repository"], nested_type(true));
    }

    #[test]
    fn conflicting_type_is_renamed_with_local_suffix_rule() {
        let r = reg(&[("a", DataType::Int64)]);
        let res = r.resolve(&[f("a", DataType::Utf8)]);
        let fr = &res.resolutions[0];
        assert_eq!(fr.outcome, Outcome::Renamed);
        assert_eq!(fr.resolved_name, "a_utf8");
        assert_eq!(fr.registry_type, Some(DataType::Int64));
        assert_eq!(res.registered, vec![("a_utf8".to_string(), DataType::Utf8)]);
    }

    #[test]
    fn existing_rename_target_is_reused() {
        let r = reg(&[("a", DataType::Int64), ("a_utf8", DataType::Utf8)]);
        let res = r.resolve(&[f("a", DataType::Utf8)]);
        assert_eq!(res.resolutions[0].outcome, Outcome::AlreadyRenamed);
        assert_eq!(res.resolutions[0].resolved_name, "a_utf8");
        assert!(res.registered.is_empty());
    }

    #[test]
    fn rename_target_taken_by_other_type_chains_suffix() {
        let r = reg(&[("a", DataType::Int64), ("a_utf8", DataType::Boolean)]);
        let res = r.resolve(&[f("a", DataType::Utf8)]);
        assert_eq!(res.resolutions[0].resolved_name, "a_utf8_utf8");
        assert_eq!(res.resolutions[0].outcome, Outcome::Renamed);
    }

    #[test]
    fn suffix_chain_continues_until_a_free_name() {
        // The typed name is taken by another type twice over: the chain goes on until free.
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        let r = reg(&[
            ("a", list(DataType::Int64)),
            ("a_list_date", DataType::Boolean),
            ("a_list_date_list_date", DataType::Utf8),
        ]);
        let res = r.resolve(&[f("a", list(DataType::Date32))]);
        assert_eq!(
            res.resolutions[0].resolved_name,
            "a_list_date_list_date_list_date"
        );
        assert_eq!(res.resolutions[0].outcome, Outcome::Renamed);
        assert_eq!(
            res.registered,
            vec![(
                "a_list_date_list_date_list_date".to_string(),
                list(DataType::Date32)
            )]
        );
    }

    #[test]
    fn each_list_type_gets_its_own_column() {
        // The suffix names the element type, so list types of one field never share a
        // column, however many there are, and an ingestor renaming locally lands on the
        // same name. An old `a_list` column (named before suffixes carried the element
        // type) is left as it is: new data of that type goes to the typed name.
        let list = |t: DataType| DataType::List(Arc::new(Field::new_list_field(t, true)));
        let r = reg(&[("a", DataType::Float64), ("a_list", list(DataType::Utf8))]);
        let res = r.resolve(&[
            f("a", list(DataType::Utf8)),
            f("a", list(list(DataType::Int64))),
        ]);
        let names: Vec<&str> = res
            .resolutions
            .iter()
            .map(|x| x.resolved_name.as_str())
            .collect();
        assert_eq!(names, ["a_list_utf8", "a_list_list_int64"]);
        assert!(
            res.resolutions
                .iter()
                .all(|x| x.outcome == Outcome::Renamed)
        );
        // Asked again, the same type resolves to its column.
        let mut r = r;
        r.apply(&res.registered);
        let res = r.resolve(&[f("a", list(list(DataType::Int64)))]);
        assert_eq!(res.resolutions[0].resolved_name, "a_list_list_int64");
        assert_eq!(res.resolutions[0].outcome, Outcome::AlreadyRenamed);
    }

    #[test]
    fn reserved_columns_are_never_renamed() {
        let mut r = reg(&[("ts", DataType::Timestamp(TimeUnit::Millisecond, None))]);
        r.reserved.insert("ts".into());
        let res = r.resolve(&[f("ts", DataType::Utf8)]);
        assert_eq!(res.resolutions[0].outcome, Outcome::Unresolvable);
    }

    #[test]
    fn null_proposals_are_ignored() {
        let r = reg(&[]);
        let res = r.resolve(&[f("a", DataType::Null)]);
        assert!(res.resolutions.is_empty());
        assert!(res.registered.is_empty());
    }

    #[test]
    fn large_utf8_is_compatible_with_utf8() {
        let r = reg(&[("a", DataType::Utf8)]);
        let res = r.resolve(&[f("a", DataType::LargeUtf8)]);
        assert_eq!(res.resolutions[0].outcome, Outcome::Accepted);
    }

    #[test]
    fn same_request_conflict_uses_overlay() {
        let r = reg(&[]);
        let res = r.resolve(&[f("a", DataType::Int64), f("a", DataType::Utf8)]);
        assert_eq!(res.resolutions[0].resolved_name, "a");
        assert_eq!(res.resolutions[1].resolved_name, "a_utf8");
        assert_eq!(res.registered.len(), 2);
    }

    #[test]
    fn retry_after_apply_is_idempotent() {
        // Ingestor 1 registers a:Int64, ingestor 2 gets a_utf8, ingestor 1 retries.
        let mut r = reg(&[]);
        let first = r.resolve(&[f("a", DataType::Int64)]);
        r.apply(&first.registered);
        let second = r.resolve(&[f("a", DataType::Utf8)]);
        r.apply(&second.registered);
        let retry = r.resolve(&[f("a", DataType::Int64)]);
        assert_eq!(retry.resolutions[0].resolved_name, "a");
        assert_eq!(retry.resolutions[0].outcome, Outcome::Accepted);
        let retry2 = r.resolve(&[f("a", DataType::Utf8)]);
        assert_eq!(retry2.resolutions[0].resolved_name, "a_utf8");
        assert_eq!(r.version, 3);
    }

    #[test]
    fn seed_keeps_first_type_and_reports_conflicts() {
        let mut r = StreamRegistry::default();
        let a = f("a", DataType::Int64);
        let b = f("a", DataType::Utf8);
        let conflicts = r.seed([&a, &b]);
        assert_eq!(r.fields["a"], DataType::Int64);
        assert_eq!(conflicts.len(), 1);
    }

    #[test]
    fn rename_skips_names_carried_by_the_same_request() {
        // A file carrying both `a: Utf8` and `a_utf8: Utf8` must not map both to `a_utf8`.
        for order in [
            [f("a", DataType::Utf8), f("a_utf8", DataType::Utf8)],
            [f("a_utf8", DataType::Utf8), f("a", DataType::Utf8)],
        ] {
            let r = reg(&[("a", DataType::Int64)]);
            let res = r.resolve(&order);
            let by_name = |n: &str| {
                res.resolutions
                    .iter()
                    .find(|x| x.original_name == n)
                    .unwrap()
                    .resolved_name
                    .clone()
            };
            assert_eq!(by_name("a"), "a_utf8_utf8");
            assert_eq!(by_name("a_utf8"), "a_utf8");
        }
    }

    #[test]
    fn two_proposals_never_share_an_existing_rename_target() {
        // Registered: `a` and `a_utf8` hold other types, `a_utf8_utf8` already holds Utf8
        // (an earlier rename). A file carrying `a: Utf8` and `a_utf8: Utf8` must get two
        // different targets, whatever the order of the proposals.
        for order in [
            [f("a", DataType::Utf8), f("a_utf8", DataType::Utf8)],
            [f("a_utf8", DataType::Utf8), f("a", DataType::Utf8)],
        ] {
            let r = reg(&[
                ("a", DataType::Float64),
                ("a_utf8", DataType::Boolean),
                ("a_utf8_utf8", DataType::Utf8),
            ]);
            let res = r.resolve(&order);
            let targets: Vec<&str> = res
                .resolutions
                .iter()
                .map(|x| x.resolved_name.as_str())
                .collect();
            assert_eq!(targets.len(), 2);
            assert_ne!(targets[0], targets[1], "{targets:?}");
            assert!(
                res.resolutions
                    .iter()
                    .all(|x| x.data_type == DataType::Utf8 && x.resolved_name != x.original_name),
                "{:?}",
                res.resolutions
            );
        }
    }
}
