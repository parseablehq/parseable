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

use std::cmp::{max, min};

use arrow_schema::DataType;
use datafusion::scalar::ScalarValue;
use parquet::file::statistics::Statistics;
use tracing::warn;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BoolType {
    pub min: bool,
    pub max: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Float64Type {
    pub min: f64,
    pub max: f64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Int64Type {
    pub min: i64,
    pub max: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Utf8Type {
    pub min: String,
    pub max: String,
}

// Typed statistics are typed variant of statistics
// Currently all parquet types are casted down to these 4 types
// Binary types are assumed to be of valid Utf8
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum TypedStatistics {
    Bool(BoolType),
    Int(Int64Type),
    Float(Float64Type),
    String(Utf8Type),
}

impl TypedStatistics {
    /// Variant name used in logs when the two operands disagree on type.
    fn variant_name(&self) -> &'static str {
        match self {
            TypedStatistics::Bool(_) => "bool",
            TypedStatistics::Int(_) => "int",
            TypedStatistics::Float(_) => "float",
            TypedStatistics::String(_) => "string",
        }
    }

    /// Merge two stat ranges. Returns `None` when the operands disagree on
    /// variant (which can happen if the same column was historically written
    /// under two different Arrow types — e.g. timestamp vs utf8 — in different
    /// parquet files). In that case the caller should drop stats for the
    /// column rather than treat them as authoritative; planners then fall
    /// back to scanning without min/max pushdown.
    pub fn update(self, other: Self) -> Option<Self> {
        match (self, other) {
            (TypedStatistics::Bool(this), TypedStatistics::Bool(other)) => {
                Some(TypedStatistics::Bool(BoolType {
                    min: min(this.min, other.min),
                    max: max(this.max, other.max),
                }))
            }
            (TypedStatistics::Float(this), TypedStatistics::Float(other)) => {
                // Validate each operand BEFORE merging. f64::min and f64::max
                // follow IEEE 754-2019 minimumNumber/maximumNumber semantics:
                // when exactly one operand is NaN they return the *other*,
                // silently masking a tainted source range. TypedStatistics
                // derives Deserialize, so an invalid value can enter without
                // going through TryFrom — this guard keeps merge correct.
                if !is_valid_float_range(this.min, this.max)
                    || !is_valid_float_range(other.min, other.max)
                {
                    warn!(
                        "Dropping float column stats with invalid source range before merge: \
                         lhs=({}, {}), rhs=({}, {})",
                        this.min, this.max, other.min, other.max
                    );
                    return None;
                }
                let min = this.min.min(other.min);
                let max = this.max.max(other.max);
                if !is_valid_float_range(min, max) {
                    warn!(
                        "Dropping float column stats with invalid range after merge: \
                         min={min}, max={max}"
                    );
                    return None;
                }
                Some(TypedStatistics::Float(Float64Type { min, max }))
            }
            (TypedStatistics::Int(this), TypedStatistics::Int(other)) => {
                Some(TypedStatistics::Int(Int64Type {
                    min: min(this.min, other.min),
                    max: max(this.max, other.max),
                }))
            }
            (TypedStatistics::String(this), TypedStatistics::String(other)) => {
                Some(TypedStatistics::String(Utf8Type {
                    min: min(this.min, other.min),
                    max: max(this.max, other.max),
                }))
            }
            (this, other) => {
                warn!(
                    "Dropping incompatible column stats: existing={} new={}",
                    this.variant_name(),
                    other.variant_name()
                );
                None
            }
        }
    }

    pub fn min_max_as_scalar(self, datatype: &DataType) -> Option<(ScalarValue, ScalarValue)> {
        let (min, max) = match (self, datatype) {
            (TypedStatistics::Bool(stats), DataType::Boolean) => (
                ScalarValue::Boolean(Some(stats.min)),
                ScalarValue::Boolean(Some(stats.max)),
            ),
            (TypedStatistics::Int(stats), DataType::Int32) => {
                if stats.min > stats.max {
                    return None;
                }
                let min = i32::try_from(stats.min).ok()?;
                let max = i32::try_from(stats.max).ok()?;
                (ScalarValue::Int32(Some(min)), ScalarValue::Int32(Some(max)))
            }
            (TypedStatistics::Int(stats), DataType::Int64) => {
                if stats.min > stats.max {
                    return None;
                }
                (
                    ScalarValue::Int64(Some(stats.min)),
                    ScalarValue::Int64(Some(stats.max)),
                )
            }
            (TypedStatistics::Int(stats), DataType::Timestamp(unit, tz)) => {
                if stats.min > stats.max {
                    return None;
                }
                match unit {
                    arrow_schema::TimeUnit::Second => (
                        ScalarValue::TimestampSecond(Some(stats.min), tz.clone()),
                        ScalarValue::TimestampSecond(Some(stats.max), tz.clone()),
                    ),
                    arrow_schema::TimeUnit::Millisecond => (
                        ScalarValue::TimestampMillisecond(Some(stats.min), tz.clone()),
                        ScalarValue::TimestampMillisecond(Some(stats.max), tz.clone()),
                    ),
                    arrow_schema::TimeUnit::Microsecond => (
                        ScalarValue::TimestampMicrosecond(Some(stats.min), tz.clone()),
                        ScalarValue::TimestampMicrosecond(Some(stats.max), tz.clone()),
                    ),
                    arrow_schema::TimeUnit::Nanosecond => (
                        ScalarValue::TimestampNanosecond(Some(stats.min), tz.clone()),
                        ScalarValue::TimestampNanosecond(Some(stats.max), tz.clone()),
                    ),
                }
            }
            (TypedStatistics::Float(stats), DataType::Float32) => {
                let min_f32 = stats.min as f32;
                let max_f32 = stats.max as f32;
                // Drop float stats with NaN or inverted bounds — handing
                // these to DataFusion can trip f64::clamp inside its
                // statistics-aware operators (e.g. approx_percentile_cont).
                if min_f32.is_nan() || max_f32.is_nan() || min_f32 > max_f32 {
                    return None;
                }
                (
                    ScalarValue::Float32(Some(min_f32)),
                    ScalarValue::Float32(Some(max_f32)),
                )
            }
            (TypedStatistics::Float(stats), DataType::Float64) => {
                if !is_valid_float_range(stats.min, stats.max) {
                    return None;
                }
                (
                    ScalarValue::Float64(Some(stats.min)),
                    ScalarValue::Float64(Some(stats.max)),
                )
            }
            (TypedStatistics::String(stats), DataType::Utf8View) => (
                ScalarValue::Utf8View(Some(stats.min)),
                ScalarValue::Utf8View(Some(stats.max)),
            ),
            (TypedStatistics::String(stats), DataType::Utf8) => (
                ScalarValue::Utf8(Some(stats.min)),
                ScalarValue::Utf8(Some(stats.max)),
            ),
            _ => {
                return None;
            }
        };

        Some((min, max))
    }
}

/// Returns true when (min, max) form a usable float range:
/// - neither bound is NaN
/// - min <= max
///
/// Float stats can come back inverted or NaN-bearing from a corrupt parquet
/// writer or a downstream computation; passing them on to DataFusion can
/// panic inside `f64::clamp` in operators like approx_percentile_cont.
fn is_valid_float_range(min: f64, max: f64) -> bool {
    !(min.is_nan() || max.is_nan() || min > max)
}

/// Timestamp unit recorded in Parquet column metadata for a manifest column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ManifestTimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl ManifestTimeUnit {
    pub const fn from_arrow(unit: arrow_schema::TimeUnit) -> Self {
        match unit {
            arrow_schema::TimeUnit::Second => Self::Second,
            arrow_schema::TimeUnit::Millisecond => Self::Millisecond,
            arrow_schema::TimeUnit::Microsecond => Self::Microsecond,
            arrow_schema::TimeUnit::Nanosecond => Self::Nanosecond,
        }
    }

    pub const fn to_arrow(self) -> arrow_schema::TimeUnit {
        match self {
            Self::Second => arrow_schema::TimeUnit::Second,
            Self::Millisecond => arrow_schema::TimeUnit::Millisecond,
            Self::Microsecond => arrow_schema::TimeUnit::Microsecond,
            Self::Nanosecond => arrow_schema::TimeUnit::Nanosecond,
        }
    }

    const fn nanos_per_unit(self) -> i64 {
        match self {
            Self::Second => 1_000_000_000,
            Self::Millisecond => 1_000_000,
            Self::Microsecond => 1_000,
            Self::Nanosecond => 1,
        }
    }

    /// Converts `value` from `self` into `target` only when the conversion is
    /// exact and lossless (no `i64` overflow and no sub-unit truncation).
    pub fn convert_exact(self, value: i64, target: Self) -> Option<i64> {
        let src_ns = self.nanos_per_unit();
        let dst_ns = target.nanos_per_unit();
        if src_ns == dst_ns {
            Some(value)
        } else if src_ns > dst_ns {
            let scale = src_ns / dst_ns;
            value.checked_mul(scale)
        } else {
            let scale = dst_ns / src_ns;
            if value % scale != 0 {
                return None;
            }
            value.checked_div(scale)
        }
    }
}

/// Provenance metadata certifying how a manifest [`Column`]'s statistics were
/// derived from Parquet row-group footers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StatsProvenance {
    /// `true` iff every non-empty row group in the Parquet file either
    /// contributed valid min/max statistics or was provably all-null.
    pub complete_row_groups: bool,
    /// `true` iff every contributing row group reported both `min_is_exact`
    /// and `max_is_exact` with a Parquet-defined total sort order (never
    /// truncated byte arrays or `INT96`).
    pub exact_min_max: bool,
    /// Physical/logical timestamp unit recorded in Parquet column metadata,
    /// if the column is a timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_unit: Option<ManifestTimeUnit>,
}

/// Column statistics are used to track statistics for a column in a given file.
/// This is similar to and derived from parquet statistics.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Column {
    pub name: String,
    pub stats: Option<TypedStatistics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_count: Option<u64>,
    pub uncompressed_size: u64,
    pub compressed_size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats_provenance: Option<StatsProvenance>,
}

impl Column {
    /// Returns certified `(min, max)` timestamp values converted losslessly into
    /// `target_unit`. Returns `None` when provenance is missing, row groups are
    /// incomplete, bounds are non-exact, `timestamp_unit` is absent, bounds are
    /// inverted, or unit conversion would overflow or truncate.
    pub fn certified_timestamp_bounds(
        &self,
        target_unit: arrow_schema::TimeUnit,
    ) -> Option<(i64, i64)> {
        let prov = self.stats_provenance?;
        if !(prov.complete_row_groups && prov.exact_min_max) {
            return None;
        }
        let src_unit = prov.timestamp_unit?;
        let TypedStatistics::Int(stats) = self.stats.as_ref()? else {
            return None;
        };
        if stats.min > stats.max {
            return None;
        }
        let dst_unit = ManifestTimeUnit::from_arrow(target_unit);
        let min = src_unit.convert_exact(stats.min, dst_unit)?;
        let max = src_unit.convert_exact(stats.max, dst_unit)?;
        if min > max {
            return None;
        }
        Some((min, max))
    }

    /// Converts this column's manifest statistics into DataFusion `Precision::Exact`
    /// `(min, max)` scalars ONLY when backed by complete, exact provenance.
    ///
    /// Floating-point columns (`Float32`, `Float64`) are always withheld (`None`):
    /// Parquet omits `NaN` from min/max statistics, and DataFusion 55's Parquet
    /// opener substitutes a constant literal when `min == max && null_count == 0`
    /// are `Precision::Exact`, which would silently turn `[7.0, NaN]` into
    /// `[7.0, 7.0]`.
    pub fn certified_min_max_as_scalar(
        &self,
        data_type: &DataType,
    ) -> Option<(ScalarValue, ScalarValue)> {
        let prov = self.stats_provenance?;
        if !(prov.complete_row_groups && prov.exact_min_max) {
            return None;
        }
        let stats = self.stats.as_ref()?;
        let (min, max) = match (stats, data_type) {
            (TypedStatistics::Bool(s), DataType::Boolean) => {
                if s.min && !s.max {
                    return None;
                }
                (
                    ScalarValue::Boolean(Some(s.min)),
                    ScalarValue::Boolean(Some(s.max)),
                )
            }
            (TypedStatistics::Int(s), DataType::Int32) => {
                if s.min > s.max {
                    return None;
                }
                let min = i32::try_from(s.min).ok()?;
                let max = i32::try_from(s.max).ok()?;
                (ScalarValue::Int32(Some(min)), ScalarValue::Int32(Some(max)))
            }
            (TypedStatistics::Int(s), DataType::Int64) => {
                if s.min > s.max {
                    return None;
                }
                (
                    ScalarValue::Int64(Some(s.min)),
                    ScalarValue::Int64(Some(s.max)),
                )
            }
            (TypedStatistics::Int(_), DataType::Timestamp(target_unit, tz)) => {
                let (min, max) = self.certified_timestamp_bounds(*target_unit)?;
                match target_unit {
                    arrow_schema::TimeUnit::Second => (
                        ScalarValue::TimestampSecond(Some(min), tz.clone()),
                        ScalarValue::TimestampSecond(Some(max), tz.clone()),
                    ),
                    arrow_schema::TimeUnit::Millisecond => (
                        ScalarValue::TimestampMillisecond(Some(min), tz.clone()),
                        ScalarValue::TimestampMillisecond(Some(max), tz.clone()),
                    ),
                    arrow_schema::TimeUnit::Microsecond => (
                        ScalarValue::TimestampMicrosecond(Some(min), tz.clone()),
                        ScalarValue::TimestampMicrosecond(Some(max), tz.clone()),
                    ),
                    arrow_schema::TimeUnit::Nanosecond => (
                        ScalarValue::TimestampNanosecond(Some(min), tz.clone()),
                        ScalarValue::TimestampNanosecond(Some(max), tz.clone()),
                    ),
                }
            }
            (TypedStatistics::String(s), DataType::Utf8 | DataType::Utf8View) => {
                if s.min > s.max {
                    return None;
                }
                let scalar = if data_type == &DataType::Utf8View {
                    ScalarValue::Utf8View
                } else {
                    ScalarValue::Utf8
                };
                (scalar(Some(s.min.clone())), scalar(Some(s.max.clone())))
            }
            (_, DataType::Float32 | DataType::Float64) => return None,
            _ => return None,
        };
        Some((min, max))
    }
}

impl TryFrom<&Statistics> for TypedStatistics {
    type Error = parquet::errors::ParquetError;
    fn try_from(value: &Statistics) -> Result<Self, Self::Error> {
        if value.min_bytes_opt().is_none() || value.max_bytes_opt().is_none() {
            return Err(parquet::errors::ParquetError::General(
                "min max is not set".to_string(),
            ));
        }

        let res = match value {
            Statistics::Boolean(stats) => TypedStatistics::Bool(BoolType {
                min: *stats.min_opt().expect("Boolean stats min not set"),
                max: *stats.max_opt().expect("Boolean stats max not set"),
            }),
            Statistics::Int32(stats) => TypedStatistics::Int(Int64Type {
                min: *stats.min_opt().expect("Int32 stats min not set") as i64,
                max: *stats.max_opt().expect("Int32 stats max not set") as i64,
            }),
            Statistics::Int64(stats) => TypedStatistics::Int(Int64Type {
                min: *stats.min_opt().expect("Int64 stats min not set"),
                max: *stats.max_opt().expect("Int64 stats max not set"),
            }),
            Statistics::Int96(stats) => {
                let min = int96_to_i64_nanos(stats.min_opt().expect("Int96 stats min not set"))
                    .ok_or_else(|| {
                        parquet::errors::ParquetError::General(
                            "Int96 stats min overflow".to_string(),
                        )
                    })?;
                let max = int96_to_i64_nanos(stats.max_opt().expect("Int96 stats max not set"))
                    .ok_or_else(|| {
                        parquet::errors::ParquetError::General(
                            "Int96 stats max overflow".to_string(),
                        )
                    })?;
                TypedStatistics::Int(Int64Type { min, max })
            }
            Statistics::Float(stats) => {
                let min = *stats.min_opt().expect("Float32 stats min not set") as f64;
                let max = *stats.max_opt().expect("Float32 stats max not set") as f64;
                if !is_valid_float_range(min, max) {
                    return Err(parquet::errors::ParquetError::General(format!(
                        "invalid Float32 stats: min={min}, max={max}"
                    )));
                }
                TypedStatistics::Float(Float64Type { min, max })
            }
            Statistics::Double(stats) => {
                let min = *stats.min_opt().expect("Float64 stats min not set");
                let max = *stats.max_opt().expect("Float64 stats max not set");
                if !is_valid_float_range(min, max) {
                    return Err(parquet::errors::ParquetError::General(format!(
                        "invalid Float64 stats: min={min}, max={max}"
                    )));
                }
                TypedStatistics::Float(Float64Type { min, max })
            }
            Statistics::ByteArray(stats) => TypedStatistics::String(Utf8Type {
                min: stats
                    .min_opt()
                    .expect("Utf8 stats min not set")
                    .as_utf8()?
                    .to_owned(),
                max: stats
                    .max_opt()
                    .expect("Utf8 stats max not set")
                    .as_utf8()?
                    .to_owned(),
            }),
            Statistics::FixedLenByteArray(stats) => TypedStatistics::String(Utf8Type {
                min: stats
                    .min_opt()
                    .expect("Utf8 stats min not set")
                    .as_utf8()?
                    .to_owned(),
                max: stats
                    .max_opt()
                    .expect("Utf8 stats max not set")
                    .as_utf8()?
                    .to_owned(),
            }),
        };

        Ok(res)
    }
}

// Int96 is a deprecated timestamp format used by legacy Impala files
// Convert to i64 nanoseconds since Unix epoch for statistics
fn int96_to_i64_nanos(int96: &parquet::data_type::Int96) -> Option<i64> {
    const JULIAN_DAY_OF_EPOCH: i64 = 2_440_588; // Julian day for 1970-01-01
    const NANOS_PER_DAY: i64 = 86_400 * 1_000_000_000;

    // Extract nanoseconds from first 8 bytes (little-endian)
    let nanos_of_day_u64 = u64::from(int96.data()[0]) | (u64::from(int96.data()[1]) << 32);
    let nanos_of_day = i64::try_from(nanos_of_day_u64).ok()?;

    // Extract Julian day from last 4 bytes
    let julian_day = i64::from(int96.data()[2]);

    // Convert to nanoseconds since Unix epoch with checked arithmetic
    let days_since_epoch = julian_day.checked_sub(JULIAN_DAY_OF_EPOCH)?;
    days_since_epoch
        .checked_mul(NANOS_PER_DAY)?
        .checked_add(nanos_of_day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_merges_compatible_int_stats() {
        let a = TypedStatistics::Int(Int64Type { min: 5, max: 10 });
        let b = TypedStatistics::Int(Int64Type { min: 1, max: 7 });
        let merged = a.update(b).expect("same variant should merge");
        match merged {
            TypedStatistics::Int(s) => {
                assert_eq!(s.min, 1);
                assert_eq!(s.max, 10);
            }
            _ => panic!("expected Int variant"),
        }
    }

    #[test]
    fn update_merges_compatible_string_stats() {
        let a = TypedStatistics::String(Utf8Type {
            min: "b".into(),
            max: "y".into(),
        });
        let b = TypedStatistics::String(Utf8Type {
            min: "a".into(),
            max: "z".into(),
        });
        let merged = a.update(b).expect("same variant should merge");
        match merged {
            TypedStatistics::String(s) => {
                assert_eq!(s.min, "a");
                assert_eq!(s.max, "z");
            }
            _ => panic!("expected String variant"),
        }
    }

    #[test]
    fn update_returns_none_on_type_mismatch_instead_of_panicking() {
        // Reproduces the "Cannot update wrong types" panic scenario: a column
        // that was historically written as Utf8 in some files and Timestamp(ms)
        // in others. Timestamps map to Int stats internally.
        let str_stats = TypedStatistics::String(Utf8Type {
            min: "2025-01-01".into(),
            max: "2025-12-31".into(),
        });
        let int_stats = TypedStatistics::Int(Int64Type {
            min: 1_700_000_000_000,
            max: 1_800_000_000_000,
        });

        assert!(str_stats.clone().update(int_stats.clone()).is_none());
        assert!(int_stats.update(str_stats).is_none());
    }

    #[test]
    fn update_returns_none_for_each_cross_variant_pair() {
        let bool_s = TypedStatistics::Bool(BoolType {
            min: false,
            max: true,
        });
        let int_s = TypedStatistics::Int(Int64Type { min: 0, max: 1 });
        let float_s = TypedStatistics::Float(Float64Type { min: 0.0, max: 1.0 });
        let str_s = TypedStatistics::String(Utf8Type {
            min: "a".into(),
            max: "b".into(),
        });

        assert!(bool_s.clone().update(int_s.clone()).is_none());
        assert!(int_s.clone().update(float_s.clone()).is_none());
        assert!(float_s.clone().update(str_s.clone()).is_none());
        assert!(str_s.update(bool_s).is_none());
    }

    #[test]
    fn update_drops_float_stats_when_both_inputs_inverted() {
        // Both operands inverted with overlapping ranges — the merge preserves
        // the inversion (min stays > max). Drop to avoid tripping f64::clamp.
        let a = TypedStatistics::Float(Float64Type {
            min: 600025.1656670001,
            max: 600025.165667,
        });
        let b = TypedStatistics::Float(Float64Type {
            min: 600025.1656670001,
            max: 600025.165667,
        });
        assert!(a.update(b).is_none());
    }

    #[test]
    fn update_drops_when_one_operand_is_inverted_even_if_bracketed() {
        // Per-operand validation rejects an inverted operand even when the
        // other operand's bounds would have bracketed it into a valid merged
        // range. This is intentional: an inverted operand signals a tainted
        // upstream stat, so we drop the column's stats entirely rather than
        // letting the merge silently launder it into a clean-looking result.
        let inverted = TypedStatistics::Float(Float64Type {
            min: 600025.1656670001,
            max: 600025.165667,
        });
        let valid = TypedStatistics::Float(Float64Type {
            min: 100.0,
            max: 1_000_000.0,
        });
        assert!(inverted.update(valid).is_none());
    }

    #[test]
    fn update_drops_when_one_operand_has_nan() {
        // Without per-operand validation, f64::min(NaN, 5) = 5 silently masks
        // the NaN. The validation must fire first so this returns None.
        let with_nan = TypedStatistics::Float(Float64Type {
            min: f64::NAN,
            max: 10.0,
        });
        let valid = TypedStatistics::Float(Float64Type {
            min: 1.0,
            max: 20.0,
        });
        assert!(with_nan.clone().update(valid.clone()).is_none());
        assert!(valid.update(with_nan).is_none());
    }

    #[test]
    fn is_valid_float_range_rejects_nan_and_inversion() {
        assert!(is_valid_float_range(0.0, 1.0));
        assert!(is_valid_float_range(0.0, 0.0));
        assert!(!is_valid_float_range(2.0, 1.0));
        assert!(!is_valid_float_range(f64::NAN, 1.0));
        assert!(!is_valid_float_range(0.0, f64::NAN));
        assert!(!is_valid_float_range(f64::NAN, f64::NAN));
    }

    #[test]
    fn min_max_as_scalar_returns_none_for_inverted_float_stats() {
        // Same shape as the user-reported panic: min slightly larger than max
        // due to upstream float precision artefacts.
        let stats = TypedStatistics::Float(Float64Type {
            min: 600025.1656670001,
            max: 600025.165667,
        });
        assert!(stats.min_max_as_scalar(&DataType::Float64).is_none());
    }

    #[test]
    fn min_max_as_scalar_returns_none_for_nan_float_stats() {
        let stats = TypedStatistics::Float(Float64Type {
            min: 0.0,
            max: f64::NAN,
        });
        assert!(stats.min_max_as_scalar(&DataType::Float64).is_none());
    }

    #[test]
    fn min_max_as_scalar_returns_some_for_valid_float_stats() {
        let stats = TypedStatistics::Float(Float64Type { min: 0.5, max: 1.5 });
        let result = stats.min_max_as_scalar(&DataType::Float64);
        assert!(result.is_some());
    }

    #[test]
    fn min_max_as_scalar_supports_timestamps_and_rejects_invalid_int_ranges() {
        use arrow_schema::TimeUnit;
        use std::sync::Arc;

        let stats = TypedStatistics::Int(Int64Type {
            min: 1_700_000_000_000,
            max: 1_700_000_060_000,
        });
        assert_eq!(
            stats
                .clone()
                .min_max_as_scalar(&DataType::Timestamp(TimeUnit::Millisecond, None)),
            Some((
                ScalarValue::TimestampMillisecond(Some(1_700_000_000_000), None),
                ScalarValue::TimestampMillisecond(Some(1_700_000_060_000), None),
            ))
        );
        let tz: Option<Arc<str>> = Some(Arc::from("UTC"));
        assert_eq!(
            stats
                .clone()
                .min_max_as_scalar(&DataType::Timestamp(TimeUnit::Microsecond, tz.clone())),
            Some((
                ScalarValue::TimestampMicrosecond(Some(1_700_000_000_000), tz.clone()),
                ScalarValue::TimestampMicrosecond(Some(1_700_000_060_000), tz),
            ))
        );

        let inverted = TypedStatistics::Int(Int64Type { min: 20, max: 10 });
        assert!(
            inverted
                .clone()
                .min_max_as_scalar(&DataType::Timestamp(TimeUnit::Millisecond, None))
                .is_none()
        );
        assert!(inverted.min_max_as_scalar(&DataType::Int64).is_none());

        let out_of_i32 = TypedStatistics::Int(Int64Type {
            min: 0,
            max: i64::from(i32::MAX) + 1,
        });
        assert!(out_of_i32.min_max_as_scalar(&DataType::Int32).is_none());
    }

    #[test]
    fn column_stats_provenance_deserializes_legacy_json_and_round_trips() {
        let legacy_json = r#"{
            "name": "p_timestamp",
            "stats": { "Int": { "min": 1000, "max": 2000 } },
            "uncompressed_size": 100,
            "compressed_size": 50
        }"#;
        let legacy: Column = serde_json::from_str(legacy_json).unwrap();
        assert!(legacy.stats_provenance.is_none());
        assert!(legacy.null_count.is_none());
        assert!(
            legacy
                .certified_min_max_as_scalar(&DataType::Timestamp(
                    arrow_schema::TimeUnit::Millisecond,
                    None
                ))
                .is_none()
        );
        // Omitted when None
        let serialized_legacy = serde_json::to_string(&legacy).unwrap();
        assert!(!serialized_legacy.contains("stats_provenance"));

        let certified = Column {
            name: "p_timestamp".to_owned(),
            stats: Some(TypedStatistics::Int(Int64Type {
                min: 1_000,
                max: 2_000,
            })),
            null_count: Some(0),
            uncompressed_size: 100,
            compressed_size: 50,
            stats_provenance: Some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: true,
                timestamp_unit: Some(ManifestTimeUnit::Millisecond),
            }),
        };
        let json = serde_json::to_string(&certified).unwrap();
        let decoded: Column = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.stats_provenance, certified.stats_provenance);
    }

    #[test]
    fn certified_min_max_withholds_floats_and_enforces_provenance_and_timestamp_units() {
        use arrow_schema::TimeUnit;

        let verified = |timestamp_unit: Option<ManifestTimeUnit>| {
            Some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: true,
                timestamp_unit,
            })
        };
        let make_col = |stats, prov| Column {
            name: "c".to_owned(),
            stats: Some(stats),
            null_count: Some(0),
            uncompressed_size: 0,
            compressed_size: 0,
            stats_provenance: prov,
        };

        // Float32 and Float64 are ALWAYS withheld, even when complete & exact and min == max.
        let float_col = make_col(
            TypedStatistics::Float(Float64Type { min: 7.0, max: 7.0 }),
            verified(None),
        );
        assert!(
            float_col
                .certified_min_max_as_scalar(&DataType::Float64)
                .is_none()
        );
        assert!(
            float_col
                .certified_min_max_as_scalar(&DataType::Float32)
                .is_none()
        );

        // Incomplete row groups or non-exact min/max are rejected.
        let incomplete = make_col(
            TypedStatistics::Int(Int64Type { min: 1, max: 10 }),
            Some(StatsProvenance {
                complete_row_groups: false,
                exact_min_max: true,
                timestamp_unit: None,
            }),
        );
        assert!(
            incomplete
                .certified_min_max_as_scalar(&DataType::Int64)
                .is_none()
        );

        let truncated_str = make_col(
            TypedStatistics::String(Utf8Type {
                min: "aaa".to_owned(),
                max: "zzz".to_owned(),
            }),
            Some(StatsProvenance {
                complete_row_groups: true,
                exact_min_max: false,
                timestamp_unit: None,
            }),
        );
        assert!(
            truncated_str
                .certified_min_max_as_scalar(&DataType::Utf8)
                .is_none()
        );

        // Timestamp requires verified timestamp_unit and lossless conversion.
        let no_ts_unit = make_col(
            TypedStatistics::Int(Int64Type {
                min: 1_000,
                max: 2_000,
            }),
            verified(None),
        );
        assert!(
            no_ts_unit
                .certified_min_max_as_scalar(&DataType::Timestamp(TimeUnit::Millisecond, None))
                .is_none()
        );

        // Lossy Nanosecond -> Millisecond rejected.
        let lossy_ns = make_col(
            TypedStatistics::Int(Int64Type {
                min: 1_700_000_000_000_000_001,
                max: 1_700_000_060_000_000_000,
            }),
            verified(Some(ManifestTimeUnit::Nanosecond)),
        );
        assert!(
            lossy_ns
                .certified_min_max_as_scalar(&DataType::Timestamp(TimeUnit::Millisecond, None))
                .is_none()
        );

        // Overflowing Second -> Nanosecond rejected.
        let overflow_sec = make_col(
            TypedStatistics::Int(Int64Type {
                min: 0,
                max: i64::MAX / 10,
            }),
            verified(Some(ManifestTimeUnit::Second)),
        );
        assert!(
            overflow_sec
                .certified_min_max_as_scalar(&DataType::Timestamp(TimeUnit::Nanosecond, None))
                .is_none()
        );

        // Exact lossless Millisecond -> Microsecond succeeds.
        let ms_col = make_col(
            TypedStatistics::Int(Int64Type {
                min: 1_000,
                max: 2_000,
            }),
            verified(Some(ManifestTimeUnit::Millisecond)),
        );
        assert_eq!(
            ms_col.certified_min_max_as_scalar(&DataType::Timestamp(TimeUnit::Microsecond, None)),
            Some((
                ScalarValue::TimestampMicrosecond(Some(1_000_000), None),
                ScalarValue::TimestampMicrosecond(Some(2_000_000), None),
            ))
        );

        // Inverted boolean/string/int rejected.
        let inv_bool = make_col(
            TypedStatistics::Bool(BoolType {
                min: true,
                max: false,
            }),
            verified(None),
        );
        assert!(
            inv_bool
                .certified_min_max_as_scalar(&DataType::Boolean)
                .is_none()
        );
    }
}
