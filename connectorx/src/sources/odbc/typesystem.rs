use anyhow::Result;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use odbc_api::{DataType, Nullability};

use crate::{sources::odbc_core::decimal_metadata, sources::odbc_core::unknown_odbc_type_error};

pub(crate) const ODBC_UNKNOWN_TYPE_FALLBACK_ENV: &str = "ODBC_TYPE_FALLBACK_TO_VARCHAR";

#[derive(Copy, Clone, Debug)]
/// Result types reported by the ODBC driver. The first field indicates nullability.
pub enum OdbcTypeSystem {
    /// Unsigned 8-bit integer.
    TinyInt(bool),
    /// 16-bit integer.
    SmallInt(bool),
    /// 32-bit integer.
    Int(bool),
    /// 64-bit integer.
    BigInt(bool),
    /// Single-precision floating point.
    Real(bool),
    /// Double-precision floating point.
    Double(bool),
    /// `(nullable, precision, scale)` – precision and scale from the ODBC data-source.
    Numeric(bool, u8, i8),
    /// Same as `Numeric`.
    Decimal(bool, u8, i8),
    /// Boolean.
    Bit(bool),
    /// Fixed-length character data.
    Char(bool),
    /// Variable-length character data.
    Varchar(bool),
    /// Long character data.
    Text(bool),
    /// Fixed-length wide character data.
    WChar(bool),
    /// Variable-length wide character data.
    WVarchar(bool),
    /// Long wide character data.
    WText(bool),
    /// Binary data, including embedded zero bytes.
    Binary(bool),
    /// Calendar date.
    Date(bool),
    /// Time of day with up to six fractional digits.
    Time(bool),
    /// Timestamp without timezone, with up to six fractional digits.
    Timestamp(bool),
}

impl_typesystem! {
    system = OdbcTypeSystem,
    mappings = {
        { TinyInt => u8 }
        { SmallInt => i16 }
        { Int => i32 }
        { BigInt => i64 }
        { Real => f32 }
        { Double => f64 }
        { Numeric | Decimal => i128 }
        { Bit => bool }
        { Char | Varchar | Text | WChar | WVarchar | WText => String }
        { Binary => Vec<u8> }
        { Date => NaiveDate }
        { Time => NaiveTime }
        { Timestamp => NaiveDateTime }
    }
}

impl OdbcTypeSystem {
    /// Choose a binding for driver metadata. Unknown types require an explicit text fallback.
    pub fn from_odbc(
        ty: DataType,
        nullability: Nullability,
        column_name: &str,
        unknown_type_fallback_to_varchar: bool,
    ) -> Result<Self> {
        let nullable = nullability.could_be_nullable();
        use OdbcTypeSystem::*;

        Ok(match ty {
            DataType::TinyInt => TinyInt(nullable),
            DataType::SmallInt => SmallInt(nullable),
            DataType::Integer => Int(nullable),
            DataType::BigInt => BigInt(nullable),
            DataType::Real => Real(nullable),
            DataType::Float { precision } if precision <= 24 => Real(nullable),
            DataType::Float { .. } | DataType::Double => Double(nullable),
            DataType::Numeric { precision, scale } => {
                let (precision, scale) = decimal_metadata(precision, scale)?;
                Numeric(nullable, precision, scale)
            }
            DataType::Decimal { precision, scale } => {
                let (precision, scale) = decimal_metadata(precision, scale)?;
                Decimal(nullable, precision, scale)
            }
            DataType::Bit => Bit(nullable),
            DataType::Char { .. } => Char(nullable),
            DataType::Varchar { .. } => Varchar(nullable),
            DataType::LongVarchar { .. } => Text(nullable),
            DataType::WChar { .. } => WChar(nullable),
            DataType::WVarchar { .. } => WVarchar(nullable),
            DataType::WLongVarchar { .. } => WText(nullable),
            DataType::Binary { .. }
            | DataType::Varbinary { .. }
            | DataType::LongVarbinary { .. } => Binary(nullable),
            DataType::Date => Date(nullable),
            DataType::Time { precision } | DataType::Timestamp { precision }
                if !(0..=6).contains(&precision) =>
            {
                return Err(anyhow::anyhow!(
                    "unsupported temporal precision {precision} for microsecond output"
                ));
            }
            DataType::Time { .. } => Time(nullable),
            DataType::Timestamp { .. } => Timestamp(nullable),
            DataType::Unknown | DataType::Other { .. } if unknown_type_fallback_to_varchar => {
                Varchar(nullable)
            }
            DataType::Unknown | DataType::Other { .. } => {
                return Err(unknown_odbc_type_error(
                    "Odbc",
                    ODBC_UNKNOWN_TYPE_FALLBACK_ENV,
                    column_name,
                    ty,
                    nullability,
                ));
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use odbc_api::sys::SqlDataType;

    #[test]
    fn maps_core_odbc_types_and_nullability() {
        assert!(matches!(
            OdbcTypeSystem::from_odbc(DataType::Integer, Nullability::NoNulls, "id", false)
                .unwrap(),
            OdbcTypeSystem::Int(false)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::Decimal {
                    precision: 18,
                    scale: 4
                },
                Nullability::Nullable,
                "amount",
                false
            )
            .unwrap(),
            OdbcTypeSystem::Decimal(true, 18, 4)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::Numeric {
                    precision: 31,
                    scale: 6
                },
                Nullability::NoNulls,
                "balance",
                false
            )
            .unwrap(),
            OdbcTypeSystem::Numeric(false, 31, 6)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::Float { precision: 24 },
                Nullability::Unknown,
                "approx_value",
                false
            )
            .unwrap(),
            OdbcTypeSystem::Real(true)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::Float { precision: 53 },
                Nullability::NoNulls,
                "double_value",
                false
            )
            .unwrap(),
            OdbcTypeSystem::Double(false)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::LongVarbinary { length: None },
                Nullability::Nullable,
                "payload",
                false
            )
            .unwrap(),
            OdbcTypeSystem::Binary(true)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::Timestamp { precision: 6 },
                Nullability::NoNulls,
                "created_at",
                false
            )
            .unwrap(),
            OdbcTypeSystem::Timestamp(false)
        ));
    }

    #[test]
    fn maps_wide_text_metadata_to_wide_text_variants() {
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::WChar {
                    length: std::num::NonZeroUsize::new(8),
                },
                Nullability::NoNulls,
                "wide_char",
                false
            )
            .unwrap(),
            OdbcTypeSystem::WChar(false)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::WVarchar {
                    length: std::num::NonZeroUsize::new(32),
                },
                Nullability::Nullable,
                "wide_varchar",
                false
            )
            .unwrap(),
            OdbcTypeSystem::WVarchar(true)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::WLongVarchar { length: None },
                Nullability::Nullable,
                "wide_text",
                false
            )
            .unwrap(),
            OdbcTypeSystem::WText(true)
        ));
    }

    #[test]
    fn rejects_unknown_and_vendor_types_by_default() {
        let error = OdbcTypeSystem::from_odbc(
            DataType::Unknown,
            Nullability::Unknown,
            "unknown_col",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("source=Odbc"));
        assert!(error.contains("column_name=unknown_col"));
        assert!(error.contains(ODBC_UNKNOWN_TYPE_FALLBACK_ENV));

        let error = OdbcTypeSystem::from_odbc(
            DataType::Other {
                data_type: SqlDataType(-9999),
                column_size: None,
                decimal_digits: 0,
            },
            Nullability::NoNulls,
            "vendor_col",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("source=Odbc"));
        assert!(error.contains("column_name=vendor_col"));
        assert!(error.contains("odbc_type_code=-9999"));
        assert!(error.contains("column_size=None"));
        assert!(error.contains("decimal_digits=0"));
        assert!(error.contains("nullability=NoNulls"));
        assert!(error.contains(ODBC_UNKNOWN_TYPE_FALLBACK_ENV));
    }

    #[test]
    fn allows_unknown_and_vendor_types_with_permissive_fallback() {
        assert!(matches!(
            OdbcTypeSystem::from_odbc(DataType::Unknown, Nullability::Unknown, "unknown_col", true)
                .unwrap(),
            OdbcTypeSystem::Varchar(true)
        ));
        assert!(matches!(
            OdbcTypeSystem::from_odbc(
                DataType::Other {
                    data_type: SqlDataType(-9999),
                    column_size: None,
                    decimal_digits: 0,
                },
                Nullability::NoNulls,
                "vendor_col",
                true
            )
            .unwrap(),
            OdbcTypeSystem::Varchar(false)
        ));
    }
}
