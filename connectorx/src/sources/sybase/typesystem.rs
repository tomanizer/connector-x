use anyhow::Result;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use odbc_api::{DataType, Nullability};
use rust_decimal::Decimal;

use crate::{sources::odbc_core::decimal_metadata, sources::odbc_core::unknown_odbc_type_error};

pub(crate) const SYBASE_UNKNOWN_TYPE_FALLBACK_ENV: &str = "SYBASE_TYPE_FALLBACK_TO_VARCHAR";

#[derive(Copy, Clone, Debug)]
pub enum SybaseTypeSystem {
    TinyInt(bool),
    SmallInt(bool),
    Int(bool),
    BigInt(bool),
    Real(bool),
    Double(bool),
    /// `(nullable, precision, scale)` – precision and scale from the ODBC data-source.
    Numeric(bool, u8, i8),
    /// Same as `Numeric`.
    Decimal(bool, u8, i8),
    Bit(bool),
    Char(bool),
    Varchar(bool),
    Text(bool),
    WChar(bool),
    WVarchar(bool),
    WText(bool),
    Binary(bool),
    Date(bool),
    Time(bool),
    Timestamp(bool),
}

impl_typesystem! {
    system = SybaseTypeSystem,
    mappings = {
        { TinyInt => u8 }
        { SmallInt => i16 }
        { Int => i32 }
        { BigInt => i64 }
        { Real => f32 }
        { Double => f64 }
        { Numeric | Decimal => Decimal }
        { Bit => bool }
        { Char | Varchar | Text | WChar | WVarchar | WText => String }
        { Binary => Vec<u8> }
        { Date => NaiveDate }
        { Time => NaiveTime }
        { Timestamp => NaiveDateTime }
    }
}

impl SybaseTypeSystem {
    pub fn from_odbc(
        ty: DataType,
        nullability: Nullability,
        column_name: &str,
        unknown_type_fallback_to_varchar: bool,
    ) -> Result<Self> {
        let nullable = nullability.could_be_nullable();
        use SybaseTypeSystem::*;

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
            // FreeTDS reports ASE time and bigtime as the SQL Server TIME2 extension.
            DataType::Other { data_type, .. } if data_type.0 == -154 => Time(nullable),
            DataType::Unknown | DataType::Other { .. } if unknown_type_fallback_to_varchar => {
                Varchar(nullable)
            }
            DataType::Unknown | DataType::Other { .. } => {
                return Err(unknown_odbc_type_error(
                    "Sybase",
                    SYBASE_UNKNOWN_TYPE_FALLBACK_ENV,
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
    fn maps_sybase_odbc_types_and_nullability() {
        assert!(matches!(
            SybaseTypeSystem::from_odbc(DataType::SmallInt, Nullability::NoNulls, "id", false)
                .unwrap(),
            SybaseTypeSystem::SmallInt(false)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Decimal {
                    precision: 18,
                    scale: 4
                },
                Nullability::Nullable,
                "amount",
                false
            )
            .unwrap(),
            SybaseTypeSystem::Decimal(true, 18, 4)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Numeric {
                    precision: 18,
                    scale: 4
                },
                Nullability::NoNulls,
                "balance",
                false
            )
            .unwrap(),
            SybaseTypeSystem::Numeric(false, 18, 4)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(DataType::Real, Nullability::Unknown, "ratio", false)
                .unwrap(),
            SybaseTypeSystem::Real(true)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Binary { length: None },
                Nullability::NoNulls,
                "payload",
                false
            )
            .unwrap(),
            SybaseTypeSystem::Binary(false)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Timestamp { precision: 3 },
                Nullability::Nullable,
                "created_at",
                false
            )
            .unwrap(),
            SybaseTypeSystem::Timestamp(true)
        ));
    }

    #[test]
    fn maps_sybase_unicode_text_types_to_wide_text_variants() {
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::WChar {
                    length: std::num::NonZeroUsize::new(8),
                },
                Nullability::NoNulls,
                "unichar_col",
                false
            )
            .unwrap(),
            SybaseTypeSystem::WChar(false)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::WChar {
                    length: std::num::NonZeroUsize::new(8),
                },
                Nullability::Nullable,
                "nchar_col",
                false
            )
            .unwrap(),
            SybaseTypeSystem::WChar(true)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::WVarchar {
                    length: std::num::NonZeroUsize::new(32),
                },
                Nullability::Nullable,
                "univarchar_col",
                false
            )
            .unwrap(),
            SybaseTypeSystem::WVarchar(true)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::WVarchar {
                    length: std::num::NonZeroUsize::new(32),
                },
                Nullability::NoNulls,
                "nvarchar_col",
                false
            )
            .unwrap(),
            SybaseTypeSystem::WVarchar(false)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::WLongVarchar { length: None },
                Nullability::Nullable,
                "unitext_col",
                false
            )
            .unwrap(),
            SybaseTypeSystem::WText(true)
        ));
    }

    #[test]
    fn maps_freetds_time2_extension_and_text_fallbacks() {
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Other {
                    data_type: SqlDataType(-154),
                    column_size: None,
                    decimal_digits: 0,
                },
                Nullability::NoNulls,
                "time_col",
                false
            )
            .unwrap(),
            SybaseTypeSystem::Time(false)
        ));
    }

    #[test]
    fn maps_sybase_timestamp_rowversion_binary_metadata_to_binary() {
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Binary {
                    length: std::num::NonZeroUsize::new(8),
                },
                Nullability::NoNulls,
                "row_version",
                false,
            )
            .unwrap(),
            SybaseTypeSystem::Binary(false)
        ));

        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Varbinary {
                    length: std::num::NonZeroUsize::new(8),
                },
                Nullability::NoNulls,
                "row_version",
                false,
            )
            .unwrap(),
            SybaseTypeSystem::Binary(false)
        ));

        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::LongVarbinary { length: None },
                Nullability::Nullable,
                "image_payload",
                false,
            )
            .unwrap(),
            SybaseTypeSystem::Binary(true)
        ));
    }

    #[test]
    fn rejects_unknown_and_vendor_types_by_default() {
        let error = SybaseTypeSystem::from_odbc(
            DataType::Other {
                data_type: SqlDataType(-9999),
                column_size: None,
                decimal_digits: 0,
            },
            Nullability::Nullable,
            "vendor_col",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("source=Sybase"));
        assert!(error.contains("column_name=vendor_col"));
        assert!(error.contains("odbc_type_code=-9999"));
        assert!(error.contains(SYBASE_UNKNOWN_TYPE_FALLBACK_ENV));
    }

    #[test]
    fn allows_unknown_and_vendor_types_with_permissive_fallback() {
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Unknown,
                Nullability::Unknown,
                "unknown_col",
                true
            )
            .unwrap(),
            SybaseTypeSystem::Varchar(true)
        ));
        assert!(matches!(
            SybaseTypeSystem::from_odbc(
                DataType::Other {
                    data_type: SqlDataType(-9999),
                    column_size: None,
                    decimal_digits: 0,
                },
                Nullability::Nullable,
                "vendor_col",
                true
            )
            .unwrap(),
            SybaseTypeSystem::Varchar(true)
        ));
    }
}
