//! Map ODBC types and convert rowsets or piecewise columns to Arrow.
use super::*;

pub(super) trait OdbcArrowPolicy: OdbcTypePolicy {
    fn arrow_type(self) -> ArrowTypeSystem;
    fn arrow_data_type(self) -> ArrowDataType;
    fn build_arrow_array<E: OdbcCoreError>(
        self,
        column: AnySlice<'_>,
        nrows: usize,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf16: bool,
        replace_invalid_utf8: bool,
    ) -> Result<ArrayRef, E>;
    fn build_arrow_array_from_owned<E: OdbcCoreError>(
        self,
        column: &OdbcColumn,
        nrows: usize,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf8: bool,
    ) -> Result<ArrayRef, E>;
}

// --- helper functions used by the generic array builders ------------------

fn require_nullable<E: OdbcCoreError>(nullable: bool, ty: &'static str) -> Result<(), E> {
    if nullable {
        Ok(())
    } else {
        Err(ConnectorXError::cannot_produce::<Vec<u8>>(Some(format!(
            "Odbc NULL for non-null {ty}"
        )))
        .into())
    }
}

fn validity_from_indicators<E: OdbcCoreError>(
    indicators: &[isize],
    nullable: bool,
    ty: &'static str,
) -> Result<Vec<bool>, E> {
    indicators
        .iter()
        .map(|&indicator| {
            if indicator == NULL_DATA {
                require_nullable::<E>(nullable, ty)?;
                Ok(false)
            } else {
                Ok(true)
            }
        })
        .collect()
}

fn naive_date_to_arrow_i32<E: OdbcCoreError>(value: NaiveDate) -> Result<i32, E> {
    value
        .and_hms_opt(0, 0, 0)
        .map(|dt| (dt.and_utc().timestamp() / SECONDS_IN_DAY) as i32)
        .ok_or_else(|| {
            ConnectorXError::cannot_produce::<NaiveDate>(Some(format!(
                "cannot convert NaiveDate {value:?} to Arrow Date32"
            )))
            .into()
        })
}

fn naive_time_to_micro(value: NaiveTime) -> i64 {
    use chrono::Timelike;
    value.num_seconds_from_midnight() as i64 * 1_000_000 + (value.nanosecond() as i64) / 1000
}

fn append_decimal_value<E: OdbcCoreError>(
    builder: &mut Decimal128Builder,
    bytes: &[u8],
    precision: u8,
    scale: i8,
) -> Result<(), E> {
    let scale = u8::try_from(scale).map_err(|_| anyhow!("negative ODBC decimal scale"))?;
    builder.append_value(parse_decimal_mantissa::<E>(bytes, precision, scale)?);
    Ok(())
}

macro_rules! append_owned_cell_arrow {
    ($E:ty, $column:expr, $row:expr, $builder:expr, $nullable:expr, $ty:literal, $parse:expr) => {
        match $column.cell($row) {
            Some(cell) => $builder.append_value(($parse)(cell)?),
            None => {
                require_nullable::<$E>($nullable, $ty)?;
                $builder.append_null();
            }
        }
    };
}

// --- generic array builder functions --------------------------------------

fn build_int64_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Int64Builder::with_capacity(nrows);
    match column {
        AnySlice::I8(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::I16(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::I32(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::I64(values) => builder.append_slice(&values[..nrows]),
        AnySlice::U8(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::NullableI8(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableI16(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableI32(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableI64(values) => {
            let (vals, indicators) = values.raw_values();
            let validity = validity_from_indicators::<E>(&indicators[..nrows], nullable, "i64")?;
            builder.append_values(&vals[..nrows], &validity);
        }
        AnySlice::NullableU8(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for int64").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float32_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float32Builder::with_capacity(nrows);
    match column {
        AnySlice::F32(values) => builder.append_slice(&values[..nrows]),
        AnySlice::NullableF32(values) => {
            let (vals, indicators) = values.raw_values();
            let validity = validity_from_indicators::<E>(&indicators[..nrows], nullable, "f32")?;
            builder.append_values(&vals[..nrows], &validity);
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for float32").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float64_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float64Builder::with_capacity(nrows);
    match column {
        AnySlice::F32(values) => {
            for &v in &values[..nrows] {
                builder.append_value(f64::from(v));
            }
        }
        AnySlice::F64(values) => builder.append_slice(&values[..nrows]),
        AnySlice::NullableF32(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(f64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "f64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableF64(values) => {
            let (vals, indicators) = values.raw_values();
            let validity = validity_from_indicators::<E>(&indicators[..nrows], nullable, "f64")?;
            builder.append_values(&vals[..nrows], &validity);
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for float64").into()),
    }
    Ok(Arc::new(builder.finish()))
}

struct ColumnInfo<'a> {
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&'a str>,
}

fn build_decimal_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
    precision: u8,
    scale: i8,
    location: ColumnInfo<'_>,
    replace_invalid_utf16: bool,
) -> Result<ArrayRef, E> {
    let ColumnInfo {
        source_name,
        col_index,
        column_name,
    } = location;
    let mut builder = Decimal128Builder::with_capacity(nrows)
        .with_data_type(ArrowDataType::Decimal128(precision, scale));
    match column {
        AnySlice::Text(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => {
                        append_decimal_value::<E>(&mut builder, bytes, precision, scale)?
                    }
                    None => {
                        require_nullable::<E>(nullable, "Decimal")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::WText(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(chars) => {
                        let s = decode_utf16_to_string::<E>(
                            chars,
                            source_name,
                            col_index,
                            column_name,
                            row_index,
                            replace_invalid_utf16,
                        )?;
                        append_decimal_value::<E>(&mut builder, s.as_bytes(), precision, scale)?;
                    }
                    None => {
                        require_nullable::<E>(nullable, "Decimal")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for decimal").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_bool_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = BooleanBuilder::with_capacity(nrows);
    match column {
        AnySlice::Bit(values) => {
            for &v in &values[..nrows] {
                builder.append_value(bit_to_bool(v));
            }
        }
        AnySlice::NullableBit(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(bit_to_bool(v)),
                    None => {
                        require_nullable::<E>(nullable, "bool")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for bool").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_string_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
    location: ColumnInfo<'_>,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
) -> Result<ArrayRef, E> {
    let ColumnInfo {
        source_name,
        col_index,
        column_name,
    } = location;
    let mut builder = LargeStringBuilder::with_capacity(nrows, nrows * 8);
    match column {
        AnySlice::Text(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => builder.append_value(decode_utf8_to_string::<E>(
                        bytes,
                        source_name,
                        col_index,
                        column_name,
                        row_index,
                        replace_invalid_utf8,
                    )?),
                    None => {
                        require_nullable::<E>(nullable, "String")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::WText(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(chars) => builder.append_value(decode_utf16_to_string::<E>(
                        chars,
                        source_name,
                        col_index,
                        column_name,
                        row_index,
                        replace_invalid_utf16,
                    )?),
                    None => {
                        require_nullable::<E>(nullable, "String")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for string").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_binary_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeBinaryBuilder::with_capacity(nrows, nrows * 8);
    match column {
        AnySlice::Binary(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => builder.append_value(bytes),
                    None => {
                        require_nullable::<E>(nullable, "Vec<u8>")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for binary").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_date32_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Date32Builder::with_capacity(nrows);
    match column {
        AnySlice::Date(values) => {
            for &v in &values[..nrows] {
                builder.append_value(naive_date_to_arrow_i32::<E>(odbc_date_to_naive::<E>(v)?)?);
            }
        }
        AnySlice::NullableDate(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder
                        .append_value(naive_date_to_arrow_i32::<E>(odbc_date_to_naive::<E>(v)?)?),
                    None => {
                        require_nullable::<E>(nullable, "NaiveDate")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for date32").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_time64_micro_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Time64MicrosecondBuilder::with_capacity(nrows);
    match column {
        AnySlice::Time(values) => {
            for &v in &values[..nrows] {
                builder.append_value(naive_time_to_micro(odbc_time_to_naive::<E>(v)?));
            }
        }
        AnySlice::NullableTime(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => {
                        builder.append_value(naive_time_to_micro(odbc_time_to_naive::<E>(v)?))
                    }
                    None => {
                        require_nullable::<E>(nullable, "NaiveTime")?;
                        builder.append_null();
                    }
                }
            }
        }
        // SQL_TIME_STRUCT carries whole seconds only. The text binding
        // preserves fractional seconds for conversion to Arrow microseconds.
        AnySlice::Text(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => {
                        builder.append_value(naive_time_to_micro(parse_time::<E>(bytes)?))
                    }
                    None => {
                        require_nullable::<E>(nullable, "NaiveTime")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("expected an ODBC time binding").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_timestamp_micro_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = TimestampMicrosecondBuilder::with_capacity(nrows);
    match column {
        AnySlice::Timestamp(values) => {
            for &v in &values[..nrows] {
                builder.append_value(
                    odbc_timestamp_to_naive::<E>(v)?
                        .and_utc()
                        .timestamp_micros(),
                );
            }
        }
        AnySlice::NullableTimestamp(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(
                        odbc_timestamp_to_naive::<E>(v)?
                            .and_utc()
                            .timestamp_micros(),
                    ),
                    None => {
                        require_nullable::<E>(nullable, "NaiveDateTime")?;
                        builder.append_null();
                    }
                }
            }
        }
        _ => return Err(anyhow!("unexpected ODBC buffer for timestamp micro").into()),
    }
    Ok(Arc::new(builder.finish()))
}

fn build_int64_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Int64Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "i64",
            cell_i64::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float32_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float32Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "f32",
            cell_f32::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float64_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float64Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "f64",
            cell_f64::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

pub(in crate::sources::odbc_core) fn build_decimal_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
    precision: u8,
    scale: i8,
) -> Result<ArrayRef, E> {
    let mut builder = Decimal128Builder::with_capacity(nrows)
        .with_data_type(ArrowDataType::Decimal128(precision, scale));
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(OdbcValue::Bytes(bytes)) => {
                append_decimal_value::<E>(&mut builder, bytes.as_ref(), precision, scale)?
            }
            Some(_) => return Err(anyhow!("expected exact decimal text").into()),
            None => {
                require_nullable::<E>(nullable, "Decimal")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_bool_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = BooleanBuilder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "bool",
            cell_bool::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

fn build_string_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    replace_invalid_utf8: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeStringBuilder::with_capacity(nrows, nrows * 8);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(OdbcValue::Bytes(bytes)) => builder.append_value(decode_utf8_to_string::<E>(
                bytes.as_ref(),
                source_name,
                col_index,
                column_name,
                row_index,
                replace_invalid_utf8,
            )?),
            Some(_) => return Err(anyhow!("expected an ODBC text binding").into()),
            None => {
                require_nullable::<E>(nullable, "String")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_binary_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeBinaryBuilder::with_capacity(nrows, nrows * 8);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => builder.append_value(cell.try_bytes().ok_or_else(|| {
                ConnectorXError::cannot_produce::<Vec<u8>>(Some(
                    "ODBC typed value for byte-only Vec<u8>".to_string(),
                ))
            })?),
            None => {
                require_nullable::<E>(nullable, "Vec<u8>")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_date32_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Date32Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => {
                builder.append_value(naive_date_to_arrow_i32::<E>(cell_date::<E>(cell)?)?)
            }
            None => {
                require_nullable::<E>(nullable, "NaiveDate")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_time64_micro_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Time64MicrosecondBuilder::with_capacity(nrows);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => builder.append_value(naive_time_to_micro(cell_time::<E>(cell)?)),
            None => {
                require_nullable::<E>(nullable, "NaiveTime")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_timestamp_micro_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = TimestampMicrosecondBuilder::with_capacity(nrows);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => {
                builder.append_value(cell_timestamp::<E>(cell)?.and_utc().timestamp_micros())
            }
            None => {
                require_nullable::<E>(nullable, "NaiveDateTime")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

impl OdbcArrowPolicy for OdbcTypeSystem {
    fn arrow_type(self) -> ArrowTypeSystem {
        let nullable = OdbcTypePolicy::nullable(self);
        match self {
            Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                ArrowTypeSystem::Int64(nullable)
            }
            Self::Real(..) => ArrowTypeSystem::Float32(nullable),
            Self::Double(..) => ArrowTypeSystem::Float64(nullable),
            Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                ArrowTypeSystem::Decimal128(nullable, precision, scale)
            }
            Self::Bit(..) => ArrowTypeSystem::Boolean(nullable),
            Self::Char(..)
            | Self::Varchar(..)
            | Self::Text(..)
            | Self::WChar(..)
            | Self::WVarchar(..)
            | Self::WText(..) => ArrowTypeSystem::LargeUtf8(nullable),
            Self::Binary(..) => ArrowTypeSystem::LargeBinary(nullable),
            Self::Date(..) => ArrowTypeSystem::Date32(nullable),
            Self::Time(..) => ArrowTypeSystem::Time64Micro(nullable),
            Self::Timestamp(..) => ArrowTypeSystem::Date64Micro(nullable),
        }
    }

    fn arrow_data_type(self) -> ArrowDataType {
        use arrow::datatypes::TimeUnit;
        match self {
            Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                ArrowDataType::Int64
            }
            Self::Real(..) => ArrowDataType::Float32,
            Self::Double(..) => ArrowDataType::Float64,
            Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                ArrowDataType::Decimal128(precision, scale)
            }
            Self::Bit(..) => ArrowDataType::Boolean,
            Self::Char(..)
            | Self::Varchar(..)
            | Self::Text(..)
            | Self::WChar(..)
            | Self::WVarchar(..)
            | Self::WText(..) => ArrowDataType::LargeUtf8,
            Self::Binary(..) => ArrowDataType::LargeBinary,
            Self::Date(..) => ArrowDataType::Date32,
            Self::Time(..) => ArrowDataType::Time64(TimeUnit::Microsecond),
            Self::Timestamp(..) => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        }
    }

    fn build_arrow_array<E: OdbcCoreError>(
        self,
        column: ::odbc_api::buffers::AnySlice<'_>,
        nrows: usize,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf16: bool,
        replace_invalid_utf8: bool,
    ) -> Result<ArrayRef, E> {
        let nullable = OdbcTypePolicy::nullable(self);
        let source_name = <Self as OdbcTypePolicy>::source_name();
        match self {
            Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                build_int64_array(column, nrows, nullable)
            }
            Self::Real(..) => build_float32_array(column, nrows, nullable),
            Self::Double(..) => build_float64_array(column, nrows, nullable),
            Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                build_decimal_array(
                    column,
                    nrows,
                    nullable,
                    precision,
                    scale,
                    ColumnInfo {
                        source_name,
                        col_index,
                        column_name,
                    },
                    replace_invalid_utf16,
                )
            }
            Self::Bit(..) => build_bool_array(column, nrows, nullable),
            Self::Char(..)
            | Self::Varchar(..)
            | Self::Text(..)
            | Self::WChar(..)
            | Self::WVarchar(..)
            | Self::WText(..) => build_string_array(
                column,
                nrows,
                nullable,
                ColumnInfo {
                    source_name,
                    col_index,
                    column_name,
                },
                replace_invalid_utf16,
                replace_invalid_utf8,
            ),
            Self::Binary(..) => build_binary_array(column, nrows, nullable),
            Self::Date(..) => build_date32_array(column, nrows, nullable),
            Self::Time(..) => build_time64_micro_array(column, nrows, nullable),
            Self::Timestamp(..) => build_timestamp_micro_array(column, nrows, nullable),
        }
    }

    fn build_arrow_array_from_owned<E: OdbcCoreError>(
        self,
        column: &OdbcColumn,
        nrows: usize,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf8: bool,
    ) -> Result<ArrayRef, E> {
        let nullable = OdbcTypePolicy::nullable(self);
        let source_name = <Self as OdbcTypePolicy>::source_name();
        match self {
            Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                build_int64_array_from_owned(column, nrows, nullable)
            }
            Self::Real(..) => build_float32_array_from_owned(column, nrows, nullable),
            Self::Double(..) => build_float64_array_from_owned(column, nrows, nullable),
            Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                build_decimal_array_from_owned(column, nrows, nullable, precision, scale)
            }
            Self::Bit(..) => build_bool_array_from_owned(column, nrows, nullable),
            Self::Char(..)
            | Self::Varchar(..)
            | Self::Text(..)
            | Self::WChar(..)
            | Self::WVarchar(..)
            | Self::WText(..) => build_string_array_from_owned(
                column,
                nrows,
                nullable,
                source_name,
                col_index,
                column_name,
                replace_invalid_utf8,
            ),
            Self::Binary(..) => build_binary_array_from_owned(column, nrows, nullable),
            Self::Date(..) => build_date32_array_from_owned(column, nrows, nullable),
            Self::Time(..) => build_time64_micro_array_from_owned(column, nrows, nullable),
            Self::Timestamp(..) => build_timestamp_micro_array_from_owned(column, nrows, nullable),
        }
    }
}

pub(super) fn odbc_arrow_schema<TS>(
    names: &[String],
    schema: &[TS],
) -> (Vec<ArrowTypeSystem>, Arc<Schema>)
where
    TS: OdbcTypePolicy + OdbcArrowPolicy,
{
    let arrow_types = schema.iter().map(|&ty| ty.arrow_type()).collect();
    let fields = names
        .iter()
        .zip(schema)
        .map(|(name, &ty)| Field::new(name, ty.arrow_data_type(), ty.nullable()))
        .collect::<Vec<_>>();
    (arrow_types, Arc::new(Schema::new(fields)))
}

pub(super) fn build_record_batch<TS, E>(
    batch: &ColumnarAnyBuffer,
    names: &[String],
    schema: &[TS],
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
) -> Result<RecordBatch, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
{
    let mut columns = Vec::with_capacity(batch.num_cols());
    for col_index in 0..batch.num_cols() {
        let column = batch.column(col_index);
        ensure_column_not_truncated::<E>(
            &column,
            TS::source_name(),
            TS::max_str_len_env(),
            col_index,
            names.get(col_index).map(String::as_str),
            schema.get(col_index).copied(),
        )?;
        columns.push(schema[col_index].build_arrow_array::<E>(
            column,
            batch.num_rows(),
            col_index,
            names.get(col_index).map(String::as_str),
            replace_invalid_utf16,
            replace_invalid_utf8,
        )?);
    }
    Ok(RecordBatch::try_new(arrow_schema, columns).map_err(anyhow::Error::from)?)
}
