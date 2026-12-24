//! Exact conversion of ODBC cells and partition boundaries.
use super::*;

pub(crate) fn bit_to_bool(value: Bit) -> bool {
    value.0 != 0
}

pub(crate) fn parse_bool<E>(bytes: &[u8]) -> Result<bool, E>
where
    E: OdbcCoreError,
{
    match trim_ascii(bytes) {
        b"1" => Ok(true),
        b"0" => Ok(false),
        value if eq_ascii_ignore_case(value, b"true") => Ok(true),
        value if eq_ascii_ignore_case(value, b"false") => Ok(false),
        _ => Err(E::parse_value(bytes_to_string(bytes), "bool")),
    }
}

pub(crate) fn cell_u8<E>(cell: OdbcValue<'_>) -> Result<u8, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::U8(value) => Ok(*value),
        OdbcValue::I8(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::I16(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::I32(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::I64(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::Bytes(bytes) => parse_u8(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "u8")),
    }
}

pub(crate) fn cell_i16<E>(cell: OdbcValue<'_>) -> Result<i16, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::I8(value) => Ok(i16::from(*value)),
        OdbcValue::U8(value) => Ok(i16::from(*value)),
        OdbcValue::I16(value) => Ok(*value),
        OdbcValue::I32(value) => i16::try_from(*value).map_err(|_| cell_parse_error(&cell, "i16")),
        OdbcValue::I64(value) => i16::try_from(*value).map_err(|_| cell_parse_error(&cell, "i16")),
        OdbcValue::Bytes(bytes) => parse_i16(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "i16")),
    }
}

pub(crate) fn cell_i32<E>(cell: OdbcValue<'_>) -> Result<i32, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::I8(value) => Ok(i32::from(*value)),
        OdbcValue::U8(value) => Ok(i32::from(*value)),
        OdbcValue::I16(value) => Ok(i32::from(*value)),
        OdbcValue::I32(value) => Ok(*value),
        OdbcValue::I64(value) => i32::try_from(*value).map_err(|_| cell_parse_error(&cell, "i32")),
        OdbcValue::Bytes(bytes) => parse_i32(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "i32")),
    }
}

pub(crate) fn cell_i64<E>(cell: OdbcValue<'_>) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::I8(value) => Ok(i64::from(*value)),
        OdbcValue::U8(value) => Ok(i64::from(*value)),
        OdbcValue::I16(value) => Ok(i64::from(*value)),
        OdbcValue::I32(value) => Ok(i64::from(*value)),
        OdbcValue::I64(value) => Ok(*value),
        OdbcValue::Bytes(bytes) => parse_i64(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "i64")),
    }
}

pub(crate) fn cell_f32<E>(cell: OdbcValue<'_>) -> Result<f32, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::F32(value) => Ok(*value),
        OdbcValue::Bytes(bytes) => parse_f32(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "f32")),
    }
}

pub(crate) fn cell_f64<E>(cell: OdbcValue<'_>) -> Result<f64, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::F32(value) => Ok(f64::from(*value)),
        OdbcValue::F64(value) => Ok(*value),
        OdbcValue::Bytes(bytes) => parse_f64(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "f64")),
    }
}

pub(crate) fn cell_bool<E>(cell: OdbcValue<'_>) -> Result<bool, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Bool(value) => Ok(*value),
        OdbcValue::U8(value) => Ok(*value != 0),
        OdbcValue::I8(value) => Ok(*value != 0),
        OdbcValue::I16(value) => Ok(*value != 0),
        OdbcValue::I32(value) => Ok(*value != 0),
        OdbcValue::I64(value) => Ok(*value != 0),
        OdbcValue::Bytes(bytes) => parse_bool(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "bool")),
    }
}

pub(crate) fn cell_date<E>(cell: OdbcValue<'_>) -> Result<NaiveDate, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Date(value) => odbc_date_to_naive(*value),
        OdbcValue::Bytes(bytes) => parse_date(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "NaiveDate")),
    }
}

pub(crate) fn cell_time<E>(cell: OdbcValue<'_>) -> Result<NaiveTime, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Time(value) => odbc_time_to_naive(*value),
        OdbcValue::Bytes(bytes) => parse_time(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "NaiveTime")),
    }
}

pub(crate) fn cell_timestamp<E>(cell: OdbcValue<'_>) -> Result<NaiveDateTime, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Timestamp(value) => odbc_timestamp_to_naive(*value),
        OdbcValue::Bytes(bytes) => parse_timestamp(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "NaiveDateTime")),
    }
}

fn cell_parse_error<E>(cell: &OdbcValue<'_>, ty: &'static str) -> E
where
    E: OdbcCoreError,
{
    E::parse_value(cell.to_utf8_string(), ty)
}

pub(crate) fn odbc_date_to_naive<E>(value: Date) -> Result<NaiveDate, E>
where
    E: OdbcCoreError,
{
    NaiveDate::from_ymd_opt(value.year.into(), value.month.into(), value.day.into()).ok_or_else(
        || {
            E::parse_value(
                format!("{:04}-{:02}-{:02}", value.year, value.month, value.day),
                "NaiveDate",
            )
        },
    )
}

pub(crate) fn odbc_time_to_naive<E>(value: Time) -> Result<NaiveTime, E>
where
    E: OdbcCoreError,
{
    NaiveTime::from_hms_opt(value.hour.into(), value.minute.into(), value.second.into()).ok_or_else(
        || {
            E::parse_value(
                format!("{:02}:{:02}:{:02}", value.hour, value.minute, value.second),
                "NaiveTime",
            )
        },
    )
}

pub(crate) fn odbc_timestamp_to_naive<E>(value: Timestamp) -> Result<NaiveDateTime, E>
where
    E: OdbcCoreError,
{
    let date = odbc_date_to_naive::<E>(Date {
        year: value.year,
        month: value.month,
        day: value.day,
    })?;
    if !value.fraction.is_multiple_of(1000) {
        return Err(anyhow!("ODBC timestamp exceeds microsecond precision").into());
    }
    date.and_hms_nano_opt(
        value.hour.into(),
        value.minute.into(),
        value.second.into(),
        value.fraction,
    )
    .ok_or_else(|| {
        E::parse_value(
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:09}",
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.fraction
            ),
            "NaiveDateTime",
        )
    })
}

pub(crate) fn parse_u8<E>(bytes: &[u8]) -> Result<u8, E>
where
    E: OdbcCoreError,
{
    let value = parse_i64_with_ty::<E>(bytes, "u8")?;
    u8::try_from(value).map_err(|_| E::parse_value(bytes_to_string(bytes), "u8"))
}

pub(crate) fn parse_i16<E>(bytes: &[u8]) -> Result<i16, E>
where
    E: OdbcCoreError,
{
    let value = parse_i64_with_ty::<E>(bytes, "i16")?;
    i16::try_from(value).map_err(|_| E::parse_value(bytes_to_string(bytes), "i16"))
}

pub(crate) fn parse_i32<E>(bytes: &[u8]) -> Result<i32, E>
where
    E: OdbcCoreError,
{
    let value = parse_i64_with_ty::<E>(bytes, "i32")?;
    i32::try_from(value).map_err(|_| E::parse_value(bytes_to_string(bytes), "i32"))
}

pub(crate) fn parse_i64<E>(bytes: &[u8]) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    parse_i64_with_ty::<E>(bytes, "i64")
}

pub(crate) fn parse_f32<E>(bytes: &[u8]) -> Result<f32, E>
where
    E: OdbcCoreError,
{
    Ok(bytes_to_str::<E>(trim_ascii(bytes), "f32")?.parse::<f32>()?)
}

pub(crate) fn parse_f64<E>(bytes: &[u8]) -> Result<f64, E>
where
    E: OdbcCoreError,
{
    Ok(bytes_to_str::<E>(trim_ascii(bytes), "f64")?.parse::<f64>()?)
}

pub(crate) fn decimal_metadata(precision: usize, scale: i16) -> anyhow::Result<(u8, i8)> {
    if !(1..=38).contains(&precision) || scale < 0 || scale as usize > precision {
        return Err(anyhow!(
            "unsupported ODBC Decimal128 precision {precision} and scale {scale}"
        ));
    }
    Ok((precision as u8, scale as i8))
}

/// Parses plain decimal text (`[+-]digits[.digits]`) into the `i128` mantissa of
/// an Arrow `Decimal128(precision, scale)` value without going through
/// `rust_decimal`, which is limited to 28 significant digits.
///
/// Values are never rounded: extra fraction digits beyond `scale` must be zeros,
/// and the integer part must fit in `precision - scale` digits.
pub(crate) fn parse_decimal_mantissa<E>(bytes: &[u8], precision: u8, scale: u8) -> Result<i128, E>
where
    E: OdbcCoreError,
{
    let invalid = |reason: &str| E::parse_value(reason.to_owned(), "Decimal128");
    if precision == 0 || precision > 38 || scale > precision {
        return Err(invalid("unsupported Decimal128 precision/scale"));
    }

    let text = trim_ascii(bytes);
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, text),
    };
    let (int_part, frac_part) = match digits.iter().position(|b| *b == b'.') {
        Some(dot) => (&digits[..dot], &digits[dot + 1..]),
        None => (digits, &digits[..0]),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.iter().all(u8::is_ascii_digit)
        || !frac_part.iter().all(u8::is_ascii_digit)
    {
        return Err(invalid("not a plain decimal number"));
    }

    let scale = usize::from(scale);
    let (kept_frac, extra_frac) = frac_part.split_at(frac_part.len().min(scale));
    if extra_frac.iter().any(|b| *b != b'0') {
        return Err(invalid("more fraction digits than the column scale"));
    }
    let int_digits = match int_part.iter().position(|b| *b != b'0') {
        Some(first) => &int_part[first..],
        None => &int_part[..0],
    };
    if int_digits.len() > usize::from(precision) - scale {
        return Err(invalid(
            "more integer digits than the column precision allows",
        ));
    }

    // At most 38 digits in total, so this cannot overflow i128.
    let mut mantissa: i128 = 0;
    for digit in int_digits
        .iter()
        .chain(kept_frac)
        .chain(std::iter::repeat_n(&b'0', scale - kept_frac.len()))
    {
        mantissa = mantissa * 10 + i128::from(digit - b'0');
    }
    Ok(if negative { -mantissa } else { mantissa })
}

pub(crate) fn parse_date<E>(bytes: &[u8]) -> Result<NaiveDate, E>
where
    E: OdbcCoreError,
{
    Ok(NaiveDate::parse_from_str(
        bytes_to_str::<E>(trim_ascii(bytes), "NaiveDate")?,
        "%Y-%m-%d",
    )?)
}

fn check_microseconds<E: OdbcCoreError>(s: &str) -> Result<(), E> {
    if let Some((_, fraction)) = s.split_once('.') {
        if fraction.as_bytes().iter().skip(6).any(|&c| c != b'0') {
            return Err(anyhow!("ODBC time exceeds microsecond precision").into());
        }
    }
    Ok(())
}

pub(crate) fn parse_time<E>(bytes: &[u8]) -> Result<NaiveTime, E>
where
    E: OdbcCoreError,
{
    let s = bytes_to_str::<E>(trim_ascii(bytes), "NaiveTime")?;
    check_microseconds::<E>(s)?;
    NaiveTime::parse_from_str(s, "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(s, "%H:%M:%S"))
        .map_err(E::from)
}

pub(crate) fn parse_timestamp<E>(bytes: &[u8]) -> Result<NaiveDateTime, E>
where
    E: OdbcCoreError,
{
    let s = bytes_to_str::<E>(trim_ascii(bytes), "NaiveDateTime")?;
    check_microseconds::<E>(s)?;
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S"))
        .map_err(E::from)
}

pub(super) fn parse_partition_bound<E>(
    value: Option<&[u8]>,
    source_name: &'static str,
    column_name: &str,
    bound_name: &'static str,
) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    match value {
        Some(value) => parse_partition_value::<E>(value, source_name, column_name, bound_name),
        None => Err(E::invalid_partition_bound(
            source_name,
            column_name,
            bound_name,
            "NULL".to_string(),
            "partition range query returned NULL",
        )),
    }
}

pub(super) fn parse_partition_value<E>(
    value: &[u8],
    source_name: &'static str,
    column_name: &str,
    bound_name: &'static str,
) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    let trimmed = trim_ascii(value);
    if trimmed.is_empty() {
        return Err(E::invalid_partition_bound(
            source_name,
            column_name,
            bound_name,
            bytes_to_string(trimmed),
            "partition range query returned an empty value",
        ));
    }

    if let Ok(value) = parse_i64_with_ty::<E>(trimmed, "partition range") {
        return Ok(value);
    }

    let value = bytes_to_string(trimmed);
    let has_decimal_marker = trimmed
        .iter()
        .copied()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'));
    let uses_numeric_notation = trimmed
        .iter()
        .copied()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'+' | b'-' | b'.' | b'e' | b'E'));
    let reason = if has_decimal_marker && uses_numeric_notation {
        "partition range must be an i64 integer; decimal or fractional bounds are not supported"
    } else {
        "partition range value is not a valid i64 integer"
    };
    Err(E::invalid_partition_bound(
        source_name,
        column_name,
        bound_name,
        value,
        reason,
    ))
}

pub(crate) fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|idx| idx + 1)
        .unwrap_or(start);
    &bytes[start..end]
}

pub(crate) fn bytes_to_string(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

pub(crate) fn bytes_to_str<'a, E>(bytes: &'a [u8], ty: &'static str) -> Result<&'a str, E>
where
    E: OdbcCoreError,
{
    std::str::from_utf8(bytes).map_err(|_| E::parse_value(bytes_to_string(bytes), ty))
}

pub(crate) fn eq_ascii_ignore_case(left: &[u8], right: &[u8]) -> bool {
    left.eq_ignore_ascii_case(right)
}

pub(crate) fn parse_i64_with_ty<E>(bytes: &[u8], ty: &'static str) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    let bytes = trim_ascii(bytes);
    if bytes.is_empty() {
        return Err(E::parse_value(String::new(), ty));
    }

    let (negative, digits) = match bytes[0] {
        b'-' => (true, &bytes[1..]),
        b'+' => (false, &bytes[1..]),
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return Err(E::parse_value(bytes_to_string(bytes), ty));
    }

    let mut value = 0i64;
    for &byte in digits {
        if !byte.is_ascii_digit() {
            return Err(E::parse_value(bytes_to_string(bytes), ty));
        }
        let digit = i64::from(byte - b'0');
        value = if negative {
            value
                .checked_mul(10)
                .and_then(|value| value.checked_sub(digit))
        } else {
            value
                .checked_mul(10)
                .and_then(|value| value.checked_add(digit))
        }
        .ok_or_else(|| E::parse_value(bytes_to_string(bytes), ty))?;
    }

    Ok(value)
}
