//! Bounded SQLGetData reads for long values and unknown driver widths.
use super::*;

pub(in crate::sources::odbc_core) fn uses_piecewise_lobs<TS>(
    lob_strategy: OdbcLobStrategy,
    schema: &[TS],
    data_types: &[DataType],
    max_str_len: usize,
) -> bool
where
    TS: OdbcTypePolicy,
{
    lob_strategy == OdbcLobStrategy::Piecewise
        && schema
            .iter()
            .zip(data_types)
            .any(|(&ty, &data_type)| is_piecewise_lob_candidate(ty, data_type, max_str_len))
}

fn is_piecewise_lob_candidate<TS>(ty: TS, data_type: DataType, max_str_len: usize) -> bool
where
    TS: OdbcTypePolicy,
{
    // Select SQLGetData by the reported type before considering the binding.
    if matches!(data_type, DataType::LongVarbinary { .. }) {
        return true;
    }
    match ty.buffer_desc(max_str_len) {
        BufferDesc::Text { .. }
            if matches!(
                data_type,
                DataType::Varbinary { .. } | DataType::Binary { .. }
            ) =>
        {
            optional_len_exceeds(data_type.column_size(), 2, max_str_len)
        }
        BufferDesc::Text { .. } => text_lob_exceeds_bound(data_type, max_str_len),
        BufferDesc::WText { .. } => wide_text_lob_exceeds_bound(data_type, max_str_len),
        BufferDesc::Binary { .. } => binary_lob_exceeds_bound(data_type, max_str_len),
        _ => false,
    }
}

fn text_lob_exceeds_bound(data_type: DataType, max_str_len: usize) -> bool {
    match data_type {
        DataType::LongVarchar { length } | DataType::WLongVarchar { length } => {
            optional_len_exceeds(length, 4, max_str_len)
        }
        DataType::Varchar { length } | DataType::WVarchar { length } => length.is_none(),
        DataType::Other { column_size, .. } => optional_len_exceeds(column_size, 4, max_str_len),
        _ => false,
    }
}

fn wide_text_lob_exceeds_bound(data_type: DataType, max_str_len: usize) -> bool {
    match data_type {
        DataType::LongVarchar { length } | DataType::WLongVarchar { length } => {
            optional_len_exceeds(length, 2, max_str_len)
        }
        DataType::Varchar { length } | DataType::WVarchar { length } => length.is_none(),
        DataType::Other { column_size, .. } => optional_len_exceeds(column_size, 2, max_str_len),
        _ => false,
    }
}

fn binary_lob_exceeds_bound(data_type: DataType, max_str_len: usize) -> bool {
    match data_type {
        DataType::LongVarbinary { length } => optional_len_exceeds(length, 1, max_str_len),
        DataType::Binary { length } | DataType::Varbinary { length } => length.is_none(),
        DataType::Other { column_size, .. } => optional_len_exceeds(column_size, 1, max_str_len),
        _ => false,
    }
}

fn optional_len_exceeds(
    length: Option<std::num::NonZeroUsize>,
    multiplier: usize,
    max_str_len: usize,
) -> bool {
    length
        .map(|length| length.get().saturating_mul(multiplier) > max_str_len)
        .unwrap_or(true)
}

fn empty_owned_columns(ncols: usize) -> Vec<OdbcColumn> {
    (0..ncols).map(|_| OdbcColumn::Unsupported).collect()
}

fn read_chunked<K: odbc_api::parameter::VarKind>(
    row: &mut CursorRow<'_>,
    number: u16,
    out: &mut Vec<K::Element>,
    limit: usize,
    cancelled: &impl Fn() -> bool,
) -> anyhow::Result<bool> {
    use odbc_api::parameter::VarCell;
    let width = std::mem::size_of::<K::Element>();
    let mut chunk = [K::ZERO; 4096];
    let mut expected = None;
    loop {
        if cancelled() {
            return Err(anyhow!("ODBC read cancelled"));
        }
        chunk[4095] = K::ZERO;
        let mut cell = VarCell::<_, K>::from_buffer(&mut chunk[..], Indicator::NoTotal);
        row.get_data(number, &mut cell)
            .map_err(|error| anyhow!("ODBC SQLGetData failed ({})", odbc_error_message(&error)))?;
        match cell.indicator() {
            Indicator::Null if out.is_empty() => return Ok(false),
            Indicator::Null | Indicator::NoTotal => {
                return Err(anyhow!("ambiguous SQLGetData length"))
            }
            Indicator::Length(bytes) => {
                if expected.is_some_and(|n| n != bytes)
                    || bytes % width != 0
                    || bytes > limit.saturating_sub(std::mem::size_of_val(out.as_slice()))
                {
                    return Err(anyhow!(
                        "invalid SQLGetData length or piecewise batch limit exceeded"
                    ));
                }
                let part = cell
                    .as_slice()
                    .ok_or_else(|| anyhow!("missing SQLGetData value"))?;
                let consumed = std::mem::size_of_val(part);
                expected = bytes.checked_sub(consumed);
                if expected.is_none() || cell.is_complete() != (expected == Some(0)) {
                    return Err(anyhow!("inconsistent SQLGetData length"));
                }
                out.try_reserve_exact(bytes / width)?;
                out.extend_from_slice(part);
                if cell.is_complete() {
                    return Ok(true);
                }
                if part.is_empty() {
                    return Err(anyhow!("SQLGetData made no progress"));
                }
            }
        }
    }
}

struct CellPosition<'a> {
    col_index: usize,
    column_name: Option<&'a str>,
    row_index: usize,
}

fn fetch_piecewise_cell<TS, E>(
    remaining: usize,
    cancelled: &impl Fn() -> bool,
    row: &mut CursorRow<'_>,
    column: &mut OdbcColumn,
    ty: TS,
    position: CellPosition<'_>,
    replace_invalid_utf16: bool,
) -> Result<(), E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    let CellPosition {
        col_index,
        column_name,
        row_index,
    } = position;
    let column_number = u16::try_from(col_index + 1).map_err(|_| {
        anyhow!(
            "ODBC column index {} exceeds SQLGetData limit",
            col_index + 1
        )
    })?;
    match ty.buffer_desc(1) {
        BufferDesc::Text { .. } => {
            let mut value = Vec::new();
            push_piecewise_bytes::<E>(
                column,
                read_chunked::<odbc_api::parameter::Text>(
                    row,
                    column_number,
                    &mut value,
                    remaining,
                    cancelled,
                )?,
                value,
                TS::source_name(),
                TS::max_str_len_env(),
                col_index,
                column_name,
            )
        }
        BufferDesc::WText { .. } => {
            let mut chars = Vec::new();
            if read_chunked::<odbc_api::parameter::WideText>(
                row,
                column_number,
                &mut chars,
                remaining / 3 * 2,
                cancelled,
            )? {
                let mut bytes = Vec::with_capacity(chars.len() * 3);
                decode_utf16_to_utf8::<E>(
                    &chars,
                    &mut bytes,
                    TS::source_name(),
                    col_index,
                    column_name,
                    row_index,
                    replace_invalid_utf16,
                )?;
                push_piecewise_bytes::<E>(
                    column,
                    true,
                    bytes,
                    TS::source_name(),
                    TS::max_str_len_env(),
                    col_index,
                    column_name,
                )
            } else {
                push_piecewise_bytes::<E>(
                    column,
                    false,
                    Vec::new(),
                    TS::source_name(),
                    TS::max_str_len_env(),
                    col_index,
                    column_name,
                )
            }
        }
        BufferDesc::Binary { .. } => {
            let mut value = Vec::new();
            push_piecewise_bytes::<E>(
                column,
                read_chunked::<odbc_api::parameter::Binary>(
                    row,
                    column_number,
                    &mut value,
                    remaining,
                    cancelled,
                )?,
                value,
                TS::source_name(),
                TS::max_str_len_env(),
                col_index,
                column_name,
            )
        }
        BufferDesc::U8 { .. } => {
            let mut value = Nullable::<u8>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_u8().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I8 { .. } => {
            let mut value = Nullable::<i8>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i8().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I16 { .. } => {
            let mut value = Nullable::<i16>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i16().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I32 { .. } => {
            let mut value = Nullable::<i32>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i32().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I64 { .. } => {
            let mut value = Nullable::<i64>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i64().push(value.into_opt());
            Ok(())
        }
        BufferDesc::F32 { .. } => {
            let mut value = Nullable::<f32>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_f32().push(value.into_opt());
            Ok(())
        }
        BufferDesc::F64 { .. } => {
            let mut value = Nullable::<f64>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_f64().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Bit { .. } => {
            let mut value = Nullable::<Bit>::null();
            row.get_data(column_number, &mut value)?;
            column
                .ensure_nullable_bool()
                .push(value.into_opt().map(bit_to_bool));
            Ok(())
        }
        BufferDesc::Date { .. } => {
            let mut value = Nullable::<Date>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_date().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Time { .. } => {
            let mut value = Nullable::<Time>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_time().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Timestamp { .. } => {
            let mut value = Nullable::<Timestamp>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_timestamp().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Numeric => {
            Err(anyhow!("ODBC piecewise LOB strategy does not support numeric row buffers").into())
        }
    }
}

fn push_piecewise_bytes<E>(
    column: &mut OdbcColumn,
    is_not_null: bool,
    bytes: Vec<u8>,
    source_name: &'static str,
    max_str_len_env: &'static str,
    col_index: usize,
    column_name: Option<&str>,
) -> Result<(), E>
where
    E: OdbcCoreError,
{
    let values = column.ensure_bytes();
    if is_not_null {
        if bytes.len() > MAX_STR_LEN {
            let column = column_description(col_index, column_name, None::<()>);
            return Err(anyhow!(
                "{source_name} {column} exceeded the piecewise LOB hard limit \
                 ({actual} bytes fetched, {limit} byte limit); cast/substr the \
                 column in the query or reduce the selected value. {max_str_len_env} \
                 controls the bounded-buffer path only.",
                actual = bytes.len(),
                limit = MAX_STR_LEN
            )
            .into());
        }
        values.push(Some(bytes));
    } else {
        values.push(None);
    }
    Ok(())
}

fn build_owned_record_batch<TS, E>(
    columns: &[OdbcColumn],
    names: &[String],
    schema: &[TS],
    nrows: usize,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
) -> Result<RecordBatch, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
{
    let mut arrays = Vec::with_capacity(columns.len());
    for (col_index, column) in columns.iter().enumerate() {
        arrays.push(schema[col_index].build_arrow_array_from_owned::<E>(
            column,
            nrows,
            col_index,
            names.get(col_index).map(String::as_str),
            replace_invalid_utf8,
        )?);
    }
    Ok(RecordBatch::try_new(arrow_schema, arrays).map_err(anyhow::Error::from)?)
}

pub(super) fn piecewise_fetch_cursor<TS, E, Emit, Cancel>(
    mut cursor: OdbcCursor,
    metadata: &OdbcMetadata<TS>,
    batch_size: usize,
    runtime: &ResolvedOdbcRuntimeOptions,
    arrow_schema: Arc<Schema>,
    mut emit_batch: Emit,
    should_cancel: Cancel,
) -> Result<(), E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
    Emit: FnMut(RecordBatch) -> Result<bool, E>,
    Cancel: Fn() -> bool,
{
    let names = metadata.names.as_slice();
    let schema = metadata.schema.as_slice();
    let replace_invalid_utf16 = runtime.replace_invalid_utf16;
    let replace_invalid_utf8 = runtime.replace_invalid_utf8;
    let mut remaining = MAX_BATCH_BUFFER_BYTES;
    let mut columns = empty_owned_columns(schema.len());
    let mut pending = empty_owned_columns(schema.len());
    let mut nrows = 0usize;
    let mut flush = |columns: &[OdbcColumn], count| {
        let batch = build_owned_record_batch::<TS, E>(
            columns,
            names,
            schema,
            count,
            replace_invalid_utf8,
            Arc::clone(&arrow_schema),
        )?;
        emit_batch(batch)
    };

    while !should_cancel() {
        let Some(mut row) = cursor.next_row()? else {
            break;
        };
        // SQLGetData cannot rewind. Budget one pending row separately so its
        // validity never depends on the size of the preceding rows.
        let mut row_remaining = MAX_BATCH_BUFFER_BYTES;
        for (col_index, (&ty, column)) in schema.iter().zip(&mut pending).enumerate() {
            row_remaining = row_remaining
                .checked_sub(32)
                .ok_or_else(|| anyhow!("piecewise row exceeds budget"))?;
            fetch_piecewise_cell::<TS, E>(
                row_remaining,
                &should_cancel,
                &mut row,
                column,
                ty,
                CellPosition {
                    col_index,
                    column_name: names.get(col_index).map(String::as_str),
                    row_index: nrows,
                },
                replace_invalid_utf16,
            )?;
            if let Some(Some(bytes)) = column.bytes(0) {
                row_remaining = row_remaining
                    .checked_sub(bytes.len())
                    .ok_or_else(|| anyhow!("piecewise row exceeds budget"))?;
            }
        }
        let row_bytes = MAX_BATCH_BUFFER_BYTES - row_remaining;
        if row_bytes > remaining {
            if !flush(&columns, nrows)? {
                return Ok(());
            }
            remaining = MAX_BATCH_BUFFER_BYTES;
            columns = empty_owned_columns(schema.len());
            nrows = 0;
        }
        for (column, cell) in columns.iter_mut().zip(&mut pending) {
            column.append_piecewise_row(cell)?;
        }
        remaining -= row_bytes;
        nrows += 1;
        if nrows >= batch_size || remaining <= MAX_BATCH_BUFFER_BYTES / 2 {
            if !flush(&columns, nrows)? {
                return Ok(());
            }
            remaining = MAX_BATCH_BUFFER_BYTES;
            columns = empty_owned_columns(schema.len());
            nrows = 0;
        }
    }

    if nrows > 0 && !should_cancel() {
        flush(&columns, nrows)?;
    }
    Ok(())
}
