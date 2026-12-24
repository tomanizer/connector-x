#[cfg(feature = "dst_arrow")]
use super::arrow_read::{build_decimal_array_from_owned, uses_piecewise_lobs};
use super::*;
use std::{sync::mpsc, thread, time::Duration};

#[derive(Copy, Clone, Debug)]
enum TestType {
    Text,
    Binary,
    WText,
    I32,
}

impl TypeSystem for TestType {}

impl OdbcTypePolicy for TestType {
    fn source_name() -> &'static str {
        "Test"
    }

    fn max_str_len_env() -> &'static str {
        "TEST_MAX_STR_LEN"
    }

    fn nullable(self) -> bool {
        false
    }

    fn buffer_desc(self, max_str_len: usize) -> BufferDesc {
        match self {
            Self::Text => BufferDesc::Text { max_str_len },
            Self::Binary => BufferDesc::Binary {
                max_bytes: max_str_len,
            },
            Self::WText => BufferDesc::WText { max_str_len },
            Self::I32 => BufferDesc::I32 { nullable: false },
        }
    }
}

#[allow(dead_code)]
#[derive(Debug)]
enum TestError {
    ParseValue {
        value: String,
        ty: &'static str,
    },
    ConnectionTimeout {
        source_name: &'static str,
        timeout_secs: u32,
        cause: String,
    },
    QueryTimeout {
        source_name: &'static str,
        timeout_secs: usize,
        cause: String,
    },
    InvalidPartitionBound {
        source_name: &'static str,
        column_name: String,
        bound_name: &'static str,
        value: String,
        reason: &'static str,
    },
    InvalidUtf16 {
        source_name: &'static str,
        column_name: String,
        row_index: usize,
        byte_offset: usize,
        surrogate: u16,
    },
    InvalidUtf8 {
        source_name: &'static str,
        column_name: String,
        row_index: usize,
        byte_offset: usize,
    },
    Other(String),
}

impl OdbcCoreError for TestError {
    fn get_nrows_failed() -> Self {
        Self::Other("get nrows failed".to_string())
    }

    fn no_result_set() -> Self {
        Self::Other("no result set".to_string())
    }

    fn parse_value(value: String, ty: &'static str) -> Self {
        Self::ParseValue { value, ty }
    }

    fn connection_timeout(source_name: &'static str, timeout_secs: u32, cause: String) -> Self {
        Self::ConnectionTimeout {
            source_name,
            timeout_secs,
            cause,
        }
    }

    fn query_timeout(source_name: &'static str, timeout_secs: usize, cause: String) -> Self {
        Self::QueryTimeout {
            source_name,
            timeout_secs,
            cause,
        }
    }

    fn invalid_partition_bound(
        source_name: &'static str,
        column_name: &str,
        bound_name: &'static str,
        value: String,
        reason: &'static str,
    ) -> Self {
        Self::InvalidPartitionBound {
            source_name,
            column_name: column_name.to_string(),
            bound_name,
            value,
            reason,
        }
    }

    fn invalid_utf16(
        source_name: &'static str,
        column_name: Option<&str>,
        row_index: usize,
        byte_offset: usize,
        surrogate: u16,
    ) -> Self {
        Self::InvalidUtf16 {
            source_name,
            column_name: column_name.unwrap_or("<unknown>").to_string(),
            row_index,
            byte_offset,
            surrogate,
        }
    }

    fn invalid_utf8(
        source_name: &'static str,
        column_name: Option<&str>,
        row_index: usize,
        byte_offset: usize,
    ) -> Self {
        Self::InvalidUtf8 {
            source_name,
            column_name: column_name.unwrap_or("<unknown>").to_string(),
            row_index,
            byte_offset,
        }
    }
}

impl From<ConnectorXError> for TestError {
    fn from(value: ConnectorXError) -> Self {
        Self::Other(value.to_string())
    }
}

impl From<odbc_api::Error> for TestError {
    fn from(value: odbc_api::Error) -> Self {
        Self::Other(value.to_string())
    }
}

impl From<anyhow::Error> for TestError {
    fn from(value: anyhow::Error) -> Self {
        Self::Other(value.to_string())
    }
}

impl From<ParseFloatError> for TestError {
    fn from(value: ParseFloatError) -> Self {
        Self::Other(value.to_string())
    }
}

impl From<chrono::ParseError> for TestError {
    fn from(value: chrono::ParseError) -> Self {
        Self::Other(value.to_string())
    }
}

fn parse_value_error<T>(result: Result<T, TestError>) -> (String, &'static str) {
    match result {
        Err(TestError::ParseValue { value, ty }) => (value, ty),
        Err(TestError::ConnectionTimeout { .. }) => {
            panic!("unexpected connection timeout error")
        }
        Err(TestError::QueryTimeout { .. }) => panic!("unexpected query timeout error"),
        Err(TestError::InvalidPartitionBound { .. }) => {
            panic!("unexpected partition bound error")
        }
        Err(TestError::InvalidUtf16 { .. }) => panic!("unexpected UTF-16 error"),
        Err(TestError::InvalidUtf8 { .. }) => panic!("unexpected UTF-8 error"),
        Err(TestError::Other(value)) => panic!("unexpected error: {}", value),
        Ok(_) => panic!("expected parse error"),
    }
}

#[test]
fn trims_ascii_whitespace() {
    assert_eq!(trim_ascii(b" \t\r\n42 \n"), b"42");
    assert_eq!(trim_ascii(b" \t "), b"");
}

#[test]
fn compares_ascii_case_insensitively() {
    assert!(eq_ascii_ignore_case(b"TRUE", b"true"));
    assert!(!eq_ascii_ignore_case(b"truth", b"true"));
}

#[test]
fn connection_limiter_blocks_until_a_permit_is_released() {
    let limiter = OdbcConnectionLimiter::new(1);
    let permit = limiter.acquire();
    let limiter_for_thread = Arc::clone(&limiter);
    let (tx, rx) = mpsc::channel();

    let handle = thread::spawn(move || {
        let _permit = limiter_for_thread.acquire();
        tx.send(()).unwrap();
    });

    assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
    drop(permit);
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
    handle.join().unwrap();
}

#[test]
fn connection_limiter_uses_query_count_default() {
    assert_eq!(connection_limiter(None, 0).unwrap().max_connections(), 1);
    assert_eq!(connection_limiter(None, 3).unwrap().max_connections(), 3);
    assert_eq!(connection_limiter(Some(2), 8).unwrap().max_connections(), 2);
}

#[test]
fn validates_odbc_batch_and_buffer_limits() {
    validate_batch_and_buffer_limits(
        "Odbc",
        "ODBC_BATCH_SIZE",
        16_384,
        "ODBC_MAX_STR_LEN",
        16 * 1024,
    )
    .unwrap();

    let err =
        validate_batch_and_buffer_limits("Odbc", "ODBC_BATCH_SIZE", 0, "ODBC_MAX_STR_LEN", 1024)
            .unwrap_err()
            .to_string();
    assert!(
        err.contains("ODBC_BATCH_SIZE must be at least 1"),
        "{}",
        err
    );

    let err = validate_batch_and_buffer_limits(
        "Odbc",
        "ODBC_BATCH_SIZE",
        MAX_BATCH_SIZE + 1,
        "ODBC_MAX_STR_LEN",
        1024,
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("ODBC_BATCH_SIZE"), "{}", err);
    assert!(err.contains(&MAX_BATCH_SIZE.to_string()), "{}", err);

    let err = validate_batch_and_buffer_limits(
        "Odbc",
        "ODBC_BATCH_SIZE",
        1024,
        "ODBC_MAX_STR_LEN",
        MAX_STR_LEN + 1,
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("ODBC_MAX_STR_LEN"), "{}", err);
    assert!(err.contains(&MAX_STR_LEN.to_string()), "{}", err);

    let err = validate_batch_and_buffer_limits(
        "Odbc",
        "ODBC_BATCH_SIZE",
        16_384,
        "ODBC_MAX_STR_LEN",
        32 * 1024,
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("per variable-width column"), "{}", err);
    assert!(
        err.contains(&MAX_VARIABLE_COLUMN_BUFFER_BYTES.to_string()),
        "{}",
        err
    );
}

#[test]
fn execution_options_map_login_timeout_to_connection_options() {
    let options = OdbcExecutionOptions::new(Some(7), Some(11)).unwrap();

    assert_eq!(options.connection_options().login_timeout_sec, Some(7));
}

#[test]
fn execution_options_reject_zero_timeouts() {
    assert!(OdbcExecutionOptions::new(Some(0), None).is_err());
    assert!(OdbcExecutionOptions::new(None, Some(0)).is_err());
}

#[test]
fn timeout_classifier_matches_odbc_timeout_states_and_text() {
    assert!(is_odbc_timeout_message("HYT00: timeout expired"));
    assert!(is_odbc_timeout_message("HYT01 connection timeout"));
    assert!(is_odbc_timeout_message("Login timed out"));
    assert!(!is_odbc_timeout_message("28000 invalid authorization"));
}

#[test]
fn parses_bool_variants() {
    assert!(parse_bool::<TestError>(b" true ").unwrap());
    assert!(parse_bool::<TestError>(b"1").unwrap());
    assert!(!parse_bool::<TestError>(b"FALSE").unwrap());
    assert!(!parse_bool::<TestError>(b"0").unwrap());

    let (value, ty) = parse_value_error(parse_bool::<TestError>(b"maybe"));
    assert_eq!(value, "maybe");
    assert_eq!(ty, "bool");
}

#[test]
fn parses_i64_with_overflow_detection() {
    assert_eq!(
        parse_i64_with_ty::<TestError>(b" -42 ", "i64").unwrap(),
        -42
    );
    assert_eq!(parse_i64_with_ty::<TestError>(b"+42", "i64").unwrap(), 42);

    let (_, ty) = parse_value_error(parse_i64_with_ty::<TestError>(
        b"9223372036854775808",
        "i64",
    ));
    assert_eq!(ty, "i64");
}

#[test]
fn parses_numeric_and_temporal_values() {
    assert!(parse_time::<TestError>(b"12:34:56.1234561").is_err());
    assert!(parse_timestamp::<TestError>(b"2026-05-07 12:34:56.1234561").is_err());
    assert_eq!(parse_u8::<TestError>(b"255").unwrap(), 255);
    assert_eq!(parse_i16::<TestError>(b"-12").unwrap(), -12);
    assert_eq!(parse_i32::<TestError>(b"1234").unwrap(), 1234);
    assert_eq!(parse_i64::<TestError>(b"-1234").unwrap(), -1234);
    assert_eq!(parse_f32::<TestError>(b"1.5").unwrap(), 1.5);
    assert_eq!(parse_f64::<TestError>(b"1.25").unwrap(), 1.25);
    assert_eq!(
        parse_date::<TestError>(b"2026-05-07").unwrap(),
        NaiveDate::from_ymd_opt(2026, 5, 7).unwrap()
    );
    assert_eq!(
        parse_time::<TestError>(b"12:34:56.123456").unwrap(),
        NaiveTime::from_hms_micro_opt(12, 34, 56, 123456).unwrap()
    );
    assert_eq!(
        parse_timestamp::<TestError>(b"2026-05-07 12:34:56.123456").unwrap(),
        NaiveDate::from_ymd_opt(2026, 5, 7)
            .unwrap()
            .and_hms_micro_opt(12, 34, 56, 123456)
            .unwrap()
    );
}

#[test]
fn parses_integer_partition_values() {
    assert_eq!(
        parse_partition_value::<TestError>(b"  -42  ", "Odbc", "id", "min").unwrap(),
        -42
    );
    assert_eq!(
        parse_partition_value::<TestError>(b"42", "Odbc", "id", "max").unwrap(),
        42
    );
}

#[test]
fn rejects_empty_partition_values() {
    match parse_partition_value::<TestError>(b"", "Odbc", "id", "min") {
        Err(TestError::InvalidPartitionBound {
            source_name,
            column_name,
            bound_name,
            value,
            reason,
        }) => {
            assert_eq!(source_name, "Odbc");
            assert_eq!(column_name, "id");
            assert_eq!(bound_name, "min");
            assert_eq!(value, "");
            assert_eq!(reason, "partition range query returned an empty value");
        }
        other => panic!("unexpected result: {:?}", other),
    }
}

#[test]
fn rejects_null_partition_bounds() {
    match parse_partition_bound::<TestError>(None, "Odbc", "amount", "max") {
        Err(TestError::InvalidPartitionBound {
            source_name,
            column_name,
            bound_name,
            value,
            reason,
        }) => {
            assert_eq!(source_name, "Odbc");
            assert_eq!(column_name, "amount");
            assert_eq!(bound_name, "max");
            assert_eq!(value, "NULL");
            assert_eq!(reason, "partition range query returned NULL");
        }
        other => panic!("unexpected result: {:?}", other),
    }
}

#[test]
fn parses_decimal_text_into_exact_decimal128_mantissas() {
    let parse =
        |text: &[u8], precision, scale| parse_decimal_mantissa::<TestError>(text, precision, scale);

    assert_eq!(parse(b"123.45", 5, 2).unwrap(), 12345);
    assert_eq!(parse(b" -0.000 ", 10, 3).unwrap(), 0);
    assert_eq!(parse(b"+.5", 3, 2).unwrap(), 50);
    assert_eq!(parse(b"7.", 3, 1).unwrap(), 70);
    assert_eq!(parse(b"000042.10", 6, 2).unwrap(), 4210);
    // Extra fraction digits are accepted only when they are zeros.
    assert_eq!(parse(b"1.500000", 5, 2).unwrap(), 150);

    // Beyond rust_decimal's 28 significant digits: DECIMAL(31,6) and (38,x).
    assert_eq!(
        parse(b"1234567890123456789012345.123456", 31, 6).unwrap(),
        1234567890123456789012345123456_i128
    );
    assert_eq!(
        parse(b"-99999999999999999999999999999999999999", 38, 0).unwrap(),
        -99999999999999999999999999999999999999_i128
    );
    assert_eq!(
        parse(b"1234567890123456789012345678.0123456789", 38, 10).unwrap(),
        12345678901234567890123456780123456789_i128
    );
    // 28 / 29 significant digit boundary.
    assert_eq!(
        parse(b"9999999999999999999999999999", 28, 0).unwrap(),
        9999999999999999999999999999_i128
    );
    assert_eq!(
        parse(b"99999999999999999999999999999", 29, 0).unwrap(),
        99999999999999999999999999999_i128
    );
}

#[test]
fn rejects_decimal_text_that_would_need_rounding_or_overflow() {
    let parse =
        |text: &[u8], precision, scale| parse_decimal_mantissa::<TestError>(text, precision, scale);

    assert!(parse(b"1.235", 5, 2).is_err(), "must not round");
    assert!(parse(b"1000", 5, 2).is_err(), "integer part exceeds p-s");
    assert!(parse(b"999", 5, 2).is_ok());
    assert!(parse(b"", 5, 2).is_err());
    assert!(parse(b"-", 5, 2).is_err());
    assert!(parse(b".", 5, 2).is_err());
    assert!(parse(b"1.2.3", 5, 2).is_err());
    assert!(parse(b"12a", 5, 2).is_err());
    assert!(
        parse(b"1", 39, 0).is_err(),
        "Decimal128 max precision is 38"
    );
    assert!(parse(b"1", 2, 3).is_err(), "scale cannot exceed precision");
}

#[test]
fn decimal_limits_and_metadata() {
    for precision in [28, 29, 31, 38] {
        let n = 10_i128.pow(precision) - 1;
        for value in [n, -n] {
            assert_eq!(
                parse_decimal_mantissa::<TestError>(
                    value.to_string().as_bytes(),
                    precision as u8,
                    0
                )
                .unwrap(),
                value
            );
        }
    }
    for (p, s) in [(0, 0), (39, 0), (3, -1), (2, 3), (38, 128)] {
        assert!(decimal_metadata(p, s).is_err());
    }
    assert!(
        parse_decimal_mantissa::<TestError>(b"1.00000000000000000000000000001", 38, 28).is_err()
    );
}

#[cfg(feature = "dst_arrow")]
#[test]
fn decimal_arrays_preserve_values_wider_than_rust_decimal() {
    use arrow::array::{Array, Decimal128Array};

    let column = OdbcColumn::Bytes(vec![
        Some(b"1234567890123456789012345.123456".to_vec()),
        Some(b"-0.000001".to_vec()),
        None,
    ]);
    let array = build_decimal_array_from_owned::<TestError>(&column, 3, true, 31, 6).unwrap();
    let array = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(array.value(0), 1234567890123456789012345123456_i128);
    assert_eq!(array.value(1), -1);
    assert!(array.is_null(2));
    assert_eq!(array.precision(), 31);
    assert_eq!(array.scale(), 6);
}

#[test]
fn rejects_decimal_partition_values_without_truncation() {
    for value in [b"42.9".as_slice(), b"-42.9", b"123.0001", b"123.0"] {
        match parse_partition_value::<TestError>(value, "Odbc", "price", "min") {
            Err(TestError::InvalidPartitionBound {
                source_name,
                column_name,
                bound_name,
                value,
                reason,
            }) => {
                assert_eq!(source_name, "Odbc");
                assert_eq!(column_name, "price");
                assert_eq!(bound_name, "min");
                assert!(value.contains('.') || value.contains('e') || value.contains('E'));
                assert_eq!(
                    reason,
                    "partition range must be an i64 integer; decimal or fractional bounds are not supported"
                );
            }
            other => panic!("unexpected result: {:?}", other),
        }
    }
}

#[test]
fn rejects_non_numeric_partition_values() {
    match parse_partition_value::<TestError>(b"not-a-number", "Odbc", "id", "max") {
        Err(TestError::InvalidPartitionBound {
            source_name,
            column_name,
            bound_name,
            value,
            reason,
        }) => {
            assert_eq!(source_name, "Odbc");
            assert_eq!(column_name, "id");
            assert_eq!(bound_name, "max");
            assert_eq!(value, "not-a-number");
            assert_eq!(reason, "partition range value is not a valid i64 integer");
        }
        other => panic!("unexpected result: {:?}", other),
    }
}

#[test]
fn derives_buffer_lengths_from_column_metadata_when_available() {
    assert_eq!(
        TestType::Text.buffer_max_len(
            DataType::Varchar {
                length: std::num::NonZeroUsize::new(12),
            },
            1024,
        ),
        48
    );
    assert_eq!(
        TestType::Binary.buffer_max_len(
            DataType::Varbinary {
                length: std::num::NonZeroUsize::new(12),
            },
            1024,
        ),
        12
    );
    assert_eq!(
        TestType::Text.buffer_max_len(
            DataType::Decimal {
                precision: 10,
                scale: 2,
            },
            1024,
        ),
        12
    );
    assert_eq!(
        TestType::WText.buffer_max_len(
            DataType::WVarchar {
                length: std::num::NonZeroUsize::new(12),
            },
            1024,
        ),
        12
    );
}

#[test]
fn rejects_overflow_including_one_oversized_row() {
    let names = vec!["a".into(), "b".into()];
    for width in [usize::MAX, MAX_BATCH_BUFFER_BYTES / 2] {
        assert!(bounded_batch_size("Test", &[TestType::Text; 2], &[width; 2], &names, 1).is_err());
    }
    assert!(bounded_batch_size("Test", &[TestType::Text], &[], &names, 1).is_err());
    assert_eq!(
        connection_limiter(None, usize::MAX)
            .unwrap()
            .max_connections(),
        8
    );
}

#[test]
fn bounded_batch_size_keeps_small_rows_unchanged() {
    let names = vec!["id".to_string(), "name".to_string()];
    let batch = bounded_batch_size(
        "Test",
        &[TestType::I32, TestType::Text],
        &[0, 1020],
        &names,
        1024,
    )
    .unwrap();
    assert_eq!(batch, 1024);
}

#[test]
fn bounded_batch_size_shrinks_for_wide_driver_reported_columns() {
    // A CLOB(1M)-style column: utf8_len reports 4 MiB per value, which at
    // 1024 rows would reserve 4 GiB for one column.
    let names = vec!["id".to_string(), "doc".to_string()];
    let batch = bounded_batch_size(
        "Test",
        &[TestType::I32, TestType::Text],
        &[0, 4 * 1024 * 1024],
        &names,
        1024,
    )
    .unwrap();
    assert!(batch < 1024);
    assert!(batch >= 1);
    assert!(batch * (4 * 1024 * 1024 + 1) <= MAX_VARIABLE_COLUMN_BUFFER_BYTES);
}

#[test]
fn bounded_batch_size_caps_total_row_buffers() {
    // Many medium-width columns each fit, but together exceed the batch cap.
    let schema = vec![TestType::WText; 64];
    let max_lens = vec![32 * 1024; 64];
    let names: Vec<String> = (0..64).map(|i| format!("c{i}")).collect();
    let batch = bounded_batch_size("Test", &schema, &max_lens, &names, 4096).unwrap();
    let row_bytes: usize = schema
        .iter()
        .zip(&max_lens)
        .map(|(ty, &len)| buffer_desc_row_bytes(ty.buffer_desc(len)))
        .sum();
    assert!(batch < 4096);
    assert!(batch * row_bytes <= MAX_BATCH_BUFFER_BYTES);
}

#[test]
fn bounded_batch_size_rejects_single_values_beyond_the_column_limit() {
    let names = vec!["blob".to_string()];
    let err = bounded_batch_size(
        "Test",
        &[TestType::Binary],
        &[MAX_VARIABLE_COLUMN_BUFFER_BYTES + 1],
        &names,
        1024,
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("\"blob\""), "{err}");
    assert!(err.contains("lob_strategy=piecewise"), "{err}");
}

#[test]
fn falls_back_to_default_buffer_length_without_metadata() {
    assert_eq!(
        TestType::Text.buffer_max_len(DataType::LongVarchar { length: None }, 1024),
        1024
    );
    assert_eq!(
        TestType::Binary.buffer_max_len(DataType::LongVarbinary { length: None }, 1024),
        1024
    );
    assert_eq!(
        TestType::I32.buffer_max_len(
            DataType::Varchar {
                length: std::num::NonZeroUsize::new(12),
            },
            1024,
        ),
        1024
    );
}

#[cfg(feature = "dst_arrow")]
#[test]
fn piecewise_lob_strategy_only_selects_long_or_unknown_variable_columns() {
    assert!(uses_piecewise_lobs(
        OdbcLobStrategy::Piecewise,
        &[TestType::Text],
        &[DataType::LongVarbinary { length: None }],
        1024,
    ));
    assert!(!uses_piecewise_lobs(
        OdbcLobStrategy::Bounded,
        &[TestType::Text],
        &[DataType::LongVarchar { length: None }],
        4,
    ));
    assert!(uses_piecewise_lobs(
        OdbcLobStrategy::Piecewise,
        &[TestType::Text],
        &[DataType::LongVarchar { length: None }],
        4,
    ));
    assert!(uses_piecewise_lobs(
        OdbcLobStrategy::Piecewise,
        &[TestType::Binary],
        &[DataType::LongVarbinary {
            length: std::num::NonZeroUsize::new(128),
        }],
        4,
    ));
    assert!(!uses_piecewise_lobs(
        OdbcLobStrategy::Piecewise,
        &[TestType::Text],
        &[DataType::Varchar {
            length: std::num::NonZeroUsize::new(128),
        }],
        4,
    ));
    assert!(uses_piecewise_lobs(
        OdbcLobStrategy::Piecewise,
        &[TestType::Binary],
        &[DataType::Other {
            data_type: odbc_api::sys::SqlDataType(-98),
            column_size: None,
            decimal_digits: 0,
        }],
        4,
    ));
}

#[test]
fn truncation_error_reports_required_length_for_real_truncation() {
    let message = truncation_error(
        "Odbc",
        "ODBC_MAX_STR_LEN",
        6,
        Some("long_text"),
        Some(TestType::Text),
        Indicator::Length(2048),
    )
    .to_string();

    assert!(
        message.contains("column \"long_text\" (#7, Text)"),
        "{}",
        message
    );
    assert!(message.contains("2048 bytes required"), "{}", message);
    assert!(message.contains("increase ODBC_MAX_STR_LEN"), "{}", message);
}

#[test]
fn truncation_error_explains_no_total_requires_sized_cast() {
    let message = truncation_error(
        "Odbc",
        "ODBC_MAX_STR_LEN",
        2,
        Some("payload"),
        Some(TestType::Binary),
        Indicator::NoTotal,
    )
    .to_string();

    assert!(
        message.contains("column \"payload\" (#3, Binary)"),
        "{}",
        message
    );
    assert!(message.contains("NoTotal"), "{}", message);
    assert!(message.contains("may not help"), "{}", message);
    assert!(message.contains("varchar(N)"), "{}", message);
    assert!(message.contains("varbinary(N)"), "{}", message);
}

#[test]
fn truncation_error_falls_back_to_index_when_metadata_is_missing() {
    let message = truncation_error(
        "Odbc",
        "ODBC_MAX_STR_LEN",
        1,
        None,
        None::<TestType>,
        Indicator::Length(256),
    )
    .to_string();

    assert!(message.contains("column 2"), "{}", message);
    assert!(!message.contains("#2"), "{}", message);
}

#[test]
fn formats_cells_as_strings() {
    assert_eq!(
        OdbcValue::Bytes(Cow::Borrowed(b"hello")).to_utf8_string(),
        "hello"
    );
    assert_eq!(OdbcValue::U8(7).to_utf8_string(), "7");
    assert_eq!(
        OdbcValue::Date(Date {
            year: 2026,
            month: 5,
            day: 7,
        })
        .to_utf8_string(),
        "2026-05-07"
    );
    assert_eq!(
        OdbcValue::Time(Time {
            hour: 12,
            minute: 34,
            second: 56,
        })
        .to_utf8_string(),
        "12:34:56"
    );
    assert_eq!(
        OdbcValue::Timestamp(Timestamp {
            year: 2026,
            month: 5,
            day: 7,
            hour: 12,
            minute: 34,
            second: 56,
            fraction: 123456789,
        })
        .to_utf8_string(),
        "2026-05-07 12:34:56.123456789"
    );
}

#[test]
fn columnar_batch_cells_borrow_stored_bytes() {
    let bytes = OdbcColumn::Bytes(vec![Some(b"abc".to_vec()), None]);
    assert_eq!(bytes.bytes(0).unwrap().unwrap(), b"abc");
    assert!(bytes.bytes(1).unwrap().is_none());

    match bytes.cell(0).unwrap() {
        OdbcValue::Bytes(value) => assert!(matches!(value, Cow::Borrowed(b"abc"))),
        value => panic!("unexpected value: {:?}", value),
    }

    let ints = OdbcColumn::NullableI32(vec![Some(42), None]);
    assert_eq!(cell_i32::<TestError>(ints.cell(0).unwrap()).unwrap(), 42);
    assert!(ints.cell(1).is_none());
    assert!(ints.bytes(0).is_none());
}

#[test]
fn byte_column_reuses_existing_slot_capacity() {
    let mut values = Vec::new();
    fill_byte_column(&mut values, 1, |_| Some(b"abcdef"));
    let first_ptr = values[0].as_ref().unwrap().as_ptr();
    let first_capacity = values[0].as_ref().unwrap().capacity();

    fill_byte_column(&mut values, 1, |_| Some(b"abc"));
    let slot = values[0].as_ref().unwrap();
    assert_eq!(slot, b"abc");
    assert_eq!(slot.as_ptr(), first_ptr);
    assert_eq!(slot.capacity(), first_capacity);
}

#[test]
fn invalid_utf16_errors_by_default_with_column_context() {
    let mut bytes = Vec::new();
    let error = decode_utf16_to_utf8::<TestError>(
        &[b'o' as u16, 0xD800, b'k' as u16],
        &mut bytes,
        "Odbc",
        2,
        Some("wide_text"),
        7,
        false,
    )
    .unwrap_err();

    match error {
        TestError::InvalidUtf16 {
            source_name,
            column_name,
            row_index,
            byte_offset,
            surrogate,
        } => {
            assert_eq!(source_name, "Odbc");
            assert_eq!(column_name, "wide_text");
            assert_eq!(row_index, 7);
            assert_eq!(byte_offset, 2);
            assert_eq!(surrogate, 0xD800);
        }
        other => panic!("unexpected error: {:?}", other),
    }
}

#[test]
fn invalid_utf16_can_be_replaced_by_explicit_opt_in() {
    let mut bytes = Vec::new();
    decode_utf16_to_utf8::<TestError>(
        &[b'o' as u16, 0xD800, b'k' as u16],
        &mut bytes,
        "Odbc",
        2,
        Some("wide_text"),
        7,
        true,
    )
    .unwrap();

    assert_eq!(String::from_utf8(bytes).unwrap(), "o\u{FFFD}k");
}

#[test]
fn invalid_utf8_errors_by_default_with_column_context() {
    let error =
        decode_utf8_to_string::<TestError>(b"o\xFFk", "Odbc", 2, Some("narrow_text"), 7, false)
            .unwrap_err();

    match error {
        TestError::InvalidUtf8 {
            source_name,
            column_name,
            row_index,
            byte_offset,
        } => {
            assert_eq!(source_name, "Odbc");
            assert_eq!(column_name, "narrow_text");
            assert_eq!(row_index, 7);
            assert_eq!(byte_offset, 1);
        }
        other => panic!("unexpected error: {:?}", other),
    }
}

#[test]
fn invalid_utf8_can_be_replaced_by_explicit_opt_in() {
    let value =
        decode_utf8_to_string::<TestError>(b"o\xFFk", "Odbc", 2, Some("narrow_text"), 7, true)
            .unwrap();

    assert_eq!(value.as_ref(), "o\u{FFFD}k");
}
