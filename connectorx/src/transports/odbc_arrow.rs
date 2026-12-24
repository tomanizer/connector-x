//! Use the same ODBC type conversions for both row-dispatcher destinations.
macro_rules! impl_odbc_arrow_transport {
    ($module:ident, $destination:ident, $transport:ident, $error:ident) => {
        mod $module {
            use crate::destinations::$destination::{
                typesystem::{NaiveDateTimeWrapperMicro, NaiveTimeWrapperMicro},
                ArrowDestination, ArrowDestinationError, ArrowTypeSystem,
            };
            use crate::sources::odbc::{OdbcSource, OdbcSourceError, OdbcTypeSystem};
            use crate::typesystem::TypeConversion;
            use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
            use thiserror::Error;

            /// Map ODBC results to Arrow using the row dispatcher.
            pub struct $transport;

            #[derive(Error, Debug)]
            /// Errors from the ODBC to Arrow transport.
            pub enum $error {
                #[error(transparent)]
                /// The ODBC source failed.
                Source(#[from] OdbcSourceError),

                #[error(transparent)]
                /// The Arrow destination failed.
                Destination(#[from] ArrowDestinationError),

                #[error(transparent)]
                /// Dispatch or type conversion failed.
                ConnectorX(#[from] crate::errors::ConnectorXError),
            }

            impl_transport!(
                name = $transport,
                error = $error,
                systems = OdbcTypeSystem => ArrowTypeSystem,
                route = OdbcSource => ArrowDestination,
                mappings = {
                    { TinyInt[u8]                  => Int64[i64]            | conversion auto }
                    { SmallInt[i16]                => Int64[i64]            | conversion auto }
                    { Int[i32]                     => Int64[i64]            | conversion auto }
                    { BigInt[i64]                  => Int64[i64]            | conversion auto }
                    { Real[f32]                    => Float32[f32]          | conversion auto }
                    { Double[f64]                  => Float64[f64]          | conversion auto }
                    { Numeric[i128]                => Decimal128[i128]     | conversion auto | preserve precision, scale }
                    { Decimal[i128]                => Decimal128[i128]     | conversion none | preserve precision, scale }
                    { Bit[bool]                    => Boolean[bool]         | conversion auto }
                    { Char[String]                 => LargeUtf8[String]     | conversion auto }
                    { Varchar[String]              => LargeUtf8[String]     | conversion none }
                    { Text[String]                 => LargeUtf8[String]     | conversion none }
                    { WChar[String]                => LargeUtf8[String]     | conversion none }
                    { WVarchar[String]             => LargeUtf8[String]     | conversion none }
                    { WText[String]                => LargeUtf8[String]     | conversion none }
                    { Binary[Vec<u8>]              => LargeBinary[Vec<u8>]  | conversion none }
                    { Date[NaiveDate]              => Date32[NaiveDate]     | conversion auto }
                    { Time[NaiveTime]              => Time64Micro[NaiveTimeWrapperMicro]       | conversion option }
                    { Timestamp[NaiveDateTime]     => Date64Micro[NaiveDateTimeWrapperMicro]   | conversion option }
                }
            );

            impl TypeConversion<NaiveTime, NaiveTimeWrapperMicro> for $transport {
                fn convert(val: NaiveTime) -> NaiveTimeWrapperMicro {
                    NaiveTimeWrapperMicro(val)
                }
            }

            impl TypeConversion<NaiveDateTime, NaiveDateTimeWrapperMicro> for $transport {
                fn convert(val: NaiveDateTime) -> NaiveDateTimeWrapperMicro {
                    NaiveDateTimeWrapperMicro(val)
                }
            }

            impl TypeConversion<Vec<u8>, Vec<u8>> for $transport {
                fn convert(val: Vec<u8>) -> Vec<u8> {
                    val
                }
            }

            impl TypeConversion<Option<Vec<u8>>, Option<Vec<u8>>> for $transport {
                fn convert(val: Option<Vec<u8>>) -> Option<Vec<u8>> {
                    val
                }
            }
        }

        pub use $module::{$error, $transport};
    };
}

impl_odbc_arrow_transport!(table, arrow, OdbcArrowTransport, OdbcArrowTransportError);
impl_odbc_arrow_transport!(
    stream,
    arrowstream,
    OdbcArrowStreamTransport,
    OdbcArrowStreamTransportError
);
