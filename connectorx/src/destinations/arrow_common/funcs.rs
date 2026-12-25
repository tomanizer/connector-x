use super::arrow_assoc::ArrowAssoc;
use super::{ArrowTypeSystem, Builder, Result as DestinationResult};
use crate::errors::Result;
use crate::typesystem::{ParameterizedFunc, ParameterizedOn, Realize};
use anyhow::anyhow;
use arrow::array::{ArrayBuilder, ArrayRef, Decimal128Builder};
use arrow::datatypes::{DataType as ArrowDataType, Field};

pub struct FNewBuilder;

impl ParameterizedFunc for FNewBuilder {
    type Function = fn(nrows: usize) -> Builder;
}

impl<T> ParameterizedOn<T> for FNewBuilder
where
    T: ArrowAssoc,
{
    fn parameterize() -> Self::Function {
        fn imp<T>(nrows: usize) -> Builder
        where
            T: ArrowAssoc,
        {
            Box::new(T::builder(nrows)) as Builder
        }
        imp::<T>
    }
}

pub struct FFinishBuilder;

impl ParameterizedFunc for FFinishBuilder {
    type Function = fn(Builder) -> Result<ArrayRef>;
}

impl<T> ParameterizedOn<T> for FFinishBuilder
where
    T: ArrowAssoc,
{
    fn parameterize() -> Self::Function {
        fn imp<T>(mut builder: Builder) -> Result<ArrayRef>
        where
            T: ArrowAssoc,
        {
            let t = builder
                .downcast_mut::<T::Builder>()
                .ok_or_else(|| anyhow!("cannot cast arrow builder for finish"))?;
            let a = ArrayBuilder::finish(t);
            Ok(a)
        }
        imp::<T>
    }
}

pub struct FNewField;

impl ParameterizedFunc for FNewField {
    type Function = fn(header: &str) -> Field;
}

impl<T> ParameterizedOn<T> for FNewField
where
    T: ArrowAssoc,
{
    fn parameterize() -> Self::Function {
        fn imp<T>(header: &str) -> Field
        where
            T: ArrowAssoc,
        {
            T::field(header)
        }
        imp::<T>
    }
}

/// The field for a column. Decimals have the precision and scale of the column, not of the type.
pub(super) fn new_field(dt: ArrowTypeSystem, header: &str) -> DestinationResult<Field> {
    match dt {
        ArrowTypeSystem::Decimal128(nullable, precision, scale) => Ok(Field::new(
            header,
            ArrowDataType::Decimal128(precision, scale),
            nullable,
        )),
        _ => Ok(Realize::<FNewField>::realize(dt)?(header)),
    }
}

/// The builder for a column, see [`new_field`].
pub(super) fn new_builder(dt: ArrowTypeSystem, nrows: usize) -> DestinationResult<Builder> {
    match dt {
        ArrowTypeSystem::Decimal128(_, precision, scale) => Ok(Box::new(
            Decimal128Builder::with_capacity(nrows)
                .with_precision_and_scale(precision, scale)
                .map_err(anyhow::Error::from)?,
        ) as Builder),
        _ => Ok(Realize::<FNewBuilder>::realize(dt)?(nrows)),
    }
}
