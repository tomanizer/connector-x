//! Open each data query once and send batches to a table or a bounded stream.
mod arrays;
mod lob;
#[cfg(test)]
mod tests;

use super::*;
use crate::{
    arrow_batch_iter::RecordBatchIterator,
    constants::SECONDS_IN_DAY,
    data_order::DataOrder,
    destinations::{
        arrow::{ArrowDestination, ArrowTypeSystem},
        Destination,
    },
    transports::OdbcArrowTransport,
    typesystem::Transport,
};
#[cfg(test)]
pub(super) use arrays::build_decimal_array_from_owned;
use arrays::{build_record_batch, OdbcArrowPolicy};
use arrow::{
    array::{
        ArrayRef, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder,
        Int64Builder, LargeBinaryBuilder, StringBuilder, Time64MicrosecondBuilder,
        TimestampMicrosecondBuilder,
    },
    datatypes::{DataType as ArrowDataType, Schema},
    record_batch::RecordBatch,
};
use lob::piecewise_fetch_cursor;
pub(super) use lob::uses_piecewise_lobs;
use odbc_api::{sys::NULL_DATA, CursorRow, Nullable};
use rayon::prelude::*;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{sync_channel, Receiver, SyncSender},
    },
    thread,
};

use crate::sources::odbc::{OdbcSourceError, OdbcTypeSystem};

pub(crate) struct OdbcRead {
    pub(crate) conn: String,
    pub(crate) options: OdbcOptions,
    pub(crate) runtime: ResolvedOdbcRuntimeOptions,
    pub(crate) pre_execution_queries: Vec<String>,
}

struct OpenPartition {
    cursor: OdbcCursor,
    metadata: OdbcMetadata<OdbcTypeSystem>,
    _permit: OdbcConnectionPermit,
}

// The first cursor supplies both the public schema and the first partition's
// rows. Keep its permit until the cursor closes, including an unstarted stream.
pub(crate) struct ArrowRead {
    read: OdbcRead,
    first: OpenPartition,
    remaining: Vec<String>,
    destination: ArrowDestination,
}

// Use exactly the same type mapping as the row dispatcher. In particular,
// the Arrow destination writes its LargeUtf8 variant with 32-bit offsets.
fn arrow_types(schema: &[OdbcTypeSystem]) -> Result<Vec<ArrowTypeSystem>, ConnectorXError> {
    schema
        .iter()
        .copied()
        .map(OdbcArrowTransport::convert_typesystem)
        .collect()
}

impl OdbcRead {
    fn open(&self, query: &str) -> Result<OpenPartition, OdbcSourceError> {
        let permit = self.runtime.connection_limiter.acquire();
        let mut cursor = execute_query_with_pre_execution::<OdbcSourceError>(
            OdbcTypeSystem::source_name(),
            &self.conn,
            query,
            self.runtime.execution_options,
            Some(&self.pre_execution_queries),
        )?;
        let metadata = fetch_metadata_from_cursor::<_, OdbcSourceError, _>(
            &mut cursor,
            self.options.max_str_len,
            |ty, nullable, name| {
                OdbcTypeSystem::from_odbc(
                    ty,
                    nullable,
                    name,
                    self.options.unknown_type_fallback_to_varchar,
                )
                .map_err(Into::into)
            },
        )?;
        Ok(OpenPartition {
            cursor,
            metadata,
            _permit: permit,
        })
    }

    pub(crate) fn start(self, queries: &[CXQuery<String>]) -> Result<ArrowRead, OdbcSourceError> {
        let (query, tail) = queries
            .split_first()
            .ok_or_else(|| anyhow!("ODBC requires at least one query"))?;
        let first = self.open(query.as_str())?;
        let types = arrow_types(&first.metadata.schema)?;
        let mut destination = ArrowDestination::new();
        destination
            .allocate(0, &first.metadata.names, &types, DataOrder::RowMajor)
            .map_err(anyhow::Error::from)?;
        Ok(ArrowRead {
            read: self,
            first,
            destination,
            remaining: tail.iter().map(|q| q.as_str().to_owned()).collect(),
        })
    }

    fn fetch(
        &self,
        partition: OpenPartition,
        arrow_schema: Arc<Schema>,
        emit: &impl Fn(RecordBatch) -> Result<bool, OdbcSourceError>,
        cancelled: &AtomicBool,
    ) -> Result<(), OdbcSourceError> {
        let OpenPartition {
            cursor,
            metadata,
            _permit,
        } = partition;
        let batch_size = self.options.batch_size;
        let replace_invalid_utf16 = self.runtime.replace_invalid_utf16;
        let replace_invalid_utf8 = self.runtime.replace_invalid_utf8;
        let max_str_len = self.options.max_str_len;
        let lob_strategy = self.options.lob_strategy;
        let cancelled = || cancelled.load(Ordering::Acquire);
        if cancelled() {
            return Ok(());
        }
        // Bind each cursor using its own widths, even when the Arrow types
        // agree across partitions.
        let schema = metadata.schema.as_slice();
        let names = metadata.names.as_slice();
        if uses_piecewise_lobs(lob_strategy, schema, &metadata.data_types, max_str_len) {
            return piecewise_fetch_cursor::<OdbcTypeSystem, OdbcSourceError, _, _>(
                cursor,
                &metadata,
                batch_size,
                &self.runtime,
                arrow_schema,
                emit,
                cancelled,
            );
        }
        let column_buffer_max_lens = metadata.column_buffer_max_lens.as_slice();
        let batch_size = bounded_batch_size(
            OdbcTypeSystem::source_name(),
            schema,
            column_buffer_max_lens,
            names,
            batch_size,
        )?;
        let buffer = ColumnarAnyBuffer::try_from_descs(
            batch_size,
            schema
                .iter()
                .zip(column_buffer_max_lens)
                .map(|(ty, &max_len)| ty.buffer_desc(max_len)),
        )?;
        let mut cursor = cursor.bind_buffer(buffer)?;

        while !cancelled() {
            let Some(batch) = cursor.fetch_with_truncation_check(true)? else {
                break;
            };
            if cancelled() {
                break;
            }
            let record_batch = build_record_batch::<OdbcTypeSystem, OdbcSourceError>(
                batch,
                names,
                schema,
                replace_invalid_utf16,
                replace_invalid_utf8,
                Arc::clone(&arrow_schema),
            )?;
            if !emit(record_batch)? {
                break;
            }
        }
        Ok(())
    }
}

impl ArrowRead {
    fn workers(&self) -> usize {
        (self.remaining.len() + 1).min(self.read.runtime.connection_limiter.max_connections)
    }

    fn run(
        self,
        emit: impl Fn(&ArrowDestination, RecordBatch) -> Result<bool, OdbcSourceError> + Sync,
        cancelled: &AtomicBool,
    ) -> Result<ArrowDestination, OdbcSourceError> {
        let workers = self.workers();
        let Self {
            read,
            first,
            remaining,
            destination,
        } = self;
        let send = |batch| emit(&destination, batch);
        let fetch = |partition| read.fetch(partition, destination.arrow_schema(), &send, cancelled);
        let next = |query: &String| {
            if cancelled.load(Ordering::Acquire) {
                return Ok(());
            }
            let partition = read.open(query)?;
            if arrow_types(&partition.metadata.schema)? != destination.schema() {
                return Err(anyhow!("ODBC partition has incompatible Arrow column types").into());
            }
            fetch(partition)
        };
        // With one slot the first cursor must close before the next query
        // can acquire a permit. Never put it behind a waiting partition.
        if workers == 1 {
            fetch(first)?;
            remaining.iter().try_for_each(next)
        } else {
            let (head, tail) =
                rayon::join(|| fetch(first), || remaining.par_iter().try_for_each(next));
            head.and(tail)
        }?;
        Ok(destination)
    }

    pub(crate) fn collect(self) -> Result<ArrowDestination, OdbcSourceError> {
        let workers = self.workers();
        let run = || {
            self.run(
                |destination, batch| {
                    destination
                        .push_record_batch(batch)
                        .map_err(anyhow::Error::from)?;
                    Ok(true)
                },
                &AtomicBool::new(false),
            )
        };
        let destination = if workers > 1 {
            crate::thread_pool::install(run)?
        } else {
            run()?
        };
        destination
            .finish_odbc_batches()
            .map_err(anyhow::Error::from)?;
        Ok(destination)
    }

    pub(crate) fn into_stream(self) -> Box<dyn RecordBatchIterator> {
        let workers = self.workers();
        let capacity = stream_queue_capacity(workers, self.remaining.len() + 1);
        Box::new(OdbcRecordBatchIterator::new(
            self.destination.names().to_vec(),
            self.destination.arrow_schema(),
            capacity,
            Arc::new(AtomicBool::new(false)),
            Box::new(move |sender, cancelled| {
                let run = || {
                    self.run(
                        |_, batch| Ok(send_stream_message(sender, cancelled, Ok(batch))),
                        cancelled,
                    )
                    .map(|_| ())
                };
                // A full stream queue must never park a worker needed by
                // another read on ConnectorX's shared pool.
                if workers > 1 {
                    rayon::ThreadPoolBuilder::new()
                        .num_threads(workers)
                        .build()
                        .map_err(anyhow::Error::from)?
                        .install(run)
                } else {
                    run()
                }
            }),
        ))
    }
}

type StreamTask = Box<
    dyn FnOnce(
            &SyncSender<Result<RecordBatch, ConnectorXError>>,
            &AtomicBool,
        ) -> Result<(), OdbcSourceError>
        + Send,
>;

struct OdbcRecordBatchIterator {
    names: Vec<String>,
    arrow_schema: Arc<Schema>,
    receiver: Receiver<Result<RecordBatch, ConnectorXError>>,
    sender: Option<SyncSender<Result<RecordBatch, ConnectorXError>>>,
    worker: Option<thread::JoinHandle<()>>,
    cancelled: Arc<AtomicBool>,
    plan: Option<StreamTask>,
}

impl OdbcRecordBatchIterator {
    fn new(
        names: Vec<String>,
        arrow_schema: Arc<Schema>,
        capacity: usize,
        cancelled: Arc<AtomicBool>,
        plan: StreamTask,
    ) -> Self {
        let (sender, receiver) = sync_channel(capacity);
        Self {
            names,
            arrow_schema,
            receiver,
            sender: Some(sender),
            worker: None,
            cancelled,
            plan: Some(plan),
        }
    }
}

impl Drop for OdbcRecordBatchIterator {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.sender.take();
    }
}

impl RecordBatchIterator for OdbcRecordBatchIterator {
    fn get_schema(&self) -> (RecordBatch, &[String]) {
        (
            RecordBatch::new_empty(Arc::clone(&self.arrow_schema)),
            &self.names,
        )
    }

    fn prepare(&mut self) {
        let Some(plan) = self.plan.take() else {
            return;
        };
        let Some(sender) = self.sender.take() else {
            return;
        };
        let cancelled = Arc::clone(&self.cancelled);
        self.worker = Some(thread::spawn(move || {
            if let Err(error) = plan(&sender, &cancelled) {
                cancelled.store(true, Ordering::Release);
                let _ = sender.send(Err(ConnectorXError::Other(anyhow!(
                    "ODBC Arrow stream worker failed: {error}"
                ))));
            }
        }));
    }

    fn next_batch(&mut self) -> Option<crate::errors::OutResult<RecordBatch>> {
        if self.plan.is_some() {
            self.prepare();
        }
        match self.receiver.recv() {
            Ok(result) => Some(result.map_err(Into::into)),
            Err(_) => self
                .worker
                .take()
                .and_then(|worker| worker.join().err())
                .map(|_| {
                    Err(ConnectorXError::Other(anyhow!("ODBC Arrow stream worker panicked")).into())
                }),
        }
    }
}

fn stream_queue_capacity(max_connections: usize, partition_count: usize) -> usize {
    let active_connections = max_connections.min(partition_count.max(1)).max(1);
    active_connections.saturating_mul(2).clamp(1, 4)
}

fn send_stream_message(
    sender: &SyncSender<Result<RecordBatch, ConnectorXError>>,
    cancelled: &AtomicBool,
    message: Result<RecordBatch, ConnectorXError>,
) -> bool {
    if cancelled.load(Ordering::Acquire) {
        return false;
    }
    match sender.send(message) {
        Ok(()) => true,
        Err(_) => {
            cancelled.store(true, Ordering::Release);
            false
        }
    }
}
