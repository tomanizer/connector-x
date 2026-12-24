use super::*;

#[test]
fn mismatched_buffer_types_do_not_become_strings() {
    let result = OdbcTypeSystem::Varchar(false).build_arrow_array::<OdbcSourceError>(
        AnySlice::I64(&[42]),
        1,
        0,
        Some("text"),
        false,
        false,
    );
    assert!(result.is_err(), "a wrong binding must not coerce the value");
}

fn test_stream(capacity: usize, cancelled: Arc<AtomicBool>) -> OdbcRecordBatchIterator {
    OdbcRecordBatchIterator::new(
        Vec::new(),
        Arc::new(Schema::empty()),
        capacity,
        cancelled,
        Box::new(|_, _| Ok(())),
    )
}

#[test]
fn stream_queue_capacity_is_bounded_by_active_connections() {
    assert_eq!(stream_queue_capacity(1, 1), 2);
    assert_eq!(stream_queue_capacity(4, 2), 4);
    assert_eq!(stream_queue_capacity(100, 100), 4);
}

#[test]
fn record_batch_iterator_uses_bounded_channel() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let iterator = test_stream(1, cancelled);
    let sender = iterator.sender.as_ref().unwrap();
    let schema = Arc::new(Schema::empty());

    sender
        .try_send(Ok(RecordBatch::new_empty(Arc::clone(&schema))))
        .unwrap();
    assert!(matches!(
        sender.try_send(Ok(RecordBatch::new_empty(schema))),
        Err(std::sync::mpsc::TrySendError::Full(_))
    ));
}

#[test]
fn dropping_record_batch_iterator_cancels_and_disconnects_sender() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let iterator = test_stream(1, Arc::clone(&cancelled));
    let sender = iterator.sender.as_ref().unwrap().clone();

    drop(iterator);

    assert!(cancelled.load(Ordering::Acquire));
    assert!(sender
        .send(Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))))
        .is_err());
}

#[test]
fn producer_error_after_batch_is_not_eof() {
    let mut iter = test_stream(2, Arc::new(AtomicBool::new(false)));
    iter.plan.take();
    let sender = iter.sender.take().unwrap();
    sender
        .send(Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))))
        .unwrap();
    sender
        .send(Err(ConnectorXError::Other(anyhow!("injected"))))
        .unwrap();
    drop(sender);
    assert!(iter.next_batch().unwrap().is_ok());
    assert!(iter
        .next_batch()
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("injected"));
    assert!(iter.next_batch().is_none());
}

#[test]
fn worker_panic_is_reported_once() {
    let mut iter = test_stream(1, Arc::new(AtomicBool::new(false)));
    iter.plan.take();
    iter.sender.take();
    iter.worker = Some(thread::spawn(|| panic!("injected")));
    assert!(iter.next_batch().unwrap().is_err());
    assert!(iter.next_batch().is_none());
}

#[test]
fn slow_reader_drop_releases_blocked_sender_and_permit() {
    let cancel = Arc::new(AtomicBool::new(false));
    let limiter = OdbcConnectionLimiter::new(1);
    let iter = test_stream(1, cancel.clone());
    let tx = iter.sender.as_ref().unwrap().clone();
    let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
    tx.send(Ok(empty.clone())).unwrap();
    let permit = limiter.acquire();
    let (done, rx) = std::sync::mpsc::channel();
    let worker = thread::spawn(move || {
        assert!(tx.send(Ok(empty)).is_err());
        drop(permit);
        done.send(()).unwrap();
    });
    drop(iter);
    rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
    worker.join().unwrap();
    assert!(cancel.load(Ordering::Acquire));
    assert_eq!(*limiter.lock_active_connections(), 0);
}

#[test]
fn empty_stream_worker_is_joined_after_channel_closes() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut iterator = test_stream(1, cancelled);

    iterator.prepare();
    assert!(iterator.worker.is_some());
    assert!(iterator.next_batch().transpose().unwrap().is_none());
    assert!(iterator.worker.is_none());
}
