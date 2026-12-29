//! Wrappers around `odbc_api` that report failed rows and do not panic.
use odbc_api::{
    buffers::ColumnarAnyBuffer,
    handles::{Statement, StatementRef},
    sys::{SQLSetStmtAttr, SqlReturn, StatementAttribute},
    Error, RowSetBuffer, TruncationInfo,
};
use std::{
    ops::{Deref, DerefMut},
    panic::{catch_unwind, AssertUnwindSafe},
};

// These statuses leave no usable data in the bound buffers.
const ROW_DELETED: u16 = 1;
const ROW_NOROW: u16 = 3;
const ROW_ERROR: u16 = 5;

/// Buffer for the rows of a fetch with the status of each row.
///
/// If only some of the rows fail, the fetch succeeds, and the values of those rows are whatever was
/// in the buffer before. `odbc_api` does not look at the statuses.
pub(super) struct RowSet {
    pub buffer: ColumnarAnyBuffer,
    statuses: Vec<u16>,
}

impl RowSet {
    pub fn new(buffer: ColumnarAnyBuffer) -> Self {
        let statuses = vec![0; buffer.row_array_size()];
        Self { buffer, statuses }
    }

    /// Whether the driver failed to read any of the fetched rows.
    pub fn has_failed_row(&self) -> bool {
        self.statuses[..self.buffer.num_rows()]
            .iter()
            .any(|&status| matches!(status, ROW_DELETED | ROW_NOROW | ROW_ERROR))
    }
}

// SAFETY: `buffer` upholds the contract for the columns and the row count. `statuses` has an element
// for every row, and moving `self` does not move them.
unsafe impl RowSetBuffer for RowSet {
    fn bind_type(&self) -> usize {
        self.buffer.bind_type()
    }

    fn row_array_size(&self) -> usize {
        self.buffer.row_array_size()
    }

    fn mut_num_fetch_rows(&mut self) -> &mut usize {
        self.buffer.mut_num_fetch_rows()
    }

    unsafe fn bind_colmuns_to_cursor(&mut self, cursor: StatementRef<'_>) -> Result<(), Error> {
        // SAFETY: the cursor is never unbound from this buffer, so the driver only writes to
        // `statuses` in fetches, which borrow it.
        let result = unsafe {
            SQLSetStmtAttr(
                cursor.as_sys(),
                StatementAttribute::RowStatusPtr,
                self.statuses.as_mut_ptr().cast(),
                0,
            )
        };
        if !matches!(result, SqlReturn::SUCCESS | SqlReturn::SUCCESS_WITH_INFO) {
            return Err(Error::NoDiagnostics {
                function: "SQLSetStmtAttr",
            });
        }
        // SAFETY: the caller upholds the same contract.
        unsafe { self.buffer.bind_colmuns_to_cursor(cursor) }
    }

    fn find_truncation(&self) -> Option<TruncationInfo> {
        self.buffer.find_truncation()
    }
}

/// Drops a connection or cursor without a panic.
///
/// `odbc_api` panics if a driver cannot close them, for example because the server is gone. That
/// would replace the error that the read is about to return.
pub(super) struct Quiet<T>(Option<T>);

impl<T> Quiet<T> {
    pub fn new(value: T) -> Self {
        Self(Some(value))
    }

    pub fn into_inner(mut self) -> T {
        self.0.take().expect("only taken here and in drop")
    }
}

impl<T> Deref for Quiet<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("only taken when consumed")
    }
}

impl<T> DerefMut for Quiet<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.0.as_mut().expect("only taken when consumed")
    }
}

impl<T> Drop for Quiet<T> {
    fn drop(&mut self) {
        let value = self.0.take();
        let _ = catch_unwind(AssertUnwindSafe(|| drop(value)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use odbc_api::buffers::BufferDesc;

    #[test]
    fn only_fetched_rows_can_have_failed() {
        let desc = BufferDesc::I64 { nullable: true };
        let mut rows = RowSet::new(ColumnarAnyBuffer::try_from_descs(3, [desc]).unwrap());
        rows.statuses[2] = ROW_ERROR;
        *rows.mut_num_fetch_rows() = 2;
        assert!(!rows.has_failed_row());
        *rows.mut_num_fetch_rows() = 3;
        assert!(rows.has_failed_row());
    }

    #[test]
    fn deleted_or_missing_rows_must_not_reuse_previous_values() {
        let desc = BufferDesc::I64 { nullable: true };
        let mut rows = RowSet::new(ColumnarAnyBuffer::try_from_descs(1, [desc]).unwrap());
        *rows.mut_num_fetch_rows() = 1;
        for status in [1, 3, 5] {
            // SQL_ROW_DELETED, SQL_ROW_NOROW, SQL_ROW_ERROR
            rows.statuses[0] = status;
            assert!(rows.has_failed_row(), "status {status}");
        }
    }

    #[test]
    fn failing_to_close_does_not_panic() {
        struct Broken;
        impl Drop for Broken {
            fn drop(&mut self) {
                panic!("cannot close");
            }
        }
        drop(Quiet::new(Broken));
    }
}
