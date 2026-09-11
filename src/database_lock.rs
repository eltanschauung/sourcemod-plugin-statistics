//! Keep schema work and its advisory lock on the same database session.
use mysql::{prelude::Queryable, PooledConn};

// A failed release must not return a still-locked session to the pool.
struct NamedLock {
    conn: Option<PooledConn>,
    name: String,
}

impl NamedLock {
    fn release(&mut self) -> Result<(), String> {
        let Some(mut conn) = self.conn.take() else {
            return Ok(());
        };
        let result: Result<Option<u8>, mysql::Error> = conn.exec_first(
            "SELECT RELEASE_LOCK(CONCAT(?, ':', MD5(DATABASE())))",
            (&self.name,),
        );
        match result {
            Ok(Some(1)) => Ok(()),
            other => {
                // Unwrap removes the physical connection from the pool. Dropping
                // it closes the session (and its locks), including on I/O failure.
                drop(conn.unwrap());
                Err(format!("database named lock release failed: {other:?}"))
            }
        }
    }
}

impl Drop for NamedLock {
    fn drop(&mut self) {
        if let Err(err) = self.release() {
            eprintln!("{err}");
        }
    }
}

pub fn with_named_lock<T>(
    mut conn: PooledConn,
    lock_kind: &str,
    timeout_seconds: u32,
    operation: impl FnOnce(&mut PooledConn) -> Result<T, String>,
) -> Result<Option<T>, String> {
    let acquired: Result<Option<u8>, mysql::Error> = conn.exec_first(
        "SELECT GET_LOCK(CONCAT(?, ':', MD5(DATABASE())), ?)",
        (lock_kind, timeout_seconds),
    );
    match acquired {
        Ok(Some(1)) => {}
        Ok(Some(0)) => return Ok(None),
        other => {
            // An I/O failure may hide a successful GET_LOCK on the server. Never
            // return that possibly locked physical session to the shared pool.
            drop(conn.unwrap());
            return Err(format!("database named lock acquisition failed: {other:?}"));
        }
    }
    let mut locked = NamedLock {
        conn: Some(conn),
        name: lock_kind.to_string(),
    };
    // NamedLock's Drop also releases ownership during unwinding.
    let result = operation(locked.conn.as_mut().expect("owned lock connection"));
    let released = locked.release();
    match result {
        Ok(value) => released.map(|()| Some(value)),
        Err(err) => Err(err),
    }
}
