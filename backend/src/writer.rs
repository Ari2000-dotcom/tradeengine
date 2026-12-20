//! The one place that writes to the database. Everyone hands it a job and waits for the answer; it runs all the
//! jobs that are waiting inside one transaction, so a thousand callers cost about as much as one.
//!
//! - A caller hears "done" only after the transaction holding its job is committed, so the next read sees it.
//! - A job that fails or panics is undone by itself; the others in the same group are unaffected.
//! - A group with a `durable` job in it is flushed to the disk before anyone is answered. That is used for the
//!   record of an order, which must survive a power cut; status updates can be read again from the broker.
use anyhow::{anyhow, Context, Result};
use rusqlite::Connection;
use std::{panic::{catch_unwind, AssertUnwindSafe}, sync::mpsc, thread::JoinHandle};

/// Most jobs saved in one go.
const GROUP: usize = 1000;

/// Told how the commit went.
type Answer = Box<dyn FnOnce(Result<(), &str>) + Send>;
struct Job {
    durable: bool,
    /// Given the connection inside the group's transaction, or why there is none.
    run: Box<dyn FnOnce(Result<&Connection, &str>) -> Answer + Send>,
}

pub struct Writer {
    jobs: Option<mpsc::Sender<Job>>,
    thread: Option<JoinHandle<()>>,
}

impl Writer {
    pub fn start(conn: Connection) -> Result<Self> {
        let (jobs, waiting) = mpsc::channel();
        let thread = std::thread::Builder::new().name("db-writer".into()).spawn(move || serve(conn, waiting)).context("could not start the database writer")?;
        Ok(Self { jobs: Some(jobs), thread: Some(thread) })
    }

    /// Runs `work` on the writer's connection and returns once it is committed. `work` must not call the writer.
    pub fn write<T: Send + 'static>(&self, durable: bool, work: impl FnOnce(&Connection) -> Result<T> + Send + 'static) -> Result<T> {
        self.write_then(durable, work, |_| {})
    }

    /// As `write`, with `after` run once the job is committed: on the writer's thread, so in commit order, and
    /// before the caller is answered.
    pub fn write_then<T: Send + 'static>(&self, durable: bool, work: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
        after: impl FnOnce(&T) + Send + 'static) -> Result<T> {
        let (answer, reply) = mpsc::sync_channel(1);
        self.submit(durable, work, after, move |result| { let _ = answer.send(result); })?;
        reply.recv().context("the database writer has stopped")?
    }

    /// As `write_then`, for async callers: they wait without holding a thread, so other orders go on meanwhile.
    pub async fn write_later<T: Send + 'static>(&self, durable: bool, work: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
        after: impl FnOnce(&T) + Send + 'static) -> Result<T> {
        let (answer, reply) = tokio::sync::oneshot::channel();
        self.submit(durable, work, after, move |result| { let _ = answer.send(result); })?;
        reply.await.context("the database writer has stopped")?
    }

    /// Queues a job; it is saved whether or not anyone still waits for the answer.
    fn submit<T: Send + 'static>(&self, durable: bool, work: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
        after: impl FnOnce(&T) + Send + 'static, answer: impl FnOnce(Result<T>) + Send + 'static) -> Result<()> {
        let run = Box::new(move |conn: Result<&Connection, &str>| -> Answer {
            let result = match conn {
                Ok(conn) => by_itself(conn, work),
                Err(e) => Err(anyhow!("not saved: {e}")),
            };
            Box::new(move |committed: Result<(), &str>| {
                let result = match committed { Ok(()) => result, Err(e) => Err(anyhow!("not saved: {e}")) };
                if let Ok(value) = &result {
                    if catch_unwind(AssertUnwindSafe(|| after(value))).is_err() { tracing::error!("could not bring the orders in memory up to date"); }
                }
                answer(result);
            })
        });
        self.jobs.as_ref().and_then(|jobs| jobs.send(Job { durable, run }).ok()).context("the database writer has stopped")
    }
}

impl Drop for Writer {
    /// Saves what is still waiting and closes the database.
    fn drop(&mut self) {
        self.jobs.take();
        if let Some(thread) = self.thread.take() { let _ = thread.join(); }
    }
}

/// One job inside the group's transaction, undone on its own if it fails.
fn by_itself<T>(conn: &Connection, work: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    conn.execute_batch("SAVEPOINT job")?;
    let result = catch_unwind(AssertUnwindSafe(|| work(conn))).unwrap_or_else(|_| Err(anyhow!("writing to the database failed unexpectedly")));
    if result.is_err() { conn.execute_batch("ROLLBACK TO job")?; }
    conn.execute_batch("RELEASE job")?;
    result
}

fn serve(conn: Connection, waiting: mpsc::Receiver<Job>) {
    let mut flushing = false;
    while let Ok(first) = waiting.recv() {
        let mut group = vec![first];
        group.extend(waiting.try_iter().take(GROUP - 1));
        // Can only be set between transactions.
        let durable = group.iter().any(|j| j.durable);
        let prepared = if durable == flushing { Ok(()) } else {
            conn.execute_batch(if durable { "PRAGMA synchronous=FULL" } else { "PRAGMA synchronous=NORMAL" }).map(|()| flushing = durable)
        };
        let begun = prepared.and_then(|()| conn.execute_batch("BEGIN IMMEDIATE")).map_err(|e| e.to_string());
        let answers: Vec<Answer> = group.into_iter().map(|job| (job.run)(match &begun {
            Err(e) => Err(e),
            // Some errors (a full disk) undo the whole transaction; nothing more may be written as if inside it.
            Ok(()) if conn.is_autocommit() => Err("the transaction was lost"),
            Ok(()) => Ok(&conn),
        })).collect();
        let committed = begun.and_then(|()| conn.execute_batch("COMMIT").map_err(|e| {
            let _ = conn.execute_batch("ROLLBACK");
            e.to_string()
        }));
        if let Err(e) = &committed { tracing::error!("could not save to the database: {e}"); }
        for answer in answers { answer(committed.as_ref().map(|_| ()).map_err(String::as_str)); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn table(path: &str) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)").unwrap();
        conn
    }
    fn count(w: &Writer) -> i64 { w.write(false, |c| Ok(c.query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))?)).unwrap() }
    fn add(w: &Writer, durable: bool, v: String) -> Result<i64> {
        w.write(durable, move |c| { c.execute("INSERT INTO t(v) VALUES(?)", [v])?; Ok(c.last_insert_rowid()) })
    }

    #[test]
    fn many_callers_each_get_their_own_answer_and_all_of_it_is_kept() {
        let path = std::env::temp_dir().join(format!("te-writer-{}.db", uuid::Uuid::new_v4()));
        let writer = Arc::new(Writer::start(table(path.to_str().unwrap())).unwrap());
        let callers: Vec<_> = (0..32).map(|t| {
            let writer = writer.clone();
            std::thread::spawn(move || (0..200).map(|n| add(&writer, n % 50 == 0, format!("{t}-{n}")).unwrap()).collect::<Vec<_>>())
        }).collect();
        let mut ids: Vec<i64> = callers.into_iter().flat_map(|c| c.join().unwrap()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!((ids.len(), count(&writer)), (6400, 6400));
        drop(writer);
        assert_eq!(count(&Writer::start(table(path.to_str().unwrap())).unwrap()), 6400, "still there after closing");
        for end in ["", "-wal", "-shm"] { let _ = std::fs::remove_file(format!("{}{end}", path.display())); }
    }

    #[test]
    fn a_job_that_fails_or_panics_is_undone_alone_and_the_writer_carries_on() {
        let writer = Arc::new(Writer::start(table(":memory:")).unwrap());
        add(&writer, false, "a".into()).unwrap();
        assert!(add(&writer, false, "a".into()).is_err(), "the same value twice");
        // Half done, then refused: the half is undone.
        let half: Result<()> = writer.write(false, |c| { c.execute("INSERT INTO t(v) VALUES('b')", [])?; Err(anyhow!("no")) });
        assert!(half.is_err());
        let broken: Result<()> = writer.write(true, |c| { c.execute("INSERT INTO t(v) VALUES('c')", [])?; panic!("boom") });
        assert!(broken.is_err());
        add(&writer, false, "d".into()).unwrap();
        assert_eq!(count(&writer), 2);
    }
}
