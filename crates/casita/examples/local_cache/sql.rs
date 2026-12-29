//! Isolate Turso execution from Casita admission, locking and scheduling.
//! Uses its own disposable databases. Never attach to a live repository.
pub mod lookup;
use serde_json::{Value as Json, json};
use std::time::Instant;
use turso::{Builder, Connection, Value};

const NS: &str = "example.eval.v1";
const COUNT: usize = 2048;

fn keys() -> Vec<Vec<u8>> {
    (0..COUNT as u64)
        .map(|i| blake3::hash(&i.to_be_bytes()).as_bytes().to_vec())
        .collect()
}

async fn scalar(db: &Connection, sql: &str) -> i64 {
    db.query(sql, ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap()
}

async fn batch(db: &Connection, keys: &[Vec<u8>], width: usize, op: &str) -> Json {
    let list = |f: fn(usize) -> String| (0..width).map(f).collect::<Vec<_>>().join(",");
    let writes = matches!(op, "insert" | "replace" | "same" | "changed");
    let read = op.starts_with("read");
    let sql = if writes {
        let values = list(|i| format!("(?1,?{},?{})", 2 * i + 2, 2 * i + 3));
        let suffix = match op {
            "insert" => "",
            "replace" => " ON CONFLICT(namespace,key) DO UPDATE SET value=excluded.value",
            _ => {
                " ON CONFLICT(namespace,key) DO UPDATE SET value=excluded.value WHERE value<>excluded.value"
            }
        };
        format!("INSERT INTO records(namespace,key,value) VALUES {values}{suffix}")
    } else if read {
        if width == 1 {
            "SELECT 0,value FROM records WHERE namespace=?1 AND key=?2".into()
        } else {
            let values = list(|i| format!("({i},?{})", i + 2));
            format!(
                "WITH wanted(pos,k) AS (VALUES {values}) SELECT pos,value FROM wanted LEFT JOIN records ON namespace=?1 AND key=k"
            )
        }
    } else if width == 1 {
        "DELETE FROM records WHERE namespace=?1 AND key=?2".into()
    } else {
        let values = list(|i| format!("?{}", i + 2));
        format!("DELETE FROM records WHERE namespace=?1 AND key IN ({values})")
    };
    let plan = if width == 32 || width == 1 {
        let mut rows = db
            .query(
                format!("EXPLAIN QUERY PLAN {sql}"),
                vec![Value::Null; 1 + width * (1 + usize::from(writes))],
            )
            .await
            .unwrap();
        let mut details = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            details.push(row.get::<String>(3).unwrap());
        }
        Some(details)
    } else {
        None
    };
    let start = Instant::now();
    db.execute_batch("BEGIN IMMEDIATE").await.unwrap();
    let begin = start.elapsed();
    let start = Instant::now();
    drop(db.prepare(&sql).await.unwrap());
    let prepare = start.elapsed();
    drop(db.prepare_cached(&sql).await.unwrap());
    let start = Instant::now();
    let mut statement = db.prepare_cached(&sql).await.unwrap();
    let cached = start.elapsed();
    let arguments = |chunk: &[Vec<u8>]| {
        let mut args = Vec::with_capacity(1 + width * (1 + usize::from(writes)));
        args.push(Value::Text(NS.to_owned()));
        for key in chunk {
            args.push(Value::Blob(key.clone()));
            if writes {
                args.push(Value::Blob(vec![key[0] ^ u8::from(op == "changed"); 768]));
            }
        }
        args
    };
    let start = Instant::now();
    for chunk in keys.chunks(width) {
        std::hint::black_box(arguments(chunk));
    }
    let parameter_copy = start.elapsed();
    let cpu = super::cpu_ns();
    let start = Instant::now();
    let mut affected = 0;
    for chunk in keys.chunks(width) {
        let args = arguments(chunk);
        if read {
            let mut rows = statement.query(args).await.unwrap();
            let mut seen = vec![false; width];
            while let Some(row) = rows.next().await.unwrap() {
                let i = row.get::<i64>(0).unwrap() as usize;
                assert!(!seen[i]);
                seen[i] = true;
                if let Some(value) = row.get::<Option<Vec<u8>>>(1).unwrap() {
                    assert_eq!(op, "read-hit");
                    assert_eq!(value.as_slice(), &[chunk[i][0] ^ 1; 768]);
                    affected += 1;
                }
            }
        } else {
            affected += statement.execute(args).await.unwrap();
        }
    }
    let execute = start.elapsed();
    let cpu = super::cpu_ns().zip(cpu).map(|(b, a)| b - a);
    assert_eq!(
        affected,
        if matches!(op, "same" | "delete-miss" | "read-miss") {
            0
        } else {
            COUNT as u64
        },
        "{op} {width}"
    );
    drop(statement);
    let start = Instant::now();
    db.execute_batch("COMMIT").await.unwrap();
    let commit = start.elapsed();
    json!({"operation": op, "width":width, "statements":COUNT/width,
        "parameter_copy_ns":parameter_copy.as_nanos(),"execute_cpu_ns":cpu,"query_plan":plan,
        "begin_ns":begin.as_nanos(),"prepare_ns":prepare.as_nanos(),"cached_ns":cached.as_nanos(),"execute_ns":execute.as_nanos(),
        "commit_ns":commit.as_nanos(),"affected":affected})
}

async fn open(path: &std::path::Path) -> turso::Database {
    let builder = Builder::new_local(path.to_str().unwrap());
    #[cfg(windows)]
    let builder = builder.with_io("experimental_win_iocp");
    builder
        .experimental_multiprocess_wal(true)
        .build()
        .await
        .unwrap()
}

pub async fn run(work: &std::path::Path, reverse: bool) -> Json {
    std::fs::create_dir(work).unwrap();
    let path = work.join("control.sqlite");
    let database = open(&path).await;
    let db = database.connect().unwrap();
    db.execute_batch("PRAGMA synchronous=FULL; CREATE TABLE records(namespace TEXT NOT NULL,key BLOB NOT NULL,value BLOB NOT NULL, PRIMARY KEY(namespace,key))").await.unwrap();
    let checkpoint = scalar(&db, "PRAGMA wal_autocheckpoint").await;
    assert_eq!(scalar(&db, "PRAGMA synchronous").await, 2);
    let mut keys = keys();
    keys.sort_unstable();
    let mut samples = Vec::new();
    let mut widths = [1, 4, 8, 16, 32, 64, 128, 256];
    if reverse {
        widths.reverse();
    }
    for width in widths {
        for op in [
            "read-miss",
            "delete-miss",
            "insert",
            "replace",
            "same",
            "changed",
            "read-hit",
            "delete-hit",
        ] {
            samples.push(batch(&db, &keys, width, op).await);
        }
        assert_eq!(scalar(&db, "SELECT count(*) FROM records").await, 0);
    }
    let mut boundaries = Vec::new();
    for (pages, limit) in [
        (999, 1000),
        (1000, 1000),
        (1001, 1000),
        (1001, 1001),
        (1002, 1001),
        (1900, 2000),
        (1901, 2000),
        (1902, 2000),
        (1903, 2000),
        (1999, 2000),
    ] {
        boundaries.push(checkpoint_boundary(work, pages, limit, false).await);
    }
    // Keep an early dirty-page spill from crossing the checkpoint threshold
    // before we have committed 2,000 distinct pages.
    for pages in [1999, 2000, 2001] {
        boundaries.push(checkpoint_boundary(work, pages, 2000, true).await);
    }
    json!({"rows":COUNT,"wal_autocheckpoint":checkpoint,"samples":samples,"boundaries":boundaries})
}

// A 3 KiB cell occupies a whole leaf. Include the interior pages and the
// changed database header in the target frame count, not just leaf rows.
async fn checkpoint_boundary(
    work: &std::path::Path,
    target: u64,
    limit: u64,
    reserve: bool,
) -> Json {
    let path = work.join(format!("frames-{target}-{limit}-{reserve}.sqlite"));
    let database = open(&path).await;
    let db = database.connect().unwrap();
    db.execute_batch(
        "PRAGMA synchronous=FULL; CREATE TABLE frames(value BLOB); PRAGMA wal_checkpoint(TRUNCATE)",
    )
    .await
    .unwrap();
    let page_size = scalar(&db, "PRAGMA page_size").await as u64;
    assert_eq!(page_size, 4096);
    if reserve {
        db.execute_batch("PRAGMA cache_size=4096").await.unwrap();
        assert_eq!(scalar(&db, "PRAGMA cache_size").await, 4096);
    }
    if limit != 1000 {
        db.execute_batch(format!("PRAGMA wal_autocheckpoint={limit}"))
            .await
            .unwrap();
    }
    assert_eq!(scalar(&db, "PRAGMA wal_autocheckpoint").await as u64, limit);
    assert_eq!(scalar(&db, "PRAGMA synchronous").await, 2);
    let initial = std::fs::metadata(&path).unwrap().len();
    let start = Instant::now();
    db.execute_batch("BEGIN IMMEDIATE").await.unwrap();
    let mut statement = db
        .prepare_cached("INSERT INTO frames VALUES (zeroblob(3000))")
        .await
        .unwrap();
    let mut inserted = 0;
    while (scalar(&db, "PRAGMA page_count").await as u64) < target {
        statement.execute(()).await.unwrap();
        inserted += 1;
        assert!(inserted <= target);
    }
    drop(statement);
    let fill = start.elapsed().as_nanos();
    let spill = std::fs::metadata(path.with_extension("sqlite-wal"))
        .unwrap()
        .len();
    let spilled = spill.saturating_sub(32) / (page_size + 24);
    let cpu = super::cpu_ns();
    let start = Instant::now();
    db.execute_batch("COMMIT").await.unwrap();
    let commit = start.elapsed().as_nanos();
    let commit_cpu = super::cpu_ns().zip(cpu).map(|(b, a)| b - a);
    let database_bytes = std::fs::metadata(&path).unwrap().len();
    let wal_bytes = std::fs::metadata(path.with_extension("sqlite-wal"))
        .unwrap()
        .len();
    let frames = (wal_bytes - 32) / (page_size + 24);
    assert_eq!(frames, target + spilled);
    let cpu = super::cpu_ns();
    let start = Instant::now();
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .await
        .unwrap();
    let checkpoint = start.elapsed().as_nanos();
    let checkpoint_cpu = super::cpu_ns().zip(cpu).map(|(b, a)| b - a);
    assert_eq!(
        std::fs::metadata(path.with_extension("sqlite-wal"))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        scalar(&db, "SELECT count(*) FROM frames WHERE length(value)=3000").await as u64,
        inserted
    );
    assert_eq!(std::fs::metadata(&path).unwrap().len(), page_size * target);
    json!({"frames":frames,"pages":target,"spilled":spilled,"reserve":reserve,"fill_ns":fill,
        "limit":limit,"commit_cpu_ns":commit_cpu,
        "checkpoint_cpu_ns":checkpoint_cpu,"commit_ns":commit,"checkpoint_ns":checkpoint,
        "automatic":database_bytes>initial,"database_bytes":database_bytes,"wal_bytes":wal_bytes})
}
