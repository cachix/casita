//! Compare indexed point lookup shapes on the pinned engine. Count all rows
//! crossing the driver boundary, including missing keys in the outer join.
use super::{COUNT, NS, open, scalar};
use crate::cpu_ns;
use serde_json::{Value as Json, json};
use std::time::Instant;
use turso::Value;

fn statement(shape: &str, width: usize) -> String {
    if shape == "union" {
        return (0..width)
            .map(|i| {
                format!(
                    "SELECT {i},value FROM records WHERE namespace=?1 AND key=?{}",
                    i + 2
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
    }
    let values = (0..width)
        .map(|i| format!("({i},?{})", i + 2))
        .collect::<Vec<_>>()
        .join(",");
    let join = match shape {
        "left" => "LEFT JOIN records ON",
        "cross" => "CROSS JOIN records WHERE",
        _ => unreachable!(),
    };
    format!(
        "WITH wanted(pos,k) AS (VALUES {values}) SELECT pos,value FROM wanted {join} namespace=?1 AND key=k"
    )
}

pub async fn run(path: &std::path::Path, reverse: bool) -> Json {
    std::fs::create_dir(path).unwrap();
    let db = open(&path.join("lookup.sqlite")).await;
    let conn = db.connect().unwrap();
    conn.execute_batch(
        "PRAGMA synchronous=FULL;
         CREATE TABLE records(namespace TEXT NOT NULL,key BLOB NOT NULL,value BLOB NOT NULL,
                              PRIMARY KEY(namespace,key));
         BEGIN IMMEDIATE;",
    )
    .await
    .unwrap();
    let key = |i: usize| blake3::hash(&(i as u64).to_le_bytes()).as_bytes().to_vec();
    let mut insert = conn
        .prepare("INSERT INTO records VALUES (?1,?2,?3)")
        .await
        .unwrap();
    for i in 0..COUNT {
        let bytes = key(i);
        insert
            .execute(turso::params![NS, bytes.clone(), bytes.repeat(24)])
            .await
            .unwrap();
    }
    drop(insert);
    conn.execute_batch("COMMIT; BEGIN DEFERRED;").await.unwrap();
    assert_eq!(scalar(&conn, "PRAGMA synchronous").await, 2);
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM records").await,
        COUNT as i64
    );
    let mut shapes = ["left", "cross", "union"];
    if reverse {
        shapes.reverse();
    }
    let mut samples = Vec::new();
    for width in [16, 32, 64] {
        for shape in shapes {
            let sql = statement(shape, width);
            let mut rows = conn
                .query(
                    format!("EXPLAIN QUERY PLAN {sql}"),
                    vec![Value::Null; width + 1],
                )
                .await
                .unwrap();
            let mut details = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                details.push(row.get::<String>(3).unwrap());
            }
            drop(rows);
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("SEARCH records") && d.contains("namespace=? AND key=?")),
                "{details:?}"
            );
            assert!(
                !details.iter().any(|d| d.contains("SCAN records")),
                "{details:?}"
            );
            let prep = Instant::now();
            let mut stmt = conn.prepare_cached(&sql).await.unwrap();
            let prepare = prep.elapsed();
            for workload in ["miss", "mixed", "hit"] {
                let keys: Vec<_> = (0..COUNT)
                    .map(|i| {
                        let hit = workload == "hit" || (workload == "mixed" && i % 2 == 0);
                        (key(if hit { i } else { i + COUNT }), hit)
                    })
                    .collect();
                let mut returned = 0;
                let mut hits = 0;
                let before = cpu_ns();
                let start = Instant::now();
                for chunk in keys.chunks(width) {
                    let mut args = Vec::with_capacity(width + 1);
                    args.push(Value::Text(NS.to_owned()));
                    args.extend(chunk.iter().map(|(k, _)| Value::Blob(k.clone())));
                    let mut rows = stmt.query(args).await.unwrap();
                    let mut seen = 0u64;
                    while let Some(row) = rows.next().await.unwrap() {
                        let i = row.get::<i64>(0).unwrap() as usize;
                        let (key, hit) = &chunk[i];
                        assert_eq!(seen & (1 << i), 0);
                        seen |= 1 << i;
                        let value = row.get::<Option<Vec<u8>>>(1).unwrap();
                        assert_eq!(value.is_some(), *hit);
                        if let Some(value) = value {
                            assert_eq!(value.len(), 768);
                            assert!(value.chunks_exact(32).all(|part| part == key));
                            hits += 1;
                        }
                        returned += 1;
                    }
                }
                let elapsed = start.elapsed();
                let cpu = cpu_ns().zip(before).map(|(after, before)| after - before);
                assert_eq!(hits, keys.iter().filter(|(_, hit)| *hit).count());
                assert_eq!(returned, if shape == "left" { COUNT } else { hits });
                samples.push(
                    json!({"operation":format!("{shape}-{workload}"),"width":width,
                    "records":COUNT,"statements":COUNT/width,"returned":returned,"hits":hits,
                    "query_plan":details,"prepare_ns":prepare.as_nanos(),
                    "execute_cpu_ns":cpu,"execute_ns":elapsed.as_nanos()}),
                );
            }
        }
    }
    conn.execute_batch("ROLLBACK;").await.unwrap();
    conn.execute_batch("PRAGMA query_only = true;")
        .await
        .unwrap();
    let mut controls = Vec::new();
    for cached in [reverse, !reverse] {
        controls.push(transactions(&conn, cached).await);
    }
    json!({"samples":samples, "transactions":controls})
}

// Hold the lookup constant while varying only the two transaction statements.
async fn transactions(conn: &turso::Connection, cached: bool) -> Json {
    let mut read = conn
        .prepare_cached("SELECT 1 FROM records LIMIT 1")
        .await
        .unwrap();
    let execute = async |sql: &str| {
        if cached {
            conn.prepare_cached(sql)
                .await
                .unwrap()
                .execute(())
                .await
                .unwrap();
        } else {
            conn.execute_batch(sql).await.unwrap();
        }
    };
    let before = cpu_ns();
    let start = Instant::now();
    for _ in 0..COUNT {
        execute("BEGIN DEFERRED TRANSACTION;").await;
        assert!(!conn.is_autocommit().unwrap());
        let mut rows = read.query(()).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1
        );
        drop(rows);
        execute("ROLLBACK;").await;
        assert!(conn.is_autocommit().unwrap());
    }
    let elapsed = start.elapsed();
    let cpu = cpu_ns().zip(before).map(|(after, before)| after - before);
    json!({"cached":cached, "transactions":COUNT, "execute_ns":elapsed.as_nanos(),"execute_cpu_ns":cpu})
}
