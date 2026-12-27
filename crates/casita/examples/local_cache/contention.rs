//! Two writers race a conditional batch, then publish disjoint ranges while a
//! reader checks atomic visibility. The same worker also runs in a child.
use super::*;

async fn writer(repo: &Repository, path: &Path, id: usize, n: usize) -> Value {
    std::fs::write(path.join(format!("ready{id}")), []).unwrap();
    let start = Instant::now();
    while !path.join(format!("ready{}", 1 - id)).exists() {
        assert!(
            start.elapsed().as_secs() < 30,
            "other writer did not arrive"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    let timer = Timer::start();
    let changes_for = |i| changes(i, 256, id as u8);
    let result = repo
        .commit_cache(
            vec![MetadataCheck::Record {
                key: key(0),
                expected: None,
            }],
            (0..n).flat_map(changes_for).collect(),
        )
        .await
        .unwrap();
    let mut sample = timer.finish(path, "race", n);
    sample["won"] = json!(matches!(result, MetadataCommitResult::Committed { .. }));
    let mut samples = vec![sample];
    for round in 0..8 {
        let start = n * (1 + 2 * round + id);
        let input = (start..start + n).flat_map(changes_for).collect();
        let timer = Timer::start();
        assert!(matches!(
            repo.commit_cache(vec![], input).await.unwrap(),
            MetadataCommitResult::Committed { .. }
        ));
        samples.push(timer.finish(path, "writer", n));
    }
    json!({"samples":samples})
}

pub async fn run(path: &Path, n: usize, mode: &str) -> Value {
    let repo = Repository::local(path).await.unwrap();
    if mode == "child" {
        return writer(&repo, path, 1, n).await;
    }
    let held = repo.metadata_reader().await.unwrap();
    let peer = async {
        if mode == "threads" {
            return writer(&repo, path, 1, n).await;
        }
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg(path)
            .arg("child")
            .arg(n.to_string())
            .args(["0", "1"])
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let reader = async {
        let mut reads = 0;
        for group in 0..17 {
            let keys: Vec<_> = (group * n..(group + 1) * n).map(key).collect();
            let batch = repo.get(&keys).await.unwrap();
            assert!(batch.iter().all(Option::is_none) || batch.iter().all(Option::is_some));
            reads += 1;
        }
        reads
    };
    let (a, b, reads) = tokio::join!(writer(&repo, path, 0, n), peer, reader);
    let won = a["samples"][0]["won"].as_bool().unwrap();
    assert_ne!(won, b["samples"][0]["won"].as_bool().unwrap());
    assert_eq!(held.get(&[key(0)]).await.unwrap(), [None]);
    let initial = held.generation().unwrap().get();
    drop(held);
    for group in 0..17 {
        let version = if group == 0 {
            u8::from(!won)
        } else {
            ((group - 1) % 2) as u8
        };
        let indices = group * n..(group + 1) * n;
        let got = repo
            .get(&indices.clone().map(key).collect::<Vec<_>>())
            .await
            .unwrap();
        assert_eq!(got.len(), n);
        for (i, v) in indices.zip(got) {
            assert_eq!(v, Some(value(i, 256, version)));
        }
    }
    assert_eq!(
        repo.metadata_reader()
            .await
            .unwrap()
            .generation()
            .unwrap()
            .get(),
        initial + 17
    );
    repo.flush().await.unwrap();
    let samples: Vec<_> = [&a, &b]
        .into_iter()
        .flat_map(|x| x["samples"].as_array().unwrap())
        .collect();
    json!({"samples":samples,"concurrent_reads":reads})
}
