//! Count attempts below object_store's retry loop, including misses and conflicts.
use async_trait::async_trait;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Default)]
struct Ledger {
    phase: &'static str,
    attempts: usize,
    counts: BTreeMap<(&'static str, String, String, u16), usize>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Requests(Arc<Mutex<Ledger>>);

impl Requests {
    pub(super) fn phase(&self, phase: &'static str) {
        self.0.lock().unwrap().phase = phase;
    }

    pub(super) fn report(&self) {
        let ledger = self.0.lock().unwrap();
        // CreateBucket is the only SDK call. It succeeded with retries disabled.
        println!("bucket-attempts {}", ledger.attempts + 1);
        println!("bucket create PUT bucket sdk 1");
        for ((phase, operation, family, status), count) in &ledger.counts {
            println!("bucket {phase} {operation} {family} {status} {count}");
        }
    }
}

#[derive(Debug)]
struct Service {
    client: HttpClient,
    requests: Requests,
}

impl HttpConnector for Requests {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Service {
            client: ReqwestConnector::default().connect(options)?,
            requests: self.clone(),
        }))
    }
}

#[async_trait]
impl HttpService for Service {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        // Attribute each attempt at dispatch, even if a background release
        // finishes during another phase. Never emit signed URLs or digests.
        let phase = {
            let mut ledger = self.requests.0.lock().unwrap();
            ledger.attempts += 1;
            ledger.phase
        };
        let list = req.method() == "GET"
            && req
                .uri()
                .query()
                .is_some_and(|q| q.split('&').any(|p| p.starts_with("list-type=")));
        let operation = if list { "LIST" } else { req.method().as_str() }.to_owned();
        let family = if list {
            "inventory".to_owned()
        } else if req.method() == "POST" && req.uri().query() == Some("delete") {
            "multi-delete".to_owned()
        } else {
            // Path-style /bucket/pack-index/writer/{state,payloads}/kind/...
            req.uri()
                .path()
                .split('/')
                .skip(4)
                .take(2)
                .collect::<Vec<_>>()
                .join("/")
        };
        let response = self.client.execute(req).await;
        let status = response.as_ref().map_or(0, |r| r.status().as_u16());
        let mut ledger = self.requests.0.lock().unwrap();
        *ledger
            .counts
            .entry((phase, operation, family, status))
            .or_default() += 1;
        response
    }
}
