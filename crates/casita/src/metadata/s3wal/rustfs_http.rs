// Observe real attempts below the object store retry loop.
mod rustfs_http {
    use super::*;
    use object_store::client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    };
    use std::sync::Mutex;
    use tokio::sync::Notify;

    #[derive(Debug, Default)]
    pub(super) struct Probe {
        pub(super) pause: std::sync::atomic::AtomicBool,
        pub(super) reached: Notify,
        pub(super) resume: Notify,
        pin_gets: AtomicU64,
        pin_puts: AtomicU64,
        pub(super) pack_puts: AtomicU64,
        pub(super) puts: Mutex<Vec<(&'static str, u16)>>,
    }

    impl Probe {
        pub(super) fn client(
            self: &Arc<Self>,
            bucket: &object_store::aws::AmazonS3Builder,
        ) -> Arc<dyn object_store::ObjectStore> {
            Arc::new(
                bucket
                    .clone()
                    .with_http_connector(Connector(self.clone()))
                    .build()
                    .unwrap(),
            )
        }

        pub(super) fn take_pin_counts(&self) -> (u64, u64) {
            (
                self.pin_gets.swap(0, Ordering::Relaxed),
                self.pin_puts.swap(0, Ordering::Relaxed),
            )
        }
    }

    #[derive(Clone, Debug)]
    struct Connector(Arc<Probe>);

    #[derive(Debug)]
    struct Service {
        client: HttpClient,
        probe: Arc<Probe>,
    }

    impl HttpConnector for Connector {
        fn connect(
            &self,
            options: &object_store::ClientOptions,
        ) -> object_store::Result<HttpClient> {
            Ok(HttpClient::new(Service {
                client: ReqwestConnector::default().connect(options)?,
                probe: self.0.clone(),
            }))
        }
    }

    #[async_trait::async_trait]
    impl HttpService for Service {
        async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
            let path = req.uri().path();
            if path.ends_with("/state/online-pins-v1") {
                match req.method().as_str() {
                    "GET" => self.probe.pin_gets.fetch_add(1, Ordering::Relaxed),
                    "PUT" => self.probe.pin_puts.fetch_add(1, Ordering::Relaxed),
                    _ => return self.client.execute(req).await,
                };
                return self.client.execute(req).await;
            }
            let kind = if req.method() != "PUT" {
                return self.client.execute(req).await;
            } else if path.contains("/payloads/packs/b3/") {
                self.probe.pack_puts.fetch_add(1, Ordering::Relaxed);
                return self.client.execute(req).await;
            } else if path.ends_with("/state/manifest/MANIFEST") {
                // Leave the uploaded fragment available for a peer to recover.
                if self.probe.pause.swap(false, Ordering::SeqCst) {
                    self.probe.reached.notify_one();
                    self.probe.resume.notified().await;
                }
                "manifest"
            } else if path.contains("/state/log/") && path.ends_with(".s3wal") {
                "fragment"
            } else {
                return self.client.execute(req).await;
            };
            // Include failed transport attempts even if object_store retries them.
            let response = self.client.execute(req).await;
            let status = response.as_ref().map_or(0, |r| r.status().as_u16());
            self.probe.puts.lock().unwrap().push((kind, status));
            response
        }
    }
}
