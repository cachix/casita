//! Exercise the S3 client's error mapping without a server or credentials.

use super::*;
use object_store::{
    ClientOptions, RetryConfig,
    aws::AmazonS3Builder,
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Empty,
    Nonempty,
    MissingOnHead,
    DeniedOnHead,
    DeniedOnGet,
    ServiceUnavailable,
    ConnectionFailure(io::ErrorKind),
}

#[derive(Debug, Clone)]
struct Transport {
    scenario: Scenario,
    heads: Arc<AtomicUsize>,
}

impl HttpConnector for Transport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait]
impl HttpService for Transport {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let mut response = HttpResponse::new(Bytes::new().into());
        match request.method().as_str() {
            "GET" => {
                assert_eq!(
                    request.headers()["range"].to_str().unwrap(),
                    format!("bytes=0-{}", pages::FLAT_MANIFEST_BYTES - 1)
                );
                if let Scenario::ConnectionFailure(kind) = self.scenario {
                    return Err(HttpError::new(
                        HttpErrorKind::Connect,
                        io::Error::from(kind),
                    ));
                }
                let status: u16 = match self.scenario {
                    Scenario::DeniedOnGet => 403,
                    Scenario::ServiceUnavailable => 503,
                    _ => 416,
                };
                *response.status_mut() = status.try_into().unwrap();
            }
            "HEAD" => {
                self.heads.fetch_add(1, Ordering::SeqCst);
                let (status, length): (u16, &str) = match self.scenario {
                    Scenario::Empty => (200, "0"),
                    Scenario::Nonempty => (200, "8"),
                    Scenario::MissingOnHead => (404, "0"),
                    Scenario::DeniedOnHead | Scenario::ServiceUnavailable => (403, "0"),
                    Scenario::DeniedOnGet | Scenario::ConnectionFailure(_) => {
                        panic!("unexpected diagnostic HEAD")
                    }
                };
                *response.status_mut() = status.try_into().unwrap();
                response
                    .headers_mut()
                    .insert("content-length", length.parse().unwrap());
            }
            method => panic!("unexpected S3 method {method}"),
        }
        Ok(response)
    }
}

#[tokio::test]
async fn only_a_confirmed_empty_object_turns_range_rejection_into_damage() {
    for scenario in [
        Scenario::Empty,
        Scenario::Nonempty,
        Scenario::MissingOnHead,
        Scenario::DeniedOnHead,
        Scenario::DeniedOnGet,
        Scenario::ServiceUnavailable,
        Scenario::ConnectionFailure(io::ErrorKind::ConnectionReset),
        Scenario::ConnectionFailure(io::ErrorKind::UnexpectedEof),
        Scenario::ConnectionFailure(io::ErrorKind::InvalidData),
        Scenario::ConnectionFailure(io::ErrorKind::NotFound),
    ] {
        let heads = Arc::new(AtomicUsize::new(0));
        let s3 = AmazonS3Builder::new()
            .with_bucket_name("manifest-tests")
            .with_skip_signature(true)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(Transport {
                scenario,
                heads: heads.clone(),
            })
            .build()
            .unwrap();
        let store = ChunkedBlobStore::new(Arc::new(s3), Path::default(), 16384);
        let id = BlobId::new(blake3::hash(b"payload").into());
        let Err(error) = store.open_verified(&id, 7).await else {
            panic!("accepted {scenario:?}");
        };
        let expected_heads = match scenario {
            Scenario::DeniedOnGet | Scenario::ConnectionFailure(_) => 0,
            Scenario::ServiceUnavailable => {
                // The diagnostic's 403 must not replace the GET's 503.
                assert!(error.to_string().contains("503"), "{error}");
                1
            }
            Scenario::Empty => 1,
            Scenario::Nonempty | Scenario::MissingOnHead | Scenario::DeniedOnHead => {
                // A missing or denied HEAD must not replace the original range error.
                assert!(error.to_string().contains("416"), "{error}");
                1
            }
        };
        assert_eq!(heads.load(Ordering::SeqCst), expected_heads, "{scenario:?}");
        assert_eq!(
            crate::blob::is_damaged_payload_error(&error),
            scenario == Scenario::Empty,
            "{scenario:?}"
        );
    }
}
