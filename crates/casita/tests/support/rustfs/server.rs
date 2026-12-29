//! RustFS server shared by the metadata and application tests.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub struct Rustfs {
    pub(crate) data: tempfile::TempDir,
    log: tempfile::NamedTempFile,
    child: Child,
    api: UdpSocket,
    _console: UdpSocket,
}

// RustFS can share a TCP port with another RustFS process. Even a successful
// health check can then come from the wrong server. Keep the matching UDP
// address exclusively bound across the TCP handoff and until the child exits.
// No traffic is sent over UDP.
pub(super) fn reserve_port() -> (UdpSocket, TcpListener) {
    // Choose the UDP port first so competing fixtures never even probe a
    // reserved TCP port while its child is starting.
    let mut attempts = 0;
    loop {
        attempts += 1;
        let reservation = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = reservation.local_addr().unwrap();
        let error = match TcpListener::bind(address) {
            Ok(listener) => return (reservation, listener),
            Err(error) => error,
        };
        // Windows can exclude a TCP port that is available for UDP.
        let unavailable = matches!(
            error.kind(),
            io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
        );
        if !unavailable || attempts == 64 {
            panic!("probe RustFS TCP address {address} after {attempts} attempts: {error}");
        }
    }
}

impl Rustfs {
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.api.local_addr().unwrap())
    }

    fn log_tail(log: &tempfile::NamedTempFile) -> String {
        let read = || -> std::io::Result<Vec<u8>> {
            let mut file = log.reopen()?;
            let length = file.metadata()?.len();
            file.seek(SeekFrom::Start(length.saturating_sub(64 * 1024)))?;
            let mut bytes = Vec::new();
            file.take(64 * 1024).read_to_end(&mut bytes)?;
            Ok(bytes)
        };
        match read() {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(error) => format!("could not read RustFS log: {error}"),
        }
    }

    fn ready(address: SocketAddr) -> bool {
        let Ok(mut stream) = TcpStream::connect_timeout(&address, Duration::from_millis(100))
        else {
            return false;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
        let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
        if stream
            .write_all(
                b"GET /minio/health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .is_err()
        {
            return false;
        }
        let mut response = [0_u8; 32];
        stream
            .read(&mut response)
            .is_ok_and(|read| response[..read].starts_with(b"HTTP/1.1 200"))
    }

    pub fn start() -> Self {
        let data = tempfile::tempdir().unwrap();
        let log = tempfile::NamedTempFile::new().unwrap();
        let (api, api_probe) = reserve_port();
        let (console, console_probe) = reserve_port();
        let address = api.local_addr().unwrap();
        std::fs::create_dir(data.path().join("objects")).unwrap();
        let mut command = Command::new("rustfs");
        command
            .arg("server")
            .arg(data.path().join("objects"))
            .arg("--address")
            .arg(address.to_string())
            .arg("--console-address")
            .arg(console.local_addr().unwrap().to_string())
            .env("RUSTFS_ACCESS_KEY", "minio")
            .env("RUSTFS_SECRET_KEY", "minio123")
            .env("RUSTFS_OBS_LOG_STDOUT_ENABLED", "true")
            .env("RUSTFS_OBS_LOGGER_LEVEL", "info")
            .env_remove("RUSTFS_OBS_LOG_DIRECTORY")
            .stdout(Stdio::from(log.as_file().try_clone().unwrap()))
            .stderr(Stdio::from(log.as_file().try_clone().unwrap()));
        // Keep both TCP ports bound until the child can take over. The UDP
        // reservations stay with the server throughout startup and shutdown.
        drop((api_probe, console_probe));
        let mut server = Self {
            child: command.spawn().expect("rustfs from devenv.nix must start"),
            api,
            _console: console,
            data,
            log,
        };
        // A cold start on Windows can take well over ten seconds.
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if let Some(status) = server.child.try_wait().unwrap() {
                panic!("RustFS exited before readiness on {address}: {status}");
            }
            if Self::ready(address) {
                return server;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!("RustFS did not become ready on {address} within sixty seconds");
    }
}

impl Drop for Rustfs {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking() {
            eprintln!(
                "RustFS server log for {:?} (last 64 KiB):\n{}",
                self.data.path(),
                Self::log_tail(&self.log)
            );
        }
    }
}
