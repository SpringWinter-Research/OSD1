use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let command = std::env::args().nth(1);
    if command.as_deref() == Some("health") {
        return check_health();
    }
    // `set_var` has to run before the runtime starts any other thread.
    if command.as_deref() == Some("new") {
        prepare_new()?;
    }
    let announce = command.as_deref() == Some("new");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        if announce {
            osd1_server::run_announcing().await
        } else {
            osd1_server::run().await
        }
    })
}

fn prepare_new() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("OSD1_DB_PATH")
        .ok()
        .filter(|value| !value.is_empty())
        .is_none()
    {
        let id = random_hex()?;
        let dir = Path::new("./data").join(id);
        create_private_dir(&dir)?;
        let db = dir.join("osd1.db");
        // Safety: this process has not started the runtime or any other thread.
        unsafe {
            std::env::set_var("OSD1_DB_PATH", &db);
        }
    }
    if std::env::var("OSD1_HTTP_ADDR")
        .ok()
        .filter(|value| !value.is_empty())
        .is_none()
    {
        // Safety: this process has not started the runtime or any other thread.
        unsafe {
            std::env::set_var("OSD1_HTTP_ADDR", "127.0.0.1:0");
        }
    }
    Ok(())
}

#[cfg(unix)]
fn random_hex() -> std::io::Result<String> {
    let mut bytes = [0u8; 8];
    let mut file = std::fs::File::open("/dev/urandom")?;
    file.read_exact(&mut bytes)?;
    let mut hex = String::with_capacity(16);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok(hex)
}

#[cfg(not(unix))]
fn random_hex() -> std::io::Result<String> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "osd1 new needs /dev/urandom",
    ))
}

fn create_private_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
        // DirBuilder still applies the process umask. Set the mode again.
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path)?;
    }
    Ok(())
}

fn check_health() -> Result<(), Box<dyn std::error::Error>> {
    let raw = std::env::var("OSD1_HTTP_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let addr: SocketAddr = health_target(&raw).parse()?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 512];
    loop {
        if buf.len() >= 4096 {
            break;
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(err)
                if err.kind() == std::io::ErrorKind::TimedOut
                    || err.kind() == std::io::ErrorKind::WouldBlock =>
            {
                break;
            }
            Err(err) => return Err(err.into()),
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let status_ok = text
        .lines()
        .next()
        .is_some_and(|line| line.contains(" 200 "));
    if status_ok && text.contains("\"ok\":true") {
        Ok(())
    } else {
        Err("health check failed".into())
    }
}

fn health_target(raw: &str) -> String {
    match raw.rsplit_once(':') {
        Some((host, port)) if host == "0.0.0.0" || host == "[::]" || host.is_empty() => {
            format!("127.0.0.1:{port}")
        }
        _ => raw.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::health_target;

    #[test]
    fn health_target_uses_loopback_for_a_wildcard_bind() {
        assert_eq!(health_target("0.0.0.0:8080"), "127.0.0.1:8080");
        assert_eq!(health_target("[::]:8080"), "127.0.0.1:8080");
        assert_eq!(health_target("127.0.0.1:9"), "127.0.0.1:9");
    }
}
