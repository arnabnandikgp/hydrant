//! TLS for the TCP listeners: the certificate settings and, on Linux, what loads them.
//!
//! TLS 1.3 records are encrypted by the kernel and TLS 1.2 by rustls in user space, both with ALPN `h2` and without client certificates. Off Linux only [`TlsConfig`] is compiled, and a server given one refuses to start.

#[cfg(any(target_os = "linux", test))]
mod budget;
#[cfg(any(target_os = "linux", test))]
mod certified;
#[cfg(any(target_os = "linux", test))]
mod crypto_info;
#[cfg(any(target_os = "linux", test))]
mod handshake;
#[cfg(target_os = "linux")]
mod kernel;
#[cfg(any(target_os = "linux", test))]
mod user;

#[cfg(target_os = "linux")]
pub use certified::Certified;
use std::{io, path::PathBuf};
#[cfg(target_os = "linux")]
pub(crate) use {
    handshake::{Handshake, Secured},
    kernel::install,
    user::UserTls,
};

pub(crate) const AES_GCM_RECORDS: u64 = 1 << 24;

#[cfg(any(target_os = "linux", test))]
pub(crate) trait Retire {
    fn retire(&self);
}

/// The certificate a server serves over TLS, and the limit it puts on one key.
///
/// A later version may add a setting: start from `default()` and change settings with the `with_` methods or by assigning the fields.
///
/// ```
/// use grpc_hydrant::tls::TlsConfig;
///
/// let built = TlsConfig::default()
///     .with_cert("cert.pem".into())
///     .with_key("key.pem".into())
///     .with_aes_gcm_records(1 << 20);
/// let mut assigned = TlsConfig::default();
/// assigned.cert = "cert.pem".into();
/// assigned.key = "key.pem".into();
/// assigned.aes_gcm_records = 1 << 20;
/// assert_eq!(built, assigned);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TlsConfig {
    /// The path of the PEM certificate chain.
    pub cert: PathBuf,
    /// The path of the PEM private key: PKCS#8, PKCS#1 or SEC1.
    pub key: PathBuf,
    /// How many records a kernel TLS connection may send under one AES-GCM key before it is closed. The server starts moving the client to a new connection at three quarters of it. Default 2^24. ChaCha20-Poly1305 has no limit.
    pub aes_gcm_records: u64,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            cert: PathBuf::new(),
            key: PathBuf::new(),
            aes_gcm_records: AES_GCM_RECORDS,
        }
    }
}

impl TlsConfig {
    /// Sets [`cert`](Self::cert).
    pub fn with_cert(self, cert: PathBuf) -> Self {
        Self { cert, ..self }
    }

    /// Sets [`key`](Self::key).
    pub fn with_key(self, key: PathBuf) -> Self {
        Self { key, ..self }
    }

    /// Sets [`aes_gcm_records`](Self::aes_gcm_records).
    pub fn with_aes_gcm_records(self, aes_gcm_records: u64) -> Self {
        Self {
            aes_gcm_records,
            ..self
        }
    }
}

/// Loads the certificate and key of `files` for serving, after probing which TLS 1.3 ciphers the kernel accepts. `None` gives `None`. Linux only. [`start`](crate::serve::start) calls it.
///
/// # Errors
///
/// A kernel that accepts no cipher, as when the `tls` module is not loaded, or a file that cannot be read or parsed.
#[cfg(target_os = "linux")]
pub fn prepare(files: Option<&TlsConfig>) -> io::Result<Option<Certified>> {
    let Some(files) = files else {
        return Ok(None);
    };
    let ciphers = kernel::probe()?;
    Certified::load(files.clone(), certified::provider(&ciphers)).map(Some)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn refuse(files: Option<&TlsConfig>) -> io::Result<()> {
    match files {
        Some(_) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "--tls-cert and --tls-key need Linux kernel TLS; this platform serves plain TCP only",
        )),
        None => Ok(()),
    }
}

/// The certificate and keys under `tests/fixtures/tls`, and a client that trusts their authority. They are public test material: the server key is in the repository, so nothing outside a test may trust the authority or serve the certificate.
#[cfg(any(test, all(target_os = "linux", feature = "fixtures")))]
pub mod fixtures {
    pub use super::crypto_info::Cipher;
    use {
        super::{TlsConfig, certified::cipher_of},
        rustls::{
            ClientConfig, RootCertStore, SupportedProtocolVersion,
            crypto::{CryptoProvider, ring},
            pki_types::{CertificateDer, pem::PemObject},
            version::{TLS12, TLS13},
        },
        std::{path::PathBuf, sync::Arc},
    };

    /// TLS 1.3 alone, for [`client_config`].
    pub const ONLY_TLS13: &[&SupportedProtocolVersion] = &[&TLS13];
    /// TLS 1.2 alone, for [`client_config`].
    pub const ONLY_TLS12: &[&SupportedProtocolVersion] = &[&TLS12];

    /// The path of the fixture file `name` under `tests/fixtures/tls`.
    pub fn path(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/tls")
            .join(name)
    }

    /// The settings that serve the fixture certificate.
    pub fn files() -> TlsConfig {
        TlsConfig {
            cert: path("server.pem"),
            key: path("server.key"),
            ..TlsConfig::default()
        }
    }

    /// A ring crypto provider cut down to the suites of `ciphers`.
    #[expect(
        deprecated,
        reason = "the ring default_provider is deprecated for lacking post-quantum algorithms, and the daemon filters its suites"
    )]
    pub fn client_provider(ciphers: &[Cipher]) -> Arc<CryptoProvider> {
        let mut provider = ring::default_provider();
        provider
            .cipher_suites
            .retain(|suite| cipher_of(*suite).is_some_and(|cipher| ciphers.contains(&cipher)));
        Arc::new(provider)
    }

    /// A client configuration that trusts the fixture authority, offers `ciphers` in `versions`, asks for `h2` and allows its secrets to be extracted.
    ///
    /// # Panics
    ///
    /// When `ca.pem` cannot be read or `versions` has no suite among `ciphers`.
    pub fn client_config(
        ciphers: &[Cipher],
        versions: &[&'static SupportedProtocolVersion],
    ) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_file(path("ca.pem")).unwrap())
            .unwrap();
        let mut config = ClientConfig::builder_with_provider(client_provider(ciphers))
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"h2".to_vec()];
        config.enable_secret_extraction = true;
        Arc::new(config)
    }

    /// A TLS 1.3 client configuration that offers every cipher.
    #[cfg(target_os = "linux")]
    pub fn any_client() -> Arc<ClientConfig> {
        client_config(&Cipher::ALL, ONLY_TLS13)
    }
}

#[cfg(all(test, not(target_os = "linux")))]
mod tests {
    use super::*;

    #[test]
    fn without_kernel_tls_the_certificate_flags_are_refused() {
        let refused = refuse(Some(&fixtures::files())).err().unwrap();

        assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
        assert!(refuse(None).is_ok());
    }
}
