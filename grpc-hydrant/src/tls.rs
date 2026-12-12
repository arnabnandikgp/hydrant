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

/// A later version may add a setting: start from `default()` and change settings with the `with_` methods or by assigning the fields.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TlsConfig {
    pub cert: PathBuf,
    pub key: PathBuf,
    aes_gcm_records: u64,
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
    pub fn with_cert(self, cert: PathBuf) -> Self {
        Self { cert, ..self }
    }

    pub fn with_key(self, key: PathBuf) -> Self {
        Self { key, ..self }
    }

    #[cfg(target_os = "linux")]
    pub fn with_aes_gcm_records(self, aes_gcm_records: u64) -> Self {
        Self {
            aes_gcm_records,
            ..self
        }
    }
}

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

    pub const ONLY_TLS13: &[&SupportedProtocolVersion] = &[&TLS13];
    pub const ONLY_TLS12: &[&SupportedProtocolVersion] = &[&TLS12];

    pub fn path(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/tls")
            .join(name)
    }

    pub fn files() -> TlsConfig {
        TlsConfig {
            cert: path("server.pem"),
            key: path("server.key"),
            ..TlsConfig::default()
        }
    }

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
