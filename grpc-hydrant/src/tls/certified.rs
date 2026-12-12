use {
    super::{TlsConfig, crypto_info::Cipher},
    crate::log,
    rustls::{
        CipherSuite, ServerConfig, SupportedCipherSuite,
        crypto::{CryptoProvider, ring},
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        version::{TLS12, TLS13},
    },
    std::{
        fmt::Display,
        fs, io,
        path::Path,
        sync::Arc,
        time::{Duration, Instant, SystemTime},
    },
};

const ALPN_H2: &[u8] = b"h2";
const STAT_PERIOD: Duration = Duration::from_secs(1);
const PREFERENCE: [Cipher; 3] = [
    Cipher::Chacha20Poly1305,
    Cipher::Aes256Gcm,
    Cipher::Aes128Gcm,
];

type Stamp = Option<(SystemTime, SystemTime)>;

/// A certificate and key loaded for serving, with the files they came from. Each shard holds a clone and reads the files again on a TLS accept after either modification time changed, looking at most once a second. A pair that fails to load keeps the previous one and logs a line. Linux only.
#[derive(Clone)]
pub struct Certified {
    files: TlsConfig,
    provider: Arc<CryptoProvider>,
    config: Arc<ServerConfig>,
    stamp: Stamp,
    looked: Instant,
}

impl Certified {
    pub(crate) fn load(files: TlsConfig, provider: Arc<CryptoProvider>) -> io::Result<Self> {
        let stamp = stamp(&files);
        let config = server_config(&files, &provider)?;
        Ok(Self {
            files,
            provider,
            config,
            stamp,
            looked: Instant::now(),
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn aes_gcm_records(&self) -> u64 {
        self.files.aes_gcm_records
    }

    pub(crate) fn current(&mut self) -> Arc<ServerConfig> {
        self.current_at(Instant::now())
    }

    // an accept storm stats the pair once a period, not twice an accept
    fn current_at(&mut self, now: Instant) -> Arc<ServerConfig> {
        if now.saturating_duration_since(self.looked) >= STAT_PERIOD {
            self.looked = now;
            self.look();
        }
        Arc::clone(&self.config)
    }

    fn look(&mut self) {
        let stamp = stamp(&self.files);
        if stamp != self.stamp {
            self.stamp = stamp;
            self.reload();
        }
    }

    fn reload(&mut self) {
        match server_config(&self.files, &self.provider) {
            Ok(config) => self.config = config,
            Err(error) => log::error(format!("tls: keeping the previous certificate: {error}")),
        }
    }
}

#[expect(
    deprecated,
    reason = "the ring default_provider is deprecated for lacking post-quantum algorithms, and the daemon filters its suites"
)]
pub fn provider(ciphers: &[Cipher]) -> Arc<CryptoProvider> {
    let mut provider = ring::default_provider();
    provider
        .cipher_suites
        .retain(|suite| offered(*suite, ciphers));
    provider.cipher_suites.sort_by_key(|suite| rank(*suite));
    Arc::new(provider)
}

fn offered(suite: SupportedCipherSuite, kernel: &[Cipher]) -> bool {
    match suite {
        SupportedCipherSuite::Tls13(_) => {
            cipher_of(suite).is_some_and(|cipher| kernel.contains(&cipher))
        }
        SupportedCipherSuite::Tls12(_) => true,
    }
}

fn rank(suite: SupportedCipherSuite) -> Option<usize> {
    let cipher = cipher_of(suite)?;
    PREFERENCE.iter().position(|preferred| *preferred == cipher)
}

pub fn cipher_of(suite: SupportedCipherSuite) -> Option<Cipher> {
    match suite.suite() {
        CipherSuite::TLS13_AES_128_GCM_SHA256
        | CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
        | CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => Some(Cipher::Aes128Gcm),
        CipherSuite::TLS13_AES_256_GCM_SHA384
        | CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
        | CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => Some(Cipher::Aes256Gcm),
        CipherSuite::TLS13_CHACHA20_POLY1305_SHA256
        | CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
        | CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 => {
            Some(Cipher::Chacha20Poly1305)
        }
        _ => None,
    }
}

fn stamp(files: &TlsConfig) -> Stamp {
    let modified = |path: &Path| fs::metadata(path).and_then(|meta| meta.modified()).ok();
    Some((modified(&files.cert)?, modified(&files.key)?))
}

fn server_config(
    files: &TlsConfig,
    provider: &Arc<CryptoProvider>,
) -> io::Result<Arc<ServerConfig>> {
    let chain = CertificateDer::pem_file_iter(&files.cert)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|error| invalid(&files.cert, error))?;
    let key =
        PrivateKeyDer::from_pem_file(&files.key).map_err(|error| invalid(&files.key, error))?;
    let mut config = ServerConfig::builder_with_provider(Arc::clone(provider))
        .with_protocol_versions(&[&TLS13, &TLS12])
        .and_then(|builder| builder.with_no_client_auth().with_single_cert(chain, key))
        .map_err(|error| invalid(&files.cert, error))?;
    config.alpn_protocols = vec![ALPN_H2.to_vec()];
    config.ignore_client_order = true;
    config.enable_secret_extraction = true;
    config.send_tls13_tickets = 0;
    Ok(Arc::new(config))
}

fn invalid(path: &Path, error: impl Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("{}: {error}", path.display()),
    )
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::tls::fixtures,
        std::{fs::File, path::PathBuf},
    };

    const LATER: Duration = Duration::from_secs(60);
    const TLS12_SUITES: usize = 6;

    fn copied_pair(name: &str) -> TlsConfig {
        let directory: PathBuf =
            std::env::temp_dir().join(format!("hydrant-tls-{}-{name}", std::process::id()));
        fs::create_dir_all(&directory).unwrap();
        let files = TlsConfig {
            cert: directory.join("cert.pem"),
            key: directory.join("key.pem"),
            ..TlsConfig::default()
        };
        fs::copy(fixtures::files().cert, &files.cert).unwrap();
        fs::copy(fixtures::files().key, &files.key).unwrap();
        files
    }

    fn rewrite(path: &Path, contents: &[u8], modified: SystemTime) {
        fs::write(path, contents).unwrap();
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    }

    #[test]
    fn the_served_config_offers_h2_and_hands_its_secrets_to_the_kernel() {
        let config = Certified::load(fixtures::files(), provider(&Cipher::ALL))
            .unwrap()
            .current();

        assert_eq!(config.alpn_protocols, [ALPN_H2]);
        assert!(config.ignore_client_order);
        assert!(config.enable_secret_extraction);
        assert_eq!(config.send_tls13_tickets, 0);
    }

    #[test]
    fn a_changed_pair_is_reloaded_and_a_broken_one_keeps_the_previous_config() {
        let files = copied_pair("reload");
        let mut certified = Certified::load(files.clone(), provider(&Cipher::ALL)).unwrap();
        let loaded = certified.looked;
        let first = certified.current();
        assert!(Arc::ptr_eq(
            &first,
            &certified.current_at(loaded + STAT_PERIOD)
        ));

        let cert = fs::read(&files.cert).unwrap();
        rewrite(&files.cert, &cert, SystemTime::now() + LATER);
        let reloaded = certified.current_at(loaded + STAT_PERIOD * 2);
        assert!(!Arc::ptr_eq(&first, &reloaded));

        rewrite(
            &files.cert,
            b"not a certificate",
            SystemTime::now() + LATER * 2,
        );
        assert!(Arc::ptr_eq(
            &reloaded,
            &certified.current_at(loaded + STAT_PERIOD * 3)
        ));
        fs::remove_dir_all(files.cert.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_changed_pair_is_not_looked_at_again_within_a_second_of_the_last_look() {
        let files = copied_pair("throttle");
        let mut certified = Certified::load(files.clone(), provider(&Cipher::ALL)).unwrap();
        let loaded = certified.looked;
        let first = certified.current_at(loaded + STAT_PERIOD);
        let cert = fs::read(&files.cert).unwrap();
        rewrite(&files.cert, &cert, SystemTime::now() + LATER);

        let within = certified.current_at(loaded + STAT_PERIOD * 2 - Duration::from_nanos(1));
        let after = certified.current_at(loaded + STAT_PERIOD * 2);

        assert!(Arc::ptr_eq(&first, &within));
        assert!(!Arc::ptr_eq(&first, &after));
        fs::remove_dir_all(files.cert.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_missing_or_mismatched_file_is_refused_at_load_naming_the_file() {
        let missing = TlsConfig {
            cert: fixtures::path("absent.pem"),
            ..fixtures::files()
        };
        let not_a_key = TlsConfig {
            key: fixtures::path("ca.pem"),
            ..fixtures::files()
        };
        let mismatched = TlsConfig {
            key: fixtures::path("other.key"),
            ..fixtures::files()
        };

        for files in [missing, not_a_key, mismatched] {
            let refused = Certified::load(files.clone(), provider(&Cipher::ALL))
                .err()
                .unwrap();
            assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
            let named = [&files.cert, &files.key]
                .iter()
                .any(|path| refused.to_string().contains(&*path.to_string_lossy()));
            assert!(named, "{refused}");
        }
    }

    #[test]
    fn tls_1_3_suites_follow_the_kernel_and_every_tls_1_2_suite_is_offered() {
        let offered = provider(&[Cipher::Aes128Gcm]).cipher_suites.clone();
        let tls13: Vec<Option<Cipher>> = offered
            .iter()
            .filter(|suite| suite.tls13().is_some())
            .map(|suite| cipher_of(*suite))
            .collect();
        let tls12 = offered
            .iter()
            .filter(|suite| suite.tls13().is_none())
            .count();

        assert_eq!(tls13, [Some(Cipher::Aes128Gcm)]);
        assert_eq!(tls12, TLS12_SUITES);
        assert_eq!(
            provider(&Cipher::ALL).cipher_suites.len(),
            Cipher::ALL.len() + TLS12_SUITES
        );
    }

    #[test]
    fn suites_are_offered_in_the_preferred_cipher_order() {
        let ranks: Vec<Option<usize>> = provider(&Cipher::ALL)
            .cipher_suites
            .iter()
            .map(|suite| rank(*suite))
            .collect();

        assert!(ranks.iter().all(Option::is_some));
        assert!(ranks.is_sorted());
        assert_eq!(ranks[0], Some(0));
        assert_eq!(PREFERENCE[0], Cipher::Chacha20Poly1305);
    }
}
