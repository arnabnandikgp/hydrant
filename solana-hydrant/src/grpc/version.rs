use std::fmt::Write;

const PACKAGE: &str = "hydrant";
const PROTO: &str = "14.0.1";
const UNKNOWN: &str = "unknown";
const HOSTNAME_CAPACITY: usize = 256;

struct Info {
    package: &'static str,
    version: &'static str,
    proto: &'static str,
    solana: &'static str,
    git: &'static str,
    rustc: &'static str,
    buildts: &'static str,
    hostname: Option<String>,
}

impl Info {
    fn current() -> Self {
        Self {
            package: PACKAGE,
            version: env!("CARGO_PKG_VERSION"),
            proto: PROTO,
            solana: UNKNOWN,
            git: option_env!("HYDRANT_GIT_VERSION").unwrap_or(UNKNOWN),
            rustc: env!("CARGO_PKG_RUST_VERSION"),
            buildts: option_env!("HYDRANT_BUILD_TIMESTAMP").unwrap_or(UNKNOWN),
            hostname: hostname(),
        }
    }

    fn labels(&self) -> [(&'static str, &'static str); 7] {
        [
            ("package", self.package),
            ("version", self.version),
            ("proto", self.proto),
            ("solana", self.solana),
            ("git", self.git),
            ("rustc", self.rustc),
            ("buildts", self.buildts),
        ]
    }

    fn render(&self) -> String {
        let mut json = String::from(r#"{"version":{"#);
        for (index, (name, value)) in self.labels().into_iter().enumerate() {
            if index > 0 {
                json.push(',');
            }
            let _ = write!(json, r#""{name}":"#);
            quote(&mut json, value);
        }
        json.push_str(r#"},"extra":{"hostname":"#);
        match &self.hostname {
            Some(name) => quote(&mut json, name),
            None => json.push_str("null"),
        }
        json.push_str("}}");
        json
    }
}

fn quote(json: &mut String, text: &str) {
    json.push('"');
    for character in text.chars() {
        match character {
            '"' => json.push_str(r#"\""#),
            '\\' => json.push_str(r"\\"),
            control if control.is_control() => {
                let _ = write!(json, "\\u{:04x}", u32::from(control));
            }
            other => json.push(other),
        }
    }
    json.push('"');
}

fn hostname() -> Option<String> {
    let mut buffer = [0u8; HOSTNAME_CAPACITY];
    // SAFETY: the buffer is writable for its whole length.
    let failed = unsafe { libc::gethostname(buffer.as_mut_ptr().cast(), buffer.len()) } != 0;
    if failed {
        return None;
    }
    let end = buffer.iter().position(|&byte| byte == 0)?;
    String::from_utf8(buffer[..end].to_vec()).ok()
}

pub fn labelled() -> Vec<(&'static str, &'static str)> {
    Info::current().labels().to_vec()
}

pub fn json() -> String {
    Info::current().render()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(hostname: Option<&str>) -> Info {
        Info {
            package: "hydrant",
            version: "0.1.0",
            proto: "14.0.1",
            solana: "0.3.1",
            git: "abc",
            rustc: "1.99.1",
            buildts: "unknown",
            hostname: hostname.map(str::to_string),
        }
    }

    #[test]
    fn the_json_has_the_plugins_shape_and_field_order() {
        assert_eq!(
            info(Some("host")).render(),
            concat!(
                r#"{"version":{"package":"hydrant","version":"0.1.0","proto":"14.0.1","#,
                r#""solana":"0.3.1","git":"abc","rustc":"1.99.1","buildts":"unknown"},"#,
                r#""extra":{"hostname":"host"}}"#
            )
        );
    }

    #[test]
    fn an_unknown_hostname_is_null_and_quotes_are_escaped() {
        assert!(
            info(None)
                .render()
                .ends_with(r#""extra":{"hostname":null}}"#)
        );
        assert!(
            info(Some("a\"b\\c\n"))
                .render()
                .ends_with(r#""hostname":"a\"b\\c\u000a"}}"#)
        );
    }

    #[test]
    fn the_proto_version_is_the_one_in_the_lock_file() {
        let lock = include_str!("../../../Cargo.lock");
        let entry = format!("name = \"yellowstone-grpc-proto\"\nversion = \"{PROTO}\"");
        assert!(lock.contains(&entry));
    }
}
