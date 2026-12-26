//! Certificates made by `openssl` in a test's own directory: an authority
//! and pairs (`NAME.crt`, `NAME.key`) that it signs, EC P-256.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// An authority whose certificate is `ca.crt` in its directory.
pub struct Authority(PathBuf);

impl Authority {
    pub fn new(dir: &Path) -> Self {
        let authority = Self(dir.to_owned());
        authority.openssl(
            "req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=authority -keyout ca.key -out ca.crt",
        );
        std::fs::write(
            dir.join("ca.cnf"),
            "[ca]\ndefault_ca=own\n[own]\ndatabase=ca.index\nnew_certs_dir=.\nrand_serial=yes\ndefault_md=sha256\npolicy=any\nunique_subject=no\n[any]\ncommonName=supplied\n",
        )
        .unwrap();
        std::fs::write(dir.join("ca.index"), "").unwrap();
        authority
    }

    /// A server's pair for 127.0.0.1 and ::1, valid now.
    pub fn pair(&self, name: &str) {
        self.request(name);
        self.openssl(&format!(
            "x509 -req -in {name}.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile {name}.ext -out {name}.crt"
        ));
    }

    /// A pair valid from `from` to `to` (`YYYYMMDDHHMMSSZ`).
    #[allow(dead_code)]
    pub fn dated_pair(&self, name: &str, from: &str, to: &str) {
        self.request(name);
        self.openssl(&format!(
            "ca -batch -config ca.cnf -in {name}.csr -cert ca.crt -keyfile ca.key -startdate {from} -enddate {to} -extfile {name}.ext -notext -out {name}.crt"
        ));
    }

    fn request(&self, name: &str) {
        self.openssl(&format!(
            "req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN={name} -keyout {name}.key -out {name}.csr"
        ));
        std::fs::write(
            self.0.join(format!("{name}.ext")),
            "subjectAltName=IP:127.0.0.1,IP:::1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n",
        )
        .unwrap();
    }

    fn openssl(&self, line: &str) {
        let made = Command::new("openssl")
            .args(line.split(' '))
            .current_dir(&self.0)
            .stdin(Stdio::null())
            .output()
            .expect("openssl");
        assert!(
            made.status.success(),
            "openssl {line}: {}",
            String::from_utf8_lossy(&made.stderr)
        );
    }
}
