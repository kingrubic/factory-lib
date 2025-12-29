//! TLS certificate generation utilities.

use crate::ServerError;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Generates a self-signed certificate for development use.
///
/// Returns a tuple of (certificate, private key).
pub fn generate_self_signed_cert()
-> Result<(CertificateDer<'static>, PrivateKeyDer<'static>), ServerError> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])
        .map_err(|e| ServerError::Tls(e.to_string()))?;

    let key = PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());

    Ok((cert_der, key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_cert_succeeds() {
        let result = generate_self_signed_cert();
        assert!(result.is_ok());

        let (cert, key) = result.unwrap();
        assert!(!cert.is_empty());
        match key {
            PrivateKeyDer::Pkcs8(bytes) => assert!(!bytes.secret_pkcs8_der().is_empty()),
            _ => panic!("Expected PKCS8 key"),
        }
    }
}
