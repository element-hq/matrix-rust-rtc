// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! Certificate verification on Android, by the AAR's `PlatformTrust`, which
//! applies the app's `network_security_config`. The server name and the
//! handshake signatures are checked here.

use std::sync::{Arc, OnceLock};

use jni::{
    JNIEnv, JavaVM,
    objects::{GlobalRef, JObject, JString, JValue},
};
use rustls::{
    CertificateError, DigitallySignedStruct, Error, OtherError, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::ParsedCertificate,
};

static TRUST: OnceLock<(JavaVM, GlobalRef)> = OnceLock::new();

/// Keeps `trust`, the AAR's `PlatformTrust`, for every later verification.
pub(crate) fn install(env: &JNIEnv<'_>, trust: &JObject<'_>) -> jni::errors::Result<()> {
    let _ = TRUST.set((env.get_java_vm()?, env.new_global_ref(trust)?));
    Ok(())
}

/// Refuses every certificate until [`install`] has run.
#[derive(Debug)]
pub(super) struct AndroidVerifier(Arc<CryptoProvider>);

impl AndroidVerifier {
    pub(super) fn new(provider: Arc<CryptoProvider>) -> Self {
        Self(provider)
    }
}

impl ServerCertVerifier for AndroidVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        rustls::client::verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)?;

        let (vm, trust) = TRUST
            .get()
            .ok_or_else(|| Error::General("MatrixRtc.initialize() was not called".to_owned()))?;
        let chain: Vec<&[u8]> = std::iter::once(end_entity)
            .chain(intermediates)
            .map(|certificate| certificate.as_ref())
            .collect();
        match ask(vm, trust, &chain, &server_name.to_str()) {
            Ok(None) => Ok(ServerCertVerified::assertion()),
            Ok(Some(reason)) => Err(Error::InvalidCertificate(CertificateError::Other(
                OtherError(Arc::new(NotTrusted(reason))),
            ))),
            Err(error) => Err(Error::General(format!(
                "Android could not verify the certificate: {error}"
            ))),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("not trusted by Android: {0}")]
struct NotTrusted(String);

/// `PlatformTrust.verify(chain, host)`: why `chain` is not trusted for `host`,
/// `None` when it is. Detaches the thread again unless it was attached before.
fn ask(
    vm: &JavaVM,
    trust: &GlobalRef,
    chain: &[&[u8]],
    host: &str,
) -> jni::errors::Result<Option<String>> {
    let mut env = vm.attach_current_thread()?;
    // A frame of our own: a thread attached for good never frees its locals.
    let answer = env.with_local_frame(16, |env| {
        let certificates = env.new_object_array(chain.len() as i32, "[B", JObject::null())?;
        for (index, certificate) in chain.iter().enumerate() {
            let certificate = env.auto_local(env.byte_array_from_slice(certificate)?);
            env.set_object_array_element(&certificates, index as i32, &certificate)?;
        }
        let host = env.new_string(host)?;
        let reason = env
            .call_method(
                trust,
                "verify",
                "([[BLjava/lang/String;)Ljava/lang/String;",
                &[JValue::Object(&certificates), JValue::Object(&host)],
            )?
            .l()?;
        if reason.is_null() {
            return Ok(None);
        }
        Ok(Some(env.get_string(&JString::from(reason))?.into()))
    });
    if env.exception_check()? {
        // Left pending, it would be thrown from this thread's next Java call.
        env.exception_describe()?;
        env.exception_clear()?;
    }
    answer
}
