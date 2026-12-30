// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

package org.matrix.rtc

import android.net.http.X509TrustManagerExtensions
import java.io.ByteArrayInputStream
import java.security.KeyStore
import java.security.cert.CertificateException
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

/**
 * Media build: verifies the certificates of the SFU and token connections as
 * Android does for the app's own, so its `network_security_config` decides
 * which CAs are trusted, per domain, and which keys are pinned.
 *
 * Revocation is not checked.
 */
internal object PlatformTrust {
    private const val SERVER_AUTH = "1.3.6.1.5.5.7.3.1"

    // The value does not matter to Android, but it must not be empty.
    private const val AUTH_TYPE = "RSA"

    private val trustManager by lazy {
        val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
        // No key store: naming one, `AndroidCAStore` included, trusts all of it
        // whatever the app's network_security_config says.
        factory.init(null as KeyStore?)
        X509TrustManagerExtensions(factory.trustManagers.filterIsInstance<X509TrustManager>().first())
    }

    /** Has the native library call [verify] for each connection. */
    fun install() = nativeInstall()

    /**
     * Called from native code: `null` when [chain], DER certificates starting
     * with the server's, is trusted for [host], otherwise why not. The caller
     * checks that the certificate names [host].
     */
    @Suppress("unused")
    fun verify(chain: Array<ByteArray>, host: String): String? = try {
        val factory = CertificateFactory.getInstance("X.509")
        val certificates = chain.map { factory.generateCertificate(ByteArrayInputStream(it)) as X509Certificate }
        val usages = certificates.first().extendedKeyUsage
        if (usages != null && SERVER_AUTH !in usages) {
            "the certificate is not for a TLS server"
        } else {
            trustManager.checkServerTrusted(certificates.toTypedArray(), AUTH_TYPE, host)
            null
        }
    } catch (e: CertificateException) {
        e.toString()
    }

    private external fun nativeInstall()
}
