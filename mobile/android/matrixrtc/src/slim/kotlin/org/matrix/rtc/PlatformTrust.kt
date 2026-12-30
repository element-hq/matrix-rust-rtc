// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

package org.matrix.rtc

/** Signalling-only build: the library opens no connection of its own. */
internal object PlatformTrust {
    fun install() = Unit
}
