package io.github.ccch1mneyyy.dsh_app.remote

import org.junit.Assert.*
import org.junit.Test

class RemoteWakeLockPolicyTest {
    @Test fun keepAliveOffUsesOriginalIdlePolicy() {
        assertFalse(
            remoteBackgroundNeedsWakeLock(
                backgroundActive = true,
                remoteWorkActive = false,
                audioEnabled = false,
                locationEnabled = false,
                keepAlive = false,
            ),
        )
    }

    @Test fun keepAliveHoldsWakeLockWhileBackgrounded() {
        assertTrue(
            remoteBackgroundNeedsWakeLock(
                backgroundActive = true,
                remoteWorkActive = false,
                audioEnabled = false,
                locationEnabled = false,
                keepAlive = true,
            ),
        )
    }

    @Test fun activeWorkOrExplicitProtectionHoldsWakeLockInBackground() {
        assertTrue(
            remoteBackgroundNeedsWakeLock(
                backgroundActive = true,
                remoteWorkActive = true,
                audioEnabled = false,
                locationEnabled = false,
                keepAlive = false,
            ),
        )
        assertTrue(
            remoteBackgroundNeedsWakeLock(
                backgroundActive = true,
                remoteWorkActive = false,
                audioEnabled = true,
                locationEnabled = false,
                keepAlive = false,
            ),
        )
        assertTrue(
            remoteBackgroundNeedsWakeLock(
                backgroundActive = true,
                remoteWorkActive = false,
                audioEnabled = false,
                locationEnabled = true,
                keepAlive = false,
            ),
        )
    }

    @Test fun foregroundNeverHoldsRemoteWakeLock() {
        assertFalse(
            remoteBackgroundNeedsWakeLock(
                backgroundActive = false,
                remoteWorkActive = true,
                audioEnabled = true,
                locationEnabled = true,
                keepAlive = true,
            ),
        )
    }
}
