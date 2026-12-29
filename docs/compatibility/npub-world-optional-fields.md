# Upstream draft for npub.world profile availability

Keep a profile usable when its ranking provider omits an optional count or cannot return ranked followers.

## Steps to reproduce

1. Check out the pinned client revision `e9ea7ba5fbb2da07b5f5274f619fa7130024e10e`.
2. Connect the browser client to a test provider. Return valid profile statistics with the optional following count omitted. On a second profile return exactly zero for the same field.
3. Advertise the optional ranked-follower route and make it return HTTP 503 for just the first profile.
4. Open both profiles, then open the follower list dialog on the first profile.

The unpatched client can show “Following: NaN” when the count is absent and can fail the profile load when the optional request rejects. The [two-file patch](npub-world-optional-fields.patch) renders an unavailable count as “Unavailable”, preserves an explicit zero and keeps statistics and profile metadata usable on the optional 503. The dialog displays an unavailable state if its own request fails. A failed required statistics request retains the existing error path.

Apply from the client root with `git apply --check /path/to/npub-world-optional-fields.patch` followed by `git apply /path/to/npub-world-optional-fields.patch` and repeat the steps. The patch SHA-256 is `6d73f7ea94ec24a58698053bcd4477d4d91af5c8898764442ad3494090a47be5`.

The earlier pinned-browser rehearsal covered missing following counts, known zero, a certified synthetic hub and the optional 503 on the patched client. Keep optional ranked-follower advertisement off for clients that cannot degrade gracefully. Upstream publication requires approval.
