# High-degree indexed follower proof

Run this against one already enrolled pending target using the operator database role. Use the existing schema 172 or later, the 42,000-edge ceiling, and the same production pressure checks as enrollment. This command does not enroll accounts or repair history.

    go run ./scripts/ops/observed-audience-proof -target <pubkey>
    go run ./scripts/ops/observed-audience-proof -target <pubkey> -finalize

The first command performs the bounded read phase only. The second keeps the read snapshot pinned and publishes only after comparing the complete incoming edge set, certificate version and indexed provenance tuple versions in one final snapshot. The final statement does not reopen the source JSON payloads. There is no durable proof staging. Interruption, conflicting evidence, lock contention and timeouts leave a pending certificate. A new invocation starts a fresh proof.

The snapshot and command have three-minute limits. Each read page checks at most 129 rows with a five-second statement deadline. The final statement keeps the five-second deadline and takes the enrolled certificate lock with NOWAIT. The operator must supervise disk, WAL, queue, API and database pressure, including the cost of retaining row versions for the duration of the snapshot. Budget for two database connections and a bounded session-local comparison table.

The proof certifies the locally indexed projection under the same evidence rules as migration 172. For a live rollout, first compare bounded production read samples with and without contact-payload access. Run the existing pending target serially only after the final statement's cold-read budget and acceptable writer impact are established. On a stop, cancel the command and verify the certificate remains pending before any new attempt.
