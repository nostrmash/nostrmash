# High-degree indexed follower proof

Run this against one already enrolled pending target using the operator database role. Use the existing schema 172 or later, the 42,000-edge ceiling, and the same production pressure checks as enrollment. This command does not enroll accounts or repair history.

    go run ./scripts/ops/observed-audience-proof -target <pubkey>
    go run ./scripts/ops/observed-audience-proof -target <pubkey> -rehearse
    go run ./scripts/ops/observed-audience-proof -target <pubkey> -finalize

The first command performs the bounded read phase only. The rehearsal keeps the read snapshot pinned, stages the complete proof in a session-local table and runs the same final comparison without locking or updating the certificate. It prints the comparison plan and reports `matched` when the comparison succeeds. The final command publishes only after the complete incoming edge set, certificate version and source tuple versions pass the comparison.

The final comparison checks the captured heap positions, transaction IDs and canonical relation identity. The pinned initial snapshot prevents PostgreSQL from reusing those tuple slots during the proof. A replaced or deleted tuple fails the comparison. The final phase does not reopen contact payloads or repeat the three logical source index probes for every edge. Each invocation starts a fresh proof. Interruption, conflicting evidence, lock contention and timeouts leave a pending certificate.

The snapshot and command have three-minute limits. Each read page checks at most 129 rows with a five-second statement deadline. The final statement keeps the five-second deadline and takes the enrolled certificate lock with NOWAIT. The operator must supervise disk, WAL, queue, API and database pressure, including the cost of retaining row versions for the duration of the snapshot. Budget for two database connections and a bounded session-local comparison table.

The proof certifies the locally indexed projection under the same evidence rules as migration 172. Run a production rehearsal once on the pending target and confirm that the comparison fits the five-second deadline under acceptable writer pressure before finalizing. Rehearsal does not guarantee that finalization will pass on a subsequent snapshot. On a stop, cancel the command and verify the certificate remains pending before any new attempt.
