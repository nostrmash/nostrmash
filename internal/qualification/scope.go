// Package qualification defines the shared scope of a public electorate.
package qualification

// ScopeSQL binds the single publication descriptor to its lifecycle authority
// and exact active seed set. It is evaluated at the reader's statement snapshot
// and again inside every publishing transaction. A shadow uses the unscoped
// policy name and therefore cannot be served even briefly during validation.
const ScopeSQL = `(
 SELECT 'local-qualified-genuine-v1/' || active_generation::text || '/' ||
        COALESCE(active_digest,'legacy') || '/' || seed_hash
 FROM lifecycle_policy_state
 CROSS JOIN (
   SELECT encode(sha256(convert_to(string_agg(pubkey,',' ORDER BY pubkey COLLATE "C"),'UTF8')),'hex') seed_hash
   FROM (SELECT pubkey FROM trust_seeds WHERE is_active LIMIT 1025) current_seeds
   HAVING count(*) BETWEEN 1 AND 1024 AND bool_and(pubkey COLLATE "C" ~ '^[0-9a-f]{64}$')
 ) seeds
 WHERE singleton AND (active_generation=0 OR active_digest IS NOT NULL)
)`
