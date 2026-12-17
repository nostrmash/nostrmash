"""Map every measured table to its open growth dimension and lifecycle decision."""
import csv
import re
import sys

from lifecycle_checks import read

# Match narrower owners first. The family defaults keep unclassified clocks
# visible instead of assuming safety from small stock or observed inactivity.
RULES = (
    (r'^(schema_migrations_audit|derivation_active_versions|derivation_versions(_legacy)?|'
     r'worker_maintenance_schedule|storage_pressure_state|relay_probe_identity_epoch|'
     r'qualified_audience_publication|relay_intel_snapshot)$',
     'configuration or operational history', 'replace active state; keep verified audit'),
    (r'^creator_', 'active work, correction and archive', 'scope; pin signed correction and proofs'),
    (r'^(deletion_events|deletion_addresses|relay_intel_deletion_notices|confirmed_reply_patterns|'
     r'primal_app_settings|primal_app_subsettings|dm_read_cursors|follow_notification_receipts)$',
     'unique safety, viewer or replay keys', 'protect evidence; version short-lived detail separately'),
    (r'^content_fingerprint', 'normalized body and actor pairs',
     'scope shadow signal; validate all consumers before stopping historical writes'),
    (r'^(profiles_latest|profile_fields|profile_external_identities|nip05_verifications|'
     r'contact_lists_latest|replaceable_state|follower_edges|relay_lists_latest|relay_config_heads|'
     r'relay_role_memberships|trust_scores_global|trust_graph_snapshot|trust_pubkeys_latest)$',
     'current distinct signer, address, edge or generation', 'replace current and protect evidence'),
    (r'^(search_documents|meilisearch_cleanup_generation|note_discovery_stats|'
     r'author_recent_events|author_feed_events|trusted_note_discovery_candidates)$',
     'materialized per source or candidate', 'roll or scope after reader parity; prove physical reuse'),
    (r'^(follower_gain_events|follower_loss_events|invalid_events|replaceable_event_purge|'
     r'kind_census_events)$',
     'existing expiry with unresolved holds and physical reuse', 'preserve clock, fund backlog'),
    (r'^(jobs|pending_|.*_cursor|.*_frontier|spam_rank_refresh|projection_rebuild_runs)',
     'pending and retry debt, churn or cursor population', 'bound service backlog and retire terminal work'),
    (r'^(qualified_audience_|observed_follower_certificates)',
     'held or enrolled population, evidence and generation coverage', 'scope and protect; activation held'),
    (r'(daily|hourly|_history$|_snapshots$)',
     'distinct periods, actors or dimensions, including families with current grooming',
     'roll precise data, freeze and bound approved summaries'),
)

FAMILIES = {
    'S': ('retained sources and references', 'roll optional detail; protect authoritative and required pins'),
    'G': ('graph population, proofs or transitions', 'replace state; retain bounded transitions and scoped witnesses'),
    'I': ('identity, alias or author population', 'replace state; scope independent enrichment'),
    'R': ('endpoints, origins and registry history', 'replace current; retain first and recent secondary or protected proofs'),
    'X': ('serving population, source or discovery history', 'roll or scope after compatibility review'),
    'H': ('actors, periods, effects or replay evidence', 'roll or aggregate within proof and correction obligations'),
    'N': ('user settings, messages or receipt keys', 'replace user state; preserve dedup; bound detail separately'),
    'V': ('safety or suppression scope, durable and ephemeral', 'protect authority; bound diagnostics'),
    'E': ('event, target, address or actor cardinality', 'replace authoritative state; roll or scope optional history'),
    'Q': ('operational backlog, service state or audit', 'bound backlog; retain unique audit and replay state'),
}


def report():
    out = csv.writer(sys.stdout, lineterminator='\n')
    out.writerow(['relation', 'family', 'current_total_B', 'growth_dimension', 'proposed_disposition', 'evidence_scope'])
    rows = read('relations')
    count = 0
    for row in rows:
        if not row['now_B']:
            continue
        name, family = row['relation'], row['family']
        decision = next(((risk, action) for pattern, risk, action in RULES if re.search(pattern, name)), None)
        out.writerow([name, family, row['now_B'], *(decision or FAMILIES[family]),
                      'named owner' if decision else 'family default; verify individual reader and clock'])
        count += 1
    assert count == 236


if __name__ == '__main__':
    report()
