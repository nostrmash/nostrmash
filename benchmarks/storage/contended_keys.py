"""Exercise the prototype claim and relay conflict paths on storage_v2_bench."""

import subprocess

PSQL = ["psql", "-X", "-qtA", "-v", "ON_ERROR_STOP=1", "-d", "storage_v2_bench"]
BUDGET = "SET statement_timeout='5s'; SET lock_timeout='3s'; "


def query(statement):
    return subprocess.check_output(PSQL + ["-c", BUDGET + statement], text=True, timeout=7).strip()


def concurrent(first, second):
    # The first client reports after taking its lock, then keeps it held.
    with subprocess.Popen(PSQL, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as holder:
        holder.stdin.write(BUDGET + "BEGIN;\n" + first + ";\n\\echo holding\n"
                           "SELECT pg_sleep(0.35);\nCOMMIT;\n\\q\n")
        holder.stdin.flush()
        first_result = holder.stdout.readline().strip()
        assert holder.stdout.readline().strip() == "holding"
        contender = query(second)
        holder.wait(timeout=7)
        assert holder.returncode == 0
    return first_result, contender


def verify_claims():
    for table, event, code in (
        ("wide", "repeat('a',64)", "'kind_activity'"),
        ("compact", "decode(repeat('a',64),'hex')", "2"),
    ):
        claim = (
            f"WITH ins AS (INSERT INTO claim_skew.{table} VALUES ({event},{code},now()) "
            "ON CONFLICT DO NOTHING RETURNING 1) SELECT count(*) FROM ins"
        )
        reverse = (
            f"WITH del AS (DELETE FROM claim_skew.{table} "
            f"WHERE event_id={event} AND projection={code} RETURNING 1) SELECT count(*) FROM del"
        )
        assert concurrent(claim, claim) == ("1", "0")
        assert query("BEGIN; " + reverse + "; ROLLBACK") == "1"
        assert query(claim) == "0"
        assert query(reverse) == "1"
        assert query(reverse) == "0"
        assert query(claim) == "1"


def verify_relays():
    # Separate parents exercise contention on a previously unknown URL.
    query("INSERT INTO relay_skew.canonical VALUES (repeat('b',64)),(repeat('c',64))")
    common = "'wss://contended.example',repeat('d',64),'2026-12-01 01:00Z'"
    base = "SET search_path=relay_skew; SELECT observe("
    assert concurrent(base + "repeat('b',64)," + common + ")",
                      base + "repeat('c',64)," + common + ")") == ("t", "t")
    assert query("SELECT count(*) FROM relay_skew.url_dictionary WHERE url='wss://contended.example'") == "1"

    # Same parent exercises lexical ties while another observation holds its
    # row lock. ID allocation order intentionally differs from lexical order.
    earlier = "'wss://alpha.example',repeat('d',64),'2026-12-01 01:00Z'"
    assert concurrent(base + "repeat('b',64)," + common + ")",
                      base + "repeat('b',64)," + earlier + ")") == ("f", "t")
    markers = query(
        "SELECT string_agg(u.url,',') FROM relay_skew.compact c "
        "JOIN relay_skew.url_dictionary u USING(relay_id) "
        "WHERE c.event_id=repeat('b',64) AND c.is_first_seen"
    )
    assert markers == "wss://alpha.example"


if __name__ == "__main__":
    assert query("SELECT current_database()") == "storage_v2_bench"
    verify_claims()
    verify_relays()
    print("Concurrent claims, reversal rollback, relay identity and lexical marker fixtures passed")
