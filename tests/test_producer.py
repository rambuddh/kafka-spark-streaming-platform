from collections import Counter

from txnstream.producer import FRAUD_CARDS, generate


def test_deterministic_and_sorted():
    a, b = generate(300, seed=1), generate(300, seed=1)
    assert [r["txn_id"] for r in a] == [r["txn_id"] for r in b]
    assert [r["event_time"] for r in a] == sorted(r["event_time"] for r in a)


def test_scenarios_duplicates_and_malformed_present():
    rows = generate(1000, seed=3, duplicate_rate=0.05, malformed=4)
    cards = {r.get("card_id") for r in rows}
    assert set(FRAUD_CARDS.values()) <= cards
    counts = Counter(r["txn_id"] for r in rows)
    n_original = len(rows) - 4 - sum(c - 1 for c in counts.values())
    assert sum(c - 1 for c in counts.values()) == int(n_original * 0.05)
    assert sum(1 for r in rows if r["txn_id"].startswith("bad-")) == 4


def test_normal_traffic_stays_inside_rule_bounds():
    rows = [r for r in generate(2000, seed=5, scenarios=False, duplicate_rate=0, malformed=0)]
    assert all(3 <= r["amount"] <= 1500 for r in rows)
    homes = {}
    for r in rows:
        homes.setdefault(r["card_id"], set()).add(r["country"])
    assert all(len(c) == 1 for c in homes.values())
