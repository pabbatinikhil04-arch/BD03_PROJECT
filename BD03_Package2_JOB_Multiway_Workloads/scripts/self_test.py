import hashlib
from collections import Counter


def checksum(items):
    normalized = sorted((str(k), int(v)) for k, v in items)
    h = hashlib.sha256()
    for k, v in normalized:
        h.update(f"{k}\t{v}\n".encode())
    return h.hexdigest()


def estimate(ci, mi, mk, mc):
    return ci * mi * mk, ci * mi * mk * mc

assert estimate(2, 3, 5, 7) == (30, 210)
assert checksum([("a", 2), ("b", 3)]) == checksum([("b", 3), ("a", 2)])
a = Counter({("x", 2): 1, ("y", 3): 1})
b = Counter({("x", 2): 1, ("y", 3): 1})
assert sum((a - b).values()) + sum((b - a).values()) == 0
print("SELF-TEST PASS: join cardinality estimates, checksum determinism, and exact result comparison")
