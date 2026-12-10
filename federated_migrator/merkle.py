"""Digests of what a table holds.

Two kinds, for two jobs.

**Sums**, to compare. Every row contributes a few numbers cut from two
64-bit hashes of its key, its length and its payload hash, and a set of rows
is described by the totals. Totals do not depend on row order and add up: the
digest of a table is the sum of the digests of its ranges. That is what lets
the final gate ask one question of the whole table ("does it still hold
exactly what was verified?") in a single scan, and look inside a range only
when the answer is no. The hashes are fast ones on purpose: measured on local
Spark, this scan takes a tenth of the time of joining the keys to the
manifest, where sums of SHA-256 values took more than twice the join. They
find accidents, not forgeries; the Merkle tree below is the cryptographic
statement.

**A Merkle tree**, to prove. Every row is a leaf, `SHA-256(00 key 00 content)`,
where content is the SHA-256 of the payload as the source sent it. The leaves
of a range, sorted, are hashed pairwise up to one node; a node without a
partner moves up unchanged. The range root seals that node together with the
number of leaves, and the table root is built the same way over the range
roots in range order. One 32-byte value then stands for every key and every
payload hash of the table, and a document can be shown to belong to it with a
few dozen hashes (`path`, `verify_proof`).

The tree is built twice with the same rules: by Spark over the stored rows
(`top_sql`), and here in plain Python for proofs and for checking Spark.
"""

from __future__ import annotations

import hashlib
from typing import Optional, Sequence

LEAF, NODE, ROOT = b"\x00", b"\x01", b"\x02"  # what a hash is of: no leaf can pass for a node
NULL_KEY = b"\xff"  # a byte no UTF-8 text contains
MAX_LEAVES = 1 << 20  # largest range a tree is built for in one piece
LEVELS = 21  # enough pairwise rounds for MAX_LEAVES and one to spare
WIDTH = 6  # numbers in a digest of keys or rows
ZERO = ".".join("0" * WIDTH)


def _sha(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


# ------------------------------------------------------------------- the tree
def leaf_hash(key_text: Optional[str], content: Optional[bytes] = None) -> bytes:
    key = NULL_KEY if key_text is None else key_text.encode("utf-8")
    return _sha(LEAF + key + b"\x00" + (content or b""))


def node_hash(left: bytes, right: bytes) -> bytes:
    return _sha(NODE + left + right)


def _parents(nodes: Sequence[bytes]) -> list:
    return [node_hash(nodes[i], nodes[i + 1]) if i + 1 < len(nodes) else nodes[i] for i in range(0, len(nodes), 2)]


def top(nodes: Sequence[bytes]) -> Optional[bytes]:
    """The single node a list of nodes reduces to; None for an empty list."""
    nodes = list(nodes)
    while len(nodes) > 1:
        nodes = _parents(nodes)
    return nodes[0] if nodes else None


def sealed(count: int, top_node: Optional[bytes]) -> bytes:
    """A root: the top node together with the number of nodes below it."""
    return _sha(ROOT + int(count).to_bytes(8, "big") + (top_node or b""))


def range_root(leaves: Sequence[bytes]) -> bytes:
    ordered = sorted(leaves)
    return sealed(len(ordered), top(ordered))


def table_root(range_roots: Sequence[bytes]) -> bytes:
    """Over the range roots in range order (not sorted: their order is the plan's)."""
    return sealed(len(range_roots), top(range_roots))


def path(nodes: Sequence[bytes], index: int) -> list:
    """The hashes needed to climb from nodes[index] to the top: [side, hash]
    pairs, side 'L' when the partner stands to the left."""
    if len(nodes) <= 1:
        return []
    partner = index ^ 1
    step = [["L" if partner < index else "R", nodes[partner].hex()]] if partner < len(nodes) else []
    return step + path(_parents(nodes), index // 2)


def climb(node: bytes, steps: Sequence) -> bytes:
    for side, partner in steps:
        other = bytes.fromhex(partner)
        node = node_hash(other, node) if side == "L" else node_hash(node, other)
    return node


def proof_root(proof: dict) -> Optional[str]:
    """The table root a proof leads to, as hex; None when the proof does not
    hold together (its key, payload hash, paths and counts contradict each
    other). This says nothing yet about any table: see verify_proof()."""
    try:
        content = bytes.fromhex(proof["content"]) if proof.get("content") else None
        leaf = leaf_hash(proof["key"], content)
        if leaf.hex() != proof["leaf"].lower():
            return None
        in_range = sealed(int(proof["range_rows"]), climb(leaf, proof["range_path"]))
        if in_range.hex() != proof["range_root"].lower():
            return None
        root = sealed(int(proof["ranges"]), climb(in_range, proof["table_path"])).hex()
        return root if root == proof["table_root"].lower() else None
    except (KeyError, ValueError, TypeError, AttributeError):
        return None


def verify_proof(proof: dict, root: str) -> bool:
    """Check a proof made by FederatedTableMigrator.prove() with nothing but
    SHA-256: the document's key and payload hash lead to `root`.

    `root` is the table root YOU hold: the value recorded when the run was
    published (result.merkle_root, the REPORT event, the sign-off report). It
    is required, and it must not be taken from the proof. A proof carries its
    own root, so anyone can build one that holds together for a document that
    was never in the table; only the comparison with a root from elsewhere
    ties it to the table.
    """
    if isinstance(root, (bytes, bytearray)):
        root = bytes(root).hex()
    if not isinstance(root, str) or not root.strip():
        raise TypeError("verify_proof needs the table root you trust (hex), from the run's report, not from the proof")
    found = proof_root(proof) if isinstance(proof, dict) else None
    return found is not None and found == root.strip().lower()


# ------------------------------------------------------------------- the sums
def dotted(values: Sequence) -> str:
    return ".".join(str(int(v)) for v in values)


def add(digests: Sequence[Optional[str]], width: int = WIDTH) -> str:
    total = [0] * width
    for digest in digests:
        if digest:
            total = [a + int(b) for a, b in zip(total, digest.split("."))]
    return dotted(total)


def sub(digest: str, other: str) -> str:
    return dotted(int(a) - int(b) for a, b in zip(digest.split("."), other.split(".")))


# -------------------------------------------------------------------- the SQL
def sums_sql(column: str) -> str:
    """Four sums, each over one 7-byte slice of a 32-byte hash column. Any
    engine can compute the same four numbers (see sql/source_view.sql), which
    is why the digests of the payload hashes are kept in this slower form."""
    return ", ".join(
        f"COALESCE(SUM(CAST(conv(substr(hex({column}), {1 + 14 * i}, 14), 16, 10) AS DECIMAL(38,0))), 0)"
        for i in range(4)
    )


def _fast_sums_sql(*columns: str) -> str:
    """Six sums over two 64-bit hashes of the given columns. Each hash is cut
    into pieces of at most 24 bits, so a sum cannot overflow before 2**39
    rows. A NULL is hashed as a NULL, not skipped: (NULL, 5) and (5, NULL)
    differ."""
    hashed = ", ".join(f"{column}, {column} IS NULL" for column in columns)
    sums = []
    for salt in (1, 2):
        h = f"xxhash64({hashed}, {salt})"
        sums += [f"COALESCE(SUM({h} & 16777215), 0)", f"COALESCE(SUM(shiftrightunsigned({h}, 24) & 16777215), 0)",
                 f"COALESCE(SUM(shiftrightunsigned({h}, 48)), 0)"]
    return ", ".join(sums)


def key_sums_sql(key: str, length: str) -> str:
    """Digest of a set of rows by key and length: what the plan knows of them."""
    return _fast_sums_sql(key, length)


def row_sums_sql(key: str, length: str, content: str) -> str:
    """Digest of a set of rows by key, length and payload hash."""
    return _fast_sums_sql(key, length, content)


def _key_bytes_sql(key: str) -> str:
    return f"COALESCE(CAST(CAST({key} AS STRING) AS BINARY), X'FF')"


def leaf_sql(key: str, content: str) -> str:
    """The Merkle leaf of a row; equals leaf_hash()."""
    return f"unhex(sha2(concat(X'00', {_key_bytes_sql(key)}, X'00', COALESCE({content}, X'')), 256))"


def top_sql(leaf: str) -> str:
    """Aggregate expression: the top node over a group's leaves, as binary;
    NULL for an empty group. Equals top(sorted(leaves))."""
    pair = ("IF(get(fm_acc, 2 * fm_j + 1) IS NULL, get(fm_acc, 2 * fm_j), "
            "unhex(sha2(concat(X'01', get(fm_acc, 2 * fm_j), get(fm_acc, 2 * fm_j + 1)), 256)))")
    return (f"get(aggregate(sequence(1, {LEVELS}), "
            f"transform(sort_array(collect_list(hex({leaf}))), fm_x -> unhex(fm_x)), "
            "(fm_acc, fm_i) -> IF(size(fm_acc) <= 1, fm_acc, "
            f"transform(sequence(0, CAST((size(fm_acc) + 1) DIV 2 AS INT) - 1), fm_j -> {pair}))), 0)")
