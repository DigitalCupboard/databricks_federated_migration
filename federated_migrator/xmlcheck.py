"""What is inside one stored document: bytes, container, unpacking, XML, XSD.

Pure Python, no Spark. `check()` takes the bytes of one payload and answers
five questions in order, stopping at the first that fails:

  1. bytes       do they hash to the SHA-256 the load recorded for this row?
  2. container   is it a zip archive, a gzip stream or plain XML? (read from
                 the bytes themselves, so nobody has to say which)
  3. unpacking   does it decompress to the end, and does what comes out match
                 the checksum the container carries?
  4. well-formed does every file in it parse as XML, in the encoding the
                 document itself declares?
  5. schema      is it valid against the XSD for its root element?

Nothing is unpacked to disk and no unpacked copy is kept: the payload is
decompressed as a stream into the parser, and elements are dropped as soon as
they are closed, so a 200 MB document needs a few megabytes on top of its
packed bytes.

This module runs on the workers. validation.py ships it there by value, so the
package does not have to be installed on them; lxml does (Databricks Runtime
has it). Everything it needs beyond the standard library is imported inside
the functions for that reason.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import zipfile
import zlib

# One result row per document. The order is the order of the columns.
FIELDS = (("k", "STRING"), ("status", "STRING"), ("format", "STRING"), ("entries", "INT"), ("packed_bytes", "BIGINT"),
          ("unpacked_bytes", "BIGINT"), ("encoding", "STRING"), ("root", "STRING"), ("sha256", "STRING"),
          ("error", "STRING"), ("line", "INT"))
DDL = ", ".join(f"{name} {kind}" for name, kind in FIELDS)

# Worst first. A document with several files in its archive gets the worst of them.
STATUSES = ("ERROR", "HASH_MISMATCH", "EMPTY", "UNKNOWN_FORMAT", "ENCRYPTED", "CORRUPT", "TOO_LARGE", "MALFORMED",
            "INVALID", "NO_SCHEMA", "WELL_FORMED", "VALID")
GOOD = ("VALID", "WELL_FORMED")  # WELL_FORMED: no XSD was given, and the document parses
MEANING = {
    "VALID": "valid against its XSD",
    "WELL_FORMED": "parses as XML (no XSD was given)",
    "NO_SCHEMA": "parses as XML, but no XSD is configured for its root element",
    "INVALID": "parses as XML and breaks a rule of its XSD",
    "MALFORMED": "does not parse as XML",
    "TOO_LARGE": "unpacks to more than the limit",
    "CORRUPT": "the archive cannot be read to its end, or fails its own checksum",
    "ENCRYPTED": "the archive is encrypted",
    "UNKNOWN_FORMAT": "neither zip, gzip nor XML",
    "EMPTY": "no bytes, or an archive without a file",
    "HASH_MISMATCH": "the stored bytes do not hash to the SHA-256 recorded for the row",
    "ERROR": "the check itself failed (for example lxml is missing on the workers)",
}
CHUNK = 1 << 20
ANY_ROOT = "*"
PROBE = b"<?xml version='1.0'?><probe/>"  # what validation.py sends through the workers before a run


class TooLarge(Exception):
    pass


class _Counting:
    """A read-only stream that counts what passes and stops at a limit: an
    archive of a few kilobytes can unpack to terabytes."""

    def __init__(self, stream, limit):
        self.stream, self.limit, self.count = stream, limit, 0

    def read(self, size=-1):
        data = self.stream.read(CHUNK if size is None or size < 0 else size)
        self.count += len(data)
        if self.limit is not None and self.count > self.limit:
            raise TooLarge(f"unpacks to more than {self.limit:,} bytes")
        return data

    def drain(self):
        while self.read(CHUNK):
            pass


def sniff(data: bytes) -> str:
    """zip, gzip, xml or unknown, from the first bytes."""
    if data[:4] in (b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08"):
        return "zip"
    if data[:2] == b"\x1f\x8b":
        return "gzip"
    # XML may start with a byte order mark, and in UTF-16/32 every other byte is zero
    if data[:64].lstrip(b"\xef\xbb\xbf\xff\xfe\x00 \t\r\n")[:1] == b"<":
        return "xml"
    return "unknown"


def _openers(data: bytes, kind: str) -> list:
    """(name, function that opens a fresh stream) for every file in the container."""
    if kind == "zip":
        archive = zipfile.ZipFile(io.BytesIO(data))
        files = [info for info in archive.infolist() if not info.is_dir()]
        if any(info.flag_bits & 0x1 for info in files):
            raise PermissionError("the archive is encrypted")
        return [(info.filename, lambda info=info: archive.open(info)) for info in files]
    if kind == "gzip":
        return [("", lambda: gzip.GzipFile(fileobj=io.BytesIO(data)))]
    return [("", lambda: io.BytesIO(data))]


def _parse(stream, schema, encoding):
    """Read one XML document from a stream, keeping nothing. Returns (root, encoding).
    With `schema`, the document is validated while it is read."""
    from lxml import etree

    etree.clear_error_log()  # the log is per thread, and the next error must be this document's
    context = etree.iterparse(stream, events=("start", "end"), schema=schema, encoding=encoding, huge_tree=True,
                              resolve_entities=False, no_network=True, load_dtd=False)
    root = None
    for event, element in context:
        if event == "start":
            root = element.tag if root is None else root
            continue
        element.clear()  # closed: nothing later needs it
        parent = element.getparent()
        if parent is not None:
            while element.getprevious() is not None:
                del parent[0]
    return root, context.root.getroottree().docinfo.encoding


def _message(exc, domain=None) -> tuple:
    """(text, line) of an lxml error: up to three distinct messages, and how many more there were."""
    entries = [e for e in getattr(exc, "error_log", None) or [] if domain is None or e.domain_name == domain]
    texts = list(dict.fromkeys(e.message for e in entries if e.message))
    if not texts:
        return str(exc)[:1000], getattr(exc, "lineno", None) or None
    more = f" (and {len(texts) - 3:,} more)" if len(texts) > 3 else ""
    line = next((e.line for e in entries if e.line), None)
    return ("; ".join(texts[:3]) + more)[:1000], line


def pick(schemas, root):
    """The XSD for a root element: by its full name '{namespace}name', by its
    bare name, or the one registered for every root ('*')."""
    if not schemas or root is None:
        return None
    return schemas.get(root) or schemas.get(root.rsplit("}", 1)[-1]) or schemas.get(ANY_ROOT)


def _one(opener, schemas, limit, encoding, document=True) -> dict:
    """One file of the container. Returns status, error, line, bytes, encoding, root.
    With document=False the file is only unpacked to its end (an attachment next to the XML)."""
    from lxml import etree

    out = {"status": None, "error": None, "line": None, "bytes": 0, "encoding": None, "root": None}
    reader, broken = _Counting(opener(), limit), None
    try:
        try:
            if document:
                out["root"], out["encoding"] = _parse(reader, None, encoding)
        except etree.XMLSyntaxError as exc:
            broken = _message(exc)
        # To the end whatever the parser made of it: the container's checksum is only checked there,
        # and a truncated archive must be reported as that, not as XML that ends early.
        reader.drain()
    except TooLarge as exc:
        return {**out, "status": "TOO_LARGE", "error": str(exc), "bytes": reader.count}
    except (zipfile.BadZipFile, EOFError, zlib.error, OSError, NotImplementedError, RuntimeError) as exc:
        return {**out, "status": "CORRUPT", "error": f"{type(exc).__name__}: {exc}"[:1000], "bytes": reader.count}
    out["bytes"] = reader.count
    if not document:
        return {**out, "status": "VALID" if schemas is not None else "WELL_FORMED"}  # nothing to say against it
    if broken:
        return {**out, "status": "MALFORMED", "error": broken[0], "line": broken[1]}
    if schemas is None:
        return {**out, "status": "WELL_FORMED"}
    schema = pick(schemas, out["root"])
    if schema is None:
        return {**out, "status": "NO_SCHEMA", "error": f"no XSD is configured for the root element {out['root']}"}
    try:  # a second read: validating while a document is still being judged well-formed blurs the two answers
        _parse(_Counting(opener(), limit), schema, encoding)
    except etree.XMLSyntaxError as exc:
        text, line = _message(exc, "SCHEMASV")
        return {**out, "status": "INVALID", "error": text, "line": line}
    return {**out, "status": "VALID"}


def check(data, *, expect=None, schemas=None, max_unpacked=None, encoding=None) -> dict:
    """Check one payload. Returns a dict with every name in FIELDS except `k`.

    expect        the SHA-256 the load recorded for this row (bytes), or None
    schemas       None for no XSD, or {root name or '*': compiled lxml XMLSchema}
    max_unpacked  stop when the payload unpacks to more than this many bytes
    encoding      override the encoding the documents declare (see the README)

    Never raises: a failure of the check itself comes back as status ERROR.
    """
    out = {name: None for name, _ in FIELDS if name != "k"}

    def result(status, error=None, line=None):
        out.update(status=status, error=(str(error)[:1000] if error else None), line=int(line) if line else None)
        return out

    try:
        if not data:
            return result("EMPTY", "the payload is NULL or has no bytes")
        data = bytes(data)
        digest = hashlib.sha256(data).digest()
        out.update(packed_bytes=len(data), sha256=digest.hex())
        if expect is not None and bytes(expect) != digest:
            return result("HASH_MISMATCH", f"the row records {bytes(expect).hex()}, the stored bytes hash to {digest.hex()}")
        kind = sniff(data)
        out["format"] = kind
        if kind == "unknown":
            return result("UNKNOWN_FORMAT", f"the payload starts with {data[:8].hex()}: neither zip, gzip nor XML")
        try:
            openers = _openers(data, kind)
        except PermissionError as exc:
            return result("ENCRYPTED", exc)
        except (zipfile.BadZipFile, OSError, ValueError) as exc:
            return result("CORRUPT", f"{type(exc).__name__}: {exc}")
        out["entries"] = len(openers)
        if not openers:
            return result("EMPTY", "the archive holds no file")
        # An archive may carry attachments next to its XML. When it names any file *.xml, those are the
        # documents and the rest is only unpacked; when it names none, every file has to be one.
        named = [name.lower().endswith(".xml") for name, _ in openers]
        worst, total = None, 0
        for (name, opener), is_xml in zip(openers, named):
            left = None if max_unpacked is None else max(0, max_unpacked - total)
            found = _one(opener, schemas, left, encoding, document=is_xml or not any(named))
            total += found["bytes"]
            if out["root"] is None:
                out.update(root=found["root"], encoding=found["encoding"])
            if worst is None or STATUSES.index(found["status"]) < STATUSES.index(worst["status"]):
                worst = dict(found, name=name)
        out["unpacked_bytes"] = total
        where = f"{worst['name']}: " if worst["error"] and len(openers) > 1 else ""
        return result(worst["status"], where + worst["error"] if worst["error"] else None, worst["line"])
    except Exception as exc:  # noqa: BLE001 - one document must not stop the check of a table
        return result("ERROR", f"{type(exc).__name__}: {exc}")


def load_schemas(spec):
    """Compile the XSDs of a spec {root name or '*': path}. None for no XSD.
    Read from the path, so that xs:include and xs:import resolve next to it."""
    if not spec:
        return None
    from lxml import etree

    return {root: etree.XMLSchema(etree.parse(path)) for root, path in spec.items()}


def versions() -> str:
    from lxml import etree

    return "lxml {} (libxml2 {})".format(".".join(map(str, etree.LXML_VERSION[:3])), ".".join(map(str, etree.LIBXML_VERSION)))


def checker(spec, max_unpacked, encoding):
    """A function (key, payload, recorded hash) -> result dict (FIELDS). The XSDs
    are compiled on first use, on the worker: a compiled schema cannot travel."""
    state: dict = {}

    def one(key, data, recorded):
        if not state:
            try:
                state.update(schemas=load_schemas(spec), failed=None)
            except Exception as exc:  # noqa: BLE001 - reported per document, so the driver can say what is wrong
                state.update(schemas=None, failed=f"{type(exc).__name__}: {exc}"[:1000])
        if state["failed"]:
            found = {name: None for name, _ in FIELDS}
            found.update(status="ERROR", error=state["failed"])
        else:
            found = check(data, expect=recorded, schemas=state["schemas"], max_unpacked=max_unpacked, encoding=encoding)
            if data is not None and len(data) == len(PROBE) and bytes(data) == PROBE and found["status"] != "ERROR":
                found["error"] = versions()  # the probe answers with what the workers have
        found["k"] = key
        return found

    return one


def arrow_runner(one):
    """For DataFrame.mapInArrow: batches of (k, payload, recorded hash) in, one row per document out."""

    def run(batches):
        import pyarrow as pa

        kinds = {"STRING": pa.string(), "INT": pa.int32(), "BIGINT": pa.int64()}
        for batch in batches:
            keys, payloads, hashes = batch.column(0), batch.column(1), batch.column(2)
            rows = [one(keys[i].as_py(), payloads[i].as_py(), hashes[i].as_py()) for i in range(batch.num_rows)]
            yield pa.RecordBatch.from_arrays([pa.array([row[name] for row in rows], type=kinds[kind])
                                              for name, kind in FIELDS], names=[name for name, _ in FIELDS])

    return run


def rows_runner(one):
    """For RDD.mapPartitions: rows of (k, payload, recorded hash) in, tuples in the order of FIELDS out.
    Needs neither pyarrow nor pandas; Spark sizes the batches it pickles from the rows themselves."""
    names = [name for name, _ in FIELDS]

    def run(rows):
        for row in rows:
            found = one(row[0], row[1], row[2])
            yield tuple(found[name] for name in names)

    return run
