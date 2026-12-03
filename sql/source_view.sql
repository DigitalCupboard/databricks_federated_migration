/*  Run ON SQL SERVER. This view is the only object the migration needs there.
    Written from the documentation, not executed against a server from where
    this package was built: test it on a small table first.

    The view adds two columns to every row, so the hash and the length travel
    with the payload in the same read:

      sha256_src   SHA-256 of the stored bytes, computed by SQL Server
      bytes_src    length of the stored bytes

    Databricks stores what it receives, hashes the stored bytes and compares
    them with sha256_src. SQL Server never scans the table a second time for
    validation, and it computes sha256_src only for rows whose payload is being
    read: the planning pass and every key-only re-read ask for id and bytes_src
    alone, which costs no hashing.

    Requirements and notes
    - SQL Server 2016 or later: older versions limit HASHBYTES to 8,000 bytes.
    - The payload must be binary. If the column is of type xml, federation
      would deliver it as text, which is not the stored bytes: cast it to
      varbinary(max) here and hash that.
    - If the application already stores a SHA-256 per document, expose that
      column as sha256_src instead of computing it. It costs SQL Server
      nothing, and it also proves the document has not changed since the hash
      was recorded.
    - Federation exposes a view like any table: source_catalog.dbo.v_docs.
*/
CREATE OR ALTER VIEW dbo.v_docs
AS
SELECT
    d.id,
    d.created_at,
    d.payload,
    HASHBYTES('SHA2_256', d.payload)        AS sha256_src,
    CAST(DATALENGTH(d.payload) AS bigint)   AS bytes_src
FROM dbo.docs AS d;
GO

/*  Optional spot check, run ON SQL SERVER for ONE range by hand. It is not
    part of the migration and should stay rare: it makes SQL Server read and
    hash the range again.

    It returns the same four-number digest the migrator records per range
    (fm_log.digest_src and digest_dbx, joined by dots). Each number is the sum
    of one 7-byte slice of every row's SHA-256, so the result does not depend
    on row order and any engine can reproduce it.

    Take @lo and @hi from fm_log.lo and fm_log.hi of a PLAN row. Both are keys
    that belong to the range, so both ends are inclusive.
*/
DECLARE @lo bigint = 1, @hi bigint = 100000;
SELECT
    COUNT_BIG(*)                                                         AS row_count,
    SUM(CAST(DATALENGTH(x.payload) AS bigint))                           AS payload_bytes,
    SUM(CAST(CAST(SUBSTRING(x.h,  1, 7) AS bigint) AS decimal(38, 0)))   AS d1,
    SUM(CAST(CAST(SUBSTRING(x.h,  8, 7) AS bigint) AS decimal(38, 0)))   AS d2,
    SUM(CAST(CAST(SUBSTRING(x.h, 15, 7) AS bigint) AS decimal(38, 0)))   AS d3,
    SUM(CAST(CAST(SUBSTRING(x.h, 22, 7) AS bigint) AS decimal(38, 0)))   AS d4
FROM (
    SELECT d.payload, HASHBYTES('SHA2_256', d.payload) AS h
    FROM dbo.docs AS d
    WHERE d.id >= @lo AND d.id <= @hi
) AS x;
