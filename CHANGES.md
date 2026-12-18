# Changelog

## 1.2.2 (unreleased)

- The README and the package description carry the product name Cloudbrine Database S3 Blobs.
  The package name stays `zodb-s3blobs`.
- Rename the ty rule `unresolved-import` to `import-not-found`, which current ty versions use.

- Write blob cache entries atomically. `S3BlobCache.put()` copied the blob
  straight to its final path. A concurrent `get()` for the same blob could
  return a file that was still being written, and a worker killed in the
  middle of the copy left a truncated file under its final name. A ZODB
  export (Zope copy/paste) that read such a file failed on import with
  `OverflowError` or `ExportError: Truncated export file`. `put()` now copies
  into a `.partial` file in the same directory and renames it into place.
  Cache cleanup removes `.partial` files that nothing has written to for an
  hour. Two races between `put()` and a cleanup that runs at the same time
  are fixed as well: the size is read before the file gets its final name,
  and the directory is created again when it is gone.
  Fixes #36.

- Do not lose a cache cleanup request. A request that arrived while the
  cleanup thread was still alive was dropped, even when that thread had
  already listed the cache and so could not see the blobs that caused the
  request. The cache then stayed over `cache-size` until the next request,
  which comes after another 10 % of `cache-size` has been loaded, and a
  cache that was only read after that stayed over its limit. The running
  thread now does one more pass for such a request. This also ends the
  random failures of `test_notify_loaded_triggers_cleanup`.
  Fixes #40.

## 1.2.1

- Log why blob downloads fail. Every failed attempt on the download client
  is logged at INFO with operation, key and cause (exception, or HTTP status
  and S3 error code), including attempts that a later retry recovers. When
  all attempts fail, a WARNING names key, elapsed time and the last cause, and
  the re-raised `RetriesExceededError` carries the same message instead of a
  bare "Max Retries Exceeded"; the type is unchanged and the cause is chained.
  Fixes #32.

- Declare and test Python 3.15 support: trove classifier and CI test matrix.
  The test suite passes on 3.15.0 without code changes.

- Fix the environment variable syntax in the README and the ZConfig key
  descriptions: ZConfig expands `$(NAME)` from the environment; `$NAME` and
  `${NAME}` only expand `%define` names, so the documented `$S3_ACCESS_KEY`
  failed at startup with `SubstitutionReplacementError`.

- README: describe the `IMVCCStorage` support (#23) and the extended pack
  garbage collection (#24) in the feature list and the RelStorage section,
  and warn that the first pack after upgrading to 1.2.0 can delete many S3
  objects.

## 1.2.0

- Give blob downloads and HEAD requests their own S3 client with short
  timeouts and bounded retries: connect 5 s, read 10 s, two botocore attempts
  (standard retry mode), and two s3transfer attempts instead of five.
  Previously a stalled connection blocked the web request that needed the
  blob for the 300 s upload read timeout before the retry succeeded, and the
  nested retries allowed far longer. Uploads, deletes and listings keep their
  60 s / 300 s timeouts (#14). All five values are configurable with the new
  `s3-connect-timeout`, `s3-read-timeout`, `s3-download-connect-timeout`,
  `s3-download-read-timeout` and `s3-download-max-attempts` keys and the
  matching `S3Client` arguments. Fixes #25.

- Provide `IMVCCStorage` when the base storage does (e.g. RelStorage).
  Previously `ZODB.DB` wrapped `S3BlobStorage` in an `MVCCAdapter`, which
  never polls the base storage for invalidations, so a process didn't see
  commits made by other processes. Connections now get their own
  `S3BlobStorage` instance from `new_instance()`, and `release()` removes its
  temporary directory.

- Fix blob garbage collection on pack. Blobs of superseded revisions were
  never deleted, only those of objects removed entirely. Pack now deletes every
  blob whose revision the base storage no longer has, and keeps those a
  history-preserving storage keeps after `pack_time` (read from `object_state`
  on history-preserving RelStorage). It also no longer deletes blobs of
  transactions that are still committing: a new object's blob is uploaded in
  `tpc_vote`, before the object can be loaded, and was removed as an orphan.

- Lower ruff's C901 max-complexity threshold from 15 to 13 as part of the
  ecosystem-wide complexity ratchet. The code base passes as-is.

- Enable ruff's cyclomatic-complexity check (`C901`, mccabe) with
  `max-complexity = 15`. The code base passes as-is.

- Bump `hynek/build-and-inspect-python-package` from v2 to v3.0.1. Hatchling now
  emits `Metadata-Version: 2.5`, which the Twine bundled in v2 rejects with
  `InvalidDistribution: '2.5' is not a valid metadata version` — the release
  build failed before uploading anything. v3 ships Twine 7, which supports it.

- Add the `LICENSE.txt` file with the full Zope Public License 2.1 text.
  The packaging metadata already declared `ZPL-2.1`, but the license text
  itself was missing from the repository, so GitHub reported "No license" and
  the terms could not be verified from the source tree alone. Fixes #17.

## 1.1.0

- Add `multipart_threshold` parameter (default: 5 GB) to disable multipart
  uploads. Hetzner S3 still returns intermittent `400 Bad Request` on
  `UploadPart` despite the checksum fix in 1.0.6. Single PUT requests up to
  5 GB (S3 limit) are reliable on all providers. Fixes #13.

## 1.0.7

- Increase default `read_timeout` from 60 to 300 seconds. The 60s timeout
  caused false retries during concurrent uploads — botocore interpreted slow
  S3 responses as timeouts and retried, making every affected upload take
  exactly ~60 seconds regardless of blob size.

## 1.0.6

- Fix S3 multipart uploads failing on Ceph-based providers (Hetzner,
  DigitalOcean Spaces, etc.) with `400 Bad Request`. Root cause: boto3
  >= 1.36.0 sends CRC checksum headers that non-AWS backends reject.
  Fixed by setting `request_checksum_calculation="when_required"` in the
  botocore Config. Multipart uploads now work correctly on all providers.
- Remove `multipart_threshold` parameter and `S3_MULTIPART_THRESHOLD`
  env var (workaround no longer needed).
- Add `s3_max_concurrency` parameter (default: 1) to control parallel
  part upload threads per file.
- Require `boto3 >= 1.36.0`, `s3transfer >= 0.11.2`.
- Fix `AttributeError: 'RelStorage' object has no attribute '_tid'` when using
  RelStorage as base storage (#8). S3BlobStorage now extracts the TID from
  RelStorage's internal TPC phase object and forces `LOCK_EARLY` so the TID is
  available during `tpc_vote` for S3 key construction.

## 1.0.5

- Add `multipart_threshold` parameter to `S3Client` (default: 500 MB).
  Hetzner Object Storage (and some other S3-compatible providers) return
  400 Bad Request on `UploadPart` operations. The high default avoids
  multipart uploads for typical blob sizes. AWS users who want multipart
  for large files can lower the threshold.

## 1.0.4

- Increase S3 `max_pool_connections` from 10 to 50 to prevent connection pool
  exhaustion during parallel blob migrations (boto3 multipart uploads use up to
  10 threads per upload).

## 1.0.3

Security review fixes (addresses #6):

- **S3-H1:** Restrict cache subdirectory permissions to `0o700` (cache and s3client).
- **S3-H2:** Fix TOCTOU race in cache `get()` — use atomic `os.utime()` instead of `os.path.exists()`.
- **S3-H3:** Document AWS SSE-C deprecation (April 2026) in README and ZConfig schema.
- **S3-M1:** Validate `s3-prefix` against safe character set; reject `..` path traversal.
- **S3-M2:** Document SSE-C key memory lifetime limitation.
- **S3-M3:** Add `close()` method to `S3BlobCache`; call it from `S3BlobStorage.close()`.
- **S3-M4:** Strict regex validation in `_oid_from_key()` for GC key parsing.
- **S3-M5:** Wrap boto3 `ClientError` in `S3OperationError` to avoid leaking infrastructure details.
- **S3-L1:** Document reproducible deployment lockfile workflow.
- **S3-L2:** Add `pip-audit` dependency scanning to CI.
- **S3-L3:** Already addressed — `connect_timeout` and `read_timeout` configurable since 1.0.0.


## 1.0.2

- Security hardening: restrict temp and cache directory permissions to `0o700`.
- Fix `_oid_from_key` crash on oversized hex values during `pack()`.
- Keep S3 object listing lazy in `pack()` GC to avoid memory issues with large buckets.
- Clean up temp directory on `close()` to prevent disk space leakage.


## 1.0.1

- Fix `loadBlob` to check pending (in-transaction) blobs before S3/cache, preventing `POSKeyError` during savepoint commits.


## 1.0.0

- Initial release.
- Wraps any ZODB base storage to store blobs in S3-compatible object storage.
- Local LRU filesystem cache with background eviction.
- Full ZODB two-phase commit integration (upload in `tpc_vote`, no S3 ops in `tpc_finish`).
- MVCC support via `new_instance()`.
- Garbage collection of orphaned S3 objects during `pack()`.
- ZConfig integration (`<s3blobstorage>` section) with environment variable substitution.
- SSE-C (Server-Side Encryption with Customer-Provided Keys) support.
- Works with AWS S3, MinIO, Ceph, DigitalOcean Spaces, Hetzner Object Storage.
