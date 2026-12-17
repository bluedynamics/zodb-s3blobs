from ZODB.utils import oid_repr
from zodb_s3blobs.interfaces import IS3BlobCache
from zope.interface import implementer

import contextlib
import logging
import os
import shutil
import tempfile
import threading
import time


logger = logging.getLogger(__name__)

# A ``.partial`` file nothing has written to for this long belongs to a
# worker that was killed inside ``put()``.  Long enough that a peer process
# copying a large blob into the same directory is never disturbed.
_ABANDONED_PARTIAL_SECONDS = 3600


def _hex(data):
    """Convert oid/tid bytes to hex string without 0x prefix."""
    return oid_repr(data).removeprefix("0x").lstrip("0") or "0"


@implementer(IS3BlobCache)
class S3BlobCache:
    """Local filesystem LRU cache for S3 blobs.

    Files are stored as {cache_dir}/{oid_hex}/{tid_hex}.blob.
    Background cleanup removes oldest files (by atime) when
    total size exceeds max_size.
    """

    def __init__(self, cache_dir, max_size=1024 * 1024 * 1024):
        self.cache_dir = cache_dir
        self.max_size = max_size
        self._target_size = int(max_size * 0.9)
        self._check_threshold = max(int(max_size * 0.1), 1)
        self._bytes_loaded = 0
        self._lock = threading.Lock()
        self._checker_thread = None
        # Both guarded by ``_lock``.  The cleanup thread clears
        # ``_cleanup_running`` in the same step in which it finds no recorded
        # request, so a request cannot fall between the two (#40).
        self._cleanup_running = False
        self._cleanup_requested = False
        os.makedirs(cache_dir, exist_ok=True, mode=0o700)

    def _blob_path(self, oid, tid):
        oid_hex = _hex(oid)
        tid_hex = _hex(tid)
        return os.path.join(self.cache_dir, oid_hex, f"{tid_hex}.blob")

    def get(self, oid, tid):
        path = self._blob_path(oid, tid)
        try:
            os.utime(path)  # touch atime; also verifies file exists
            return path
        except FileNotFoundError:
            return None

    def put(self, oid, tid, source_path):
        """Copy ``source_path`` into the cache and return its cached path.

        The file is written next to its final path and renamed into place,
        so a concurrent ``get()`` sees either no file or the complete one.
        The ``.partial`` file is not counted as cached data.  A worker killed
        mid-copy leaves it behind, and a later cleanup run removes it.
        """
        path = self._blob_path(oid, tid)
        partial_path = self._create_partial(os.path.dirname(path))
        try:
            shutil.copy2(source_path, partial_path)
            # Before the rename: a running cleanup may evict the new entry
            # the moment it appears under its final name.
            size = os.path.getsize(partial_path)
            os.replace(partial_path, path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(partial_path)
            raise
        self.notify_loaded(size)
        return path

    def _create_partial(self, directory):
        """Create an empty ``.partial`` file in ``directory``, return its path.

        Cleanup removes a directory it has emptied.  That can hit this
        directory between its creation and the creation of the file, so the
        directory is created again when it is gone.
        """
        retries_left = 2
        while True:
            os.makedirs(directory, exist_ok=True, mode=0o700)
            try:
                fd, partial_path = tempfile.mkstemp(dir=directory, suffix=".partial")
            except FileNotFoundError:
                if not retries_left:
                    raise
                retries_left -= 1
                continue
            os.close(fd)
            return partial_path

    def notify_loaded(self, byte_count):
        with self._lock:
            self._bytes_loaded += byte_count
            if self._bytes_loaded >= self._check_threshold:
                self._bytes_loaded = 0
                self._start_cleanup()

    def _start_cleanup(self):
        """Request a cleanup run in the background thread.

        Must be called with self._lock held.

        A cleanup that is already running may have listed the cache before
        this request, so it does one more pass before it ends.
        """
        t = self._checker_thread
        # ``is_alive()`` as well: a thread that died must not block cleanup.
        if self._cleanup_running and t is not None and t.is_alive():
            self._cleanup_requested = True
            return
        self._cleanup_running = True
        t = threading.Thread(target=self._cleanup_until_idle, daemon=True)
        self._checker_thread = t
        t.start()

    def _cleanup_until_idle(self):
        """Body of the cleanup thread: clean up until no request is recorded."""
        while True:
            self._cleanup()
            with self._lock:
                if not self._cleanup_requested:
                    self._cleanup_running = False
                    return
                self._cleanup_requested = False

    def _remove_abandoned_partial(self, partial_path, abandoned_before):
        """Remove a ``.partial`` file not written to since ``abandoned_before``.

        Age is judged by ctime.  ``copy2()`` ends by giving the file the
        mtime of its source, so the mtime of a file that is about to be
        renamed can be arbitrarily old.
        """
        try:
            if os.stat(partial_path).st_ctime >= abandoned_before:
                return
            os.remove(partial_path)
        except OSError:
            return
        logger.info("Removed abandoned partial blob file: %s", partial_path)
        self._remove_dir_if_empty(os.path.dirname(partial_path))

    def _remove_dir_if_empty(self, directory):
        if directory != self.cache_dir:
            with contextlib.suppress(OSError):
                os.rmdir(directory)

    def _cleanup(self):
        """Remove oldest files until total size is under target.

        Also removes ``.partial`` files left behind by killed workers.
        """
        try:
            abandoned_before = time.time() - _ABANDONED_PARTIAL_SECONDS
            files = []
            for dirpath, _dirnames, filenames in os.walk(self.cache_dir):
                for fn in filenames:
                    fp = os.path.join(dirpath, fn)
                    if fn.endswith(".partial"):
                        self._remove_abandoned_partial(fp, abandoned_before)
                    elif fn.endswith(".blob"):
                        try:
                            st = os.stat(fp)
                            files.append((st.st_atime, st.st_size, fp))
                        except OSError:
                            pass

            total_size = sum(size for _, size, _ in files)
            if total_size <= self.max_size:
                return

            # Sort by atime ascending (oldest first)
            files.sort(key=lambda x: x[0])

            for _atime, size, fp in files:
                if total_size <= self._target_size:
                    break
                try:
                    os.remove(fp)
                    total_size -= size
                    self._remove_dir_if_empty(os.path.dirname(fp))
                except OSError:
                    pass
        except Exception:
            logger.exception("Error during cache cleanup")

    def close(self):
        """Stop cleanup thread and wait for it to finish."""
        with self._lock:
            t = self._checker_thread
        if t is not None:
            t.join(timeout=5)

    def wait_for_cleanup(self):
        """Wait for any running cleanup thread to finish. For testing."""
        with self._lock:
            t = self._checker_thread
        if t is not None:
            t.join(timeout=10)

    def current_size(self):
        """Return total size of cached files. For testing."""
        total = 0
        for dirpath, _dirnames, filenames in os.walk(self.cache_dir):
            for fn in filenames:
                if fn.endswith(".blob"):
                    with contextlib.suppress(OSError):
                        total += os.path.getsize(os.path.join(dirpath, fn))
        return total
