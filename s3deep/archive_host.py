"""Entry point called by BackupPC through $Conf{ArchiveClientCmd}.

Usage: BackupPC_archiveHost_s3deep tarCreatePath splitPath parPath host bkupNum \\
           compPath fileExt splitSize outLoc parFile share

Only tarCreatePath, host, bkupNum, outLoc (ArchiveDest, used as the spool folder
unless [spool] dir is set) and share are used. Splitting, compression and
encryption are controlled by the config file.
"""

import fcntl
import logging
import logging.handlers
import os
import shutil
import signal
import sys
from pathlib import Path

from . import codec
from .archiver import ArchiveError, Archiver, fmt_bytes
from .config import ConfigError, load_config, resolve_config_path
from .store import Store

logger = logging.getLogger("s3deep")

USAGE = ("Usage: {} tarCreatePath splitPath parPath host bkupNum compPath fileExt "
         "splitSize outLoc parFile share\n")

DOCKER_HINT = (
    "Paths here must be valid where this script runs. If BackupPC runs in Docker, "
    "use the path inside the container (for example, a host folder /srv/backuppc "
    "mounted at /data/backuppc means ArchiveDest should be /data/backuppc/archive).")


class SetupError(Exception):
    pass


def setup_logging(log_dir: str | None):
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s: %(message)s"))
    console.setLevel(logging.INFO)
    logger.addHandler(console)
    if log_dir:
        if not os.path.isdir(log_dir):
            logger.warning("log folder %s does not exist; logging to stdout only. %s",
                           log_dir, DOCKER_HINT)
            return
        fh = logging.handlers.RotatingFileHandler(
            os.path.join(log_dir, "archive_run.log"), maxBytes=10 * 1024 * 1024, backupCount=5)
        fh.setFormatter(logging.Formatter("%(asctime)s %(process)d %(levelname)s: %(message)s"))
        logger.addHandler(fh)


def check_environment(cfg, tar_create: str, spool_dir: Path):
    if not (os.path.isfile(tar_create) and os.access(tar_create, os.X_OK)):
        raise SetupError(f"BackupPC_tarCreate {tar_create!r} is not an executable file")
    if not spool_dir.is_dir():
        raise SetupError(f"spool folder {spool_dir} does not exist. {DOCKER_HINT}")
    if not os.access(spool_dir, os.W_OK | os.X_OK):
        raise SetupError(f"spool folder {spool_dir} is not writable by uid {os.getuid()}")
    if cfg.compression == "zstd" and not (os.path.isfile(cfg.zstd_path) and os.access(cfg.zstd_path, os.X_OK)):
        raise SetupError(f"zstd not found at {cfg.zstd_path} (install it, e.g. 'apk add zstd', "
                         "or set [compression] method = \"none\")")
    try:
        codec.check_public_key(cfg)
    except codec.CodecError as e:
        raise SetupError(str(e)) from None
    # Worst case every slot holds a full, incompressible chunk plus gpg overhead.
    needed = int(cfg.buffer_chunks * cfg.chunk_size * 1.01)
    free = shutil.disk_usage(spool_dir).free
    if free < needed:
        raise SetupError(f"spool folder {spool_dir} has {fmt_bytes(free)} free; up to "
                         f"{fmt_bytes(needed)} is needed ({cfg.buffer_chunks} x "
                         f"{fmt_bytes(cfg.chunk_size)} chunks)")


def _raise_on_sigterm(signum, frame):
    raise SystemExit(f"terminated by signal {signum}")


def main(argv: list[str]) -> int:
    if len(argv) != 12:
        sys.stderr.write(USAGE.format(argv[0]))
        return 1
    tar_create, _split, _par, host, num_str, _comp, _ext, split_size, out_loc, _parfile, share = argv[1:]
    try:
        num = int(num_str)
    except ValueError:
        sys.stderr.write(f"bkupNum must be an integer, not {num_str!r}\n")
        return 1

    try:
        cfg = load_config()
    except ConfigError as e:
        sys.stderr.write(f"configuration error: {e}\n")
        return 1

    setup_logging(cfg.log_dir)
    signal.signal(signal.SIGTERM, _raise_on_sigterm)
    spool_dir = Path(cfg.spool_dir or out_loc)
    logger.info("archiving %s #%i (share %s) to s3://%s/%s using %s",
                host, num, share, cfg.bucket, cfg.prefix, resolve_config_path())
    if split_size not in ("", "0") and int(float(split_size)) != cfg.chunk_size:
        logger.info("ignoring ArchiveSplit (%s bytes); using [spool] chunk_size_mib = %i",
                    split_size, cfg.chunk_size // (1024 * 1024))

    try:
        check_environment(cfg, tar_create, spool_dir)
        if cfg.nice:
            os.nice(cfg.nice)
        lock_path = spool_dir / f".{host}.s3deep.lock"
        with open(lock_path, "w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SetupError(f"another archive of {host} is running (lock {lock_path})") from None
            store = Store(cfg)
            tar_cmd = [tar_create, "-t", "-h", host, "-n", str(num), "-s", share, "."]
            Archiver(cfg, store, host, num, tar_cmd, spool_dir).run()
            if cfg.keep_last > 0:
                try:
                    store.prune(host, cfg.keep_last, cfg.min_age_days)
                except Exception as e:  # the archive itself succeeded
                    logger.error("prune failed: %s", e)
    except (SetupError, ArchiveError) as e:
        logger.error("%s", e)
        return 1
    except (Exception, SystemExit, KeyboardInterrupt) as e:
        logger.exception("archive of %s #%i failed: %s", host, num, e)
        return 1
    logger.info("done")
    return 0
