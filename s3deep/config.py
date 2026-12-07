"""Configuration loading and validation for the S3 Deep Archive uploader."""

import os
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path

CONFIG_ENV_VAR = "BACKUPPC_S3DEEP_CONFIG"
REPO_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = REPO_DIR / "config.toml"

MIB = 1024 * 1024
GIB = 1024 * MIB

# S3 limits for multipart uploads.
S3_MAX_PARTS = 10_000
S3_MIN_PART_SIZE = 5 * MIB


class ConfigError(Exception):
    pass


@dataclass
class Config:
    # [s3]
    bucket: str = ""
    prefix: str = "backuppc"
    region: str | None = None
    profile: str | None = None
    endpoint_url: str | None = None
    storage_class: str = "DEEP_ARCHIVE"
    # [gpg]
    gpg_recipient: str = ""
    gpg_path: str = "/usr/bin/gpg"
    gpg_homedir: str | None = None
    # [compression]
    compression: str = "zstd"
    zstd_path: str = "/usr/bin/zstd"
    zstd_level: int = 3
    zstd_threads: int = 0
    # [spool]
    spool_dir: str | None = None
    chunk_size: int = 16 * GIB
    buffer_chunks: int = 3
    # [upload]
    part_size: int = 64 * MIB
    upload_concurrency: int = 8
    upload_retries: int = 5
    # [prune]
    keep_last: int = 0
    min_age_days: int = 180
    # [log]
    log_dir: str | None = None
    nice: int = 10

    def validate(self):
        if not self.bucket:
            raise ConfigError("[s3] bucket is required")
        if not self.gpg_recipient:
            raise ConfigError("[gpg] recipient (a public key fingerprint) is required")
        if self.compression not in ("zstd", "none"):
            raise ConfigError(f"[compression] method must be 'zstd' or 'none', not {self.compression!r}")
        if self.chunk_size < MIB:
            raise ConfigError("[spool] chunk_size_mib must be at least 1")
        if self.buffer_chunks < 1:
            raise ConfigError("[spool] buffer_chunks must be at least 1")
        if self.part_size < S3_MIN_PART_SIZE:
            raise ConfigError("[upload] part_size_mib must be at least 5 (the S3 minimum)")
        # Encrypted chunks can be slightly larger than the raw chunk; leave headroom.
        max_object = int(self.chunk_size * 1.01) + MIB
        if max_object / self.part_size > S3_MAX_PARTS:
            raise ConfigError(
                f"chunk_size_mib / part_size_mib exceeds S3's {S3_MAX_PARTS} part limit; "
                "raise [upload] part_size_mib")
        if self.upload_concurrency < 1:
            raise ConfigError("[upload] concurrency must be at least 1")
        if self.keep_last < 0 or self.min_age_days < 0:
            raise ConfigError("[prune] keep_last and min_age_days must not be negative")
        return self


# Maps (section, key) in the TOML file to (attribute, converter).
_SCHEMA = {
    ("s3", "bucket"): ("bucket", str),
    ("s3", "prefix"): ("prefix", str),
    ("s3", "region"): ("region", str),
    ("s3", "profile"): ("profile", str),
    ("s3", "endpoint_url"): ("endpoint_url", str),
    ("s3", "storage_class"): ("storage_class", str),
    ("gpg", "recipient"): ("gpg_recipient", str),
    ("gpg", "path"): ("gpg_path", str),
    ("gpg", "homedir"): ("gpg_homedir", str),
    ("compression", "method"): ("compression", str),
    ("compression", "zstd_path"): ("zstd_path", str),
    ("compression", "level"): ("zstd_level", int),
    ("compression", "threads"): ("zstd_threads", int),
    ("spool", "dir"): ("spool_dir", str),
    ("spool", "chunk_size_mib"): ("chunk_size", lambda v: int(v) * MIB),
    ("spool", "buffer_chunks"): ("buffer_chunks", int),
    ("upload", "part_size_mib"): ("part_size", lambda v: int(v) * MIB),
    ("upload", "concurrency"): ("upload_concurrency", int),
    ("upload", "retries"): ("upload_retries", int),
    ("prune", "keep_last"): ("keep_last", int),
    ("prune", "min_age_days"): ("min_age_days", int),
    ("log", "dir"): ("log_dir", str),
    ("log", "nice"): ("nice", int),
}


def config_from_dict(data: dict) -> Config:
    values = {}
    for section, entries in data.items():
        if not isinstance(entries, dict):
            raise ConfigError(f"unexpected top-level key {section!r}; settings belong in sections")
        for key, value in entries.items():
            try:
                attr, convert = _SCHEMA[(section, key)]
            except KeyError:
                raise ConfigError(f"unknown setting [{section}] {key}") from None
            values[attr] = convert(value)
    known = {f.name for f in fields(Config)}
    assert set(values) <= known
    return Config(**values).validate()


def resolve_config_path(path: str | os.PathLike | None = None) -> Path:
    if path:
        return Path(path)
    if os.environ.get(CONFIG_ENV_VAR):
        return Path(os.environ[CONFIG_ENV_VAR])
    return DEFAULT_CONFIG_PATH


def load_config(path: str | os.PathLike | None = None) -> Config:
    config_path = resolve_config_path(path)
    if not config_path.is_file():
        raise ConfigError(
            f"config file {config_path} not found; copy config.example.toml to {DEFAULT_CONFIG_PATH} "
            f"or set {CONFIG_ENV_VAR}")
    with open(config_path, "rb") as fd:
        try:
            data = tomllib.load(fd)
        except tomllib.TOMLDecodeError as e:
            raise ConfigError(f"{config_path}: {e}") from None
    return config_from_dict(data)
