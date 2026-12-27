"""Read-only plugin release store for controlled plugin update distribution."""
from __future__ import annotations

from collections import OrderedDict
import hashlib
import json
import logging
from pathlib import Path
import re
import threading
from typing import Any

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+(?:[a-zA-Z0-9.+-]*)$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

MAX_MANIFEST_BYTES = 64 * 1024
MAX_PACKAGE_BYTES = 20 * 1024 * 1024

_OPTIONAL_PASSTHROUGH_FIELDS = (
    "requires_app",
    "requires_python",
    "platforms",
    "changelog",
    "published_at",
    "signature",
    "min_upgrade_from",
)


class InvalidPluginRequestError(Exception):
    """Raised when plugin name or version fails strict format validation."""


class PluginReleaseNotFoundError(Exception):
    """Raised when release store is disabled or requested plugin/package does not exist."""


class CorruptPluginReleaseError(Exception):
    """Raised when latest.json or its referenced package is invalid or unreadable."""


def validate_plugin_name(name: str) -> str:
    """Validate plugin name against strict identifier pattern."""
    if not isinstance(name, str) or not _NAME_RE.fullmatch(name):
        raise InvalidPluginRequestError("无效的插件名称")
    return name


def validate_plugin_version(version: str) -> str:
    """Validate plugin version against strict semver-like pattern."""
    if not isinstance(version, str) or not _VERSION_RE.fullmatch(version):
        raise InvalidPluginRequestError("无效的插件版本号")
    return version


class PluginReleaseStore:
    """Thread-safe, read-only access to `<PLUGIN_RELEASES_DIR>/<name>/`."""

    def __init__(self, releases_dir: str, max_cache_entries: int = 256) -> None:
        self._releases_dir = (releases_dir or "").strip()
        self._max_cache_entries = max(1, max_cache_entries)
        self._lock = threading.Lock()
        self._manifest_cache: OrderedDict[tuple[str, int, int], tuple[dict[str, Any], str]] = OrderedDict()
        self._package_etag_cache: OrderedDict[tuple[str, int, int], str] = OrderedDict()

    def _resolve_root(self) -> Path:
        if not self._releases_dir:
            raise PluginReleaseNotFoundError("插件更新源未启用")
        root = Path(self._releases_dir)
        if not root.exists() or not root.is_dir():
            raise PluginReleaseNotFoundError("插件更新源不可用")
        try:
            return root.resolve(strict=True)
        except OSError:
            raise PluginReleaseNotFoundError("插件更新源不可用") from None

    @staticmethod
    def _ensure_safe_path(candidate: Path, root_resolved: Path) -> Path:
        """Verify candidate is not a symlink and resolves inside `root_resolved`."""
        if candidate.is_symlink():
            raise PluginReleaseNotFoundError("请求的插件资源不可用")
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root_resolved)
        except (OSError, ValueError):
            raise PluginReleaseNotFoundError("请求的插件资源不可用") from None
        return resolved

    def _verify_package_file(self, root_resolved: Path, name: str, version: str) -> tuple[Path, int]:
        plugin_dir = root_resolved / name
        if plugin_dir.is_symlink():
            raise PluginReleaseNotFoundError("插件不存在")
        plugin_resolved = self._ensure_safe_path(plugin_dir, root_resolved)
        if not plugin_resolved.is_dir():
            raise PluginReleaseNotFoundError("插件不存在")

        packages_dir = plugin_dir / "packages"
        if packages_dir.is_symlink():
            raise PluginReleaseNotFoundError("插件包不存在")
        packages_resolved = self._ensure_safe_path(packages_dir, root_resolved)
        if not packages_resolved.is_dir():
            raise PluginReleaseNotFoundError("插件包不存在")

        pkg_path = packages_dir / f"{version}.zip"
        if pkg_path.is_symlink():
            raise PluginReleaseNotFoundError("插件包不存在")
        pkg_resolved = self._ensure_safe_path(pkg_path, root_resolved)
        if not pkg_resolved.is_file():
            raise PluginReleaseNotFoundError("插件包不存在")

        st = pkg_resolved.stat()
        if st.st_size <= 0 or st.st_size > MAX_PACKAGE_BYTES:
            logger.warning(
                "Plugin package size out of bounds (plugin=%s, version=%s, size=%d)",
                name,
                version,
                st.st_size,
            )
            raise CorruptPluginReleaseError("插件包大小异常")
        return pkg_resolved, st.st_size

    def get_latest(self, name: str) -> tuple[dict[str, Any], str]:
        """Return `(manifest_dict, etag)` for plugin `name`."""
        validate_plugin_name(name)
        root_resolved = self._resolve_root()

        plugin_dir = root_resolved / name
        if plugin_dir.is_symlink() or not plugin_dir.exists() or not plugin_dir.is_dir():
            raise PluginReleaseNotFoundError("插件不存在")
        self._ensure_safe_path(plugin_dir, root_resolved)

        latest_path = plugin_dir / "latest.json"
        if latest_path.is_symlink() or not latest_path.exists():
            raise PluginReleaseNotFoundError("插件发布清单不存在")
        latest_resolved = self._ensure_safe_path(latest_path, root_resolved)
        if not latest_resolved.is_file():
            logger.warning("Plugin latest.json is not a regular file (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单格式异常")

        try:
            st = latest_resolved.stat()
        except OSError:
            logger.warning("Failed to stat plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单不可读") from None

        if st.st_size <= 0 or st.st_size > MAX_MANIFEST_BYTES:
            logger.warning(
                "Plugin latest.json size out of bounds (plugin=%s, size=%d)",
                name,
                st.st_size,
            )
            raise CorruptPluginReleaseError("插件发布清单大小超出限制")

        cache_key = (str(latest_resolved), st.st_mtime_ns, st.st_size)
        cached: tuple[dict[str, Any], str] | None = None
        with self._lock:
            entry = self._manifest_cache.get(cache_key)
            if entry is not None:
                self._manifest_cache.move_to_end(cache_key)
                cached = (dict(entry[0]), entry[1])

        if cached is not None:
            manifest, etag = cached
            try:
                self._verify_package_file(root_resolved, name, manifest["version"])
            except PluginReleaseNotFoundError:
                logger.warning(
                    "Referenced plugin package missing for cached manifest (plugin=%s, version=%s)",
                    name,
                    manifest["version"],
                )
                raise CorruptPluginReleaseError("插件发布包缺失或不可用") from None
            return manifest, etag

        try:
            raw_bytes = latest_resolved.read_bytes()
        except OSError:
            logger.warning("Failed to read plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单读取失败") from None

        raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        etag = f'"{raw_sha256[:16]}"'

        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            logger.warning("Invalid JSON in plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单 JSON 解析失败") from None

        if not isinstance(payload, dict):
            logger.warning("Plugin latest.json root is not an object (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单格式无效")

        schema = payload.get("schema")
        if not isinstance(schema, int) or isinstance(schema, bool) or schema != 1:
            logger.warning("Invalid schema in plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单 schema 无效")

        if payload.get("name") != name:
            logger.warning("Mismatched plugin name in latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单名称不匹配")

        version = payload.get("version")
        if not isinstance(version, str) or not _VERSION_RE.fullmatch(version):
            logger.warning("Invalid version in plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单版本号无效")

        pkg_sha256 = payload.get("sha256")
        if not isinstance(pkg_sha256, str) or not _SHA256_RE.fullmatch(pkg_sha256):
            logger.warning("Invalid sha256 in plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单校验和无效")

        pkg_size = payload.get("size")
        if (
            not isinstance(pkg_size, int)
            or isinstance(pkg_size, bool)
            or pkg_size <= 0
            or pkg_size > MAX_PACKAGE_BYTES
        ):
            logger.warning("Invalid size in plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单文件大小无效")

        download_url = payload.get("download_url")
        if not isinstance(download_url, str) or not download_url.strip():
            logger.warning("Invalid download_url in plugin latest.json (plugin=%s)", name)
            raise CorruptPluginReleaseError("插件发布清单下载地址无效")

        try:
            self._verify_package_file(root_resolved, name, version)
        except PluginReleaseNotFoundError:
            logger.warning(
                "Referenced plugin package missing (plugin=%s, version=%s)",
                name,
                version,
            )
            raise CorruptPluginReleaseError("插件发布包缺失或不可用") from None

        manifest: dict[str, Any] = {
            "schema": 1,
            "name": name,
            "version": version,
            "download_url": download_url,
            "sha256": pkg_sha256,
            "size": pkg_size,
        }
        for key in _OPTIONAL_PASSTHROUGH_FIELDS:
            if key in payload:
                manifest[key] = payload[key]

        with self._lock:
            self._manifest_cache[cache_key] = (dict(manifest), etag)
            self._manifest_cache.move_to_end(cache_key)
            while len(self._manifest_cache) > self._max_cache_entries:
                self._manifest_cache.popitem(last=False)

        return manifest, etag

    def get_package(self, name: str, version: str) -> tuple[Path, int, str]:
        """Return `(resolved_path, size_bytes, etag)` for plugin package ZIP."""
        validate_plugin_name(name)
        validate_plugin_version(version)
        root_resolved = self._resolve_root()
        pkg_resolved, pkg_size = self._verify_package_file(root_resolved, name, version)

        st = pkg_resolved.stat()
        cache_key = (str(pkg_resolved), st.st_mtime_ns, st.st_size)
        with self._lock:
            cached_etag = self._package_etag_cache.get(cache_key)
            if cached_etag is not None:
                self._package_etag_cache.move_to_end(cache_key)
                return pkg_resolved, pkg_size, cached_etag

        hasher = hashlib.sha256()
        try:
            with pkg_resolved.open("rb") as fh:
                while True:
                    chunk = fh.read(65536)
                    if not chunk:
                        break
                    hasher.update(chunk)
        except OSError:
            logger.warning("Failed to read plugin package (plugin=%s, version=%s)", name, version)
            raise CorruptPluginReleaseError("插件包读取失败") from None

        etag = f'"{hasher.hexdigest()[:16]}"'
        with self._lock:
            self._package_etag_cache[cache_key] = etag
            self._package_etag_cache.move_to_end(cache_key)
            while len(self._package_etag_cache) > self._max_cache_entries:
                self._package_etag_cache.popitem(last=False)

        return pkg_resolved, pkg_size, etag
