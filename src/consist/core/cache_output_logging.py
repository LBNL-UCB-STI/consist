from collections.abc import Mapping
import logging
from pathlib import Path
from typing import Any, Optional
from typing_extensions import Protocol, runtime_checkable

from consist.digest import Digest
from consist.models.artifact import Artifact
from consist.models.run import ConsistRecord
from consist.types import ArtifactRef, HasConsistArtifact


@runtime_checkable
class _VirtualizeFs(Protocol):
    def virtualize_path(self, path: str) -> str: ...


@runtime_checkable
class CacheHitOutputLogContext(Protocol):
    run_dir: Path
    current_consist: Optional[ConsistRecord]

    @property
    def fs(self) -> _VirtualizeFs: ...

    def resolve_uri(self, uri: str) -> str: ...

    @property
    def is_cached(self) -> bool: ...

    def cached_output(self, key: Optional[str] = None) -> Optional[Artifact]: ...


def _matches_expected_digest_or_hash(
    *,
    cached: Artifact,
    digest: Optional[Digest],
    content_hash: Optional[str | Digest],
    desc_digest: Any = None,
    record: ConsistRecord,
    lookup_key: str,
) -> bool:
    if cached.digest is None:
        return True
    if digest is not None:
        if digest != cached.digest:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a different digest for key={lookup_key!r} "
                    f"(cached={str(cached.digest)!r}, requested={str(digest)!r})"
                ),
            )
            return False
        return True
    if content_hash is not None:
        raw_hash = str(content_hash)
        if raw_hash not in {str(cached.digest), cached.digest.hex}:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a different content_hash for key={lookup_key!r} "
                    f"(cached={str(cached.digest)!r}, requested={raw_hash!r})"
                ),
            )
            return False
        return True
    if desc_digest is not None:
        try:
            parsed_digest = (
                desc_digest
                if isinstance(desc_digest, Digest)
                else Digest.parse(str(desc_digest))
            )
        except Exception:
            _demote_cache_hit(
                record,
                reason=f"could not parse descriptor digest for key={lookup_key!r}",
            )
            return False
        if parsed_digest != cached.digest:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a HasConsistArtifact with different digest for key={lookup_key!r} "
                    f"(cached={str(cached.digest)!r}, requested={str(parsed_digest)!r})"
                ),
            )
            return False
    return True


def _resolve_cached_abs_path(
    tracker: CacheHitOutputLogContext, cached: Artifact
) -> Path:
    resolved = tracker.resolve_uri(cached.uri) if cached.uri else ""
    target = resolved or cached.abs_path
    if not target:
        raise ValueError(f"Cached artifact {cached.key!r} has no resolvable path.")
    return Path(target).resolve()


def maybe_return_cached_output_or_demote_cache_hit(
    *,
    tracker: CacheHitOutputLogContext,
    path: ArtifactRef,
    key: Optional[str],
    member: Optional[str] = None,
    driver: Optional[str] = None,
    digest: Optional[Digest] = None,
    content_hash: Optional[str | Digest] = None,
) -> Optional[Artifact]:
    """
    Cache-hit output logging policy for `Tracker.log_artifact(..., direction="output")`.

    On cache hits, Consist hydrates outputs but does not skip user code; many workflows
    therefore call `log_artifact(...)` in both cache-hit and cache-miss cases.

    Behavior:
    - If the output `key` exists in hydrated cached outputs, return it (when the caller
      is "re-logging by key", including placeholder/nonexistent paths).
    - If the caller provides a conflicting, existing path for that key, demote the run
      from cache-hit to executing semantics so provenance remains truthful.
    - If the key does not exist in cached outputs, demote and allow the caller to create it.
    """
    if not tracker.is_cached:
        return None

    record = tracker.current_consist
    if record is None or record.cached_run is None:
        return None

    descriptor: Optional[Mapping[str, Any]] = None
    if isinstance(path, HasConsistArtifact):
        raw_desc = path.to_consist_artifact()
        if isinstance(raw_desc, Mapping):
            descriptor = raw_desc

    lookup_key = key
    if lookup_key is None:
        if isinstance(path, Artifact):
            lookup_key = path.key
        elif descriptor is not None and isinstance(descriptor.get("key"), str):
            lookup_key = descriptor["key"]

    if not lookup_key:
        raise ValueError(
            "Cannot log output artifact on a cache hit without a key. "
            "Provide `key=...` (or pass an Artifact with `.key` set)."
        )

    cached = tracker.cached_output(key=lookup_key)
    if cached is None:
        _demote_cache_hit(
            record,
            reason=f"caller attempted to log output key={lookup_key!r} not present in cached outputs",
        )
        return None

    # Artifact inputs: allow "same artifact" relog, otherwise demote.
    if isinstance(path, Artifact):
        effective_member = member if member is not None else path.member
        if effective_member != cached.member:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a different member for key={lookup_key!r} "
                    f"(cached={cached.member!r}, requested={effective_member!r})"
                ),
            )
            return None
        if driver is not None and driver != cached.driver:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a different driver for key={lookup_key!r} "
                    f"(cached={cached.driver!r}, requested={driver!r})"
                ),
            )
            return None
        if not _matches_expected_digest_or_hash(
            cached=cached,
            digest=digest,
            content_hash=content_hash,
            desc_digest=path.digest if path.id != cached.id else None,
            record=record,
            lookup_key=lookup_key,
        ):
            return None
        if path.id == cached.id:
            return cached
        if path.uri == cached.uri:
            return cached
        _demote_cache_hit(
            record,
            reason=f"caller provided an Artifact for key={lookup_key!r} that does not match cached output",
        )
        return None

    if isinstance(path, HasConsistArtifact):
        if descriptor is None:
            _demote_cache_hit(
                record,
                reason=f"caller provided a HasConsistArtifact for key={lookup_key!r} with an invalid descriptor",
            )
            return None
        desc_path = descriptor.get("path")
        desc_uri = descriptor.get("uri")
        desc_member = descriptor.get("member")
        desc_driver = descriptor.get("driver")
        desc_digest = descriptor.get("digest")

        effective_member = member if member is not None else desc_member
        if effective_member != cached.member:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a HasConsistArtifact with different member for key={lookup_key!r} "
                    f"(cached={cached.member!r}, requested={effective_member!r})"
                ),
            )
            return None

        effective_driver = driver if driver is not None else desc_driver
        if effective_driver is not None and effective_driver != cached.driver:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a HasConsistArtifact with different driver for key={lookup_key!r} "
                    f"(cached={cached.driver!r}, requested={effective_driver!r})"
                ),
            )
            return None

        if not _matches_expected_digest_or_hash(
            cached=cached,
            digest=digest,
            content_hash=content_hash,
            desc_digest=desc_digest,
            record=record,
            lookup_key=lookup_key,
        ):
            return None

        if desc_path is not None:
            try:
                candidate_abs = _resolve_candidate_output_path(
                    path=str(desc_path),
                    run_dir=tracker.run_dir,
                    resolve_uri=tracker.resolve_uri,
                )
                cached_abs = _resolve_cached_abs_path(tracker, cached)
            except Exception:
                _demote_cache_hit(
                    record,
                    reason=f"could not compare cached vs requested paths for key={lookup_key!r}",
                )
                return None
            if candidate_abs != cached_abs:
                _demote_cache_hit(
                    record,
                    reason=(
                        f"caller provided a different path for key={lookup_key!r} "
                        f"(cached={str(cached_abs)!r}, requested={str(candidate_abs)!r})"
                    ),
                )
                return None
            return cached

        if isinstance(desc_uri, str) and desc_uri:
            normalized_desc_uri = (
                desc_uri if "://" in desc_uri else tracker.fs.virtualize_path(desc_uri)
            )
            if normalized_desc_uri != cached.uri:
                _demote_cache_hit(
                    record,
                    reason=(
                        f"caller provided a different URI for key={lookup_key!r} "
                        f"(cached={cached.uri!r}, requested={normalized_desc_uri!r})"
                    ),
                )
                return None
            return cached

        _demote_cache_hit(
            record,
            reason=f"caller provided a HasConsistArtifact for key={lookup_key!r} without path or uri",
        )
        return None

    # Path-like inputs:
    if member != cached.member:
        _demote_cache_hit(
            record,
            reason=(
                f"caller provided a different member for key={lookup_key!r} "
                f"(cached={cached.member!r}, requested={member!r})"
            ),
        )
        return None
    if driver is not None and driver != cached.driver:
        _demote_cache_hit(
            record,
            reason=(
                f"caller provided a different driver for key={lookup_key!r} "
                f"(cached={cached.driver!r}, requested={driver!r})"
            ),
        )
        return None
    if not _matches_expected_digest_or_hash(
        cached=cached,
        digest=digest,
        content_hash=content_hash,
        record=record,
        lookup_key=lookup_key,
    ):
        return None
    try:
        candidate_abs = _resolve_candidate_output_path(
            path=str(path),
            run_dir=tracker.run_dir,
            resolve_uri=tracker.resolve_uri,
        )
        cached_abs = _resolve_cached_abs_path(tracker, cached)

        # Placeholder path => treat as "re-log by key" (common cache-agnostic pattern).
        if not candidate_abs.exists():
            return cached

        if candidate_abs == cached_abs:
            return cached

        _demote_cache_hit(
            record,
            reason=(
                f"caller provided a different path for key={lookup_key!r} "
                f"(cached={str(cached_abs)!r}, requested={str(candidate_abs)!r})"
            ),
        )
        return None
    except Exception:
        _demote_cache_hit(
            record,
            reason=f"could not compare cached vs requested paths for key={lookup_key!r}",
        )
        return None


def _resolve_candidate_output_path(*, path: str, run_dir: Path, resolve_uri) -> Path:
    if "://" in path:
        return Path(resolve_uri(path)).resolve()
    candidate_path = Path(path)
    if not candidate_path.is_absolute():
        candidate_path = run_dir / candidate_path
    return candidate_path.resolve()


def _demote_cache_hit(record: ConsistRecord, *, reason: str) -> None:
    cached_source = record.cached_run.id if record.cached_run else None
    run_id = record.run.id

    already_warned = bool((record.run.meta or {}).get("_demoted_cache_hit_warned"))
    if not already_warned:
        record.run.meta["_demoted_cache_hit_warned"] = True
        logging.warning(
            "[Consist] Demoting cache hit to cache miss for run_id=%s (cache_source=%s): %s. "
            "This usually means the run signature matched but your code is producing outputs "
            "that differ from the cached run (e.g., output path/key changes, implicit randomness, "
            "or identity-relevant parameters not included in `config`/`hash_inputs`/declared `inputs`). "
            "Best practice: make the signature reflect the true work (add missing inputs/config), "
            "or use cache_mode='overwrite' when you intentionally want fresh outputs.",
            run_id,
            cached_source,
            reason,
        )
    else:
        logging.warning(
            "[Consist] Demoting cache hit to cache miss for run_id=%s (cache_source=%s): %s",
            run_id,
            cached_source,
            reason,
        )

    record.cached_run = None
    record.outputs = []

    if isinstance(record.run.meta, dict):
        record.run.meta.pop("cache_hit", None)
        record.run.meta.pop("cache_source", None)
        record.run.meta.pop("declared_outputs", None)
        record.run.meta.pop("materialized_outputs", None)
