import logging
from pathlib import Path
from typing import Optional
from typing_extensions import Protocol, runtime_checkable

from consist.digest import Digest
from consist.models.artifact import Artifact
from consist.models.run import ConsistRecord
from consist.types import ArtifactRef, HasConsistArtifact


@runtime_checkable
class CacheHitOutputLogContext(Protocol):
    run_dir: Path
    current_consist: Optional[ConsistRecord]

    def resolve_uri(self, uri: str) -> str: ...

    @property
    def is_cached(self) -> bool: ...

    def cached_output(self, key: Optional[str] = None) -> Optional[Artifact]: ...


def _matches_expected_digest_or_hash(
    *,
    cached: Artifact,
    expected: Optional[Digest | str],
    record: ConsistRecord,
    lookup_key: str,
) -> bool:
    if cached.digest is None or expected is None:
        return True
    if isinstance(expected, Digest):
        matches = expected == cached.digest
    else:
        from consist.core.artifacts import _coerce_caller_content_hash

        raw = str(expected)
        coerced, _ = _coerce_caller_content_hash(raw)
        matches = raw in {str(cached.digest), cached.digest.hex} or (
            coerced is not None and coerced == cached.digest
        )
    if not matches:
        _demote_cache_hit(
            record,
            reason=(
                f"caller provided a different digest for key={lookup_key!r} "
                f"(cached={str(cached.digest)!r}, requested={str(expected)!r})"
            ),
        )
    return matches


def _resolve_cached_abs_path(
    tracker: CacheHitOutputLogContext, cached: Artifact
) -> Path:
    resolved = tracker.resolve_uri(cached.uri) if cached.uri else ""
    target = resolved or cached.abs_path
    if not target:
        raise ValueError(f"Cached artifact {cached.key!r} has no resolvable path.")
    return Path(target).resolve()


def _resolve_candidate_output_path(*, path: str, run_dir: Path, resolve_uri) -> Path:
    if "://" in path:
        return Path(resolve_uri(path)).resolve()
    candidate_path = Path(path)
    if not candidate_path.is_absolute():
        candidate_path = run_dir / candidate_path
    return candidate_path.resolve()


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
    """
    if not tracker.is_cached:
        return None

    record = tracker.current_consist
    if record is None or record.cached_run is None:
        return None

    from consist.core.artifacts import (
        ParsedArtifactDescriptor,
        extract_artifact_descriptor,
    )

    lookup_key = key
    effective_member = member
    effective_driver = driver
    expected_digest: Optional[Digest | str] = (
        digest if digest is not None else content_hash
    )
    target_path: Optional[str] = None
    target_uri: Optional[str] = None
    is_placeholder_allowed = False

    if isinstance(path, Artifact):
        lookup_key = lookup_key or path.key
        if effective_member is None:
            effective_member = path.member
        if expected_digest is None:
            expected_digest = path.digest
    elif isinstance(path, (HasConsistArtifact, ParsedArtifactDescriptor)):
        try:
            desc = (
                path
                if isinstance(path, ParsedArtifactDescriptor)
                else extract_artifact_descriptor(path)
            )
        except (TypeError, ValueError) as exc:
            if lookup_key:
                _demote_cache_hit(
                    record,
                    reason=(
                        f"caller provided an invalid HasConsistArtifact for "
                        f"key={lookup_key!r}: {exc}"
                    ),
                )
                return None
            raise
        lookup_key = lookup_key or desc.key
        if effective_member is None:
            effective_member = desc.member
        if effective_driver is None:
            effective_driver = desc.driver
        if expected_digest is None:
            expected_digest = desc.digest
        if desc.path is not None:
            target_path = str(desc.path)
        elif desc.uri is not None:
            if "://" in desc.uri:
                target_uri = desc.uri
            else:
                target_path = desc.uri
    else:
        target_path = str(path)
        is_placeholder_allowed = True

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

    if effective_member != cached.member:
        _demote_cache_hit(
            record,
            reason=(
                f"caller provided a different member for key={lookup_key!r} "
                f"(cached={cached.member!r}, requested={effective_member!r})"
            ),
        )
        return None
    if effective_driver is not None and effective_driver != cached.driver:
        _demote_cache_hit(
            record,
            reason=(
                f"caller provided a different driver for key={lookup_key!r} "
                f"(cached={cached.driver!r}, requested={effective_driver!r})"
            ),
        )
        return None
    if not _matches_expected_digest_or_hash(
        cached=cached,
        expected=expected_digest,
        record=record,
        lookup_key=lookup_key,
    ):
        return None

    if isinstance(path, Artifact):
        if path.id == cached.id or path.uri == cached.uri:
            return cached
        _demote_cache_hit(
            record,
            reason=f"caller provided an Artifact for key={lookup_key!r} that does not match cached output",
        )
        return None

    if target_uri is not None:
        if target_uri != cached.uri:
            _demote_cache_hit(
                record,
                reason=(
                    f"caller provided a different URI for key={lookup_key!r} "
                    f"(cached={cached.uri!r}, requested={target_uri!r})"
                ),
            )
            return None
        return cached

    assert target_path is not None
    try:
        candidate_abs = _resolve_candidate_output_path(
            path=target_path,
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

    if is_placeholder_allowed and not candidate_abs.exists():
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
