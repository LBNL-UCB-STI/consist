"""Storage accounting based exclusively on persisted provenance metadata."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Mapping, Sequence

from consist.core.materialize import format_byte_size
from consist.core.persistence import _hydrate_artifact_row
from consist.location import DirTreeStat, FileStat

if TYPE_CHECKING:
    import pandas as pd
    from consist.core.tracker import Tracker

StorageGroupBy = Literal["run", "model", "driver", "key", "site"]


@dataclass(frozen=True, slots=True)
class StorageGroupSummary:
    group: dict[str, Any]
    total_logical_bytes: int
    unique_content_bytes: int
    artifact_count: int
    sized_artifact_count: int
    unsized_artifact_count: int
    file_count: int | None


@dataclass(frozen=True, slots=True)
class StorageSummary:
    total_logical_bytes: int
    unique_content_bytes: int
    artifact_count: int
    sized_artifact_count: int
    unsized_artifact_count: int
    file_count: int | None
    groups: list[StorageGroupSummary]

    def to_frame(self) -> "pd.DataFrame":
        import pandas as pd

        return pd.DataFrame(
            [
                {
                    **g.group,
                    "total_logical_bytes": g.total_logical_bytes,
                    "unique_content_bytes": g.unique_content_bytes,
                    "artifact_count": g.artifact_count,
                    "sized_artifact_count": g.sized_artifact_count,
                    "unsized_artifact_count": g.unsized_artifact_count,
                    "file_count": g.file_count,
                }
                for g in self.groups
            ]
        )

    def format_total(self) -> str:
        return format_byte_size(self.total_logical_bytes)


def storage_summary(
    tracker: "Tracker",
    *,
    parent_id: str | None = None,
    run_ids: Sequence[str] | None = None,
    year: int | None = None,
    model: str | None = None,
    group_by: Sequence[StorageGroupBy] = ("model", "driver"),
    include_inputs: bool = False,
    expand_output_sets: bool = False,
) -> StorageSummary:
    """Aggregate recorded artifact sizes without accessing artifact filesystems.

    Counts represent distinct artifact/run pairs, not link roles. Unique bytes are
    deduplicated independently within each group and across the complete result.
    File counts are unknown if any included artifact has no recorded count.
    """
    valid = {"run", "model", "driver", "key", "site"}
    if len(set(group_by)) != len(group_by) or not set(group_by) <= valid:
        raise ValueError(f"group_by must contain distinct values from {sorted(valid)}")
    db = tracker.db
    if db is None:
        raise ValueError("Storage summary requires a provenance database")
    filters = [
        "l.direction IN ('output', 'input')"
        if include_inputs
        else "l.direction = 'output'"
    ]
    params: list[Any] = []
    prefix = ""
    if parent_id is not None:
        prefix = (
            "WITH RECURSIVE descendants(id) AS (SELECT id FROM run WHERE id = ? "
            "UNION SELECT r.id FROM run r JOIN descendants d ON r.parent_run_id = d.id) "
        )
        params.append(parent_id)
        filters.append("r.id IN (SELECT id FROM descendants)")
    if run_ids is not None:
        if not run_ids:
            filters.append("FALSE")
        else:
            filters.append("r.id IN (" + ", ".join("?" for _ in run_ids) + ")")
            params.extend(run_ids)
    if year is not None:
        filters.append("r.year = ?")
        params.append(year)
    if model is not None:
        filters.append("r.model_name = ?")
        params.append(model)
    rows = db.fetchall(
        prefix + "SELECT DISTINCT a.id, a.key, a.uri, a.driver, a.digest, a.member, "
        "a.run_id, a.parent_artifact_id, a.facet_id, a.meta, a.created_at, r.id, r.model_name "
        "FROM run_artifact_link l JOIN artifact a ON a.id = l.artifact_id "
        "JOIN run r ON r.id = l.run_id WHERE " + " AND ".join(filters),
        params,
    )
    items = [
        (_hydrate_artifact_row(row[:11]), str(row[11]), str(row[12])) for row in rows
    ]
    parents = {
        (run, art.id)
        for art, run, _ in items
        if art.driver == "artifact_set" or art.meta.get("artifact_set") is True
    }
    selected = [
        (art, run, model_name)
        for art, run, model_name in items
        if not art.meta.get("output_set_manifest")
        and not (expand_output_sets and (run, art.id) in parents)
        and not (not expand_output_sets and (run, art.parent_artifact_id) in parents)
    ]
    locations = db.get_active_artifact_locations_bulk([item[0] for item in selected])
    entries: list[
        tuple[dict[str, Any], tuple[str, str, str], int | None, int | None]
    ] = []
    for art, run, model_name in selected:
        size = count = None
        artifact_locations = locations.get(art.id, [])
        site = artifact_locations[0].site if artifact_locations else None
        for loc in artifact_locations:
            witness = loc.witness
            if isinstance(witness, FileStat):
                size, count, site = witness.size, 1, loc.site
                break
            if isinstance(witness, DirTreeStat):
                size, count, site = witness.total_bytes, witness.file_count, loc.site
                break
        # A set root may contain files not selected by the set's include patterns.
        if art.driver == "artifact_set" or art.meta.get("artifact_set") is True:
            size = count = None
        if size is None:
            meta = art.meta
            totals = meta.get("manifest_totals")
            for value in (
                meta.get("total_size_bytes"),
                totals.get("byte_size") if isinstance(totals, Mapping) else None,
                meta.get("size_bytes"),
            ):
                if (
                    isinstance(value, int)
                    and not isinstance(value, bool)
                    and value >= 0
                ):
                    size = value
                    break
            for value in (meta.get("file_count"), meta.get("member_count")):
                if (
                    isinstance(value, int)
                    and not isinstance(value, bool)
                    and value >= 0
                ):
                    count = value
                    break
        identity = (
            ("digest", str(art.digest), art.member or "")
            if art.digest is not None
            else ("uri", art.uri, art.member or "")
        )
        dimensions = {
            "run": run,
            "model": model_name,
            "driver": art.driver,
            "key": art.key,
            "site": site,
        }
        entries.append((dimensions, identity, size, count))

    def aggregate(
        group_entries: list[
            tuple[dict[str, Any], tuple[str, str, str], int | None, int | None]
        ],
    ) -> tuple[int, int, int, int, int, int | None]:
        unique: dict[tuple[str, str, str], int] = {}
        for _, identity, size, _ in group_entries:
            if size is not None:
                unique[identity] = max(size, unique.get(identity, 0))
        sized = sum(size is not None for _, _, size, _ in group_entries)
        counts = [count for _, _, _, count in group_entries]
        return (
            sum(size or 0 for _, _, size, _ in group_entries),
            sum(unique.values()),
            len(group_entries),
            sized,
            len(group_entries) - sized,
            sum(count for count in counts if count is not None)
            if all(count is not None for count in counts)
            else None,
        )

    grouped: dict[tuple[Any, ...], list[Any]] = defaultdict(list)
    for entry in entries:
        grouped[tuple(entry[0][name] for name in group_by)].append(entry)
    groups = [
        StorageGroupSummary(dict(zip(group_by, key)), *aggregate(value))
        for key, value in sorted(grouped.items(), key=lambda item: str(item[0]))
    ]
    return StorageSummary(*aggregate(entries), groups)
