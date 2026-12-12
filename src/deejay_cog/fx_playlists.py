"""Generate a VirtualDJ playlist for each FX Music event and role.

Events are playlists, not a tag (ADR-0010, amended 2026-11-14, decisions 5
and 6): for each event folder directly under FX Music's ``EventSpecific``
folder, one ``.m3u`` playlist per role found in it, so the event's music
plays from the playlists rather than from more copies of the files. Run
locally, against production:

    doppler run --config prd -- uv run python -m deejay_cog.fx_playlists
    doppler run --config prd -- uv run python -m deejay_cog.fx_playlists --write

It reads every present FX Music file the registry has
(``FX_LIBRARY_ROOT_FOLDER_ID``) whose path is ``EventSpecific/<event>/...``.
A file's role is that of the nearest role folder below its event
(:func:`deejay_cog.fx_roles.folder_role`). Each event gets:

- ``<event> - <Role>.m3u`` for every role with files in it;
- ``<event>.m3u`` for its files under no role folder.

Each playlist sits at the top of its own event folder and lists its files
one per line, sorted, by their path relative to that folder with no ``./``
prefix (VirtualDJ fails to load ``./`` entries and rewrites the file), in
UTF-8 with no header. VirtualDJ lists an ``.m3u`` outside its own playlists
folder only with its ``showM3UAsFolders`` option on.

Without ``--write`` it prints every playlist with its entries and changes
nothing. With ``--write`` it creates each playlist, or replaces the content
of the one already there when it differs. It writes playlist files only,
only at the top of an event folder, and never deletes one: a playlist in an
event folder that this run does not generate (its role or event has no
files any more) is reported and left as it is.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any

from mini_app_polis import logger as logger_mod
from mini_app_polis.environment import api_base_url
from mini_app_polis.google import GoogleAPI

from deejay_cog.api_client import api_client
from deejay_cog.fx_roles import folder_role
from deejay_cog.fx_untagged import Api, fx_rows
from deejay_cog.library_backfill import FX_ROOT_FOLDER_VAR

log = logger_mod.get_logger()

#: The folder under FX Music whose subfolders are the events.
EVENTS_FOLDER = "EventSpecific"

FOLDER_MIME = "application/vnd.google-apps.folder"
PLAYLIST_MIME = "audio/x-mpegurl"
PLAYLIST_SUFFIX = ".m3u"


@dataclass(frozen=True)
class Playlist:
    """One playlist for an event: its file name and its entries."""

    event: str
    name: str
    entries: tuple[str, ...]

    def content(self) -> bytes:
        """The file's bytes: one entry per line, UTF-8, no header."""
        return "".join(f"{entry}\n" for entry in self.entries).encode("utf-8")


@dataclass
class Report:
    """What a run wrote, or would, and what it left alone."""

    created: list[Playlist] = field(default_factory=list)
    updated: list[Playlist] = field(default_factory=list)
    unchanged: list[Playlist] = field(default_factory=list)
    #: Playlists in an event folder this run does not generate: (event, name).
    stale: list[tuple[str, str]] = field(default_factory=list)
    #: Events with files in the registry but no folder in Drive.
    missing_folders: list[str] = field(default_factory=list)
    failed: list[tuple[str, str]] = field(default_factory=list)


def playlist_name(event: str, role: str | None) -> str:
    """``<event> - <Role>.m3u``, or ``<event>.m3u`` for files under no role."""
    return f"{event} - {role}{PLAYLIST_SUFFIX}" if role else f"{event}{PLAYLIST_SUFFIX}"


def event_entry(path: str) -> tuple[str, str] | None:
    """``(event, entry)`` for a registry path under ``EventSpecific/<event>/``,
    the entry being the path relative to the event folder; None otherwise."""
    parts = PurePosixPath(path).parts
    if len(parts) < 3 or parts[0] != EVENTS_FOLDER:
        return None
    return parts[1], str(PurePosixPath(*parts[2:]))


def playlists(paths: list[str]) -> list[Playlist]:
    """Every event's playlists, from the FX Music registry paths."""
    grouped: dict[tuple[str, str | None], list[str]] = defaultdict(list)
    for path in paths:
        found = event_entry(path)
        if found is None:
            continue
        event, entry = found
        grouped[(event, folder_role(entry))].append(entry)
    return [
        Playlist(
            event, playlist_name(event, role), tuple(sorted(entries, key=str.lower))
        )
        for (event, role), entries in sorted(
            grouped.items(), key=lambda kv: (kv[0][0].lower(), kv[0][1] or "")
        )
    ]


def _event_folders(drive: Any, fx_root: str) -> dict[str, str]:
    """Event name to folder id, for the folders under EventSpecific."""
    events_id = drive.find_file_in_folder(
        fx_root, name=EVENTS_FOLDER, mime_type=FOLDER_MIME
    )
    if not events_id:
        return {}
    return {f.name: f.id for f in drive.get_all_subfolders(events_id)}


def _existing_playlists(drive: Any, folder_id: str) -> dict[str, str]:
    """Playlist name to file id, for the .m3u files at the top of a folder."""
    return {
        f.name: f.id
        for f in drive.get_files_in_folder(folder_id, include_folders=False)
        if f.name.lower().endswith(PLAYLIST_SUFFIX)
    }


def _replace(drive: Any, file_id: str, content: bytes) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, "playlist.m3u")
        with open(local, "wb") as handle:
            handle.write(content)
        drive.update_file(file_id, local, mime_type=PLAYLIST_MIME)


def run(drive: Any, api: Api, fx_root: str, *, write: bool) -> Report:
    """Generate every event's playlists; without ``write``, only report them."""
    rows = [r.path for r in fx_rows(api, fx_root) if not r.trash_requested]
    wanted = playlists(rows)
    folders = _event_folders(drive, fx_root)
    report = Report()

    by_event: dict[str, list[Playlist]] = defaultdict(list)
    for playlist in wanted:
        by_event[playlist.event].append(playlist)

    for event in sorted(folders, key=str.lower):
        existing = _existing_playlists(drive, folders[event])
        names = {p.name for p in by_event.get(event, [])}
        report.stale += [(event, n) for n in sorted(existing) if n not in names]
        for playlist in by_event.get(event, []):
            try:
                _one(drive, folders[event], existing, playlist, report, write=write)
            except Exception as exc:  # noqa: BLE001 — one playlist must not stop the rest
                log.exception("fx-playlists: failed on %s", playlist.name)
                report.failed.append((playlist.name, f"{type(exc).__name__}: {exc}"))
    report.missing_folders = sorted(set(by_event) - set(folders), key=str.lower)
    return report


def _one(
    drive: Any,
    folder_id: str,
    existing: dict[str, str],
    playlist: Playlist,
    report: Report,
    *,
    write: bool,
) -> None:
    content = playlist.content()
    file_id = existing.get(playlist.name)
    if file_id is None:
        if write:
            drive.upload_bytes(
                parent_id=folder_id,
                filename=playlist.name,
                content=content,
                mime_type=PLAYLIST_MIME,
            )
        report.created.append(playlist)
        return
    if drive.download_file_bytes(file_id).data == content:
        report.unchanged.append(playlist)
        return
    if write:
        _replace(drive, file_id, content)
    report.updated.append(playlist)


def render(report: Report, *, write: bool) -> list[str]:
    """The report as lines for the terminal."""
    lines: list[str] = []
    for verb, items in (
        ("Created" if write else "Would create", report.created),
        ("Updated" if write else "Would update", report.updated),
        ("Unchanged", report.unchanged),
    ):
        lines.append(f"{verb}: {len(items)} playlists")
        for playlist in items:
            lines.append(f"  {playlist.event}/{playlist.name}")
            lines += [f"    {entry}" for entry in playlist.entries]
    lines.append(
        f"Playlists this run does not generate, left as they are: {len(report.stale)}"
    )
    lines += [f"  {event}/{name}" for event, name in report.stale]
    if report.missing_folders:
        lines.append(
            f"Events with no folder under {EVENTS_FOLDER}: {len(report.missing_folders)}"
        )
        lines += [f"  {event}" for event in report.missing_folders]
    if report.failed:
        lines.append(f"Failed: {len(report.failed)}")
        lines += [f"  {name}: {why}" for name, why in report.failed]
    return lines


def main(argv: list[str] | None = None) -> int:
    """List, or write, each FX Music event's playlists."""
    parser = argparse.ArgumentParser(
        prog="python -m deejay_cog.fx_playlists",
        description="Generate a VirtualDJ playlist for each FX Music event and role.",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="create or update the playlists (without this, only print them)",
    )
    args = parser.parse_args(argv)
    fx_root = os.getenv(FX_ROOT_FOLDER_VAR, "").strip()
    if not fx_root:
        print(f"{FX_ROOT_FOLDER_VAR} must be set; nothing done.", file=sys.stderr)
        return 2
    drive = GoogleAPI.from_env().drive
    api = api_client(base_url=api_base_url().strip() or None)
    report = run(drive, api, fx_root, write=args.write)
    print("\n".join(render(report, write=args.write)))
    if not args.write:
        print("Nothing was changed. Run again with --write to write the playlists.")
    return 1 if report.failed or report.missing_folders else 0


if __name__ == "__main__":
    sys.exit(main())
