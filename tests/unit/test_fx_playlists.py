"""fx_playlists: one VirtualDJ playlist per FX Music event and role, at the
top of its event folder, entries relative with no "./"; a dry run writes
nothing, --write creates or updates playlists only and never deletes one."""

from __future__ import annotations

import datetime as dt
import itertools
import uuid
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from mini_app_polis.api.contract import LibraryFile, LibraryFilesAbsentRequest

from deejay_cog import fx_playlists
from deejay_cog.fx_playlists import (
    EVENTS_FOLDER,
    FOLDER_MIME,
    Playlist,
    event_entry,
    playlist_name,
    playlists,
    render,
    run,
)

FX = "fx-root"
_NOW = dt.datetime(2026, 12, 12, tzinfo=dt.UTC)


def _row(path: str, *, root: str = FX, **kw: Any) -> LibraryFile:
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "drive_file_id": f"d-{uuid.uuid4().hex[:6]}",
        "library_root_id": root,
        "path": path,
        "identification_status": "identified",
        "present": True,
        "trash_requested": False,
        "first_seen": _NOW,
        "last_seen": _NOW,
    }
    values.update(kw)
    return LibraryFile(**values)


class FakeApi:
    def __init__(self, rows: list[LibraryFile]) -> None:
        self.rows = rows

    def list_library_files(
        self,
        *,
        present: bool | None = None,  # noqa: ARG002 — the real client's filter
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[LibraryFile]:
        start = offset or 0
        return self.rows[start : start + (limit or len(self.rows))]

    def mark_library_files_absent(self, payload: LibraryFilesAbsentRequest) -> Any:
        raise AssertionError(f"fx_playlists never marks files absent: {payload}")


@dataclass
class Item:
    id: str
    name: str
    parent: str
    mime: str | None
    data: bytes = b""


class Drive:
    """The Drive facade's methods fx_playlists uses, with every write recorded."""

    def __init__(self) -> None:
        self.items: dict[str, Item] = {}
        self.writes: list[tuple[str, str]] = []
        self._ids = itertools.count(1)

    def add(
        self, name: str, parent: str, *, folder: bool = False, data: bytes = b""
    ) -> str:
        file_id = f"i{next(self._ids)}"
        self.items[file_id] = Item(
            file_id, name, parent, FOLDER_MIME if folder else None, data
        )
        return file_id

    def named(self, parent: str, name: str) -> Item:
        return next(
            i for i in self.items.values() if i.parent == parent and i.name == name
        )

    def find_file_in_folder(
        self, parent_folder_id: str, *, name: str, mime_type: str | None = None
    ) -> str | None:
        for item in self.items.values():
            if (
                item.parent == parent_folder_id
                and item.name == name
                and (mime_type is None or item.mime == mime_type)
            ):
                return item.id
        return None

    def get_all_subfolders(self, parent_folder_id: str) -> list[Any]:
        return [
            SimpleNamespace(id=i.id, name=i.name)
            for i in self.items.values()
            if i.parent == parent_folder_id and i.mime == FOLDER_MIME
        ]

    def get_files_in_folder(
        self, folder_id: str, *, include_folders: bool = True
    ) -> list[Any]:
        return [
            SimpleNamespace(id=i.id, name=i.name)
            for i in self.items.values()
            if i.parent == folder_id and (include_folders or i.mime != FOLDER_MIME)
        ]

    def download_file_bytes(self, file_id: str) -> Any:
        return SimpleNamespace(data=self.items[file_id].data)

    def upload_bytes(
        self, *, parent_id: str, filename: str, content: bytes, mime_type: str
    ) -> str:
        assert mime_type == fx_playlists.PLAYLIST_MIME
        self.writes.append(("upload", filename))
        return self.add(filename, parent_id, data=content)

    def update_file(
        self, file_id: str, filepath: str, *, mime_type: str | None = None
    ) -> None:
        assert mime_type == fx_playlists.PLAYLIST_MIME
        self.writes.append(("update", self.items[file_id].name))
        self.items[file_id].data = Path(filepath).read_bytes()

    def delete_file(self, file_id: str) -> None:
        raise AssertionError(f"fx_playlists never deletes: {file_id}")

    def trash_file(self, file_id: str) -> None:
        raise AssertionError(f"fx_playlists never trashes: {file_id}")


EVENT = "2025.11 DCSX"
PATHS = [
    f"{EVENTS_FOLDER}/{EVENT}/FX/_WalkOn/Walk B.mp3",
    f"{EVENTS_FOLDER}/{EVENT}/FX/_WalkOn/walk a.mp3",
    f"{EVENTS_FOLDER}/{EVENT}/FX/_BowMusic/Bow - Theme.mp3",
    f"{EVENTS_FOLDER}/{EVENT}/Opening.mp3",
    "_WalkOn/Not an event.mp3",
]


def _drive(*, events: tuple[str, ...] = (EVENT,)) -> tuple[Drive, dict[str, str]]:
    drive = Drive()
    events_id = drive.add(EVENTS_FOLDER, FX, folder=True)
    ids = {e: drive.add(e, events_id, folder=True) for e in events}
    return drive, ids


# -- naming and grouping -----------------------------------------------------


def test_playlist_names_by_role_and_without() -> None:
    assert playlist_name(EVENT, "Walk On") == f"{EVENT} - Walk On.m3u"
    assert playlist_name(EVENT, None) == f"{EVENT}.m3u"


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        (f"{EVENTS_FOLDER}/E/FX/Bow/x.mp3", ("E", "FX/Bow/x.mp3")),
        (f"{EVENTS_FOLDER}/E/x.mp3", ("E", "x.mp3")),
        (f"{EVENTS_FOLDER}/x.mp3", None),
        ("_WalkOn/x.mp3", None),
        (f"Other/{EVENTS_FOLDER}/E/x.mp3", None),
    ],
)
def test_event_entry_is_relative_to_the_event_folder(
    path: str, expected: tuple[str, str] | None
) -> None:
    assert event_entry(path) == expected


def test_one_playlist_per_event_and_role_sorted_relative_without_dot_slash() -> None:
    result = {p.name: p.entries for p in playlists(PATHS)}
    assert result == {
        f"{EVENT} - Walk On.m3u": ("FX/_WalkOn/walk a.mp3", "FX/_WalkOn/Walk B.mp3"),
        f"{EVENT} - Bow.m3u": ("FX/_BowMusic/Bow - Theme.mp3",),
        f"{EVENT}.m3u": ("Opening.mp3",),
    }
    for entries in result.values():
        assert not any(e.startswith(("./", "/")) for e in entries)


def test_content_is_utf8_one_entry_per_line_no_header() -> None:
    playlist = Playlist("E", "E.m3u", ("FX/Bow/Café.mp3", "b.mp3"))
    content = playlist.content()
    assert content == "FX/Bow/Café.mp3\nb.mp3\n".encode()
    assert not content.startswith(b"\xef\xbb\xbf")
    assert b"#EXTM3U" not in content


# -- runs --------------------------------------------------------------------


def test_dry_run_reports_and_writes_nothing() -> None:
    drive, _ = _drive()
    report = run(drive, FakeApi([_row(p) for p in PATHS]), FX, write=False)
    assert {p.name for p in report.created} == {
        f"{EVENT} - Walk On.m3u",
        f"{EVENT} - Bow.m3u",
        f"{EVENT}.m3u",
    }
    assert drive.writes == []
    assert "Would create: 3 playlists" in render(report, write=False)


def test_write_creates_playlists_at_the_top_of_the_event_folder() -> None:
    drive, ids = _drive()
    run(drive, FakeApi([_row(p) for p in PATHS]), FX, write=True)
    walk = drive.named(ids[EVENT], f"{EVENT} - Walk On.m3u")
    assert walk.data == b"FX/_WalkOn/walk a.mp3\nFX/_WalkOn/Walk B.mp3\n"
    assert sorted(w[0] for w in drive.writes) == ["upload"] * 3


def test_write_updates_a_changed_playlist_and_leaves_a_matching_one() -> None:
    drive, ids = _drive()
    drive.add(f"{EVENT}.m3u", ids[EVENT], data=b"Opening.mp3\n")
    drive.add(f"{EVENT} - Bow.m3u", ids[EVENT], data=b"old.mp3\n")
    report = run(drive, FakeApi([_row(p) for p in PATHS]), FX, write=True)
    assert [p.name for p in report.unchanged] == [f"{EVENT}.m3u"]
    assert [p.name for p in report.updated] == [f"{EVENT} - Bow.m3u"]
    assert drive.named(ids[EVENT], f"{EVENT} - Bow.m3u").data == (
        b"FX/_BowMusic/Bow - Theme.mp3\n"
    )
    assert ("update", f"{EVENT} - Bow.m3u") in drive.writes


def test_a_playlist_with_nothing_to_list_is_reported_never_deleted() -> None:
    drive, ids = _drive(events=(EVENT, "2024.03 Gone"))
    drive.add("2024.03 Gone - Bow.m3u", ids["2024.03 Gone"], data=b"x.mp3\n")
    drive.add(f"{EVENT} - MC Intro.m3u", ids[EVENT], data=b"y.mp3\n")
    report = run(drive, FakeApi([_row(p) for p in PATHS]), FX, write=True)
    assert report.stale == [
        ("2024.03 Gone", "2024.03 Gone - Bow.m3u"),
        (EVENT, f"{EVENT} - MC Intro.m3u"),
    ]
    assert all(name != "2024.03 Gone - Bow.m3u" for _, name in drive.writes)


def test_only_present_fx_files_not_marked_for_trash_are_listed() -> None:
    drive, _ = _drive()
    rows = [
        _row(PATHS[3]),
        _row(f"{EVENTS_FOLDER}/{EVENT}/Trash me.mp3", trash_requested=True),
        _row(f"{EVENTS_FOLDER}/{EVENT}/Main.mp3", root="main-root"),
    ]
    report = run(drive, FakeApi(rows), FX, write=False)
    assert [p.entries for p in report.created] == [("Opening.mp3",)]


def test_an_event_without_a_folder_is_reported_and_writes_nothing() -> None:
    drive, _ = _drive(events=())
    report = run(drive, FakeApi([_row(p) for p in PATHS]), FX, write=True)
    assert report.missing_folders == [EVENT]
    assert drive.writes == []


def test_main_needs_the_fx_root(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    monkeypatch.delenv(fx_playlists.FX_ROOT_FOLDER_VAR, raising=False)
    assert fx_playlists.main([]) == 2
    assert "nothing done" in capsys.readouterr().err


def test_main_dry_run_prints_and_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    drive, _ = _drive()
    monkeypatch.setenv(fx_playlists.FX_ROOT_FOLDER_VAR, FX)
    monkeypatch.setattr(
        fx_playlists.GoogleAPI,
        "from_env",
        classmethod(lambda _cls: SimpleNamespace(drive=drive)),
    )
    monkeypatch.setattr(
        fx_playlists, "api_client", lambda **_: FakeApi([_row(p) for p in PATHS])
    )
    assert fx_playlists.main([]) == 0
    out = capsys.readouterr().out
    assert "FX/_WalkOn/walk a.mp3" in out and "Nothing was changed" in out
    assert drive.writes == []
