from typing import Any

from mini_app_polis import logger as logger_mod
from mini_app_polis.api.contract import IngestSet
from mini_app_polis.google import GoogleAPI
from mini_app_polis.music import build_ingest_tracks

log = logger_mod.get_logger()


def read_tracks_from_sheet(g: GoogleAPI, spreadsheet_id: str) -> list[dict[str, Any]]:
    """Read raw track rows from a Google Sheet.

    Returns a list of raw row dicts (strings) keyed by known columns.
    Returns [] if sheet is empty or unreadable.
    """
    try:
        meta = g.sheets.get_metadata(spreadsheet_id, fields="sheets(properties(title))")
        sheets = meta.get("sheets") or []
        if not sheets:
            log.warning(f"⚠️ Sheet has no tabs: {spreadsheet_id}")
            return []
        title = sheets[0].get("properties", {}).get("title")
        if not title:
            log.warning(f"⚠️ Sheet tab title missing: {spreadsheet_id}")
            return []
        values = g.sheets.read_values(spreadsheet_id, f"{title}!A:Z")
    except Exception as e:
        log.warning(f"⚠️ Unreadable sheet {spreadsheet_id}: {e}")
        return []

    if not values or len(values) < 2:
        return []

    header = ["" if h is None else str(h).strip() for h in values[0]]
    header_canon = [h.strip().lower() for h in header]

    columns = [
        "label",
        "title",
        "remix",
        "artist",
        "comment",
        "genre",
        "length",
        "bpm",
        "year",
        "play_time",
    ]
    col_index = {c: header_canon.index(c) for c in columns if c in header_canon}

    raw_tracks: list[dict[str, Any]] = []
    for idx, row in enumerate(values[1:], start=1):
        row_out: dict[str, Any] = {"play_order": idx}
        for c in columns:
            i = col_index.get(c)
            if i is None or i >= len(row):
                row_out[c] = ""
                continue
            v = row[i]
            row_out[c] = "" if v is None else str(v).strip()
        raw_tracks.append(row_out)

    return raw_tracks


def build_ingest_payload(
    *,
    set_date: str | None,
    venue: str | None,
    source_file: str,
    tracks: list[dict],
) -> IngestSet:
    """Build the POST /v1/ingest payload from raw track dicts.

    Raises pydantic's ValidationError for a set the API would refuse — no
    date, say — before anything is sent.
    """
    return IngestSet.model_validate(
        {
            "set_date": set_date,
            "venue": venue,
            "source_file": source_file,
            "tracks": build_ingest_tracks(tracks),
        }
    )
