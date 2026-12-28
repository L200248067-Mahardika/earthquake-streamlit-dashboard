from datetime import datetime, timezone


def parse_utc_iso(ts_str: str) -> datetime:
    normalized = ts_str.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def is_in_utc_window(event_time_iso: str, start_iso: str, end_iso: str) -> bool:
    """Aturan kontrak [start, end): start inklusif, end eksklusif."""
    ev_dt = parse_utc_iso(event_time_iso)
    start_dt = parse_utc_iso(start_iso)
    end_dt = parse_utc_iso(end_iso)
    return start_dt <= ev_dt < end_dt


def test_qa01_event_at_window_start_included():
    assert is_in_utc_window(
        "2026-12-20T00:00:00Z",
        "2026-12-20T00:00:00Z",
        "2026-12-21T00:00:00Z",
    ) is True


def test_qa02_event_at_window_end_excluded():
    assert is_in_utc_window(
        "2026-12-21T00:00:00Z",
        "2026-12-20T00:00:00Z",
        "2026-12-21T00:00:00Z",
    ) is False


def test_qa03_adjacent_windows_no_overlap():
    boundary_event = "2026-12-20T12:00:00Z"
    in_w1 = is_in_utc_window(
        boundary_event, "2026-12-20T00:00:00Z", "2026-12-20T12:00:00Z"
    )
    in_w2 = is_in_utc_window(
        boundary_event, "2026-12-20T12:00:00Z", "2026-12-21T00:00:00Z"
    )
    assert in_w1 is False
    assert in_w2 is True