import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from map import render


def ev(id_, starts_at, group_id="grp", url=None, **kw):
    return {
        "id": id_, "title": "t", "event_url": url if url is not None else render.meetup_event_url(group_id, id_),
        "status": "upcoming", "is_online": False, "starts_at": starts_at, "rsvp_count": 0,
        "group_name": "Group", "group_id": group_id, "city": "X", "country": "GB", **kw,
    }


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


# ── week assignment ───────────────────────────────────────────────────────────

@pytest.mark.parametrize("iso,expected", [
    ("2026-12-14T06:00:00+00:00", "2026-W51"),
    ("2026-12-20T23:59:59+00:00", "2026-W51"),   # Sunday is the last day of the week
    ("2026-12-21T00:00:00+00:00", "2026-W52"),   # Monday starts the next
    ("2026-12-31T12:00:00+00:00", "2026-W53"),   # 2026 has an ISO week 53
    ("2027-01-03T12:00:00+00:00", "2026-W53"),   # Sunday 3 Jan 2027 still belongs to 2026-W53
    ("2027-01-04T00:00:00+00:00", "2027-W01"),
    ("2024-12-30T10:00:00+00:00", "2025-W01"),   # Dec date in ISO week 1 of the next year
])
def test_week_assignment_year_boundaries(iso, expected):
    shards, dropped = render.shard_events([ev("1", iso)])
    assert list(shards) == [expected] and dropped == 0


def test_offset_timestamps_are_converted_to_utc():
    # 00:30 Monday in +02:00 is still Sunday 22:30 UTC -> previous week
    shards, _ = render.shard_events([ev("1", "2026-12-21T00:30:00+02:00")])
    assert list(shards) == ["2026-W51"]
    # 23:30 Sunday in -05:00 is Monday 04:30 UTC -> next week
    shards, _ = render.shard_events([ev("2", "2026-12-20T23:30:00-05:00")])
    assert list(shards) == ["2026-W52"]


def test_naive_timestamp_treated_as_utc():
    shards, _ = render.shard_events([ev("1", "2026-12-21T00:00:00")])
    assert list(shards) == ["2026-W52"]


def test_bad_dates_are_dropped_not_collected():
    events = [ev("1", None), ev("2", ""), ev("3", "not-a-date"), ev("4", 12345), ev("5", "2026-12-15T10:00:00+00:00")]
    shards, dropped = render.shard_events(events)
    assert dropped == 4
    assert list(shards) == ["2026-W51"] and len(shards["2026-W51"]) == 1


def test_shards_sorted_and_preserve_order():
    events = [ev("a", "2026-12-22T10:00:00+00:00"), ev("b", "2026-12-15T10:00:00+00:00"), ev("c", "2026-12-16T10:00:00+00:00")]
    shards, _ = render.shard_events(events)
    assert list(shards) == ["2026-W51", "2026-W52"]
    assert [e["id"] for e in shards["2026-W51"]] == ["b", "c"]


def test_week_bounds():
    assert render.week_bounds("2026-W51") == (date(2026, 12, 14), date(2026, 12, 20))
    assert render.week_bounds("2026-W53") == (date(2026, 12, 28), date(2027, 1, 3))
    assert render.week_bounds("2027-W01") == (date(2027, 1, 4), date(2027, 1, 10))


# ── default selection ─────────────────────────────────────────────────────────

IDS = [f"2026-W{w}" for w in range(49, 54)] + ["2027-W01", "2027-W02"]


def test_default_midweek_spans_two_shards():
    # Wed 16 Dec -> next 7 days reach Wed 23 Dec (W52)
    assert render.default_shard_ids(IDS, utc(2026, 12, 16, 6)) == ["2026-W51", "2026-W52"]


def test_default_on_monday_morning():
    # Mon 14 Dec 06:00 -> through Mon 21 Dec 06:00, which touches W52
    assert render.default_shard_ids(IDS, utc(2026, 12, 14, 6)) == ["2026-W51", "2026-W52"]


def test_default_on_sunday_spans_two_shards():
    # Sun 20 Dec: today is the end of W51, the next 7 days are all W52 plus next Sunday
    assert render.default_shard_ids(IDS, utc(2026, 12, 20, 6)) == ["2026-W51", "2026-W52"]


def test_default_across_year_end():
    assert render.default_shard_ids(IDS, utc(2026, 12, 30, 6)) == ["2026-W53", "2027-W01"]


def test_default_ignores_shards_that_do_not_exist():
    assert render.default_shard_ids(["2026-W51"], utc(2026, 12, 20, 6)) == ["2026-W51"]
    assert render.default_shard_ids([], utc(2026, 12, 20, 6)) == []


# ── slimming ──────────────────────────────────────────────────────────────────

def test_slim_drops_status_group_name_and_derivable_url():
    out = render.slim_event(ev("42", "2026-12-15T10:00:00+00:00", group_id="foo"))
    assert "status" not in out and "group_name" not in out and "event_url" not in out
    assert out["id"] == "42" and out["group_id"] == "foo"


def test_slim_keeps_url_that_does_not_match_pattern():
    luma = render.slim_event(ev("evt-1", "2026-12-15T10:00:00+00:00", url="https://luma.com/abc"))
    assert luma["event_url"] == "https://luma.com/abc"
    cased = render.slim_event(ev("7", "2026-12-15T10:00:00+00:00", group_id="foo", url="https://www.meetup.com/Foo/events/7/"))
    assert cased["event_url"] == "https://www.meetup.com/Foo/events/7/"


def test_slim_url_roundtrip_is_exact():
    for e in [ev("1", "x", group_id="a"), ev("2", "x", group_id="b", url="https://luma.com/z"),
              ev("3", "x", group_id="c", url="https://www.meetup.com/C/events/3/")]:
        s = render.slim_event(e)
        assert s.get("event_url") or render.meetup_event_url(s["group_id"], s["id"]) == e["event_url"]


# ── manifest + writing ────────────────────────────────────────────────────────

def test_write_event_shards_end_to_end(tmp_path):
    d = tmp_path / "events"
    d.mkdir()
    (d / "2020-W01.json").write_text("[]")  # stale shard from a previous render
    events = [ev("1", "2026-12-15T10:00:00+00:00"), ev("2", "2026-12-16T10:00:00+00:00"),
              ev("3", "2026-12-22T10:00:00+00:00"), ev("4", None)]
    now = utc(2026, 12, 14, 6)
    manifest = render.write_event_shards(events, d, now)

    assert sorted(p.name for p in d.iterdir()) == ["2026-W51.json", "2026-W52.json", "index.json"]
    assert manifest == json.loads((d / "index.json").read_text())
    assert manifest["generated_at"] == "2026-12-14T06:00:00Z"
    assert manifest["default"] == ["2026-W51", "2026-W52"]
    assert manifest["shards"][0] == {"id": "2026-W51", "file": "2026-W51.json",
                                     "from": "2026-12-14", "to": "2026-12-20", "count": 2}
    for s in manifest["shards"]:
        assert len(json.loads((d / s["file"]).read_text())) == s["count"]
    assert b", " not in (d / "index.json").read_bytes()  # compact separators


def test_oversize_file_fails_render(tmp_path, monkeypatch):
    monkeypatch.setattr(render, "MAX_FILE_BYTES", 100)
    with pytest.raises(RuntimeError, match="per-file limit"):
        render.write_event_shards([ev(str(i), "2026-12-15T10:00:00+00:00") for i in range(5)], tmp_path / "e", utc(2026, 12, 14))
