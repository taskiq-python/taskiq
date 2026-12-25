from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from taskiq.cli.scheduler.run import CronValueError, is_cron_task_now


def test_should_run_success() -> None:
    now = datetime.now(timezone.utc)
    is_now = is_cron_task_now(
        cron_value=f"* {now.hour} * * *",
        now=now,
    )
    assert is_now


def test_should_run_cron_str_offset() -> None:
    utc_now = datetime.now(timezone.utc)
    tz = ZoneInfo("US/Eastern")
    hour = datetime.now(tz=tz).hour
    is_now = is_cron_task_now(
        cron_value=f"* {hour} * * *",
        offset=tz.key,
        now=utc_now,
    )
    assert is_now


def test_should_run_cron_td_offset() -> None:
    offset = 2
    now = datetime.now(timezone.utc)
    hour = (now.hour + offset) % 24
    is_now = is_cron_task_now(
        cron_value=f"* {hour} * * *",
        offset=timedelta(hours=offset),
        now=now,
    )
    assert is_now


@pytest.mark.parametrize(
    "cron_value,now,offset,last_run,expected",
    [
        ("* * * * *", datetime(2023, 1, 1, 0, 0, 30), None, None, True),
        ("* * * * *", datetime(2023, 1, 1, 0, 0, 30), timedelta(hours=1), None, True),
        ("* * * * *", datetime(2023, 1, 1, 0, 0, 30), "US/Eastern", None, True),
        (
            "* * * * *",
            datetime(2023, 1, 1, 0, 0, 30),
            None,
            datetime(2023, 1, 1, 0, 0, 0),
            False,
        ),
        (
            "* * * * *",
            datetime(2023, 1, 1, 0, 0, 30),
            None,
            datetime(2023, 1, 1, 0, 0, 29),
            False,
        ),
        ("0 * * * *", datetime(2023, 1, 1, 0, 30, 0), None, None, False),
    ],
)
def test_is_cron_task_now(
    cron_value: str,
    now: datetime,
    offset: str | timedelta | None,
    last_run: datetime | None,
    expected: bool,
) -> None:
    assert is_cron_task_now(cron_value, now, offset, last_run) == expected


def test_is_cron_task_now_invalid_cron() -> None:
    with pytest.raises(CronValueError):
        is_cron_task_now("invalid cron", datetime.now())


@pytest.mark.parametrize(
    "offset",
    ["UTC+3", "Europa/Madrid"],
)
def test_is_cron_task_now_invalid_offset_string(offset: str) -> None:
    with pytest.raises(CronValueError):
        is_cron_task_now(
            cron_value="* * * * *",
            now=datetime.now(timezone.utc),
            offset=offset,
        )


def _utc(year: int, month: int, day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


def _runs(cron: str, tz: str, start: datetime, end: datetime) -> list[datetime]:
    """Step one minute at a time like the scheduler and collect run times."""
    runs: list[datetime] = []
    now = start
    while now < end:
        last_run = runs[-1] if runs else None
        if is_cron_task_now(cron, now=now, offset=tz, last_run=last_run):
            runs.append(now)
        now += timedelta(minutes=1)
    return runs


# On 2026-11-01 New York goes from 01:59 EDT back to 01:00 EST,
# so local 01:00-01:59 happens at 05:00-05:59 UTC and again at 06:00-06:59 UTC.
NY = "America/New_York"
NY_FALL_BACK = (_utc(2026, 11, 1, 4), _utc(2026, 11, 1, 8))


@pytest.mark.parametrize(
    ("cron", "expected"),
    [
        ("0 1 * * *", [_utc(2026, 11, 1, 5)]),
        ("0,30 1 * * *", [_utc(2026, 11, 1, 5), _utc(2026, 11, 1, 5, 30)]),
        ("*/30 1 * * *", [_utc(2026, 11, 1, 5), _utc(2026, 11, 1, 5, 30)]),
        ("0 1,2 * * *", [_utc(2026, 11, 1, 5), _utc(2026, 11, 1, 7)]),
    ],
)
def test_cron_str_offset_fixed_hour_runs_once_on_dst_fall_back(
    cron: str,
    expected: list[datetime],
) -> None:
    assert _runs(cron, NY, *NY_FALL_BACK) == expected


@pytest.mark.parametrize(
    ("cron", "expected_count"),
    [
        # 00:00 EDT, 01:00 EDT, 01:00 EST, 02:00 EST
        ("0 * * * *", 4),
        ("*/15 * * * *", 16),
    ],
)
def test_cron_str_offset_every_hour_follows_real_time_on_dst_fall_back(
    cron: str,
    expected_count: int,
) -> None:
    runs = _runs(cron, NY, *NY_FALL_BACK)
    assert len(runs) == expected_count
    assert _utc(2026, 11, 1, 6) in runs


def test_cron_str_offset_fixed_hour_on_normal_day() -> None:
    runs = _runs("0 1 * * *", NY, _utc(2026, 11, 2, 4), _utc(2026, 11, 2, 8))
    assert runs == [_utc(2026, 11, 2, 6)]


def test_cron_str_offset_hour_step_runs_once_on_dst_fall_back() -> None:
    # '*/2' does not match every hour, so it counts as fixed hours.
    # On 2026-10-25 Berlin goes from 02:59 CEST back to 02:00 CET,
    # so local 02:00 happens at 00:00 UTC and again at 01:00 UTC.
    runs = _runs(
        "0 */2 * * *",
        "Europe/Berlin",
        _utc(2026, 10, 24, 22),
        _utc(2026, 10, 25, 4),
    )
    # 00:00 CEST, 02:00 CEST, 04:00 CET
    assert runs == [
        _utc(2026, 10, 24, 22),
        _utc(2026, 10, 25, 0),
        _utc(2026, 10, 25, 3),
    ]
