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
        (
            "* * * * *",
            datetime(2023, 1, 1, 0, 0, 59, 800000),
            None,
            datetime(2023, 1, 1, 0, 0, 0),
            False,
        ),
        (
            "* * * * *",
            datetime(2023, 1, 1, 0, 1, 0),
            None,
            datetime(2023, 1, 1, 0, 0, 59),
            True,
        ),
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
