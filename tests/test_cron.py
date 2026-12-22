from datetime import UTC, datetime

import pytest

from reliable_outbox.cron import Cron

START = datetime(2026, 1, 1, 10, 30, 15, tzinfo=UTC)  # a Thursday


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("* * * * *", datetime(2026, 1, 1, 10, 31, tzinfo=UTC)),
        ("*/15 * * * *", datetime(2026, 1, 1, 10, 45, tzinfo=UTC)),
        ("30 10 * * *", datetime(2026, 1, 2, 10, 30, tzinfo=UTC)),
        ("0 9-17/4 * * *", datetime(2026, 1, 1, 13, 0, tzinfo=UTC)),
        ("0 0 * * 0", datetime(2026, 1, 4, tzinfo=UTC)),
        ("0 0 * * 7", datetime(2026, 1, 4, tzinfo=UTC)),
        ("0 0 13 * 5", datetime(2026, 1, 2, tzinfo=UTC)),  # either day field
        ("0 0 29 2 *", datetime(2028, 2, 29, tzinfo=UTC)),
        ("5,10 0 1 3 *", datetime(2026, 3, 1, 0, 5, tzinfo=UTC)),
    ],
)
def test_next_run(expression: str, expected: datetime) -> None:
    assert Cron.parse(expression).next_after(START) == expected


@pytest.mark.parametrize(
    "expression",
    ["* * * *", "60 * * * *", "*/0 * * * *", "5-1 * * * *", "a * * * *", "0 0 30 2 *"],
)
def test_bad_expressions_are_rejected(expression: str) -> None:
    with pytest.raises(ValueError, match=r"[Cc]ron"):
        Cron.parse(expression)
