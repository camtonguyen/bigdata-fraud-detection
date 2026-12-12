"""Cấu hình chung cho test."""
import os
import time

import pytest


@pytest.fixture(scope="session", autouse=True)
def utc_timezone():
    """Chạy test ở UTC như CI: Spark đổi timestamp sang datetime theo múi giờ của tiến trình Python,
    nên máy UTC+7 sẽ lệch 7 tiếng so với giá trị mong đợi."""
    old = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):  # Windows không có tzset
        time.tzset()
    yield
    if old is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = old
    if hasattr(time, "tzset"):
        time.tzset()
