# @Author: José Sánchez-Gallego (gallegoj@uw.edu)
# @Date: 2026-12-29
# @Filename: test_tools.py
# @License: BSD 3-clause (http://www.opensource.org/licenses/BSD-3-Clause)

from __future__ import annotations

import asyncio
import datetime

from typing import Any, Literal

import httpx
import polars
import pytest

from cerebro import tools


@pytest.mark.parametrize(
    ("measurement", "source", "schema"),
    [
        ("weather", "dupont", tools.LCO_WEATHER_SCHEMA),
        ("seeing", "dimm", tools.LCO_SEEING_DIMM_SCHEMA),
        ("seeing", "clay", tools.LCO_SEEING_MAGELLAN_SCHEMA),
    ],
)
def test_get_from_lco_api_filters_time_range(
    monkeypatch: pytest.MonkeyPatch,
    measurement: Literal["weather", "seeing"],
    source: str,
    schema: polars.Schema,
):
    """The API response is trimmed to the (inclusive) requested UTC time range."""

    timestamps = [
        "2026-12-30T01:59:59",
        "2026-12-30T02:00:00",
        "2026-12-30T02:01:00",
        "2026-12-30T02:02:00",
        "2026-12-30T02:02:01",
    ]
    results: list[dict[str, Any]] = [
        {column: ts if column == "ts" else 1.0 for column in schema}
        for ts in timestamps
    ]

    client = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"results": results})
        )
    )
    monkeypatch.setattr(tools.httpx, "AsyncClient", lambda: client)

    data = asyncio.run(
        tools.get_from_lco_api(
            "2026-12-30T02:00:00",
            "2026-12-30T02:02:00",
            source,
            measurement=measurement,
        )
    )

    assert data.schema["ts"] == polars.Datetime("ms", "UTC")
    assert data["ts"].sort().to_list() == [
        datetime.datetime(2026, 12, 30, 2, minute, tzinfo=datetime.UTC)
        for minute in range(3)
    ]
