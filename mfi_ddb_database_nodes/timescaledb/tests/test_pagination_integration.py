"""Real PostgreSQL check: a wildcard page must keep timestamp siblings together."""

import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import psycopg2
import pytest
from dws.db import TimeScaleReader


@pytest.mark.skipif(not os.getenv("DDB_TIMESCALE_TEST_DSN"), reason="Set DDB_TIMESCALE_TEST_DSN for the temporary-table integration test")
def test_wildcard_pages_keep_all_signals_at_the_boundary():
    with psycopg2.connect(os.environ["DDB_TIMESCALE_TEST_DSN"]) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE timeseries_data (LIKE public.timeseries_data)")
            start = datetime(2026, 1, 1, tzinfo=timezone.utc)
            for second, topic in [(0, "a"), (1, "a"), (1, "b"), (1, "c"), (2, "a")]:
                cur.execute("INSERT INTO timeseries_data(time,topic,component,metric,value_num) VALUES (%s,%s,'test','DDATA',1)", (start + timedelta(seconds=second), "test/" + topic))

        @contextmanager
        def connection():
            yield conn

        reader = TimeScaleReader.__new__(TimeScaleReader)
        reader._get_connection = connection
        first = reader.get_range("test/#", start, start + timedelta(seconds=3), 2, None)
        second = reader.get_range("test/#", start, start + timedelta(seconds=3), 2, first[-1][0].isoformat())
        assert len(first) == 4
        assert len(second) == 1
        assert {(row[0], row[1]) for row in first + second} == {
            (start + timedelta(seconds=s), "test/" + topic)
            for s, topic in [(0, "a"), (1, "a"), (1, "b"), (1, "c"), (2, "a")]
        }
