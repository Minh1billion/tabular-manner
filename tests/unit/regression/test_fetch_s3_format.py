from unittest.mock import patch

import polars as pl
import pytest

from tabular_manner.engine.application.nodes.builtin.io_bound import FetchS3
from tabular_manner.engine.domain.models.plan import Plan


@pytest.mark.test_id("UT-446")
@pytest.mark.parametrize("fmt, scanner", [("arrow", "scan_ipc"), ("json", "scan_ndjson")])
def test_fetch_s3_uses_scanner_for_format(fmt, scanner):
    node = FetchS3(bucket="b", key="k", format=fmt)

    with patch(f"polars.{scanner}", return_value=pl.LazyFrame()) as mocked:
        node.forward(Plan(handle=pl.LazyFrame()))

    mocked.assert_called_once_with("s3://b/k", storage_options={})


@pytest.mark.test_id("UT-447")
def test_fetch_s3_rejects_unknown_format():
    with pytest.raises(ValueError):
        FetchS3(bucket="b", key="k", format="xlsx")
