import os
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.exceptions import DocumentNotFoundException
from couchbase.options import ClusterOptions, ClusterTimeoutOptions, QueryOptions

from vxingest.ctc_to_cb.ctc_builder import CTCBuilder, CTCModelObsBuilderV01


@pytest.fixture
def station_builder(monkeypatch):
    monkeypatch.setenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", "1")
    stations = [
        {"name": name, "geo": [{"lat": 10, "lon": 10}]}
        for name in ["KBBB", "KAAA", "KCCC"]
    ]
    cluster = MagicMock()
    cluster.query.side_effect = lambda statement, **kwargs: (
        [{"br_lat": 0, "br_lon": 20, "tl_lat": 20, "tl_lon": 0}]
        if "docType='region'" in statement
        else stations
    )
    cluster.search_query.return_value = [
        SimpleNamespace(fields={"name": row["name"]}) for row in stations
    ]
    collection = MagicMock()
    collection.get.return_value.content_as = {
        dict: {"stations": [row["name"] for row in stations]}
    }
    common_collection = MagicMock()
    common_collection.get.return_value.content_as = {
        dict: {"stationIds": ["KBBB", "KCCC", "UNKNOWN"]}
    }
    builder = CTCBuilder(
        {
            "cluster": cluster,
            "collection": collection,
            "common_collection": common_collection,
        },
        None,
    )
    builder.bucket = "vxdata"
    builder.scope = "_default"
    builder.collection = "METAR"
    builder.subset = "METAR"
    return builder


def station_lookup(builder, method):
    lookup = getattr(builder, method)
    if method == "get_stations_for_region_by_sort":
        return lookup("region", 5)
    if method == "_get_station_geo_metadata":
        return [row["name"] for row in lookup()]
    return lookup("region")


@pytest.mark.parametrize(
    "method",
    [
        "get_stations_for_region_by_geosearch",
        "get_legacy_stations_for_region",
        "get_stations_for_region_by_sort",
        "_get_station_geo_metadata",
    ],
)
@pytest.mark.parametrize("collection", ["METAR", "OTHER"])
@pytest.mark.parametrize(
    ("blacklist", "allowed"),
    [
        (["KBBB", "KCCC", "UNKNOWN"], ["KAAA"]),
        ([], ["KAAA", "KBBB", "KCCC"]),
        (["KAAA", "KBBB", "KCCC"], []),
    ],
)
def test_unit_station_lookups_exclude_blacklisted_stations(
    station_builder, method, collection, blacklist, allowed
):
    builder = station_builder
    builder.collection = collection
    builder.subset = "OTHER"
    common_collection = builder.load_spec["common_collection"]
    common_collection.get.return_value.content_as = {dict: {"stationIds": blacklist}}

    expected = allowed
    if method == "_get_station_geo_metadata":
        expected = [name for name in ["KBBB", "KAAA", "KCCC"] if name in expected]
    assert station_lookup(builder, method) == expected
    assert station_lookup(builder, method) == expected
    common_collection.get.assert_called_once_with(
        f"MD:V01:{builder.collection}:blackStationReference"
    )


@pytest.mark.parametrize(
    "method",
    [
        "get_stations_for_region_by_geosearch",
        "get_legacy_stations_for_region",
        "get_stations_for_region_by_sort",
        "_get_station_geo_metadata",
    ],
)
def test_unit_disabled_station_filter_does_not_read_blacklist(
    station_builder, monkeypatch, method
):
    monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", raising=False)

    expected = (
        ["KBBB", "KAAA", "KCCC"]
        if method == "_get_station_geo_metadata"
        else ["KAAA", "KBBB", "KCCC"]
    )
    assert station_lookup(station_builder, method) == expected
    assert station_builder._get_blacklisted_station_ids() == set()
    station_builder.load_spec["common_collection"].get.assert_not_called()


@pytest.mark.parametrize("value", ["", "0", "false"])
def test_unit_any_set_station_filter_value_enables_filtering(
    station_builder, monkeypatch, value
):
    monkeypatch.setenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", value)

    assert station_builder.get_stations_for_region_by_sort("region", 5) == ["KAAA"]
    station_builder.load_spec["common_collection"].get.assert_called_once_with(
        "MD:V01:METAR:blackStationReference"
    )


def test_unit_disabling_station_filter_bypasses_cached_blacklist(
    station_builder, monkeypatch
):
    assert station_builder._get_blacklisted_station_ids() == {
        "KBBB",
        "KCCC",
        "UNKNOWN",
    }

    monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS")
    assert station_builder._get_blacklisted_station_ids() == set()
    assert station_builder.get_stations_for_region_by_sort("region", 5) == [
        "KAAA",
        "KBBB",
        "KCCC",
    ]

    monkeypatch.setenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", "1")
    assert station_builder.get_stations_for_region_by_sort("region", 5) == ["KAAA"]
    station_builder.load_spec["common_collection"].get.assert_called_once()


@pytest.mark.parametrize("station_ids", [None, "KAAA", ["KAAA", 123]])
def test_unit_station_blacklist_rejects_invalid_station_ids(
    station_builder, station_ids
):
    station_builder.load_spec["common_collection"].get.return_value.content_as = {
        dict: {"stationIds": station_ids}
    }
    with pytest.raises(ValueError, match="stationIds"):
        station_builder._get_station_geo_metadata()


def test_unit_station_blacklist_read_failure_is_not_ignored(station_builder, caplog):
    station_builder.load_spec[
        "common_collection"
    ].get.side_effect = DocumentNotFoundException()

    with pytest.raises(DocumentNotFoundException):
        station_builder._get_station_geo_metadata()
    assert station_builder.get_stations_for_region_by_sort("region", 5) is None
    assert "Exception with builder" in caplog.text


def test_region_station_queries_cached_but_geo_filter_remains_epoch_specific(
    monkeypatch,
):
    monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", raising=False)

    class StationQueryCluster:
        def __init__(self):
            self.statements = []

        def query(self, statement, read_only=True):
            self.statements.append(statement)
            if "docType='region'" in statement:
                return [{"br_lat": 0, "br_lon": 20, "tl_lat": 20, "tl_lon": 0}]
            return [
                {
                    "name": "KAAA",
                    "geo": [
                        {"firstTime": 0, "lastTime": 10, "lat": 10, "lon": 10},
                        {
                            "firstTime": 11,
                            "lastTime": 20,
                            "lat": 100,
                            "lon": 100,
                        },
                    ],
                }
            ]

    cluster = StationQueryCluster()
    builder = CTCModelObsBuilderV01.__new__(CTCModelObsBuilderV01)
    builder.load_spec = {"cluster": cluster}
    builder.bucket = "bucket"
    builder.scope = "scope"
    builder.collection = "collection"
    builder.subset = "METAR"
    builder._region_bounds_cache = {}
    builder._station_geo_metadata_cache = {}

    assert builder.get_stations_for_region_by_sort("region", 5) == ["KAAA"]
    assert builder.get_stations_for_region_by_sort("region", 15) == []
    assert len(cluster.statements) == 2


def connect_cb():
    """
    create a couchbase connection and maintain the collection and cluster objects.
    """

    credentials_file = os.environ["CREDENTIALS"]
    assert Path(credentials_file).is_file() is True, (
        f"*** credentials_file file {credentials_file} can not be found!"
    )
    with Path(credentials_file).open(encoding="utf-8") as _f:
        _yaml_data = yaml.load(_f, yaml.SafeLoader)
    cb_connection = {}
    cb_connection["host"] = _yaml_data["cb_host"]
    cb_connection["user"] = _yaml_data["cb_user"]
    cb_connection["password"] = _yaml_data["cb_password"]
    cb_connection["bucket"] = _yaml_data["cb_bucket"]
    cb_connection["collection"] = _yaml_data["cb_collection"]
    cb_connection["scope"] = _yaml_data["cb_scope"]

    timeout_options = ClusterTimeoutOptions(
        kv_timeout=timedelta(seconds=25), query_timeout=timedelta(seconds=120)
    )
    options = ClusterOptions(
        PasswordAuthenticator(cb_connection["user"], cb_connection["password"]),
        timeout_options=timeout_options,
    )
    cb_connection["cluster"] = Cluster(cb_connection["host"], options)
    cb_connection["collection"] = (
        cb_connection["cluster"]
        .bucket(cb_connection["bucket"])
        .collection(cb_connection["collection"])
    )
    return cb_connection


@pytest.mark.integration
def test_epoch_fcstlen_model(request):
    _name = request.node.name
    _expected_time = 3.0
    testdata = Path("tests/vxingest/ctc_to_cb/testdata/test_epoch_fcstLen_model.n1ql")
    with testdata.open(mode="r", encoding="utf-8") as file:
        _statement = file.read()
    result = connect_cb()["cluster"].query(_statement, QueryOptions(metrics=True))
    # have to read the rows before we can get to the metadata as of couchbase 4.1
    _rows = list(result.rows())
    elapsed_time = result.metadata().metrics().elapsed_time().total_seconds()
    print(f"{_name}: elapsed_time is {elapsed_time}")
    assert result is not None, "{_name}: result is None"
    assert elapsed_time < _expected_time, (
        f"{_name}: elasped_time greater than {_expected_time} {elapsed_time}"
    )


@pytest.mark.integration
def test_epoch_fcstlen_obs(request):
    _name = request.node.name
    _expected_time = 0.2
    testdata = Path("tests/vxingest/ctc_to_cb/testdata/test_epoch_fcstLen_obs.n1ql")
    with testdata.open(mode="r", encoding="utf-8") as file:
        _statement = file.read()
    result = connect_cb()["cluster"].query(_statement, QueryOptions(metrics=True))
    # have to read the rows before we can get to the metadata as of couchbase 4.1
    _rows = list(result.rows())
    elapsed_time = result.metadata().metrics().elapsed_time().total_seconds()
    print(f"{_name}: elapsed_time is {elapsed_time}")
    assert result is not None, "{_name}: result is None"
    assert elapsed_time < _expected_time, (
        f"{_name}: elasped_time greater than {_expected_time} {elapsed_time}"
    )


@pytest.mark.integration
def test_forecast_valid_epoch(request):
    _name = request.node.name
    _expected_time = 8.0
    testdata = Path("tests/vxingest/ctc_to_cb/testdata/test_forecast_valid_epoch.n1ql")
    with testdata.open(mode="r", encoding="utf-8") as file:
        _statement = file.read()
    result = connect_cb()["cluster"].query(_statement, QueryOptions(metrics=True))
    # have to read the rows before we can get to the metadata as of couchbase 4.1
    _rows = list(result.rows())
    elapsed_time = result.metadata().metrics().elapsed_time().total_seconds()
    print(f"{_name}: elapsed_time is {elapsed_time}")
    assert result is not None, "{_name}: result is None"
    assert elapsed_time < _expected_time, (
        f"{_name}: elasped_time greater than {_expected_time} {elapsed_time}"
    )


@pytest.mark.integration
def test_get_region_lat_lon(request):
    _name = request.node.name
    _expected_time = 0.05
    testdata = Path("tests/vxingest/ctc_to_cb/testdata/test_get_region_lat_lon.n1ql")
    with testdata.open(mode="r", encoding="utf-8") as file:
        _statement = file.read()
    result = connect_cb()["cluster"].query(_statement, QueryOptions(metrics=True))
    # have to read the rows before we can get to the metadata as of couchbase 4.1
    _rows = list(result.rows())
    elapsed_time = result.metadata().metrics().elapsed_time().total_seconds()
    print(f"{_name}: elapsed_time is {elapsed_time}")
    assert result is not None, "{_name}: result is None"
    assert elapsed_time < _expected_time, (
        f"{_name}: elasped_time greater than {_expected_time} {elapsed_time}"
    )


@pytest.mark.integration
def test_get_stations(request):
    _name = request.node.name
    _expected_time = 3
    testdata = Path("tests/vxingest/ctc_to_cb/testdata/test_get_stations.n1ql")
    with testdata.open(mode="r", encoding="utf-8") as file:
        _statement = file.read()
    result = connect_cb()["cluster"].query(_statement, QueryOptions(metrics=True))
    # have to read the rows before we can get to the metadata as of couchbase 4.1
    _rows = list(result.rows())
    elapsed_time = result.metadata().metrics().elapsed_time().total_seconds()
    print(f"{_name}: elapsed_time is {elapsed_time}")
    assert result is not None, "{_name}: result is None"
    assert elapsed_time < _expected_time, (
        f"{_name}: elasped_time greater than {_expected_time} {elapsed_time}"
    )


@pytest.mark.integration
def test_get_threshold_descriptions(request):
    _name = request.node.name
    _expected_time = 0.6
    testdata = Path(
        "tests/vxingest/ctc_to_cb/testdata/test_get_threshold_descriptions.n1ql"
    )
    with testdata.open(mode="r", encoding="utf-8") as file:
        _statement = file.read()
    result = connect_cb()["cluster"].query(_statement, QueryOptions(metrics=True))
    # have to read the rows before we can get to the metadata as of couchbase 4.1
    _rows = list(result.rows())
    elapsed_time = result.metadata().metrics().elapsed_time().total_seconds()
    print(f"{_name}: elapsed_time is {elapsed_time}")
    assert result is not None, "{_name}: result is None"
    assert elapsed_time < _expected_time, (
        f"{_name}: elasped_time greater than {_expected_time} {elapsed_time}"
    )
