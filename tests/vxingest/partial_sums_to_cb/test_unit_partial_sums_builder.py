from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from vxingest.partial_sums_to_cb.partial_sums_builder_parent import PartialSumsBuilder
from vxingest.partial_sums_to_cb.Partial_sums_surface_builder import (
    PartialSumsSurfaceModelObsBuilderV01,
)
from vxingest.partial_sums_to_cb.partial_sums_upperair_builder import (
    PartialSumsUpperairModelObsBuilderV01,
)


@pytest.fixture
def dummy_builder():
    load_spec = "load_spec"
    ingest_document = {"template": ""}
    return PartialSumsSurfaceModelObsBuilderV01(load_spec, ingest_document)


@pytest.fixture
def model_data():
    data = {
        "data": {
            "KAAA": {
                "temperature": 25,
                "temperature_adj": 22,
            },
            "KBBB": {
                "temperature": 10,
                "temperature_adj": 14,
            },
        }
    }
    return data


@pytest.fixture
def obs_data():
    data = {
        "KAAA": {
            "temperature": 23,
        },
        "KBBB": {
            "temperature": 15,
        },
    }
    return data


@pytest.fixture
def station_builder():
    stations = [
        {
            "name": name,
            "geo": [{"firstTime": 0, "lastTime": 10, "lat": 10, "lon": 10, "elev": 25}],
        }
        for name in ["KBBB", "KAAA"]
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
    collection.get.return_value.content_as = {dict: {"stations": ["KBBB", "KAAA"]}}
    common_collection = MagicMock()
    common_collection.get.return_value.content_as = {dict: {"stationIds": ["KBBB"]}}
    builder = PartialSumsBuilder(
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


@pytest.mark.parametrize(
    "method",
    [
        "get_stations_for_region_by_geosearch",
        "get_legacy_stations_for_region",
        "get_stations_for_region_by_sort",
        "_get_station_geo_metadata",
    ],
)
@pytest.mark.parametrize("enabled", [None, "", "0", "1"])
def test_unit_partial_sums_station_blacklist(
    station_builder, monkeypatch, method, enabled
):
    if enabled is None:
        monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", raising=False)
    else:
        monkeypatch.setenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", enabled)
    builder = station_builder
    for _ in range(2):
        lookup = getattr(builder, method)
        if method == "_get_station_geo_metadata":
            stations = [row["name"] for row in lookup()]
            expected = ["KBBB", "KAAA"]
        else:
            stations = (
                lookup("region", 5)
                if method == "get_stations_for_region_by_sort"
                else lookup("region")
            )
            expected = ["KAAA", "KBBB"]
        assert stations == (["KAAA"] if enabled is not None else expected)
    if enabled is not None:
        builder.load_spec["common_collection"].get.assert_called_once_with(
            "MD:V01:METAR:blackStationReference"
        )
    else:
        builder.load_spec["common_collection"].get.assert_not_called()


def test_unit_partial_sums_station_blacklist_preserves_elevation_filter(
    station_builder, monkeypatch
):
    monkeypatch.setenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", "1")
    station_builder.load_spec["cluster"].query.side_effect = None
    station_builder._region_bounds_cache["region"] = {
        "br_lat": 0,
        "br_lon": 20,
        "tl_lat": 20,
        "tl_lon": 0,
    }
    station_builder.load_spec["cluster"].query.return_value = [
        {
            "name": name,
            "geo": [
                {
                    "firstTime": 0,
                    "lastTime": 10,
                    "lat": 10,
                    "lon": 10,
                    "elev": elevation,
                }
            ],
        }
        for name, elevation in [
            ("KAAA", 0),
            ("KBBB", 25),
            ("KCCC", None),
            ("KDDD", 9999),
        ]
    ]
    assert station_builder.get_stations_for_region_by_sort("region", 5) == ["KAAA"]
    monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS")
    assert station_builder.get_stations_for_region_by_sort("region", 5) == [
        "KAAA",
        "KBBB",
    ]


def test_unit_partial_sums_raob_station_blacklist(station_builder, monkeypatch):
    monkeypatch.setenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", "1")
    station_builder.collection = "RAOB"
    station_builder.subset = "RAOB"
    stations = [{"wmoid": 72469}, {"wmoid": "72470"}]
    station_builder.load_spec["cluster"].query.side_effect = None
    station_builder.load_spec["cluster"].query.return_value = stations
    station_builder.load_spec["common_collection"].get.return_value.content_as = {
        dict: {"stationIds": ["72469"]}
    }

    assert station_builder._get_station_documents() == [{"wmoid": "72470"}]
    monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS")
    assert station_builder._get_station_documents() == stations
    station_builder.load_spec["common_collection"].get.assert_called_once_with(
        "MD:V01:RAOB:blackStationReference"
    )


def test_handle_sum_simple_param(dummy_builder, model_data, obs_data):
    """Test that handle_sum() returns correct values when passed a params_dict
    with a single variable"""

    builder = dummy_builder
    builder.domain_stations = ["KAAA", "KBBB"]
    builder.obs_data = obs_data
    builder.model_data = model_data
    params_dict = {"temperature": "temperature"}
    sums = builder.handle_sum(params_dict)

    assert sums == {
        "num_recs": 2,
        "sum_obs": 38,
        "sum_model": 35,
        "sum_diff": -3,
        "sum2_diff": 29,
        "sum_abs": 7,
    }


def test_handle_sum_obj_param(dummy_builder, model_data, obs_data):
    """Test that handle_sum() returns correct values when passed a params_dict
    with a dict of model and obs variables"""

    builder = dummy_builder
    builder.domain_stations = ["KAAA", "KBBB"]
    builder.obs_data = obs_data
    builder.model_data = model_data
    params_dict = {
        "model": "temperature_adj",
        "obs": "temperature",
    }
    sums = builder.handle_sum(params_dict)

    assert sums == {
        "num_recs": 2,
        "sum_obs": 38,
        "sum_model": 36,
        "sum_diff": -2,
        "sum2_diff": 2,
        "sum_abs": 2,
    }


def test_upperair_handle_sum_uses_wmoid_station_key():
    builder = PartialSumsUpperairModelObsBuilderV01("load_spec", {"template": ""})
    builder.domain_stations = [{"wmoid": "72469"}]
    builder.obs_data = {"72469": {"temperature": 10}}
    builder.model_data = {"data": {"72469": {"temperature": 12}}}

    assert builder.handle_sum({"temperature": "temperature"}) == {
        "num_recs": 1,
        "sum_obs": 10,
        "sum_model": 12,
        "sum_diff": 2,
        "sum2_diff": 4,
        "sum_abs": 2,
    }


def test_upperair_handle_document_preserves_multiple_levels():
    template = {
        "id": "DD:V01:RAOB:SUMS:&handle_level:&handle_time",
        "level": "&handle_level",
        "fcstValidEpoch": "&handle_time",
        "data": {"temperature": "&handle_sum|temperature"},
    }
    builder = PartialSumsUpperairModelObsBuilderV01("load_spec", {"template": template})
    builder.template = template
    builder.initialize_document_map()
    builder.domain_stations = [{"wmoid": "72469"}]
    builder.obs_data = {"72469": {"temperature": 10}}

    for level, temperature in ((500, 12), (700, 14)):
        builder.model_data = {
            "level": level,
            "fcstValidEpoch": 1000,
            "data": {"72469": {"temperature": temperature}},
        }
        builder.handle_document()

    assert set(builder.document_map) == {
        "DD:V01:RAOB:SUMS:500:1000",
        "DD:V01:RAOB:SUMS:700:1000",
    }
    assert builder.document_map["DD:V01:RAOB:SUMS:500:1000"]["level"] == 500
    assert builder.document_map["DD:V01:RAOB:SUMS:700:1000"]["level"] == 700


def test_upperair_handle_document_skips_level_when_all_sums_are_none():
    template = {
        "id": "DD:V01:RAOB:SUMS:&handle_level:&handle_time",
        "level": "&handle_level",
        "data": {"temperature": "&handle_sum|temperature"},
    }
    builder = PartialSumsUpperairModelObsBuilderV01("load_spec", {"template": template})
    builder.template = template
    builder.initialize_document_map()
    builder.domain_stations = [{"wmoid": "72469"}]
    builder.obs_data = {"72469": {"temperature": None}}
    builder.model_data = {
        "level": 500,
        "fcstValidEpoch": 1000,
        "data": {"72469": {"temperature": 12}},
    }

    builder.handle_document()

    assert builder.document_map == {}


class FakeCluster:
    def __init__(self):
        self.statements = []

    def query(self, statement, read_only=True):
        self.statements.append(statement)
        if "docType='SUMS'" in statement:
            return [3000]
        if "maxObsEpoch" in statement:
            return [{"minObsEpoch": 1000, "maxObsEpoch": 5000}]
        if "maxModelEpoch" in statement:
            return [{"minModelEpoch": 2000, "maxModelEpoch": 6000}]
        return []


def test_build_document_bounds_partial_sums_like_ctc():
    cluster = FakeCluster()
    ingest_document_id = "IS:METAR:SUMS:SURFACE:HRRR_OPS:ALL_HRRR:ingest:V01"
    ingest_document = {
        "model": "HRRR_OPS",
        "region": "ALL_HRRR",
        "subType": "SUMS",
        "subDocType": "SURFACE",
        "subset": "METAR",
        "template": {"id": "DD:V01:METAR:SUMS"},
    }
    load_spec = {
        "ingest_documents": {ingest_document_id: ingest_document},
        "cb_connection": {
            "bucket": "vxdata",
            "scope": "_default",
            "collection": "METAR",
        },
        "first_last_params": {"first_epoch": 2500, "last_epoch": 4500},
        "cluster": cluster,
    }
    builder = PartialSumsSurfaceModelObsBuilderV01(load_spec, ingest_document)

    assert builder.build_document(ingest_document_id) == {}

    sums_query = next(
        statement for statement in cluster.statements if "docType='SUMS'" in statement
    )
    model_query = next(
        statement
        for statement in cluster.statements
        if "fve.fcstValidEpoch" in statement
    )
    obs_query = next(
        statement
        for statement in cluster.statements
        if "obs.fcstValidEpoch" in statement
    )
    assert "AND fcstValidEpoch >= 2500" in sums_query
    assert "AND fcstValidEpoch <= 4500" in sums_query
    assert "AND fve.fcstValidEpoch >= 3000" in model_query
    assert "AND fve.fcstValidEpoch <= 4500" in model_query
    assert "AND obs.fcstValidEpoch >= 3000" in obs_query
    assert "AND obs.fcstValidEpoch <= 4500" in obs_query


def test_partial_sums_region_station_queries_cached_but_geo_filter_remains_epoch_specific(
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
                        {
                            "firstTime": 0,
                            "lastTime": 10,
                            "lat": 10,
                            "lon": 10,
                            "elev": 25,
                        },
                        {
                            "firstTime": 11,
                            "lastTime": 20,
                            "lat": 100,
                            "lon": 100,
                            "elev": 25,
                        },
                    ],
                }
            ]

    cluster = StationQueryCluster()
    builder = PartialSumsSurfaceModelObsBuilderV01.__new__(
        PartialSumsSurfaceModelObsBuilderV01
    )
    builder.load_spec = {"cluster": cluster}
    builder.bucket = "bucket"
    builder.scope = "scope"
    builder.collection = "collection"
    builder.subset = "METAR"
    builder._region_bounds_cache = {}
    builder._station_geo_metadata_cache = {}
    builder._blacklisted_station_ids = None

    assert builder.get_stations_for_region_by_sort("region", 5) == ["KAAA"]
    assert builder.get_stations_for_region_by_sort("region", 15) == []
    assert len(cluster.statements) == 2


def test_empty_raob_station_list_is_cached(monkeypatch):
    monkeypatch.delenv("VXINGEST_FILTER_BLACKLISTED_STATIONS", raising=False)

    class EmptyResultCluster:
        query_count = 0

        def query(self, _statement, read_only=True):
            self.query_count += 1
            return iter(())

    cluster = EmptyResultCluster()
    builder = PartialSumsSurfaceModelObsBuilderV01.__new__(
        PartialSumsSurfaceModelObsBuilderV01
    )
    builder.load_spec = {"cluster": cluster}
    builder.bucket = "bucket"
    builder.scope = "scope"
    builder.collection = "collection"
    builder.subset = "RAOB"
    builder._station_documents_cache = {}
    builder._blacklisted_station_ids = None

    assert builder._get_station_documents() == []
    assert builder._get_station_documents() == []
    assert cluster.query_count == 1
