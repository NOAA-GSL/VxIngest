"""Test that observation ID construction uses ingest document model as authoritative source."""

import pytest

from vxingest.ctc_to_cb.ctc_builder import CTCBuilder


class MockLoadSpec:
    """Mock load_spec for testing."""

    def __init__(self):
        self.data = {}

    def __getitem__(self, key):
        return self.data.get(key)

    def __setitem__(self, key, value):
        self.data[key] = value


def test_construct_obs_id_metar_model_mismatch():
    """When model in ingest doc differs from model in model document ID, use ingest model."""
    builder = CTCBuilder(MockLoadSpec(), None)
    builder.model = "HRRR_NEW"

    fve = {"id": "DD:V01:METAR:HRRR_OLD:1721804400:6", "fcstLen": 6}
    obs_id = builder._construct_obs_id(fve, "obs")

    # Should replace position 3 (the model slot) with 'obs', regardless of model mismatch
    assert obs_id == "DD:V01:METAR:obs:1721804400"


def test_construct_obs_id_metar_model_match():
    """When model in ingest doc matches model in ID, construct correct obs ID."""
    builder = CTCBuilder(MockLoadSpec(), None)
    builder.model = "HRRR"

    fve = {"id": "DD:V01:METAR:HRRR:1721804400:6", "fcstLen": 6}
    obs_id = builder._construct_obs_id(fve, "obs")

    assert obs_id == "DD:V01:METAR:obs:1721804400"


def test_construct_obs_id_raob_with_level():
    """RAOB IDs with pressure levels should preserve the level."""
    builder = CTCBuilder(MockLoadSpec(), None)
    builder.model = "GFS_1p0"

    # RAOB structure: DD:V01:RAOB:MODEL:LEVEL:FCSTVALIDEPOCH:FCSTLEN
    fve = {"id": "DD:V01:RAOB:GFS_1p0:1000:1712685600:12", "fcstLen": 12}
    obs_id = builder._construct_obs_id(fve, "OBS:prepbufr")

    # Should replace position 3 (model) and preserve level at position 4
    assert obs_id == "DD:V01:RAOB:OBS:prepbufr:1000:1712685600"
