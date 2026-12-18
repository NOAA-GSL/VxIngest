import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "scripts"
    / "VXingest_utilities"
    / "run_ingest.sh"
)


@pytest.fixture
def script_environment(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> "$DOCKER_CALLS"\n'
        'case "$*" in *test-ingest*) [ "${FAIL_INGEST:-0}" = 0 ] || exit 1 ;; esac\n'
    )
    docker.chmod(0o755)
    stat = bin_dir / "stat"
    stat.write_text('#!/bin/sh\necho called >> "$STAT_CALLS"\necho 123:456\n')
    stat.chmod(0o755)
    credentials = tmp_path / "credentials"
    credentials.touch()

    env = os.environ.copy()
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        CREDENTIALS_FILE=str(credentials),
        WORKING_ROOT_DIR=str(tmp_path / "working"),
        PUBLIC_DIR=str(tmp_path),
        VXINGEST_IMAGE="test-ingest",
        VX_METADATA_UPDATER_IMAGE="test-updater",
        DOCKER_CALLS=str(tmp_path / "docker-calls"),
        STAT_CALLS=str(tmp_path / "stat-calls"),
    )
    env.pop("VX_METADATA_UPDATER_ENABLED", None)
    env.pop("VX_METADATA_UPDATER_DOCKER_USER", None)
    return env


@pytest.mark.parametrize(
    ("enabled", "runs_updater"), [(None, True), ("1", True), ("0", False)]
)
def test_metadata_updater_optional(script_environment, enabled, runs_updater):
    if enabled is not None:
        script_environment["VX_METADATA_UPDATER_ENABLED"] = enabled

    result = subprocess.run(
        ["bash", str(SCRIPT), "JS:METAR:OBS:TEST"],
        env=script_environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "SUCCESS - Run completed" in result.stdout
    docker_calls = Path(script_environment["DOCKER_CALLS"]).read_text()
    assert "test-ingest" in docker_calls
    assert ("test-updater" in docker_calls) is runs_updater
    assert Path(script_environment["STAT_CALLS"]).exists() is runs_updater
    if not runs_updater:
        assert (
            "Skipping metadata updater: VX_METADATA_UPDATER_ENABLED=0." in result.stdout
        )


@pytest.mark.parametrize(
    ("blacklist", "file_age"),
    [(None, None), ("", ""), ("0", "0"), ("True", "1.5")],
)
def test_ingest_container_receives_optional_settings(
    script_environment, blacklist, file_age
):
    settings = {
        "VXINGEST_FILTER_BLACKLISTED_STATIONS": blacklist,
        "VXINGEST_MIN_FILE_AGE_HOURS": file_age,
    }
    script_environment["VX_METADATA_UPDATER_ENABLED"] = "0"
    for name, value in settings.items():
        if value is None:
            script_environment.pop(name, None)
        else:
            script_environment[name] = value

    result = subprocess.run(
        ["bash", str(SCRIPT), "JS:METAR:SUMS:TEST"],
        env=script_environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "SUCCESS - Run completed" in result.stdout
    ingest_call = next(
        line
        for line in Path(script_environment["DOCKER_CALLS"]).read_text().splitlines()
        if "test-ingest" in line
    )
    ingest_args = ingest_call.split()
    for name, value in settings.items():
        if value is None:
            assert not any(arg.startswith(f"{name}=") for arg in ingest_args)
        else:
            index = ingest_args.index(f"{name}={value}")
            assert ingest_args[index - 1] == "--env"


def test_metadata_updater_skipped_when_ingest_fails(script_environment):
    script_environment["FAIL_INGEST"] = "1"

    result = subprocess.run(
        ["bash", str(SCRIPT), "JS:METAR:OBS:TEST"],
        env=script_environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert "FAILED - Run completed" in result.stdout
    assert "Skipping metadata updater: success_count=0" in result.stdout
    assert "test-updater" not in Path(script_environment["DOCKER_CALLS"]).read_text()


@pytest.mark.parametrize("enabled", ["", "false", "2"])
def test_invalid_metadata_updater_setting_fails_before_ingest(
    script_environment, enabled
):
    script_environment["VX_METADATA_UPDATER_ENABLED"] = enabled

    result = subprocess.run(
        ["bash", str(SCRIPT), "JS:METAR:OBS:TEST"],
        env=script_environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.returncode != 0
    assert "VX_METADATA_UPDATER_ENABLED must be 0 or 1" in result.stderr
    assert not Path(script_environment["DOCKER_CALLS"]).exists()
