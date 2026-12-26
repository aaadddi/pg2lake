"""scripts/test_database.py: what it does to Docker, and with PG2LAKE_TEST_DOCKER=1 one real start, load and delete."""

import os
import sys
from pathlib import Path

import pytest

SCRIPTS = str(Path(__file__).parents[1] / "scripts")
sys.path.insert(0, SCRIPTS)
import test_database as script  # noqa: E402

sys.path.remove(SCRIPTS)


class FakeDocker:
    """Answers docker commands like a computer with (or without) one container, and notes them."""

    def __init__(self, state="", label="1", run_error=""):
        self.state, self.label, self.run_error, self.calls = state, label, run_error, []

    def __call__(self, *args):
        """One docker command."""
        self.calls.append(args[0])
        if args[0] == "ps":
            return "found" if self.state else ""
        if args[0] == "inspect":
            return f"{self.state} {self.label}"
        if args[0] == "port":
            return "127.0.0.1:5433"
        if args[0] == "run":
            self.state = "created"
            if self.run_error:
                raise script.DockerError(self.run_error)
            assert args[args.index("-p") + 1].startswith("127.0.0.1:")      # never open to the network
        if args[0] == "rm":
            self.state = ""
        return ""


@pytest.fixture
def world(monkeypatch):
    """Use a fake Docker, a database holding `tables`, and a loader that returns `code`."""
    def build(docker, tables=(), code=0):
        loads = []
        monkeypatch.setattr(script, "docker", docker)
        monkeypatch.setattr(script, "wait_until_ready", lambda kind, port: list(tables))
        monkeypatch.setattr(script.load_tpch, "main", lambda options: loads.append(options) or code)
        monkeypatch.setenv(script.load_tpch.PASSWORD_VARIABLE, "")
        return loads
    return build


def test_a_new_database_is_filled(world, capsys):
    """The printed settings point at it."""
    docker = FakeDocker()
    loads = world(docker)
    assert script.main(["up"]) == 0
    assert len(loads) == 1 and "run" in docker.calls and "rm" not in docker.calls
    assert "postgresql://postgres:pg2lake@127.0.0.1:5433/postgres" in capsys.readouterr().out


def test_an_existing_one_keeps_its_data(world):
    """A stopped container is started, and not filled again."""
    docker = FakeDocker("exited")
    loads = world(docker, tables=["orders"])
    assert script.main(["up"]) == 0
    assert "start" in docker.calls and "run" not in docker.calls and not loads


def test_a_failed_load_leaves_nothing_behind(world):
    """But only if this run made the container."""
    docker = FakeDocker()
    world(docker, code=2)
    assert script.main(["up"]) == 2 and docker.state == ""
    docker = FakeDocker("running")
    world(docker, code=2)
    assert script.main(["up"]) == 2 and docker.state == "running"


@pytest.mark.parametrize("action", ["up", "down"])
def test_someone_elses_container_is_left_alone(world, capsys, action):
    """Same name, but without the script's label."""
    docker = FakeDocker("running", label="")
    world(docker)
    assert script.main([action]) == 2 and docker.state == "running" and "rm" not in docker.calls
    assert "didn't create" in capsys.readouterr().err


def test_a_busy_port(world, capsys):
    """Says what to do, and removes the container that couldn't start."""
    docker = FakeDocker(run_error="Bind for 127.0.0.1:5433 failed: port is already allocated")
    world(docker)
    assert script.main(["up"]) == 2 and docker.state == ""
    assert "--port" in capsys.readouterr().err


@pytest.mark.skipif(not os.environ.get("PG2LAKE_TEST_DOCKER"), reason="set PG2LAKE_TEST_DOCKER=1 to use the real Docker")
@pytest.mark.parametrize("kind, port", [("postgres", "15433"), ("mysql", "13307")])
def test_for_real(monkeypatch, capsys, kind, port):
    """Under another name, so a test database that is in use isn't touched."""
    monkeypatch.setattr(script, "container", lambda k: f"pg2lake-test-{k}-{os.getpid()}")
    monkeypatch.setenv(script.load_tpch.PASSWORD_VARIABLE, "")
    try:
        assert script.main(["up", kind, "--port", port, "--scale", "0.01"]) == 0, capsys.readouterr().err
        assert script.main(["up", kind]) == 0
        assert "already has its test data" in capsys.readouterr().out
    finally:
        assert script.main(["down", kind]) == 0
    assert script.state(kind) == ""
