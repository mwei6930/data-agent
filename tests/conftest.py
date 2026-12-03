import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest

from data_agent.config import Settings
from data_agent.ingestion import create_demo_source, prepare
from data_agent.pipeline import run_pipeline


@pytest.fixture
def sample(tmp_path):
    settings = Settings(tmp_path / "data")
    source = create_demo_source(tmp_path / "source")
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    result = run_pipeline(settings, "demo")
    return settings, source, result


@pytest.fixture(scope="module")
def read_sample(tmp_path_factory):
    root = tmp_path_factory.mktemp("read_sample")
    settings = Settings(root / "data")
    source = create_demo_source(root / "source")
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    result = run_pipeline(settings, "demo")
    return settings, source, result
