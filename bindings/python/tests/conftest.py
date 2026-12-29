# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import os
from uuid import uuid4

import pytest
from dotenv import load_dotenv

import opendal

load_dotenv()
pytest_plugins = ("pytest_asyncio",)
UNSET = "__OPENDAL_TEST_UNSET__"


def setup_value(name):
    value = os.environ.get(name)
    return None if value == UNSET else value


def pytest_addoption(parser):
    parser.addoption(
        "--ignored", action="store_true", help="Run only OPENDAL_TEST_SKIP cases"
    )


@pytest.hookimpl(wrapper=True)
def pytest_collection_modifyitems(config, items):
    # Validate before pytest applies -k and -m. A name covers all its parameters.
    value = setup_value("OPENDAL_TEST_SKIP")
    names = set()
    if value is not None:
        for entry in value.split(","):
            name = entry.strip().removeprefix("behavior::")
            if not name.isidentifier() or name in names:
                msg = f"Invalid or duplicate OPENDAL_TEST_SKIP entry: {entry!r}"
                raise pytest.UsageError(msg)
            names.add(name)

    cases = {
        item: item.originalname for item in items if "service_name" in item.fixturenames
    }
    unknown = names.difference(cases.values())
    if unknown:
        msg = f"Unknown OPENDAL_TEST_SKIP cases: {sorted(unknown)}"
        raise pytest.UsageError(msg)
    for name in sorted(names):
        # Parameters share a parent collector. Different modules or classes do not.
        parents = {item.parent.nodeid for item, case in cases.items() if case == name}
        if len(parents) > 1:
            msg = f"Ambiguous OPENDAL_TEST_SKIP case {name!r} in {sorted(parents)}"
            raise pytest.UsageError(msg)
    yield

    selected = [item for item in items if cases.get(item) in names]
    if config.getoption("--ignored"):
        config.hook.pytest_deselected(
            items=[item for item in items if cases.get(item) not in names]
        )
        items[:] = selected
    elif selected:
        for item in selected:
            item.add_marker(
                pytest.mark.skip(reason=f"OPENDAL_TEST_SKIP: {cases[item]}")
            )
        reporter = config.pluginmanager.get_plugin("terminalreporter")
        if reporter:
            skipped = sorted({cases[item] for item in selected})
            reporter.write_line(f"Setup skips ({len(skipped)}): {', '.join(skipped)}")


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "need_hint(*hint): mark test to run only on named storage properties",
    )
    config.addinivalue_line(
        "markers",
        "need_capability(*capability): mark test to run only on named capability",
    )


@pytest.fixture(scope="session")
def service_name():
    service_name = setup_value("OPENDAL_TEST")
    if service_name is None:
        pytest.skip("OPENDAL_TEST not set")
    return service_name


@pytest.fixture(scope="session")
def setup_config(service_name):
    # Read arguments from envs.
    prefix = f"opendal_{service_name.replace('-', '_')}_"
    config = {
        key[len(prefix) :].lower(): value
        for key, value in os.environ.items()
        if key.lower().startswith(prefix) and value != UNSET
    }
    disable_random_root = setup_value("OPENDAL_DISABLE_RANDOM_ROOT") == "true"
    if not disable_random_root:
        config["root"] = f"{config.get('root', '/')}/{str(uuid4())}/"
    return config


@pytest.fixture(scope="session")
def async_operator(service_name, setup_config):
    operator = (
        opendal.AsyncOperator(service_name, **setup_config)
        .layer(opendal.layers.RetryLayer())
        .layer(opendal.layers.ConcurrentLimitLayer(1024))
        .layer(opendal.layers.MimeGuessLayer())
    )
    overrides = setup_value("OPENDAL_TEST_CAPABILITY_OVERRIDES")
    if overrides:
        operator = operator.layer(opendal.layers.CapabilityOverrideLayer(overrides))
    return operator


@pytest.fixture(scope="session")
def operator(async_operator):
    return async_operator.to_operator()


@pytest.fixture(autouse=True)
def check_capability(request) -> None:
    hint = request.node.get_closest_marker("need_hint")
    marker = request.node.get_closest_marker("need_capability")
    if not hint and not marker:
        return
    operator = request.getfixturevalue("operator")
    async_operator = request.getfixturevalue("async_operator")
    if hint and not all(
        getattr(op.hints(), name)
        for op in (operator, async_operator)
        for name in hint.args
    ):
        pytest.skip(f"skip because storage does not have {hint.args}")

    if (
        marker
        and marker.args
        and not all(
            [getattr(operator.capability(), x) for x in marker.args]
            + [getattr(async_operator.capability(), x) for x in marker.args]
        )
    ):
        pytest.skip(f"skip because {marker.args} not supported")
