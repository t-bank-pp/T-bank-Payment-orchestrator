"""One disposable infrastructure lifecycle for local pytest and GitHub Actions."""

import asyncio
import json
import shlex
import subprocess
import sys
from contextlib import ExitStack, closing
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parent


@dataclass(frozen=True)
class IntegrationServices:
    payment_url: str
    executor_url: str
    kafka_bootstrap: str
    session_id: str


def start_kafka(container):
    """Use the production Apache image; its advertised port is allocated by Docker."""
    from testcontainers.core.wait_strategies import ExecWaitStrategy

    container.with_exposed_ports(9094).with_envs(
        KAFKA_NODE_ID="1",
        KAFKA_PROCESS_ROLES="broker,controller",
        KAFKA_LISTENERS="INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093",
        KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
        KAFKA_INTER_BROKER_LISTENER_NAME="INTERNAL",
        KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
        KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093",
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
        KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
        KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
        KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
        KAFKA_AUTO_CREATE_TOPICS_ENABLE="false",
    ).with_command(
        [
            "bash",
            "-ec",
            "while [ ! -f /tmp/tbpo-start.sh ]; do sleep 0.1; done; exec bash /tmp/tbpo-start.sh",
        ]
    ).start()
    address = f"{container.get_container_host_ip()}:{container.get_exposed_port(9094)}"
    script = (
        "export KAFKA_ADVERTISED_LISTENERS="
        + shlex.quote(f"INTERNAL://localhost:9092,EXTERNAL://{address}")
        + "\nexec /etc/kafka/docker/run\n"
    )
    # Publish the completed script atomically after the mapped port is known.
    result = container.exec(
        [
            "bash",
            "-ec",
            "printf %s "
            + shlex.quote(script)
            + " > /tmp/tbpo-start.tmp && mv /tmp/tbpo-start.tmp /tmp/tbpo-start.sh",
        ]
    )
    if result.exit_code:
        raise RuntimeError(result.output.decode())
    ExecWaitStrategy(
        ["/opt/kafka/bin/kafka-broker-api-versions.sh", "--bootstrap-server", "localhost:9092"]
    ).with_startup_timeout(120).wait_until_ready(container)
    return address


async def create_topics(bootstrap):
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from contracts import ATTEMPT_COMMANDS, ATTEMPT_EVENTS

    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=15000)
    try:
        async with asyncio.timeout(45):
            await admin.start()
            await admin.create_topics(
                [
                    NewTopic(topic, num_partitions=3, replication_factor=1)
                    for topic in (ATTEMPT_COMMANDS, ATTEMPT_EVENTS)
                ]
            )
            metadata = await admin.describe_topics([ATTEMPT_COMMANDS, ATTEMPT_EVENTS])
            assert all(len(topic["partitions"]) == 3 for topic in metadata), metadata
    finally:
        await admin.close()


@pytest.fixture(scope="session")
def integration_services():
    # Lazy imports keep unit runs independent of Docker and container startup.
    import docker
    from sqlalchemy.engine import make_url
    from testcontainers.community.postgres import PostgresContainer
    from testcontainers.core.container import DockerContainer

    try:
        with closing(docker.from_env(timeout=5)) as client:
            client.ping()
    except docker.errors.DockerException as exc:
        pytest.fail(
            f"Docker is unavailable: {exc}. Start Docker Desktop/Engine and retry. "
            "For unit tests use pytest -m 'not integration and not kafka'.",
            pytrace=False,
        )
    identity = uuid4().hex
    report = ROOT / "reports/infrastructure" / identity
    report.mkdir(parents=True, exist_ok=True)
    containers = {}
    with ExitStack() as stack, pytest.MonkeyPatch.context() as environment:
        try:
            urls = {}
            for name in ("payment", "executor"):
                container = PostgresContainer(
                    "postgres:16-alpine",
                    username=name,
                    password=name,
                    dbname=name + "_db",
                    driver="asyncpg",
                )
                containers[name] = container
                # Register before start: partial startup failures must also be cleaned up.
                stack.callback(container.stop)
                container.start()
                urls[name] = container.get_connection_url()
            kafka = DockerContainer("apache/kafka:4.1.2")
            containers["kafka"] = kafka
            stack.callback(kafka.stop)
            bootstrap = start_kafka(kafka)
            asyncio.run(create_topics(bootstrap))
            for name in ("payment", "executor"):
                variable = name.upper() + "_DATABASE_URL"
                environment.setenv(variable, urls[name])
                environment.setenv(
                    "TEST_DATABASE_URL" if name == "payment" else "TEST_EXECUTOR_DATABASE_URL",
                    make_url(urls[name])
                    .set(database="postgres")
                    .render_as_string(hide_password=False),
                )
                config = [] if name == "payment" else ["-c", "executor-alembic.ini"]
                for args in (["upgrade", "head"], ["check"]):
                    result = subprocess.run(
                        [sys.executable, "-m", "alembic", *config, *args],
                        cwd=ROOT,
                        capture_output=True,
                        text=True,
                        timeout=30,
                    )
                    (report / f"{name}-{'-'.join(args)}.log").write_text(
                        result.stdout + result.stderr
                    )
                    if result.returncode:
                        raise RuntimeError(result.stdout + result.stderr)
            environment.setenv("TEST_KAFKA_BOOTSTRAP_SERVERS", bootstrap)
            services = IntegrationServices(
                payment_url=make_url(urls["payment"])
                .set(database="postgres")
                .render_as_string(hide_password=False),
                executor_url=make_url(urls["executor"])
                .set(database="postgres")
                .render_as_string(hide_password=False),
                kafka_bootstrap=bootstrap,
                session_id=identity,
            )
            (report / "services.json").write_text(
                json.dumps(
                    {
                        "session_id": identity,
                        "kafka": bootstrap,
                        "containers": {
                            name: {"id": c.get_wrapped_container().id, "image": c.image}
                            for name, c in containers.items()
                        },
                        "payment_port": make_url(urls["payment"]).port,
                        "executor_port": make_url(urls["executor"]).port,
                    },
                    indent=2,
                )
            )
            yield services
        finally:
            for name, container in containers.items():
                try:
                    stdout, stderr = container.get_logs()
                    (report / f"{name}.log").write_bytes(stdout + stderr)
                except Exception as exc:
                    (report / f"{name}-log-error.txt").write_text(str(exc))


@pytest.fixture(autouse=True)
def _start_integration_services(request):
    if request.node.get_closest_marker("integration") or request.node.get_closest_marker("kafka"):
        request.getfixturevalue("integration_services")
