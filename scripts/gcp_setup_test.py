"""Check setup permissions without invoking cloud commands."""

import os
import subprocess
from pathlib import Path

import pytest

SETUP_SCRIPT = Path(__file__).with_name("gcp_setup.sh")

# Exercise the actual parser, main sequence, and bucket grant. All other setup
# operations are stubs, and gcloud only records the intended bucket IAM command.
HARNESS = r"""
record() { printf '%s\n' "$1" >> "$TEST_DIRECTORY/events"; }
gcloud() {
    if [ "$1 $2 $3" != "storage buckets add-iam-policy-binding" ]; then
        printf '%s\n' "Unexpected cloud command" >&2
        return 90
    fi
    record grant_bucket_access
    printf '%s\0' "$@" > "$TEST_DIRECTORY/grant_args"
    return "${FAKE_GRANT_STATUS:-0}"
}

setup_script="$1"
shift
source "$setup_script" "$@"

for step in \
    check_prerequisites setup_gcp_project create_service_account \
    ensure_frontend_deployer_roles ensure_firestore_database \
    ensure_firestore_api_key_secret ensure_inference_api_key_secret_access \
    ensure_feed_context_secret ensure_probe_secret ensure_load_test_secret \
    setup_secrets setup_bsky_secret setup_did_secret setup_posthog_secret \
    setup_posthog_secret_key_secret \
    check_vpc_connector setup_feed_probe_cloud_scheduler \
    setup_follows_refresh_cloud_scheduler; do
    eval "$step() { record '$step'; }"
done
main
"""


def run_setup(
    tmp_path: Path, arguments: list[str] | None = None, *, grant_status: int = 0
) -> subprocess.CompletedProcess[str]:
    environment = os.environ.copy()
    environment.update(
        TEST_DIRECTORY=str(tmp_path),
        FAKE_GRANT_STATUS=str(grant_status),
        # Prevent accidentally finding locally installed cloud tools as well.
        PATH="/usr/bin:/bin",
    )
    return subprocess.run(
        [
            "/bin/bash",
            "-c",
            HARNESS,
            "setup-test",
            str(SETUP_SCRIPT),
            "--no-fetch-es-key",
            *(arguments or []),
        ],
        cwd=tmp_path,
        env=environment,
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )


def test_grants_frontend_deployer_firestore_configuration_role():
    script = SETUP_SCRIPT.read_text()

    assert '"roles/datastore.indexAdmin"' in script


@pytest.mark.parametrize(
    ("arguments", "environment_name", "project"),
    [
        ([], "stage", "greenearth-471522"),
        (["--environment", "prod"], "prod", "greenearth-471522"),
        (["--project-id", "another-project"], "stage", "another-project"),
    ],
)
def test_grants_runtime_read_access_only_to_environment_bucket(
    tmp_path: Path, arguments: list[str], environment_name: str, project: str
) -> None:
    result = run_setup(tmp_path, arguments)

    assert result.returncode == 0, result.stdout + result.stderr
    grant_args = (tmp_path / "grant_args").read_text().removesuffix("\0").split("\0")
    assert grant_args == [
        "storage",
        "buckets",
        "add-iam-policy-binding",
        f"gs://{project}-engagement-prediction-model-{environment_name}",
        f"--member=serviceAccount:api-runner-{environment_name}@{project}.iam.gserviceaccount.com",
        "--role=roles/storage.objectViewer",
        f"--project={project}",
        "--condition=None",
    ]
    events = (tmp_path / "events").read_text().splitlines()
    account_index = events.index("create_service_account")
    assert events[account_index : account_index + 3] == [
        "create_service_account",
        "grant_bucket_access",
        "ensure_frontend_deployer_roles",
    ]
    assert events.count("grant_bucket_access") == 1
    assert events[-1] == "setup_follows_refresh_cloud_scheduler"
    assert "GCP setup complete!" in result.stdout


def test_failed_bucket_grant_stops_setup_without_reporting_success(tmp_path: Path) -> None:
    result = run_setup(tmp_path, grant_status=1)

    assert result.returncode != 0
    assert "Could not grant average user embedding read access" in result.stdout + result.stderr
    assert "greenearth-471522-engagement-prediction-model-stage" in result.stdout + result.stderr
    assert "GCP setup complete!" not in result.stdout
    assert (tmp_path / "events").read_text().splitlines() == [
        "check_prerequisites",
        "setup_gcp_project",
        "create_service_account",
        "grant_bucket_access",
    ]


# Runs the real setup_secrets against a fake Secret Manager: a directory with
# one file per secret, holding its latest value.
SECRETS_HARNESS = r"""
gcloud() {
    case "$1 $2 $3" in
        "secrets describe "*) [ -f "$TEST_DIRECTORY/$3" ] ;;
        "secrets versions access") cat "$TEST_DIRECTORY/${5#--secret=}" ;;
        "secrets versions add") cat > "$TEST_DIRECTORY/$4" ;;
        "secrets create "*) cat > "$TEST_DIRECTORY/$3" ;;
        "secrets add-iam-policy-binding "*) printf '%s\n' "$3 $4" >> "$TEST_DIRECTORY/grants" ;;
        *) printf 'Unexpected cloud command: %s\n' "$*" >&2; return 90 ;;
    esac
}
setup_script="$1"
shift
source "$setup_script" "$@"
setup_secrets
"""


@pytest.mark.parametrize(
    ("arguments", "existing_prod_key", "expected"),
    [
        pytest.param([], "prod-key", "prod-key", id="existing key is kept"),
        pytest.param([], None, "stage-key", id="missing key is copied from stage"),
        pytest.param(["--api-key", "new-key"], "prod-key", "new-key", id="given key replaces it"),
    ],
)
def test_prod_api_key_is_only_copied_from_stage_when_missing(
    tmp_path: Path, arguments: list[str], existing_prod_key: str | None, expected: str
) -> None:
    (tmp_path / "api-key").write_text("stage-key")
    if existing_prod_key is not None:
        (tmp_path / "api-key-prod").write_text(existing_prod_key)

    result = subprocess.run(
        [
            "/bin/bash",
            "-c",
            SECRETS_HARNESS,
            "setup-test",
            str(SETUP_SCRIPT),
            "--environment",
            "prod",
            *arguments,
        ],
        cwd=tmp_path,
        env={"TEST_DIRECTORY": str(tmp_path), "PATH": "/usr/bin:/bin"},
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert (tmp_path / "api-key-prod").read_text() == expected
    assert (tmp_path / "api-key").read_text() == "stage-key"
    # Whichever way the key got there, the api can read it.
    runner = "serviceAccount:api-runner-prod@greenearth-471522.iam.gserviceaccount.com"
    assert f"api-key-prod --member={runner}" in (tmp_path / "grants").read_text().splitlines()
