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
    ensure_feed_context_secret ensure_oauth_session_key_secret ensure_probe_secret ensure_load_test_secret \
    setup_secrets setup_bsky_secret setup_perspective_secret setup_posthog_secret \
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
    assert "ensure_frontend_deployer_roles" in script


def _function_body(script: str, name: str) -> str:
    start = script.index(f"{name}() {{")
    return script[start : script.index("\n}\n", start)]


def test_oauth_session_key_secret_names_match_the_firebase_function_secrets():
    body = _function_body(Path(__file__).with_name("gcp_setup.sh").read_text(), "get_oauth_session_key_secret")
    assert 'echo "OAUTH_SESSION_ENCRYPTION_KEY"' in body
    assert 'echo "OAUTH_SESSION_ENCRYPTION_KEY_STAGE"' in body


def test_oauth_session_key_is_generated_once_and_never_rotated():
    script = Path(__file__).with_name("gcp_setup.sh").read_text()
    body = _function_body(script, "ensure_oauth_session_key_secret")
    assert "openssl rand -hex 32" in body
    assert "gcloud secrets describe" in body
    assert "gcloud secrets create" in body
    assert "versions add" not in body
    assert "preserving value" in body
    assert "add-iam-policy-binding" not in body


def test_main_ensures_the_oauth_session_key_after_the_feed_context_secret():
    script = Path(__file__).with_name("gcp_setup.sh").read_text()
    main_body = script[script.index("\nmain() {") :]
    assert main_body.index("ensure_feed_context_secret") < main_body.index(
        "ensure_oauth_session_key_secret"
    )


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


@pytest.mark.parametrize("exists", [True, False])
def test_session_secret_setup_preserves_existing_key(exists):
    harness = r"""
    source "$1" --environment stage
    gcloud() {
        echo "$*" >&3
        if [ "$2" = describe ]; then return "$STATUS"; fi
        [ "$2" = create ] && [ "$(wc -c)" -eq 64 ]
    }
    ensure_oauth_session_key_secret 3>&2
    """
    result = subprocess.run(["bash", "-c", harness, "test", str(SETUP_SCRIPT)],
                            env={**os.environ, "STATUS": str(int(not exists))},
                            capture_output=True, text=True, check=True)
    assert "describe OAUTH_SESSION_ENCRYPTION_KEY_STAGE" in result.stderr
    assert ("create OAUTH_SESSION_ENCRYPTION_KEY_STAGE" in result.stderr) == (not exists)


def test_session_secret_creation_failure_propagates():
    harness = r"""
    source "$1" --environment prod
    gcloud() {
        if [ "$2" = describe ]; then return 1; fi
        if [ "$2" = create ]; then cat >/dev/null; return 17; fi
        return 99
    }
    ensure_oauth_session_key_secret
    """
    result = subprocess.run(
        ["bash", "-c", harness, "test", str(SETUP_SCRIPT)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 17
    assert "OAuth session encryption key created" not in result.stdout
