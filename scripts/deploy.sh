#!/bin/bash

# Green Earth API - Cloud Run Source Deployment Script
# This script deploys the FastAPI service to Google Cloud Run using source deployment
# with environment-specific service names (greenearth-api-stage, greenearth-api-prod)
# Source deployment uses Google Cloud buildpacks to automatically build from Python source
#
# Prerequisites: Run scripts/gcp_setup.sh first to configure the GCP environment

set -e

# Configuration (overridden by CLI args)
PROJECT_ID="greenearth-471522"
REGION="us-east1"
ENVIRONMENT="stage"

# Elasticsearch configuration
GE_ELASTICSEARCH_URL="INTERNAL_LB_PLACEHOLDER"

# Index two-tower kNN searches. posts_recent_quality holds only posts at or
# above MIN_LIKE_COUNT, so that filter is non-selective there and Lucene keeps
# using the HNSW graph instead of exact-scanning every matching vector
# (greenearth-social/ingex#442). Set explicitly rather than relying on the app
# default so the deployed value is visible on the revision. Override with
# GE_TWO_TOWER_KNN_INDEX=posts_recent to fall back to the full corpus — needed
# in any environment where the quality corpus has not been backfilled yet
# (ingex ingest/cmd/backfill_quality_index).
GE_TWO_TOWER_KNN_INDEX="${GE_TWO_TOWER_KNN_INDEX:-posts_recent_quality}"

# Resolve the promoted artifact before deployment, then pin its immutable URI
# on the revision. An explicit URI overrides the environment's default pointer.
GE_AVERAGE_USER_EMBEDDING_URI="${GE_AVERAGE_USER_EMBEDDING_URI:-}"
# Track CLI selection separately: disabling may override an inherited environment
# value, but providing both selection and disable flags is an input error.
AVERAGE_USER_EMBEDDING_URI_EXPLICIT=false
WITHOUT_AVERAGE_USER_EMBEDDING=false

# Inference configuration
GE_INFERENCE_BASE_URL=""

# OAuth revoke function URL (the private `oauthRevoke` Cloud Function owned by the
# frontend repo; see greenearth-social/api#519). Defaults to the function's
# deterministic Cloud Functions v2 HTTP trigger URL so this script never needs to
# know a per-deploy run.app hash. Whether Cloud Run's ID-token audience check
# accepts that cloudfunctions.net hostname for a v2 function is UNVERIFIED as of
# this writing -- if a revoke call comes back 401/403 from Google's front end,
# override with --oauth-revoke-url (or the GE_OAUTH_REVOKE_URL env var) using the
# run.app URL from:
#   gcloud run services describe oauthrevoke<stage-suffix> --region us-central1 \
#     --project greenearth-471522 --format='value(status.url)'
GE_OAUTH_REVOKE_URL="${GE_OAUTH_REVOKE_URL:-}"

# Short git sha of the deployed code, resolved by require_clean_worktree().
# Stamped onto the Cloud Run revision (env var + label) and onto debug feed
# records so we can identify exactly what code is live (see issue #228).
GIT_SHA=""

# UX posts (feed pins, the survey post, the logged-out explainer) are resolved into
# src/app/ux_posts_resolved.json before the source upload. That manifest is generated
# and gitignored, so it never conflicts between branches, but it ships inside the
# image -- which is what makes a rollback resolve the URIs it was built with.
SKIP_UX_POST_SYNC=false

# Bluesky publishing identities. Use stable account DIDs for authentication so
# account handle changes cannot break deployments. Caterpie's environment-specific
# app-password secrets belong to the same account.
PROD_BSKY_PUBLISHER_ID="did:plc:wrmpulygwvuhjn2c3jbalgqj"
PROD_BSKY_SECRET="bsky-app-password-prod"
CATERPIE_BSKY_PUBLISHER_ID="did:plc:s4tl2ajfsnstzuxtegl7r33g"
CATERPIE_STAGE_BSKY_SECRET="bsky-app-password-caterpie"
CATERPIE_PROD_BSKY_SECRET="bsky-app-password-caterpie-prod"
# UX posts publish to the notifications account rather than the brand account, so
# republished revisions never reach the brand account's followers (issue #404). Both
# environments share it: the AppView hydrates any public URI regardless of which
# generator served the skeleton.
NOTIFY_BSKY_PUBLISHER_ID="did:plc:66mudnfk2p4olwpaskmrw2vq"
NOTIFY_BSKY_SECRET="bsky-app-password-notify-prod"

# PostHog configuration. Each environment is a separate PostHog project (separate
# API key, provisioned via scripts/gcp_setup.sh), but all projects live on the same
# PostHog Cloud host, so the host is a constant here rather than a per-env secret.
GE_POSTHOG_HOST="https://us.i.posthog.com"

# Service configuration
#
# Instance limits are set on the service, not the revision, and every deploy
# writes them, so these values are authoritative: a temporary
# `gcloud run services update --min=N` lasts only until the next deploy.
# --min-instances / --max-instances override them for one deploy.
#
# Prod floor (issue #602): with CPU always allocated, every floor instance is
# billed around the clock (~$50/month at 1 vCPU). The prod peak is ~1.25 req/s,
# using ~0.5 vCPU including post-response work, so two instances run at
# ~25-30% CPU each, and either can carry the peak alone while the other is
# replaced. Background work now counts toward the CPU the autoscaler watches,
# so a busier hour adds instances for it too. Don't drop to 1: a replacement
# takes ~20 s to start, past the AppView's 10 s feed timeout.
#
# Ceilings: a CPU-vs-concurrency regression over two load tests (issue #389)
# puts this 1-vCPU instance's saturation point at ~25 concurrent requests, and
# ~0.34 CPU-s/request means 8 instances cover ~10x today's prod peak. Stage
# keeps 20 for load tests.
API_INSTANCES_MIN_PROD="2"
API_INSTANCES_MAX_PROD="8"
API_INSTANCES_MIN_STAGE="1"
API_INSTANCES_MAX_STAGE="20"
# One-deploy overrides from --min-instances / --max-instances.
API_INSTANCES_MIN=""
API_INSTANCES_MAX=""
# 512Mi ran at ~65% median and was OOM-killed three times on 2026-11-28/29, and
# the smaller prod floor sends each instance twice the traffic (issue #602).
API_MEMORY="1Gi"
API_REQUEST_TIMEOUT="60"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_build() {
    echo -e "${BLUE}[BUILD]${NC} $1"
}

# Announce deploys and rollbacks in Discord #oncall so two people don't change
# the same service at once (greenearth-social/internal-tools#98). Posts with the oncall bot's own token
# and channel secrets, which live in the main project whatever --project-id
# says. Strictly best-effort: a failure here warns and never stops the deploy.
# GE_DEPLOY_NOTIFY=false turns it off.
DEPLOY_NOTIFY_SECRETS_PROJECT="greenearth-471522"
DEPLOY_NOTIFY_TOKEN=""
DEPLOY_NOTIFY_CHANNEL=""
DEPLOY_NOTIFY_SUBJECT=""
DEPLOY_NOTIFY_WHO=""
DEPLOY_NOTIFY_STARTED_AT=0

_deploy_notify_post() {
    local content="$1"
    content=${content//\\/\\\\}
    content=${content//\"/\\\"}
    if ! curl -fsS -o /dev/null --max-time 10 -X POST \
        -H "Authorization: $DEPLOY_NOTIFY_TOKEN" \
        -H "Content-Type: application/json" \
        -d "{\"content\":\"$content\",\"allowed_mentions\":{\"parse\":[]}}" \
        "https://discord.com/api/v10/channels/$DEPLOY_NOTIFY_CHANNEL/messages"; then
        log_warn "Could not post the deploy notification to Discord #oncall."
    fi
}

# Usage: deploy_notify_start ENVIRONMENT TARGET [KIND] [DETAIL]
# TARGET says what is changing, e.g. "api" or "ingex ingest (jetstream only)".
# KIND is "deploy" (the default) or "rollback". DETAIL defaults to the checkout's
# git sha and branch. Call once the script is about to change something; it also
# arms an EXIT trap that reports how it ended.
deploy_notify_start() {
    local environment="$1" target="$2" kind="${3:-deploy}" detail="${4:-}"
    if [ "${GE_DEPLOY_NOTIFY:-true}" = false ] || [ "$environment" = local ]; then
        return 0
    fi

    if ! DEPLOY_NOTIFY_TOKEN=$(gcloud secrets versions access latest \
            --secret=discord-oncall-bot-token \
            --project="$DEPLOY_NOTIFY_SECRETS_PROJECT" 2>/dev/null) \
        || ! DEPLOY_NOTIFY_CHANNEL=$(gcloud secrets versions access latest \
            --secret=discord-oncall-channel-id \
            --project="$DEPLOY_NOTIFY_SECRETS_PROJECT" 2>/dev/null); then
        DEPLOY_NOTIFY_TOKEN=""
        log_warn "Could not read the Discord #oncall secrets; not announcing this $kind."
        return 0
    fi

    local name account sha branch
    name=$(git config user.name 2>/dev/null) || name="${USER:-someone}"
    account=$(gcloud config get-value account 2>/dev/null) || account=""
    if [ -z "$detail" ]; then
        sha=$(git rev-parse --short=7 HEAD 2>/dev/null) || sha="unknown"
        branch=$(git rev-parse --abbrev-ref HEAD 2>/dev/null) || branch="unknown"
        detail="\`$sha\` on \`$branch\`"
    fi

    DEPLOY_NOTIFY_SUBJECT="**$target** · **$environment** $kind"
    DEPLOY_NOTIFY_WHO="$name"
    DEPLOY_NOTIFY_STARTED_AT=$(date +%s)
    trap deploy_notify_finish EXIT
    # A signal would otherwise reach the EXIT trap with the status of whatever
    # command happened to run last, and an interrupted deploy would read as done.
    trap 'exit 130' INT
    trap 'exit 143' TERM

    local icon="🚀"
    if [ "$kind" = rollback ]; then
        icon="⏪"
    fi
    _deploy_notify_post "$icon $DEPLOY_NOTIFY_SUBJECT started: $detail — by $name${account:+ ($account)}"
}

# EXIT trap armed by deploy_notify_start. A function that sets its own EXIT
# trap must call this first in it, so it still sees the script's exit status.
deploy_notify_finish() {
    local status=$?
    if [ -z "$DEPLOY_NOTIFY_TOKEN" ]; then
        return 0
    fi

    local elapsed=$(( $(date +%s) - DEPLOY_NOTIFY_STARTED_AT ))
    local took="$((elapsed / 60))m$((elapsed % 60))s"
    local outcome
    case "$status" in
        0) outcome="✅ $DEPLOY_NOTIFY_SUBJECT finished after $took" ;;
        130|143) outcome="⚠️ $DEPLOY_NOTIFY_SUBJECT was interrupted after $took" ;;
        *) outcome="❌ $DEPLOY_NOTIFY_SUBJECT failed after $took (exit $status)" ;;
    esac
    _deploy_notify_post "$outcome — by $DEPLOY_NOTIFY_WHO"
    DEPLOY_NOTIFY_TOKEN=""
}

default_inference_domain() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "inference.greenearth.social"
    else
        echo "inference-stage.greenearth.social"
    fi
}

resolve_inference_base_url() {
    local inference_domain
    inference_domain="$(default_inference_domain)"
    GE_INFERENCE_BASE_URL="https://$inference_domain"
    log_info "Using mapped inference URL: $GE_INFERENCE_BASE_URL"
}

default_oauth_revoke_url() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "https://us-central1-greenearth-471522.cloudfunctions.net/oauthRevoke"
    else
        echo "https://us-central1-greenearth-471522.cloudfunctions.net/oauthRevokeStage"
    fi
}

resolve_oauth_revoke_url() {
    if [ -z "$GE_OAUTH_REVOKE_URL" ]; then
        GE_OAUTH_REVOKE_URL="$(default_oauth_revoke_url)"
    elif { [ "$ENVIRONMENT" = "stage" ] || [ "$ENVIRONMENT" = "prod" ]; } \
        && [[ "$GE_OAUTH_REVOKE_URL" != https://* ]]; then
        # A leftover devenv value (e.g. http://firebase:15001/...) must never reach a
        # real deploy: it would be sent with no Google ID token attached and the
        # function would 404/refuse silently instead of revoking anything.
        log_error "GE_OAUTH_REVOKE_URL must be an https:// URL when deploying to $ENVIRONMENT."
        log_error "Got: $GE_OAUTH_REVOKE_URL"
        log_error "Unset it to use the default, or pass the correct https:// URL via --oauth-revoke-url."
        exit 1
    fi
    log_info "Using OAuth revoke function URL: $GE_OAUTH_REVOKE_URL"
}

require_clean_worktree() {
    log_info "Verifying git working tree is clean..."

    if ! git rev-parse --git-dir > /dev/null 2>&1; then
        log_error "Not inside a git repository — cannot verify the deployed code."
        log_error "Run deploy.sh from a checkout of the api repo."
        exit 1
    fi

    # Refuse to deploy with uncommitted changes so the stamped git sha always
    # matches the code that ships. Deploying an unpushed branch is fine — only a
    # dirty tree is rejected (see issue #228).
    if [ -n "$(git status --porcelain)" ]; then
        log_error "Working tree has uncommitted changes. Commit or stash them before deploying"
        log_error "so the deployed git sha reflects the running code."
        git status --short
        exit 1
    fi

    GIT_SHA="$(git rev-parse --short=7 HEAD)"
    export GE_GIT_SHA="$GIT_SHA"  # picked up by publish_feed.py during feed sync
    log_info "Deploying git sha: $GIT_SHA ($(git rev-parse --abbrev-ref HEAD))"
}

validate_config() {
    log_info "Validating configuration..."

    if [ "$PROJECT_ID" = "your-project-id" ]; then
        log_error "Please set --project-id"
        exit 1
    fi

    # Set gcloud project
    gcloud config set project "$PROJECT_ID"

    resolve_inference_base_url
    resolve_oauth_revoke_url

    log_info "Configuration validation complete."
}

resolve_average_user_embedding() {
    if [ "$WITHOUT_AVERAGE_USER_EMBEDDING" = true ]; then
        # Clear even an inherited URI so this revision deliberately runs without
        # a prior instead of retaining an earlier deployment's selection.
        GE_AVERAGE_USER_EMBEDDING_URI=""
        log_warn "Deploying without an average user embedding (--without-average-user-embedding)."
        return
    fi

    log_info "Resolving the average user embedding for $ENVIRONMENT..."
    local resolver_args=(--environment "$ENVIRONMENT" --project-id "$PROJECT_ID")
    # Precedence: explicit CLI URI, inherited environment URI, promoted default.
    if [ -n "$GE_AVERAGE_USER_EMBEDDING_URI" ]; then
        resolver_args+=(--artifact-uri "$GE_AVERAGE_USER_EMBEDDING_URI")
    fi

    # Fail deployment if selection cannot be verified. This differs intentionally
    # from runtime fallback, which keeps an existing API available after load errors.
    local artifact_uri
    if ! artifact_uri=$(pipenv run python scripts/resolve_average_user_embedding.py "${resolver_args[@]}"); then
        log_error "Average user embedding selection failed; Cloud Run was not changed."
        log_error "Promote a valid artifact first, or explicitly use --without-average-user-embedding."
        exit 1
    fi
    # The resolver validates the artifact; this also protects the eval-built
    # deployment command from unexpected output or unsafe URI characters.
    if [[ ! "$artifact_uri" =~ ^gs://[A-Za-z0-9._-]+/[A-Za-z0-9/_.-]+$ ]]; then
        log_error "Average user embedding resolver did not return a single valid GCS URI."
        exit 1
    fi
    GE_AVERAGE_USER_EMBEDDING_URI="$artifact_uri"
    log_info "Pinned average user embedding: $GE_AVERAGE_USER_EMBEDDING_URI"
}

configure_kubectl() {
    log_info "Configuring kubectl context for $ENVIRONMENT environment..."

    local cluster_name="greenearth-${ENVIRONMENT}-cluster"

    if ! gcloud container clusters get-credentials "$cluster_name" \
        --location="$REGION" \
        --project="$PROJECT_ID" 2>/dev/null; then
        log_warn "Could not configure kubectl for cluster $cluster_name"
        log_warn "If you need to set Elasticsearch URL manually, use --elasticsearch-url"
        return 1
    fi

    log_info "kubectl configured for cluster: $cluster_name"
    return 0
}

get_elasticsearch_internal_lb_ip() {
    log_info "Getting Elasticsearch internal load balancer IP..."

    # If user has explicitly set a URL, use it
    if [ "$GE_ELASTICSEARCH_URL" != "INTERNAL_LB_PLACEHOLDER" ]; then
        log_info "Using user-provided Elasticsearch URL: $GE_ELASTICSEARCH_URL"
        return
    fi

    # Try to get the internal load balancer IP from the Kubernetes service
    # This assumes the load balancer has been deployed and has an assigned IP
    if command -v kubectl &> /dev/null; then
        local lb_ip
        lb_ip=$(kubectl get service greenearth-es-internal-lb -n "greenearth-$ENVIRONMENT" -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || echo "")

        if [ -n "$lb_ip" ] && [ "$lb_ip" != "null" ]; then
            # Use the internal load balancer IP
            GE_ELASTICSEARCH_URL="https://$lb_ip:9200"
            log_info "Using internal load balancer IP: $GE_ELASTICSEARCH_URL"
            log_warn "Note: Certificate verification may fail for IP-based connections"
            log_warn "Services should be configured to skip certificate verification for internal LB"
        else
            log_warn "Could not get internal load balancer IP"
            log_warn "Make sure the Elasticsearch cluster is deployed with internal load balancer"
            log_error "Please deploy Elasticsearch cluster first or pass --elasticsearch-url"
            exit 1
        fi
    else
        log_error "kubectl not available - cannot determine Elasticsearch internal load balancer IP"
        log_error "Please install kubectl or pass --elasticsearch-url"
        exit 1
    fi
}

verify_vpc_connector() {
    log_info "Verifying VPC connector exists..."

    CONNECTOR_NAME="ingex-vpc-connector-$ENVIRONMENT"

    if ! gcloud compute networks vpc-access connectors describe "$CONNECTOR_NAME" --region="$REGION" > /dev/null 2>&1; then
        log_warn "VPC connector '$CONNECTOR_NAME' does not exist"
        log_warn "Deploying without VPC connector - service will not be able to access internal resources"
        log_warn "Run ../ingex/ingest/scripts/gcp_setup.sh to create VPC connector if needed"
        VPC_CONNECTOR_EXISTS=false
    else
        # Check connector status
        local connector_status=$(gcloud compute networks vpc-access connectors describe "$CONNECTOR_NAME" --region="$REGION" --format="value(state)" 2>/dev/null || echo "UNKNOWN")

        if [ "$connector_status" != "READY" ]; then
            log_warn "VPC connector '$CONNECTOR_NAME' is not ready (status: $connector_status)"
            log_warn "This may cause deployment to fail. Wait a few minutes and try again."
        else
            log_info "VPC connector '$CONNECTOR_NAME' is ready"
        fi
        VPC_CONNECTOR_EXISTS=true
    fi
}

generate_requirements() {
    log_info "Generating requirements.txt from Pipfile..."

    if ! command -v pipenv &> /dev/null; then
        log_error "pipenv is not installed. Please install it first: pip install pipenv"
        exit 1
    fi

    # Generate requirements.txt for buildpacks
    pipenv requirements > requirements.txt

    if [ $? -eq 0 ]; then
        log_info "Generated requirements.txt successfully"
    else
        log_error "Failed to generate requirements.txt"
        exit 1
    fi
}

deploy_api_service() {
    log_info "Deploying greenearth-api-$ENVIRONMENT service from source..."

    # Determine secret names based on environment
    # Stage uses no suffix for backwards compatibility, prod uses -prod suffix
    # API uses the readonly key since it only needs read access to Elasticsearch
    local es_api_key_secret="elasticsearch-api-key-readonly"
    local inference_api_key_secret="inference-api-key-stage"
    local firestore_api_key_secret="firestore-api-key-stage"
    local feed_context_secret="feed-context-secret-stage"
    local probe_secret="probe-secret-stage"
    local load_test_secret="load-test-secret-stage"
    local perspective_api_key_secret="perspective-api-key-stage"
    local anthropic_api_key_secret="anthropic-api-key-stage"
    local posthog_api_key_secret="posthog-api-key-stage"
    local firestore_database="greenearth-stage"
    if [ "$ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-readonly-prod"
        inference_api_key_secret="inference-api-key-prod"
        firestore_api_key_secret="firestore-api-key-prod"
        feed_context_secret="feed-context-secret-prod"
        probe_secret="probe-secret-prod"
        load_test_secret="load-test-secret-prod"
        perspective_api_key_secret="perspective-api-key-prod"
        anthropic_api_key_secret="anthropic-api-key-prod"
        posthog_api_key_secret="posthog-api-key-prod"
        firestore_database="greenearth-prod"
    fi

    # Build base command with environment suffix in service name
    local deploy_cmd="gcloud run deploy greenearth-api-$ENVIRONMENT"
    deploy_cmd="$deploy_cmd --source=."
    deploy_cmd="$deploy_cmd --region=$REGION"
    deploy_cmd="$deploy_cmd --service-account=api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    # Add VPC connector if it exists
    if [ "$VPC_CONNECTOR_EXISTS" = true ]; then
        deploy_cmd="$deploy_cmd --vpc-connector=ingex-vpc-connector-$ENVIRONMENT"
        deploy_cmd="$deploy_cmd --vpc-egress=private-ranges-only"
    fi

    # Set environment variables. The app derives its default log level from
    # ENVIRONMENT (stage/prod -> WARNING, else INFO). Override with GE_LOG_LEVEL.
    deploy_cmd="$deploy_cmd --set-env-vars=ENVIRONMENT=$ENVIRONMENT"
    # Stamp the deployed git sha so the app can report it (e.g. /health) and so
    # revisions are identifiable for rollbacks (see issue #228).
    deploy_cmd="$deploy_cmd --set-env-vars=GE_GIT_SHA=$GIT_SHA"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_ELASTICSEARCH_URL=$GE_ELASTICSEARCH_URL"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_ELASTICSEARCH_VERIFY_SSL=false"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_TWO_TOWER_KNN_INDEX=$GE_TWO_TOWER_KNN_INDEX"
    # Always send the setting: an empty value is the explicit opt-out above.
    # Pin an artifact object, never default.json, so promotion cannot change it.
    deploy_cmd="$deploy_cmd --set-env-vars=GE_AVERAGE_USER_EMBEDDING_URI=$GE_AVERAGE_USER_EMBEDDING_URI"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_FIRESTORE_PROJECT=$PROJECT_ID"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_FIRESTORE_DATABASE=$firestore_database"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_PROBE_USER_DID=did:plc:s4tl2ajfsnstzuxtegl7r33g"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_CANDIDATE_GENERATOR_TIMEOUT_SEC=4"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_RANK_MODEL_TIMEOUT_SEC=2.5"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_EMBED_HYDRATION_TIMEOUT_SEC=1.5"
    # Below the AppView's 10s abort on getFeedSkeleton calls (confirmed via
    # atproto source, see #291) so a hung downstream call (ES, ranker)
    # surfaces as a logged, metered 504 instead of losing the race against
    # the client's own timeout with nothing recorded on our side (see #270).
    deploy_cmd="$deploy_cmd --set-env-vars=GE_FEED_REQUEST_TIMEOUT_SEC=9"
    deploy_cmd="$deploy_cmd --set-env-vars=GE_POSTHOG_HOST=$GE_POSTHOG_HOST"
    if [ -n "$GE_INFERENCE_BASE_URL" ]; then
        deploy_cmd="$deploy_cmd --set-env-vars=GE_INFERENCE_BASE_URL=$GE_INFERENCE_BASE_URL"
    fi
    # See the GE_OAUTH_REVOKE_URL comment near the top of this script (issue #519):
    # resolve_oauth_revoke_url() has already filled this in, defaulting to the
    # function's deterministic cloudfunctions.net URL if not overridden.
    deploy_cmd="$deploy_cmd --set-env-vars=GE_OAUTH_REVOKE_URL=$GE_OAUTH_REVOKE_URL"

    # Add secrets with environment-specific names
    deploy_cmd="$deploy_cmd --set-secrets=GE_ELASTICSEARCH_API_KEY=$es_api_key_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_INFERENCE_API_KEY=$inference_api_key_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_FIRESTORE_API_KEY=$firestore_api_key_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_FEED_CONTEXT_SECRET=$feed_context_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_PROBE_SECRET=$probe_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_LOAD_TEST_SECRET=$load_test_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_PERSPECTIVE_API_KEY=$perspective_api_key_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_ANTHROPIC_API_KEY=$anthropic_api_key_secret:latest"
    deploy_cmd="$deploy_cmd --set-secrets=GE_POSTHOG_API_KEY=$posthog_api_key_secret:latest"
    # Project secret API key: lets the api evaluate feature flags in process
    # instead of calling PostHog on every feed request (issue #602).
    deploy_cmd="$deploy_cmd --set-secrets=GE_POSTHOG_SECRET_KEY=posthog-secret-key-$ENVIRONMENT:latest"

    # Resource and scaling configuration. Limits are service-level (see the
    # comment on API_INSTANCES_MIN_PROD). Revision-level limits are cleared so a
    # leftover per-revision value can't cap or pad them.
    local min_instances="$API_INSTANCES_MIN_STAGE"
    local max_instances="$API_INSTANCES_MAX_STAGE"
    if [ "$ENVIRONMENT" = "prod" ]; then
        min_instances="$API_INSTANCES_MIN_PROD"
        max_instances="$API_INSTANCES_MAX_PROD"
    fi
    min_instances="${API_INSTANCES_MIN:-$min_instances}"
    max_instances="${API_INSTANCES_MAX:-$max_instances}"
    log_info "Instances: min $min_instances, max $max_instances (service-level)"
    deploy_cmd="$deploy_cmd --min=$min_instances"
    deploy_cmd="$deploy_cmd --max=$max_instances"
    deploy_cmd="$deploy_cmd --min-instances=default"
    deploy_cmd="$deploy_cmd --max-instances=default"
    deploy_cmd="$deploy_cmd --cpu=1"
    deploy_cmd="$deploy_cmd --memory=$API_MEMORY"
    deploy_cmd="$deploy_cmd --timeout=$API_REQUEST_TIMEOUT"
    # See the instance-ceiling comment above (issue #389): 80 let far more
    # requests pile onto this 1-vCPU instance than it could actually run
    # concurrently, so the autoscaler didn't add instances until CPU was
    # already saturated. 20 keeps typical per-instance utilization ~75%,
    # comfortably under the ~25-concurrency point where CPU saturates.
    deploy_cmd="$deploy_cmd --concurrency=20"
    # Keep CPU allocated between requests (instance-based billing). Much of the
    # serving work finishes after the response: feed snapshot and session
    # writes, and stale-while-revalidate refreshes of the user-history, follows
    # and popularity caches. With request-based CPU an idle instance is
    # throttled, so that work stalls until the instance's next request, and
    # with ~1 qps spread over the instance floor most instances are idle most
    # of the time (issue #602).
    deploy_cmd="$deploy_cmd --no-cpu-throttling"

    # Tag the service/revision with the git sha so past deployments are
    # identifiable when picking a rollback target (see issue #228).
    deploy_cmd="$deploy_cmd --labels=git-sha=$GIT_SHA"

    # Fold GE_FEED_GENERATOR_DID into this single deploy whenever we can resolve
    # it up front (prod is a constant; stage/dev is derived from the service URL,
    # which is stable once the service exists). This avoids emitting a second,
    # otherwise-identical revision from a post-deploy `services update` — and
    # keeps the git-sha label on the revision that actually serves traffic. Only
    # a brand-new service (first-ever deploy) can't be resolved yet; that case
    # falls back to a follow-up update below. Note the emulator host vars need no
    # explicit removal here: --set-env-vars replaces the whole env set, so any
    # GE_FIRESTORE_EMULATOR_HOST/FIRESTORE_EMULATOR_HOST are dropped by omission.
    local generator_did=""
    local did_in_deploy=false
    if generator_did=$(resolve_generator_did); then
        deploy_cmd="$deploy_cmd --set-env-vars=GE_FEED_GENERATOR_DID=$generator_did"
        did_in_deploy=true
    fi

    # Allow unauthenticated access (adjust based on your needs)
    deploy_cmd="$deploy_cmd --allow-unauthenticated"

    log_build "Executing: $deploy_cmd"
    if ! eval "$deploy_cmd"; then
        log_error "Failed to deploy greenearth-api-$ENVIRONMENT"
        exit 1
    fi

    log_info "✓ greenearth-api-$ENVIRONMENT deployed successfully"

    local service_url
    service_url=$(gcloud run services describe "greenearth-api-$ENVIRONMENT" --region="$REGION" --project="$PROJECT_ID" --format="value(status.url)")
    log_info "Service URL: $service_url"

    if [ "$did_in_deploy" = true ]; then
        log_info "Set GE_FEED_GENERATOR_DID=$generator_did"
    else
        # First-ever deploy: the service URL wasn't known until the service
        # existed, so set the DID now. This creates one extra revision, but only
        # once in a service's lifetime — every later deploy folds the DID in
        # above. Carry the git-sha label onto this revision too.
        local service_host
        service_host=$(echo "$service_url" | sed 's|https://||')
        generator_did="did:web:$service_host"
        gcloud run services update "greenearth-api-$ENVIRONMENT" \
            --region="$REGION" \
            --project="$PROJECT_ID" \
            --labels="git-sha=$GIT_SHA" \
            --update-env-vars="GE_FEED_GENERATOR_DID=$generator_did" \
            --remove-env-vars="GE_FIRESTORE_EMULATOR_HOST,FIRESTORE_EMULATOR_HOST" > /dev/null
        log_info "Set GE_FEED_GENERATOR_DID=$generator_did (follow-up revision)"
    fi

    reset_traffic_to_latest
}

# The hourly followed-users refresh (api#453) runs as a Cloud Run Job on the
# exact image the service just deployed, pinned by digest, so job and service
# never run different code. The image is a buildpacks build whose entrypoint is
# the web process; the job runs the CNB launcher directly instead, which sets up
# the same Python environment. Cloud Scheduler triggers it (see gcp_setup.sh).
deploy_follows_refresh_job() {
    local job_name="greenearth-follows-refresh-$ENVIRONMENT"
    log_info "Deploying $job_name Cloud Run Job..."

    local revision image
    revision=$(gcloud run services describe "greenearth-api-$ENVIRONMENT" --region="$REGION" --project="$PROJECT_ID" --format="value(status.latestReadyRevisionName)")
    image=$(gcloud run revisions describe "$revision" --region="$REGION" --project="$PROJECT_ID" --format="value(status.imageDigest)")
    if [ -z "$image" ]; then
        log_error "Could not resolve the deployed image for greenearth-api-$ENVIRONMENT"
        exit 1
    fi

    local firestore_database="greenearth-stage"
    if [ "$ENVIRONMENT" = "prod" ]; then
        firestore_database="greenearth-prod"
    fi

    # Hourly schedule, 50-minute timeout: two executions can never overlap.
    # No retries: the next hourly run is the retry.
    if ! gcloud run jobs deploy "$job_name" \
        --image="$image" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --service-account="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com" \
        --command=/cnb/lifecycle/launcher \
        --args=python,-m,src.app.jobs.refresh_followed_users \
        --set-env-vars="ENVIRONMENT=$ENVIRONMENT" \
        --set-env-vars="GE_GIT_SHA=$GIT_SHA" \
        --set-env-vars="GE_FIRESTORE_PROJECT=$PROJECT_ID" \
        --set-env-vars="GE_FIRESTORE_DATABASE=$firestore_database" \
        --labels="git-sha=$GIT_SHA" \
        --cpu=1 \
        --memory=512Mi \
        --task-timeout=3000 \
        --max-retries=0; then
        log_error "Failed to deploy $job_name"
        exit 1
    fi
    log_info "✓ $job_name deployed (image $image)"
}

# A rollback (scripts/rollback.sh) pins traffic to a named revision, which takes
# LATEST out of the traffic split — after that, deploying would create a
# perfectly healthy revision that serves nothing. Resetting to LATEST here makes
# "deploy the fix" the way out of a rolled-back state, with no extra step to
# remember. On a normal deploy this is a no-op. It runs only after the deploy
# above succeeded, so a failed build leaves traffic where the rollback put it
# (see issue #181).
reset_traffic_to_latest() {
    log_info "Pointing traffic at the latest revision..."

    if ! gcloud run services update-traffic "greenearth-api-$ENVIRONMENT" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --to-latest \
        --quiet > /dev/null; then
        log_error "Deployed successfully, but could not point traffic at the new revision."
        log_error "The previous revision is still serving. Retry with:"
        log_error "  gcloud run services update-traffic greenearth-api-$ENVIRONMENT --region=$REGION --to-latest"
        exit 1
    fi
}

resolve_generator_did() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "did:web:api.greenearth.social"
        return 0
    fi

    local service_url
    service_url=$(gcloud run services describe "greenearth-api-$ENVIRONMENT" \
        --region="$REGION" --project="$PROJECT_ID" --format="value(status.url)" 2>/dev/null)
    if [ -z "$service_url" ]; then
        return 1
    fi

    local service_host
    service_host=$(echo "$service_url" | sed 's|https://||')
    echo "did:web:$service_host"
}

_validate_bsky_publisher() {
    local account_label="$1"
    local publisher_id="$2"
    local bsky_secret="$3"

    local bsky_password
    if ! bsky_password=$(gcloud secrets versions access latest \
        --secret="$bsky_secret" --project="$PROJECT_ID" 2>/dev/null); then
        bsky_password=""
    fi
    if [ -z "$bsky_password" ]; then
        log_error "Could not fetch $account_label app password from secret '$bsky_secret'."
        return 1
    fi

    log_info "Validating Bluesky publisher → $account_label ($publisher_id)..."
    if ! pipenv run python scripts/publish_feed.py \
        --handle "$publisher_id" \
        --app-password "$bsky_password" \
        --list > /dev/null; then
        log_error "Could not authenticate the $account_label Bluesky publisher."
        return 1
    fi
}

preflight_bsky_publishers() {
    log_info "Validating Bluesky publishing credentials before deployment..."

    if [ "$ENVIRONMENT" = "prod" ]; then
        if ! _validate_bsky_publisher \
            "GreenEarth" \
            "$PROD_BSKY_PUBLISHER_ID" \
            "$PROD_BSKY_SECRET"; then
            return 1
        fi
        if ! _validate_bsky_publisher \
            "Caterpie" \
            "$CATERPIE_BSKY_PUBLISHER_ID" \
            "$CATERPIE_PROD_BSKY_SECRET"; then
            return 1
        fi
    else
        if ! _validate_bsky_publisher \
            "Caterpie" \
            "$CATERPIE_BSKY_PUBLISHER_ID" \
            "$CATERPIE_STAGE_BSKY_SECRET"; then
            return 1
        fi
    fi

    log_info "Bluesky publishing credentials are valid."
}

prepare_ux_posts() {
    local ux_post_publisher_id="$NOTIFY_BSKY_PUBLISHER_ID"
    local ux_post_publisher_handle="notify.mysky.social"
    local ux_post_secret="$NOTIFY_BSKY_SECRET"
    if [ "$ENVIRONMENT" != "prod" ]; then
        ux_post_publisher_id="$CATERPIE_BSKY_PUBLISHER_ID"
        ux_post_publisher_handle="caterpie-internal.bsky.social"
        ux_post_secret="$CATERPIE_STAGE_BSKY_SECRET"
    fi

    # Content validation is offline and instant, so it always runs.
    if ! pipenv run python scripts/manage_ux_posts.py check; then
        log_error "UX post content is invalid; Cloud Run was not changed."
        exit 1
    fi

    if [ "$SKIP_UX_POST_SYNC" = true ]; then
        log_warn "Skipping UX post sync (--skip-ux-post-sync)."
        log_warn "The revision will ship whatever src/app/ux_posts_resolved.json holds."
        return 0
    fi

    # Resolving needs no credentials: it matches content against the account's public
    # records. Only publishing a genuinely new or edited post needs the app password,
    # so fetch it lazily and fail loudly if something is actually missing.
    log_info "Resolving UX posts against $ux_post_publisher_handle ($ux_post_publisher_id)..."
    if GE_UX_POST_PUBLISHER_DID="$ux_post_publisher_id" \
        GE_UX_POST_PUBLISHER_HANDLE="$ux_post_publisher_handle" \
        pipenv run python scripts/manage_ux_posts.py resolve --require-complete; then
        log_info "All UX posts are already published."
        return 0
    fi

    local bsky_password
    if ! bsky_password=$(gcloud secrets versions access latest \
        --secret="$ux_post_secret" --project="$PROJECT_ID" 2>/dev/null); then
        bsky_password=""
    fi
    if [ -z "$bsky_password" ]; then
        log_error "UX posts need publishing but '$ux_post_secret' is unavailable."
        exit 1
    fi

    log_info "Publishing new or edited UX posts..."
    if ! GE_UX_POST_PUBLISHER_DID="$ux_post_publisher_id" \
        GE_UX_POST_PUBLISHER_HANDLE="$ux_post_publisher_handle" \
        pipenv run python scripts/manage_ux_posts.py \
        --handle "$ux_post_publisher_id" \
        --app-password "$bsky_password" \
        sync; then
        log_error "UX post sync failed; Cloud Run was not changed."
        exit 1
    fi

    # The manifest must be complete, or the revision would serve placeholders.
    if ! GE_UX_POST_PUBLISHER_DID="$ux_post_publisher_id" \
        GE_UX_POST_PUBLISHER_HANDLE="$ux_post_publisher_handle" \
        pipenv run python scripts/manage_ux_posts.py resolve --require-complete; then
        log_error "UX posts are still unresolved after syncing; Cloud Run was not changed."
        exit 1
    fi
    log_info "UX posts are ready."
}

_sync_feeds_to_account() {
    local account_label="$1"
    local publisher_id="$2"
    local bsky_secret="$3"
    local generator_did="$4"
    local visibility_flag="$5"   # "--public-only", "--internal-only", or ""

    local bsky_password
    if ! bsky_password=$(gcloud secrets versions access latest \
        --secret="$bsky_secret" --project="$PROJECT_ID" 2>/dev/null); then
        bsky_password=""
    fi
    if [ -z "$bsky_password" ]; then
        log_error "Could not fetch $account_label app password from secret '$bsky_secret'."
        return 1
    fi

    log_info "Syncing feeds → $account_label ($publisher_id)..."

    # shellcheck disable=SC2086
    if ! pipenv run python scripts/publish_feed.py \
        --handle "$publisher_id" \
        --app-password "$bsky_password" \
        --generator-did "$generator_did" \
        --environment "$ENVIRONMENT" \
        --sync \
        $visibility_flag; then
        log_error "$account_label feed sync failed."
        return 1
    fi

    log_info "$account_label feed sync complete"
}

sync_feeds() {
    log_info "Syncing feed generator records for $ENVIRONMENT..."

    local generator_did
    if ! generator_did=$(resolve_generator_did); then
        log_error "Could not determine service URL — feed sync cannot continue."
        return 1
    fi

    log_info "Generator DID: $generator_did"

    if [ "$ENVIRONMENT" = "prod" ]; then
        # Prod: two-pass sync
        #   Pass 1 — public feeds → GreenEarth account (original names)
        #   Pass 2 — internal feeds → Caterpie account (obfuscated names)
        if ! _sync_feeds_to_account \
            "GreenEarth" \
            "$PROD_BSKY_PUBLISHER_ID" \
            "$PROD_BSKY_SECRET" \
            "$generator_did" \
            "--public-only"; then
            return 1
        fi

        if ! _sync_feeds_to_account \
            "Caterpie" \
            "$CATERPIE_BSKY_PUBLISHER_ID" \
            "$CATERPIE_PROD_BSKY_SECRET" \
            "$generator_did" \
            "--internal-only"; then
            return 1
        fi
    else
        # Stage/dev: all feeds go to Caterpie (display names get "GE " prefix)
        if ! _sync_feeds_to_account \
            "Caterpie" \
            "$CATERPIE_BSKY_PUBLISHER_ID" \
            "$CATERPIE_STAGE_BSKY_SECRET" \
            "$generator_did" \
            ""; then
            return 1
        fi
    fi
}

main() {
    log_info "Starting Green Earth API deployment..."
    log_info "Project: $PROJECT_ID"
    log_info "Region: $REGION"
    log_info "Environment: $ENVIRONMENT"

    require_clean_worktree
    validate_config
    deploy_notify_start "$ENVIRONMENT" "api"
    # Resolve before UX-post publication or any Cloud Run deployment changes.
    resolve_average_user_embedding
    prepare_ux_posts
    if ! preflight_bsky_publishers; then
        log_error "Bluesky publishing preflight failed; Cloud Run was not changed."
        exit 1
    fi
    verify_vpc_connector

    # Configure kubectl if needed for ES URL auto-detection
    if [ "$GE_ELASTICSEARCH_URL" = "INTERNAL_LB_PLACEHOLDER" ]; then
        configure_kubectl
    fi

    get_elasticsearch_internal_lb_ip
    generate_requirements
    deploy_api_service
    deploy_follows_refresh_job
    if ! sync_feeds; then
        log_error "Cloud Run deployed, but Bluesky feed sync failed."
        exit 1
    fi

    log_info "Deployment complete!"
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --project-id)
            PROJECT_ID="$2"
            shift 2
            ;;
        --region)
            REGION="$2"
            shift 2
            ;;
        --environment)
            ENVIRONMENT="$2"
            shift 2
            ;;
        --elasticsearch-url)
            GE_ELASTICSEARCH_URL="$2"
            shift 2
            ;;
        --two-tower-knn-index)
            GE_TWO_TOWER_KNN_INDEX="$2"
            shift 2
            ;;
        --oauth-revoke-url)
            GE_OAUTH_REVOKE_URL="$2"
            shift 2
            ;;
        --average-user-embedding-uri)
            if [ -z "${2:-}" ] || [[ "$2" == --* ]]; then
                log_error "--average-user-embedding-uri requires a gs:// artifact URI."
                exit 1
            fi
            GE_AVERAGE_USER_EMBEDDING_URI="$2"
            AVERAGE_USER_EMBEDDING_URI_EXPLICIT=true
            shift 2
            ;;
        --without-average-user-embedding)
            WITHOUT_AVERAGE_USER_EMBEDDING=true
            shift
            ;;
        --min-instances)
            API_INSTANCES_MIN="$2"
            shift 2
            ;;
        --max-instances)
            API_INSTANCES_MAX="$2"
            shift 2
            ;;
        --timeout)
            API_REQUEST_TIMEOUT="$2"
            shift 2
            ;;
        --skip-ux-post-sync)
            SKIP_UX_POST_SYNC=true
            shift
            ;;
        --help)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "Options:"
            echo "  --project-id ID          GCP project ID (default: greenearth-471522)"
            echo "  --region REGION          GCP region (default: us-east1)"
            echo "  --environment ENV        Environment name (default: stage)"
            echo "  --elasticsearch-url URL  Elasticsearch URL (default: INTERNAL_LB_PLACEHOLDER)"
            echo "  --two-tower-knn-index IDX  Index for two-tower kNN (default: posts_recent_quality;"
            echo "                             use posts_recent if the quality corpus is not backfilled)"
            echo "  --oauth-revoke-url URL   OAuth revoke function URL override (default: the"
            echo "                             environment's cloudfunctions.net oauthRevoke URL; set"
            echo "                             this to a run.app URL if that default is rejected)"
            echo "  --average-user-embedding-uri URI  Pin this artifact instead of the promoted default"
            echo "  --without-average-user-embedding  Explicitly deploy without an average embedding"
            echo "  --min-instances N        Minimum service instances, this deploy only (default: prod 2, stage 1)"
            echo "  --max-instances N        Maximum service instances, this deploy only (default: prod 8, stage 20)"
            echo "  --timeout SECONDS        Cloud Run request timeout (default: 60)"
            echo "  --skip-ux-post-sync      Ship the current UX post manifest without syncing"
            echo "  --help                   Show this help message"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

if [ "$WITHOUT_AVERAGE_USER_EMBEDDING" = true ] && [ "$AVERAGE_USER_EMBEDDING_URI_EXPLICIT" = true ]; then
    log_error "--average-user-embedding-uri and --without-average-user-embedding cannot be combined."
    exit 1
fi

# Tests source the real parser/functions and substitute cloud commands before
# calling main. Direct execution retains the normal deployment entry point.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main
fi
