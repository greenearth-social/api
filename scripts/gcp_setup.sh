#!/bin/bash

# Green Earth API - GCP Environment Setup Script
# This script sets up the GCP environment for the API service
# Run this once per environment (stage, prod)

set -e

# Configuration (overridden by CLI args)
PROJECT_ID="greenearth-471522"
REGION="us-east1"
ENVIRONMENT="stage"
FIRESTORE_LOCATION=""

# Elasticsearch configuration - only API key is secret, URL is public
GE_ELASTICSEARCH_URL="INTERNAL_LB_PLACEHOLDER"
GE_ELASTICSEARCH_API_KEY=""

# API authentication
API_KEY=""

# Bluesky app password for feed publishing
BSKY_APP_PASSWORD=""
NOTIFY_BSKY_APP_PASSWORD=""

# Perspective API key for post-ranking
GE_PERSPECTIVE_API_KEY=""

# Anthropic API key for LLM query-vector fitting (ingex#482)
GE_ANTHROPIC_API_KEY=""

# PostHog API key for user analytics (each environment is a separate PostHog project)
GE_POSTHOG_API_KEY=""
GE_POSTHOG_SECRET_KEY=""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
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

check_prerequisites() {
    log_info "Checking prerequisites..."

    if ! command -v gcloud &> /dev/null; then
        log_error "gcloud CLI is not installed. Please install it first."
        exit 1
    fi

    # Check if user is logged in
    if ! gcloud auth list --filter=status:ACTIVE --format="value(account)" | head -n1 > /dev/null; then
        log_error "Please log in to gcloud first: gcloud auth login"
        exit 1
    fi

    log_info "Prerequisites check complete."
}

validate_config() {
    log_info "Validating configuration..."

    if [ "$PROJECT_ID" = "your-project-id" ]; then
        log_error "Please set --project-id"
        exit 1
    fi

    if [ -z "$FIRESTORE_LOCATION" ]; then
        FIRESTORE_LOCATION="$REGION"
    fi

    log_info "Configuration validation complete."
    log_info "Using Elasticsearch URL: $GE_ELASTICSEARCH_URL"
    log_info "Using inference API key secret: $(get_inference_api_key_secret)"

    if [ -n "$GE_ELASTICSEARCH_API_KEY" ]; then
        log_info "Elasticsearch API key provided - will be stored/updated in Secret Manager"
    else
        log_warn "Elasticsearch API key not provided - skipping secret creation (assuming it already exists)"
    fi

    if [ -n "$API_KEY" ]; then
        log_info "API key provided - will be stored/updated in Secret Manager"
    else
        log_warn "API key not provided - skipping secret creation (assuming it already exists)"
    fi

    if [ -n "$BSKY_APP_PASSWORD" ]; then
        log_info "Bluesky app password provided - will be stored/updated in Secret Manager"
    else
        log_warn "Bluesky app password not provided - skipping secret creation (assuming it already exists)"
    fi

    if [ -n "$GE_PERSPECTIVE_API_KEY" ]; then
        log_info "Perspective API key provided - will be stored/updated in Secret Manager"
    else
        log_warn "Perspective API key not provided - skipping secret creation (assuming it already exists)"
    fi

    if [ -n "$GE_ANTHROPIC_API_KEY" ]; then
        log_info "Anthropic API key provided - will be stored/updated in Secret Manager"
    else
        log_warn "Anthropic API key not provided - skipping secret creation (assuming it already exists)"
    fi

    if [ -n "$GE_POSTHOG_API_KEY" ]; then
        log_info "PostHog API key provided - will be stored/updated in Secret Manager"
    else
        log_warn "PostHog API key not provided - skipping secret creation (assuming it already exists)"
    fi
}

setup_gcp_project() {
    log_info "Setting up GCP project: $PROJECT_ID"

    # Set the project
    gcloud config set project "$PROJECT_ID"

    # Enable required APIs
    log_info "Enabling required GCP APIs..."
    gcloud services enable \
        cloudbuild.googleapis.com \
        run.googleapis.com \
        firestore.googleapis.com \
        apikeys.googleapis.com \
        secretmanager.googleapis.com \
        vpcaccess.googleapis.com \
        compute.googleapis.com \
        cloudscheduler.googleapis.com

    log_info "GCP APIs enabled successfully"
}

get_firestore_database() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "greenearth-prod"
    else
        echo "greenearth-stage"
    fi
}

get_firestore_api_key_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "firestore-api-key-prod"
    else
        echo "firestore-api-key-stage"
    fi
}

get_firestore_api_key_display_name() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "greenearth-firestore-prod"
    else
        echo "greenearth-firestore-stage"
    fi
}

get_inference_api_key_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "inference-api-key-prod"
    else
        echo "inference-api-key-stage"
    fi
}

get_feed_context_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "feed-context-secret-prod"
    else
        echo "feed-context-secret-stage"
    fi
}

get_oauth_session_key_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "OAUTH_SESSION_ENCRYPTION_KEY"
    else
        echo "OAUTH_SESSION_ENCRYPTION_KEY_STAGE"
    fi
}

get_probe_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "probe-secret-prod"
    else
        echo "probe-secret-stage"
    fi
}

get_load_test_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "load-test-secret-prod"
    else
        echo "load-test-secret-stage"
    fi
}

get_perspective_api_key_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "perspective-api-key-prod"
    else
        echo "perspective-api-key-stage"
    fi
}

get_anthropic_api_key_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "anthropic-api-key-prod"
    else
        echo "anthropic-api-key-stage"
    fi
}

get_posthog_api_key_secret() {
    if [ "$ENVIRONMENT" = "prod" ]; then
        echo "posthog-api-key-prod"
    else
        echo "posthog-api-key-stage"
    fi
}

ensure_firestore_database() {
    local firestore_db
    firestore_db="$(get_firestore_database)"

    log_info "Ensuring Firestore database exists: $firestore_db"
    if gcloud firestore databases describe --database="$firestore_db" --project="$PROJECT_ID" > /dev/null 2>&1; then
        log_info "Firestore database already exists: $firestore_db"
    else
        gcloud firestore databases create \
            --database="$firestore_db" \
            --location="$FIRESTORE_LOCATION" \
            --type=firestore-native \
            --project="$PROJECT_ID"
        log_info "Created Firestore database: $firestore_db"
    fi
}

ensure_firestore_api_key_secret() {
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"
    local key_display_name
    key_display_name="$(get_firestore_api_key_display_name)"
    local key_secret
    key_secret="$(get_firestore_api_key_secret)"

    log_info "Ensuring Firestore API key exists for environment: $ENVIRONMENT"

    local key_resource
    key_resource=$(gcloud services api-keys list \
        --project="$PROJECT_ID" \
        --filter="displayName=$key_display_name" \
        --format="value(name)" | head -n1)

    if [ -z "$key_resource" ]; then
        log_info "Creating API key: $key_display_name"
        gcloud services api-keys create \
            --project="$PROJECT_ID" \
            --display-name="$key_display_name" > /dev/null

        # API key resources can take a short time to appear in list results.
        local max_attempts=15
        local attempt=1
        while [ -z "$key_resource" ]; do
            key_resource=$(gcloud services api-keys list \
                --project="$PROJECT_ID" \
                --filter="displayName=$key_display_name" \
                --format="value(name)" | head -n1)

            if [ -n "$key_resource" ]; then
                break
            fi

            if [ $attempt -ge $max_attempts ]; then
                break
            fi

            sleep 2
            attempt=$((attempt + 1))
        done
    else
        log_info "API key already exists: $key_display_name"
    fi

    if [ -z "$key_resource" ]; then
        log_error "Could not resolve API key resource for $key_display_name"
        exit 1
    fi

    gcloud services api-keys update "$key_resource" \
        --project="$PROJECT_ID" \
        --api-target=service=firestore.googleapis.com > /dev/null

    local key_string
    key_string=$(gcloud services api-keys get-key-string "$key_resource" \
        --project="$PROJECT_ID" \
        --format="value(keyString)")

    if [ -z "$key_string" ]; then
        log_error "Could not fetch API key string for $key_display_name"
        exit 1
    fi

    if ! gcloud secrets describe "$key_secret" > /dev/null 2>&1; then
        echo -n "$key_string" | gcloud secrets create "$key_secret" --data-file=-
        log_info "Firestore API key secret created: $key_secret"
    else
        echo -n "$key_string" | gcloud secrets versions add "$key_secret" --data-file=-
        log_info "Firestore API key secret updated: $key_secret"
    fi

    gcloud secrets add-iam-policy-binding "$key_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $key_secret"
}

ensure_inference_api_key_secret_access() {
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"
    local inference_secret
    inference_secret="$(get_inference_api_key_secret)"

    log_info "Ensuring service account access to inference API key secret: $inference_secret"

    if ! gcloud secrets describe "$inference_secret" > /dev/null 2>&1; then
        log_warn "Inference API key secret does not exist: $inference_secret"
        log_warn "Create it in Secret Manager before deploying the API"
        return 1
    fi

    gcloud secrets add-iam-policy-binding "$inference_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $inference_secret"
}

ensure_feed_context_secret() {
    # The feed context secret signs the feedContext tokens we embed in feed
    # skeletons and verify when interactions come back via sendInteractions.
    # If the secret already exists we leave its value alone -- rotating it would
    # invalidate any in-flight tokens already in client apps.
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"
    local key_secret
    key_secret="$(get_feed_context_secret)"

    log_info "Ensuring feed context secret exists: $key_secret"

    if ! gcloud secrets describe "$key_secret" > /dev/null 2>&1; then
        local value
        value=$(openssl rand -hex 32)
        echo -n "$value" | gcloud secrets create "$key_secret" --data-file=-
        log_info "Feed context secret created: $key_secret"
    else
        log_info "Feed context secret already exists: $key_secret (preserving value)"
    fi

    gcloud secrets add-iam-policy-binding "$key_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $key_secret"
}

ensure_oauth_session_key_secret() {
    # AES-256 key (hex) that the frontend OAuth functions use to encrypt stored refresh
    # tokens. Never rotate an existing value: doing so makes every stored grant
    # undecryptable. The api never reads this secret, so no accessor binding here; Firebase
    # grants the functions runtime access when the function declaring it is deployed.
    local key_secret
    key_secret="$(get_oauth_session_key_secret)"

    log_info "Ensuring OAuth session encryption key exists: $key_secret"

    if ! gcloud secrets describe "$key_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
        local value
        value=$(openssl rand -hex 32)
        echo -n "$value" | gcloud secrets create "$key_secret" --project="$PROJECT_ID" --data-file=-
        log_info "OAuth session encryption key created: $key_secret"
    else
        log_info "OAuth session encryption key already exists: $key_secret (preserving value)"
    fi
}

ensure_probe_secret() {
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"
    local probe_secret
    probe_secret="$(get_probe_secret)"

    log_info "Ensuring probe secret exists: $probe_secret"

    if ! gcloud secrets describe "$probe_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
        local value
        value=$(openssl rand -hex 32)
        echo -n "$value" | gcloud secrets create "$probe_secret" --data-file=- --project="$PROJECT_ID"
        log_info "Probe secret created: $probe_secret"
    else
        log_info "Probe secret already exists: $probe_secret (preserving value)"
    fi

    gcloud secrets add-iam-policy-binding "$probe_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --project="$PROJECT_ID" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $probe_secret"
}

ensure_load_test_secret() {
    # Secret that authorizes simulated load-test traffic (see load_test_did in
    # routers/xrpc.py). Unlike the dev-session bypass, this is deliberately
    # provisioned in deployed environments — load testing runs against stage/prod.
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"
    local load_test_secret
    load_test_secret="$(get_load_test_secret)"

    log_info "Ensuring load-test secret exists: $load_test_secret"

    if ! gcloud secrets describe "$load_test_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
        local value
        value=$(openssl rand -hex 32)
        echo -n "$value" | gcloud secrets create "$load_test_secret" --data-file=- --project="$PROJECT_ID"
        log_info "Load-test secret created: $load_test_secret"
    else
        log_info "Load-test secret already exists: $load_test_secret (preserving value)"
    fi

    gcloud secrets add-iam-policy-binding "$load_test_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --project="$PROJECT_ID" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $load_test_secret"
}

create_service_account() {
    log_info "Creating service account for API..."

    local sa_name="api-runner-$ENVIRONMENT"
    local sa_email="$sa_name@$PROJECT_ID.iam.gserviceaccount.com"

    # Check if service account exists
    if gcloud iam service-accounts describe "$sa_email" > /dev/null 2>&1; then
        log_warn "Service account $sa_email already exists"
    else
        gcloud iam service-accounts create "$sa_name" \
            --display-name="Green Earth API Runner - $ENVIRONMENT" \
            --description="Service account for running the Green Earth API on Cloud Run"

        log_info "Service account created: $sa_email"

        # Wait for service account to propagate (GCP eventually consistent)
        log_info "Waiting for service account to propagate..."
        local max_attempts=30
        local attempt=1
        while ! gcloud iam service-accounts describe "$sa_email" > /dev/null 2>&1; do
            if [ $attempt -ge $max_attempts ]; then
                log_error "Service account did not propagate after $max_attempts attempts"
                exit 1
            fi
            log_info "Waiting for service account... (attempt $attempt/$max_attempts)"
            sleep 2
            attempt=$((attempt + 1))
        done
        log_info "Service account is ready"
    fi

    # Grant necessary roles
    log_info "Granting IAM roles to service account..."

    # Secret Manager Secret Accessor - for reading secrets
    gcloud projects add-iam-policy-binding "$PROJECT_ID" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None

    # Firestore data access for user upsert/read operations
    gcloud projects add-iam-policy-binding "$PROJECT_ID" \
        --member="serviceAccount:$sa_email" \
        --role="roles/datastore.user" \
        --condition=None

    # Cloud Monitoring metric writer - for custom metrics export via OTel
    gcloud projects add-iam-policy-binding "$PROJECT_ID" \
        --member="serviceAccount:$sa_email" \
        --role="roles/monitoring.metricWriter" \
        --condition=None

    log_info "IAM roles granted successfully"
}

ensure_average_user_embedding_bucket_access() {
    local bucket="gs://$PROJECT_ID-engagement-prediction-model-$ENVIRONMENT"
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    # Inference-service setup owns the model bucket. The API only reads artifacts
    # from its own environment; artifact promotion uses a separate identity.
    # Grant at bucket scope, not project scope. An explicit deployment override
    # in another bucket needs a separate grant; this does not grant write access.
    log_info "Granting average user embedding read access on $bucket to $sa_email..."
    if ! gcloud storage buckets add-iam-policy-binding "$bucket" \
        --member="serviceAccount:$sa_email" \
        --role="roles/storage.objectViewer" \
        --project="$PROJECT_ID" \
        --condition=None > /dev/null; then
        log_error "Could not grant average user embedding read access on $bucket."
        log_error "Ensure inference-service/scripts/gcp_setup.sh has created the bucket and your identity can update its IAM policy."
        return 1
    fi

    log_info "Average user embedding bucket read access granted."
}

ensure_frontend_deployer_roles() {
    # The frontend repo (greenearth-social/frontend) deploys Cloud Functions,
    # Firebase Hosting, and Firestore configuration via this service account.
    # See https://github.com/greenearth-social/api/issues/273
    local deployer_sa="firebase-adminsdk-fbsvc@$PROJECT_ID.iam.gserviceaccount.com"
    local runtime_sa="21637448064-compute@developer.gserviceaccount.com"

    log_info "Granting frontend deployer roles to $deployer_sa..."

    local project_roles=(
        "roles/serviceusage.serviceUsageViewer"
        "roles/serviceusage.apiKeysViewer"
        "roles/firebasehosting.admin"
        "roles/cloudfunctions.admin"
        "roles/firebaserules.admin"
        "roles/datastore.indexAdmin"
    )

    for role in "${project_roles[@]}"; do
        gcloud projects add-iam-policy-binding "$PROJECT_ID" \
            --member="serviceAccount:$deployer_sa" \
            --role="$role" \
            --condition=None > /dev/null
    done

    # Cloud Build now defaults to the Compute Engine default service account
    # for builds (Google rolled this out project-wide in May/June 2024), so
    # granting serviceAccountUser here is sufficient. The legacy Cloud Build
    # service account (PROJECT_NUMBER@cloudbuild.gserviceaccount.com) isn't
    # provisioned for projects created after that change, and Google-managed
    # accounts don't accept IAM policy bindings even if they did exist.
    gcloud iam service-accounts add-iam-policy-binding "$runtime_sa" \
        --member="serviceAccount:$deployer_sa" \
        --role="roles/iam.serviceAccountUser" \
        --project="$PROJECT_ID" > /dev/null

    log_info "Frontend deployer roles granted successfully"
    log_info "Verify scheduled function deployment permissions for $deployer_sa before enabling OAuth retries. See README.md."
}

setup_secrets() {
    log_info "Setting up secrets in Secret Manager..."

    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    # Determine secret names based on environment
    # Stage uses no suffix for backwards compatibility, prod uses -prod suffix
    # API uses the readonly key since it only needs read access to Elasticsearch
    local es_api_key_secret="elasticsearch-api-key-readonly"
    local api_key_secret="api-key"
    if [ "$ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-readonly-prod"
        api_key_secret="api-key-prod"
    fi

    # Elasticsearch API key
    if [ -n "$GE_ELASTICSEARCH_API_KEY" ] && [ "$GE_ELASTICSEARCH_API_KEY" != "your-api-key" ]; then
        if ! gcloud secrets describe "$es_api_key_secret" > /dev/null 2>&1; then
            echo -n "$GE_ELASTICSEARCH_API_KEY" | gcloud secrets create "$es_api_key_secret" --data-file=-
            log_info "Elasticsearch API key secret created: $es_api_key_secret"
        else
            log_info "Elasticsearch API key secret already exists: $es_api_key_secret. Updating..."
            echo -n "$GE_ELASTICSEARCH_API_KEY" | gcloud secrets versions add "$es_api_key_secret" --data-file=-
            log_info "Elasticsearch API key secret updated: $es_api_key_secret"
        fi

        # Grant service account access to elasticsearch-api-key
        gcloud secrets add-iam-policy-binding "$es_api_key_secret" \
            --member="serviceAccount:$sa_email" \
            --role="roles/secretmanager.secretAccessor" \
            --condition=None
    else
        log_warn "Elasticsearch API key not provided. Skipping secret creation."
        log_info "Ensuring service account has access to existing secret..."
        if gcloud secrets describe "$es_api_key_secret" > /dev/null 2>&1; then
            # Grant service account access even if we're not creating/updating the secret
            gcloud secrets add-iam-policy-binding "$es_api_key_secret" \
                --member="serviceAccount:$sa_email" \
                --role="roles/secretmanager.secretAccessor" \
                --condition=None 2>/dev/null || log_info "Service account already has access to $es_api_key_secret"
        else
            log_warn "Elasticsearch API key secret does not exist: $es_api_key_secret. You'll need to create it manually or re-run with --elasticsearch-api-key"
        fi
    fi

    # API key for authentication
    # If not provided, try to fetch from the base api-key secret (for creating prod from stage)
    if [ -z "$API_KEY" ] && [ "$ENVIRONMENT" = "prod" ]; then
        if gcloud secrets describe "api-key" > /dev/null 2>&1; then
            log_info "Fetching API key from existing 'api-key' secret..."
            API_KEY=$(gcloud secrets versions access latest --secret="api-key" 2>/dev/null)
            if [ -n "$API_KEY" ]; then
                log_info "Successfully fetched API key from Secret Manager"
            fi
        fi
    fi

    if [ -n "$API_KEY" ]; then
        if ! gcloud secrets describe "$api_key_secret" > /dev/null 2>&1; then
            echo -n "$API_KEY" | gcloud secrets create "$api_key_secret" --data-file=-
            log_info "API key secret created: $api_key_secret"
        else
            log_info "API key secret already exists: $api_key_secret. Updating..."
            echo -n "$API_KEY" | gcloud secrets versions add "$api_key_secret" --data-file=-
            log_info "API key secret updated: $api_key_secret"
        fi

        # Grant service account access to api-key
        gcloud secrets add-iam-policy-binding "$api_key_secret" \
            --member="serviceAccount:$sa_email" \
            --role="roles/secretmanager.secretAccessor" \
            --condition=None
    else
        log_warn "API key not provided. Skipping secret creation."
        log_info "Ensuring service account has access to existing secret..."
        if gcloud secrets describe "$api_key_secret" > /dev/null 2>&1; then
            gcloud secrets add-iam-policy-binding "$api_key_secret" \
                --member="serviceAccount:$sa_email" \
                --role="roles/secretmanager.secretAccessor" \
                --condition=None 2>/dev/null || log_info "Service account already has access to $api_key_secret"
        else
            log_warn "API key secret does not exist: $api_key_secret. You'll need to create it manually or re-run with --api-key"
        fi
    fi

    log_info "Secret setup complete"
}

setup_perspective_secret() {
    log_info "Setting up Perspective API key secret..."

    local perspective_secret
    perspective_secret="$(get_perspective_api_key_secret)"
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    if [ -n "$GE_PERSPECTIVE_API_KEY" ]; then
        if ! gcloud secrets describe "$perspective_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            echo -n "$GE_PERSPECTIVE_API_KEY" | gcloud secrets create "$perspective_secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "Perspective API key secret created: $perspective_secret"
        else
            echo -n "$GE_PERSPECTIVE_API_KEY" | gcloud secrets versions add "$perspective_secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "Perspective API key secret updated: $perspective_secret"
        fi
    else
        if gcloud secrets describe "$perspective_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            log_info "Perspective API key secret already exists: $perspective_secret"
        else
            log_warn "Perspective API key not provided and secret does not exist: $perspective_secret"
            log_warn "Run with --perspective-api-key '<key>' to create it, or create manually:"
            log_warn "  echo -n '<key>' | gcloud secrets create $perspective_secret --data-file=- --project=$PROJECT_ID"
        fi
    fi

    gcloud secrets add-iam-policy-binding "$perspective_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $perspective_secret"
}

setup_anthropic_secret() {
    log_info "Setting up Anthropic API key secret..."

    local anthropic_secret
    anthropic_secret="$(get_anthropic_api_key_secret)"
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    if [ -n "$GE_ANTHROPIC_API_KEY" ]; then
        if ! gcloud secrets describe "$anthropic_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            echo -n "$GE_ANTHROPIC_API_KEY" | gcloud secrets create "$anthropic_secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "Anthropic API key secret created: $anthropic_secret"
        else
            echo -n "$GE_ANTHROPIC_API_KEY" | gcloud secrets versions add "$anthropic_secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "Anthropic API key secret updated: $anthropic_secret"
        fi
    else
        if gcloud secrets describe "$anthropic_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            log_info "Anthropic API key secret already exists: $anthropic_secret"
        else
            log_warn "Anthropic API key not provided and secret does not exist: $anthropic_secret"
            log_warn "Run with --anthropic-api-key '<key>' to create it, or create manually:"
            log_warn "  echo -n '<key>' | gcloud secrets create $anthropic_secret --data-file=- --project=$PROJECT_ID"
        fi
    fi

    gcloud secrets add-iam-policy-binding "$anthropic_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $anthropic_secret"
}

setup_posthog_secret() {
    log_info "Setting up PostHog API key secret..."

    local posthog_secret
    posthog_secret="$(get_posthog_api_key_secret)"
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    if [ -n "$GE_POSTHOG_API_KEY" ]; then
        if ! gcloud secrets describe "$posthog_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            echo -n "$GE_POSTHOG_API_KEY" | gcloud secrets create "$posthog_secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "PostHog API key secret created: $posthog_secret"
        else
            echo -n "$GE_POSTHOG_API_KEY" | gcloud secrets versions add "$posthog_secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "PostHog API key secret updated: $posthog_secret"
        fi
    else
        if gcloud secrets describe "$posthog_secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            log_info "PostHog API key secret already exists: $posthog_secret"
        else
            log_warn "PostHog API key not provided and secret does not exist: $posthog_secret"
            log_warn "Run with --posthog-api-key '<key>' to create it, or create manually:"
            log_warn "  echo -n '<key>' | gcloud secrets create $posthog_secret --data-file=- --project=$PROJECT_ID"
        fi
    fi

    gcloud secrets add-iam-policy-binding "$posthog_secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $posthog_secret"
}

setup_posthog_secret_key_secret() {
    # The project's secret API key with read access to feature flags (PostHog
    # Settings -> Project), so the api evaluates flags in process instead of
    # calling PostHog on every feed request. Required by deploy.sh.
    local secret="posthog-secret-key-$ENVIRONMENT"
    local sa_email="api-runner-$ENVIRONMENT@$PROJECT_ID.iam.gserviceaccount.com"

    if [ -n "$GE_POSTHOG_SECRET_KEY" ]; then
        if ! gcloud secrets describe "$secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
            echo -n "$GE_POSTHOG_SECRET_KEY" | gcloud secrets create "$secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "PostHog secret key secret created: $secret"
        else
            echo -n "$GE_POSTHOG_SECRET_KEY" | gcloud secrets versions add "$secret" \
                --data-file=- --project="$PROJECT_ID"
            log_info "PostHog secret key secret updated: $secret"
        fi
    elif gcloud secrets describe "$secret" --project="$PROJECT_ID" > /dev/null 2>&1; then
        log_info "PostHog secret key secret already exists: $secret"
    else
        log_warn "PostHog secret key not provided and secret does not exist: $secret"
        log_warn "Run with --posthog-secret-key '<key>' to create it; deploys require it."
    fi

    gcloud secrets add-iam-policy-binding "$secret" \
        --member="serviceAccount:$sa_email" \
        --role="roles/secretmanager.secretAccessor" \
        --condition=None > /dev/null 2>&1 || log_info "Service account already has access to $secret"
}

_setup_bsky_secret() {
    local secret_name="$1"
    local password="$2"
    local label="$3"
    local flag="$4"

    if [ -n "$password" ]; then
        if ! gcloud secrets describe "$secret_name" --project="$PROJECT_ID" > /dev/null 2>&1; then
            echo -n "$password" | gcloud secrets create "$secret_name" \
                --data-file=- --project="$PROJECT_ID"
            log_info "$label secret created: $secret_name"
        else
            echo -n "$password" | gcloud secrets versions add "$secret_name" \
                --data-file=- --project="$PROJECT_ID"
            log_info "$label secret updated: $secret_name"
        fi
    else
        if gcloud secrets describe "$secret_name" --project="$PROJECT_ID" > /dev/null 2>&1; then
            log_info "$label secret already exists: $secret_name"
        else
            log_warn "$label password not provided and secret does not exist: $secret_name"
            log_warn "Run with $flag '<password>' to create it, or create manually:"
            log_warn "  echo -n '<password>' | gcloud secrets create $secret_name --data-file=- --project=$PROJECT_ID"
        fi
    fi
}

setup_bsky_secret() {
    log_info "Setting up Bluesky app password secrets..."

    local bsky_secret="bsky-app-password"
    if [ "$ENVIRONMENT" = "prod" ]; then
        bsky_secret="bsky-app-password-prod"
    fi
    _setup_bsky_secret "$bsky_secret" "$BSKY_APP_PASSWORD" \
        "Bluesky app password" "--bsky-app-password"

    # The notifications account that publishes UX posts (issue #404). Read only by
    # scripts/deploy.sh and scripts/manage_ux_posts.py on a developer machine, never
    # by the running service, so it gets no secretAccessor binding for the runner.
    # One account serves both environments, hence the fixed -prod name.
    _setup_bsky_secret "bsky-app-password-notify-prod" "$NOTIFY_BSKY_APP_PASSWORD" \
        "Notifications-account app password" "--notify-bsky-app-password"
}


setup_feed_probe_cloud_scheduler() {
    log_info "Setting up Cloud Scheduler feed probes for $ENVIRONMENT..."

    # Resolve the Cloud Run service URL for this environment.
    # Feed probes are direct unauthenticated HTTP GETs — no Cloud Run Job needed.
    local service_url
    service_url=$(gcloud run services describe "greenearth-api-$ENVIRONMENT" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --format="value(status.url)" 2>/dev/null)

    if [ -z "$service_url" ]; then
        log_warn "Could not resolve service URL for greenearth-api-$ENVIRONMENT — skipping feed probe scheduler setup"
        log_warn "Deploy the API first, then re-run gcp_setup.sh"
        return 0
    fi

    local probe_secret_name
    probe_secret_name="$(get_probe_secret)"
    local probe_secret_value
    probe_secret_value=$(gcloud secrets versions access latest \
        --secret="$probe_secret_name" --project="$PROJECT_ID" 2>/dev/null)

    if [ -z "$probe_secret_value" ]; then
        log_warn "Could not read probe secret $probe_secret_name — run ensure_probe_secret first"
        return 0
    fi

    local generator_did="did:plc:wrmpulygwvuhjn2c3jbalgqj"
    local schedule="* * * * *"
    # All three public feeds (public=True in feeds.py)
    local public_feeds=("random" "your-feed" "best-of-friends")

    for feed_rkey in "${public_feeds[@]}"; do
        local job_name="feed-probe-${feed_rkey}-${ENVIRONMENT}"
        local uri="${service_url}/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://${generator_did}/app.bsky.feed.generator/${feed_rkey}&limit=30"
        local description="Per-minute feed probe for ${feed_rkey} (${ENVIRONMENT}) — latency signal in Cloud Monitoring"

        log_info "Configuring feed probe: $job_name"

        if ! gcloud scheduler jobs describe "$job_name" --location="$REGION" --project="$PROJECT_ID" > /dev/null 2>&1; then
            gcloud scheduler jobs create http "$job_name" \
                --location="$REGION" \
                --project="$PROJECT_ID" \
                --schedule="$schedule" \
                --uri="$uri" \
                --http-method=GET \
                --headers="X-Probe-Secret=$probe_secret_value" \
                --description="$description"
            log_info "Cloud Scheduler feed probe created: $job_name"
        else
            gcloud scheduler jobs update http "$job_name" \
                --location="$REGION" \
                --project="$PROJECT_ID" \
                --schedule="$schedule" \
                --uri="$uri" \
                --http-method=GET \
                --update-headers="X-Probe-Secret=$probe_secret_value" \
                --description="$description"
            log_info "Cloud Scheduler feed probe updated: $job_name"
        fi
    done
}

# Hourly trigger for the followed-users refresh job (api#453), which deploy.sh
# creates from the deployed api image. Paired with the job's 50-minute task
# timeout, so two executions never overlap.
setup_follows_refresh_cloud_scheduler() {
    local job="greenearth-follows-refresh-$ENVIRONMENT"
    local scheduler_job="follows-refresh-$ENVIRONMENT"
    local invoker="21637448064-compute@developer.gserviceaccount.com"
    local uri="https://run.googleapis.com/v2/projects/$PROJECT_ID/locations/$REGION/jobs/$job:run"
    local schedule="0 * * * *"
    local description="Hourly followed-users cache refresh for precompute_artifacts users ($ENVIRONMENT)"

    log_info "Setting up Cloud Scheduler for $job..."
    if ! gcloud run jobs describe "$job" --region="$REGION" --project="$PROJECT_ID" > /dev/null 2>&1; then
        log_warn "Cloud Run Job $job not found — skipping its scheduler setup"
        log_warn "Deploy the API first (it creates the job), then re-run gcp_setup.sh"
        return 0
    fi

    gcloud run jobs add-iam-policy-binding "$job" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --member="serviceAccount:$invoker" \
        --role="roles/run.invoker" > /dev/null

    local verb=update
    if ! gcloud scheduler jobs describe "$scheduler_job" --location="$REGION" --project="$PROJECT_ID" > /dev/null 2>&1; then
        verb=create
    fi
    gcloud scheduler jobs "$verb" http "$scheduler_job" \
        --location="$REGION" \
        --project="$PROJECT_ID" \
        --schedule="$schedule" \
        --uri="$uri" \
        --http-method=POST \
        --oauth-service-account-email="$invoker" \
        --description="$description"
    log_info "Cloud Scheduler job ${verb}d: $scheduler_job"
}

check_vpc_connector() {
    log_info "Checking for VPC connector..."

    local connector_name="ingex-vpc-connector-$ENVIRONMENT"

    if gcloud compute networks vpc-access connectors describe "$connector_name" --region="$REGION" > /dev/null 2>&1; then
        log_info "VPC connector '$connector_name' already exists"
        log_info "API will be able to use this for internal network access"
    else
        log_warn "VPC connector '$connector_name' does not exist"
        log_warn "If you need internal network access (e.g., to Elasticsearch), run:"
        log_warn "  cd ../ingex/ingest && ./scripts/gcp_setup.sh"
        log_warn ""
        log_warn "The API can still be deployed without VPC connector for public-only access"
    fi
}

fetch_elasticsearch_api_key() {
    # Fetch the ES API key from Secret Manager
    # The key is created by ingex's k8s_recreate_api_key.sh
    # API uses the readonly key since it only needs read access to Elasticsearch

    log_info "Fetching Elasticsearch API key from Secret Manager..."

    # Determine secret name based on environment
    # API uses readonly key (separate from ingest's read/write key)
    local es_api_key_secret="elasticsearch-api-key-readonly"
    if [ "$ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-readonly-prod"
    fi

    # Check if the target secret exists
    if gcloud secrets describe "$es_api_key_secret" > /dev/null 2>&1; then
        log_info "Secret '$es_api_key_secret' exists in Secret Manager"
        GE_ELASTICSEARCH_API_KEY=$(gcloud secrets versions access latest --secret="$es_api_key_secret" 2>/dev/null)
        if [ -n "$GE_ELASTICSEARCH_API_KEY" ]; then
            log_info "Successfully fetched ES API key from Secret Manager"
            return 0
        fi
    fi

    log_warn "Could not fetch ES API key from Secret Manager."
    log_warn "Make sure ingex's k8s_recreate_api_key.sh has been run first."
    return 1
}

main() {
    log_info "Starting GCP setup for Green Earth API..."
    log_info "Project: $PROJECT_ID"
    log_info "Region: $REGION"
    log_info "Environment: $ENVIRONMENT"
    echo ""

    check_prerequisites
    validate_config
    setup_gcp_project
    create_service_account
    # The runtime principal must exist before it can receive bucket access.
    ensure_average_user_embedding_bucket_access
    ensure_frontend_deployer_roles
    ensure_firestore_database
    ensure_firestore_api_key_secret
    ensure_inference_api_key_secret_access
    ensure_feed_context_secret
    ensure_oauth_session_key_secret
    ensure_probe_secret
    ensure_load_test_secret

    # Fetch ES API key from K8s unless disabled or already provided
    if [ "$FETCH_ES_KEY" = true ] && [ -z "$GE_ELASTICSEARCH_API_KEY" ]; then
        if ! fetch_elasticsearch_api_key; then
            log_warn "Failed to fetch ES API key. Continuing with setup..."
        fi
    elif [ -n "$GE_ELASTICSEARCH_API_KEY" ]; then
        log_info "Using provided GE_ELASTICSEARCH_API_KEY (skipping K8s fetch)"
    fi

    setup_secrets
    setup_bsky_secret
    setup_perspective_secret
    setup_anthropic_secret
    setup_posthog_secret
    setup_posthog_secret_key_secret
    check_vpc_connector
    setup_feed_probe_cloud_scheduler
    setup_follows_refresh_cloud_scheduler

    echo ""
    log_info "✓ GCP setup complete!"
    echo ""
    log_info "Next steps:"
    log_info "  1. Review and configure secrets in Secret Manager if needed"
    log_info "  2. Ensure inference domain mapping is set up (inference-stage/inference)"
    log_info "     via ../inference-service/scripts/gcp_setup.sh"
    log_info "  3. Run ./scripts/deploy.sh to deploy the API to Cloud Run"
    log_info "  4. Feed probe schedulers: 3 jobs fire every minute to produce latency signal in Cloud Monitoring"
    log_info "  5. Followed-users refresh: runs hourly once deploy.sh has created the job (re-run this script after a first deploy)"
    echo ""
}

# Parse command line arguments
FETCH_ES_KEY=true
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
        --firestore-location)
            FIRESTORE_LOCATION="$2"
            shift 2
            ;;
        --elasticsearch-url)
            GE_ELASTICSEARCH_URL="$2"
            shift 2
            ;;
        --elasticsearch-api-key)
            GE_ELASTICSEARCH_API_KEY="$2"
            shift 2
            ;;
        --api-key)
            API_KEY="$2"
            shift 2
            ;;
        --notify-bsky-app-password)
            NOTIFY_BSKY_APP_PASSWORD="$2"
            shift 2
            ;;
        --bsky-app-password)
            BSKY_APP_PASSWORD="$2"
            shift 2
            ;;
        --perspective-api-key)
            GE_PERSPECTIVE_API_KEY="$2"
            shift 2
            ;;
        --anthropic-api-key)
            GE_ANTHROPIC_API_KEY="$2"
            shift 2
            ;;
        --posthog-api-key)
            GE_POSTHOG_API_KEY="$2"
            shift 2
            ;;
        --posthog-secret-key)
            GE_POSTHOG_SECRET_KEY="$2"
            shift 2
            ;;
        --no-fetch-es-key)
            FETCH_ES_KEY=false
            shift
            ;;
        --help)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "Options:"
            echo "  --project-id ID          GCP project ID (default: greenearth-471522)"
            echo "  --region REGION          GCP region (default: us-east1)"
            echo "  --environment ENV        Environment name (default: stage)"
            echo "  --firestore-location LOC Firestore database location (default: REGION)"
            echo "  --elasticsearch-url URL  Elasticsearch URL (default: INTERNAL_LB_PLACEHOLDER)"
            echo "  --elasticsearch-api-key KEY"
            echo "                           Elasticsearch API key (skips K8s fetch if provided)"
            echo "  --api-key KEY            API key for authentication (stored in Secret Manager)"
            echo "  --bsky-app-password PWD  Bluesky app password (stored in Secret Manager)"
            echo "  --notify-bsky-app-password PWD"
            echo "                           App password for notify.mysky.social, which"
            echo "                           publishes UX posts (stored in Secret Manager)"
            echo "  --perspective-api-key KEY"
            echo "                           Perspective API key (stored in Secret Manager)"
            echo "  --anthropic-api-key KEY  Anthropic API key for LLM query-vector fitting"
            echo "                           (stored in Secret Manager)"
            echo "  --posthog-api-key KEY    PostHog project API key for this environment"
            echo "                           (stored in Secret Manager; stage and prod use separate"
            echo "                           PostHog projects, so pass a different key per environment)"
            echo "  --posthog-secret-key KEY"
            echo "                           PostHog project secret API key (feature-flag read access),"
            echo "                           so the api evaluates flags in process (stored in Secret Manager)"
            echo "  --no-fetch-es-key        Skip fetching ES API key from K8s"
            echo ""
            echo "Existing inference secrets:"
            echo "  inference-api-key-stage / inference-api-key-prod"
            echo "  --help                   Show this help message"
            echo ""
            echo "Examples:"
            echo "  # Setup for staging (fetches ES key from K8s by default):"
            echo "  $0 --environment stage"
            echo ""
            echo "  # Setup for production with manual ES key:"
            echo "  $0 --environment prod --elasticsearch-api-key xxx --no-fetch-es-key"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# Allow tests to source the setup functions without performing cloud mutations.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main
fi
