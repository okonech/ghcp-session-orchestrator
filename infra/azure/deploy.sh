#!/usr/bin/env bash
set -euo pipefail

# One-command deployment of ghcp-mesh Hub to Azure Container Apps (Consumption).
# Builds the container remotely in Azure Container Registry (`az acr build`) by default
# so no local Docker daemon is required.
#
# Required env vars (for recommended github-device auth mode):
#   HUB_GITHUB_OAUTH_CLIENT_ID   - GitHub OAuth App Client ID (Device Flow enabled)
#   HUB_ALLOWED_GITHUB_USER_IDS  - Your GitHub numeric user ID (`gh api /user --jq .id`)
#
# Optional env vars:
#   AZURE_RESOURCE_GROUP   (default: rg-ghcp-mesh)
#   AZURE_LOCATION         (default: eastus2)
#   AZURE_APP_NAME         (default: ghcp-mesh-hub)
#   AZURE_ACR_NAME         (default: auto-generated globally unique ACR name)
#   AZURE_CONTAINER_IMAGE  (if set, skips ACR creation/build and uses this image directly, e.g. ghcr.io/...)
#   AZURE_MIN_REPLICAS     (default: 0; set to 1 for zero cold starts)
#   HUB_SIGNING_SECRET     (default: reused from existing app secret or freshly generated)
#   HUB_AUTH_MODE          (default: github-device)
#   HUB_ALLOWED_GITHUB_LOGINS (optional)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

RG="${AZURE_RESOURCE_GROUP:-rg-ghcp-mesh}"
LOCATION="${AZURE_LOCATION:-eastus2}"
APP_NAME="${AZURE_APP_NAME:-ghcp-mesh-hub}"
MIN_REPLICAS="${AZURE_MIN_REPLICAS:-0}"
COOLDOWN_PERIOD="${AZURE_COOLDOWN_PERIOD:-1800}"
AUTH_MODE="${HUB_AUTH_MODE:-github-device}"
IMAGE_TAG="${AZURE_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || date +%Y%m%d%H%M%S)}"

if ! command -v az >/dev/null 2>&1; then
  echo "Error: Azure CLI ('az') is required. Install from https://aka.ms/installazurecli" >&2
  exit 1
fi

if [[ "${AUTH_MODE}" == "github-device" ]]; then
  if [[ -z "${HUB_GITHUB_OAUTH_CLIENT_ID:-}" && "${HUB_ALLOW_GH_TOKEN_EXCHANGE:-false}" != "true" ]]; then
    echo "Error: Set HUB_GITHUB_OAUTH_CLIENT_ID (Device Flow) or HUB_ALLOW_GH_TOKEN_EXCHANGE=true (for \`ghcp-mesh login --from-gh\`)." >&2
    exit 1
  fi
  if [[ -z "${HUB_ALLOWED_GITHUB_USER_IDS:-}" && -z "${HUB_ALLOWED_GITHUB_LOGINS:-}" ]]; then
    echo "Error: Set HUB_ALLOWED_GITHUB_USER_IDS (recommended: \`gh api /user --jq .id\`)." >&2
    exit 1
  fi
fi

echo "==> Ensuring resource group ${RG} in ${LOCATION}..."
az group create --name "${RG}" --location "${LOCATION}" --output none

ACR_NAME="${AZURE_ACR_NAME:-}"
ACR_RG="${AZURE_ACR_RESOURCE_GROUP:-${RG}}"
CONTAINER_IMAGE="${AZURE_CONTAINER_IMAGE:-}"

if [[ -z "${CONTAINER_IMAGE}" ]]; then
  if [[ -z "${ACR_NAME}" ]]; then
    SUB_HASH="$(az account show --query id -o tsv | tr -d '-' | cut -c1-8)"
    ACR_NAME="acrghcpmesh${SUB_HASH}"
  fi

  echo "==> Ensuring Azure Container Registry ${ACR_NAME} (rg: ${ACR_RG})..."
  if ! az acr show --name "${ACR_NAME}" --resource-group "${ACR_RG}" >/dev/null 2>&1; then
    az acr create \
      --resource-group "${ACR_RG}" \
      --name "${ACR_NAME}" \
      --sku Basic \
      --admin-enabled false \
      --output none
  fi

  echo "==> Building container image remotely in ACR (${ACR_NAME}.azurecr.io/${APP_NAME}:${IMAGE_TAG})..."
  az acr build \
    --registry "${ACR_NAME}" \
    --resource-group "${ACR_RG}" \
    --image "${APP_NAME}:${IMAGE_TAG}" \
    --image "${APP_NAME}:latest" \
    --file "${REPO_ROOT}/Dockerfile" \
    "${REPO_ROOT}"

  CONTAINER_IMAGE="${ACR_NAME}.azurecr.io/${APP_NAME}:${IMAGE_TAG}"
fi

# Generate a persistent signing secret if not explicitly provided.
SIGNING_SECRET="${HUB_SIGNING_SECRET:-}"
if [[ -z "${SIGNING_SECRET}" ]]; then
  SIGNING_SECRET="$(openssl rand -hex 32 2>/dev/null || node -e "console.log(require('crypto').randomBytes(32).toString('hex'))")"
  echo "==> Generated new HUB_SIGNING_SECRET (save it if you want tokens to survive future re-deploys)."
fi

echo "==> Deploying Azure Container App via Bicep..."
DEPLOY_OUTPUT="$(
  az deployment group create \
    --resource-group "${RG}" \
    --template-file "${SCRIPT_DIR}/main.bicep" \
    --parameters \
      appName="${APP_NAME}" \
      containerImage="${CONTAINER_IMAGE}" \
      acrName="${ACR_NAME}" \
      acrResourceGroup="${ACR_RG}" \
      minReplicas="${MIN_REPLICAS}" \
      cooldownPeriod="${COOLDOWN_PERIOD}" \
      hubAuthMode="${AUTH_MODE}" \
      githubOAuthClientId="${HUB_GITHUB_OAUTH_CLIENT_ID:-}" \
      allowedGithubUserIds="${HUB_ALLOWED_GITHUB_USER_IDS:-}" \
      allowedGithubLogins="${HUB_ALLOWED_GITHUB_LOGINS:-}" \
      allowGhTokenExchange="${HUB_ALLOW_GH_TOKEN_EXCHANGE:-false}" \
      hubSigningSecret="${SIGNING_SECRET}" \
      hubDevToken="${HUB_DEV_TOKEN:-}" \
    --query "properties.outputs" \
    --output json
)"

HUB_URL="$(node -e "const o = JSON.parse(process.argv[1]); console.log(o.hubUrl.value);" "${DEPLOY_OUTPUT}")"
MCP_URL="$(node -e "const o = JSON.parse(process.argv[1]); console.log(o.mcpUrl.value);" "${DEPLOY_OUTPUT}")"

echo ""
echo "Deployment complete!"
echo "  Hub URL: ${HUB_URL}"
echo "  MCP URL: ${MCP_URL}"
echo ""
echo "Next steps on each VM:"
echo "  1. ghcp-mesh login --hub ${HUB_URL}"
echo "  2. ghcp-mesh install"
echo "  3. Start Copilot CLI with experimental extensions enabled: copilot --experimental"
