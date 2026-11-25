@description('Azure region for all resources.')
param location string = resourceGroup().location

@description('Base name for the Container App and companion resources (lowercase letters, digits, hyphens).')
param appName string = 'ghcp-mesh-hub'

@description('Full container image reference (e.g., myacr.azurecr.io/ghcp-mesh-hub:latest or ghcr.io/org/ghcp-mesh-hub:latest).')
param containerImage string

@description('Optional existing Azure Container Registry name (without .azurecr.io). When set, a user-assigned managed identity with AcrPull is wired automatically.')
param acrName string = ''

@description('Optional resource group containing the existing ACR (defaults to the deployment resource group).')
param acrResourceGroup string = ''

@description('Minimum replicas (0 scales to zero when no VMs are connected; 1 keeps the hub warm 24/7).')
@minValue(0)
@maxValue(1)
param minReplicas int = 0

@description('Seconds of zero traffic before scaling down to minReplicas (default 1800 = 30 minutes).')
@minValue(60)
@maxValue(3600)
param cooldownPeriod int = 1800

@description('Hub auth mode: "github-device" (recommended) or "dev".')
@allowed(['github-device', 'dev'])
param hubAuthMode string = 'github-device'

@description('GitHub OAuth App Client ID with Device Flow enabled (required when hubAuthMode is github-device).')
param githubOAuthClientId string = ''

@description('Comma-separated immutable GitHub numeric user IDs allowed to authenticate (preferred; get yours via `gh api /user --jq .id`).')
param allowedGithubUserIds string = ''

@description('Optional comma-separated GitHub logins allowed to authenticate.')
param allowedGithubLogins string = ''

@description('Allow `ghcp-mesh login --from-gh` token exchange (keep false unless needed).')
param allowGhTokenExchange bool = false

@description('32+ byte random signing secret for HS256 Hub JWTs.')
@secure()
param hubSigningSecret string

@description('Optional shared dev token (only used when hubAuthMode is "dev").')
@secure()
param hubDevToken string = ''

@description('Optional custom public HTTPS URL (defaults to the Container App FQDN).')
param customPublicUrl string = ''

var uniqueSuffix = uniqueString(resourceGroup().id, appName)
var storageAccountName = toLower('stmesh${take(uniqueSuffix, 18)}')
var logAnalyticsName = 'log-${appName}-${take(uniqueSuffix, 6)}'
var environmentName = 'cae-${appName}'
var fileShareName = 'meshdata'
var effectiveAcrResourceGroup = empty(acrResourceGroup) ? resourceGroup().name : acrResourceGroup

resource logAnalytics 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: logAnalyticsName
  location: location
  properties: {
    sku: {
      name: 'PerGB2018'
    }
    retentionInDays: 30
    features: {
      enableLogAccessUsingOnlyResourcePermissions: true
    }
  }
}

resource storageAccount 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: true
  }
}

resource fileServices 'Microsoft.Storage/storageAccounts/fileServices@2023-05-01' = {
  parent: storageAccount
  name: 'default'
}

resource meshFileShare 'Microsoft.Storage/storageAccounts/fileServices/shares@2023-05-01' = {
  parent: fileServices
  name: fileShareName
  properties: {
    shareQuota: 1
    enabledProtocols: 'SMB'
  }
}

resource managedEnv 'Microsoft.App/managedEnvironments@2025-01-01' = {
  name: environmentName
  location: location
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: logAnalytics.properties.customerId
        sharedKey: logAnalytics.listKeys().primarySharedKey
      }
    }
    workloadProfiles: [
      {
        name: 'Consumption'
        workloadProfileType: 'Consumption'
      }
    ]
    zoneRedundant: false
  }
}

resource envStorage 'Microsoft.App/managedEnvironments/storages@2025-01-01' = {
  parent: managedEnv
  name: fileShareName
  properties: {
    azureFile: {
      accountName: storageAccount.name
      accountKey: storageAccount.listKeys().keys[0].value
      shareName: meshFileShare.name
      accessMode: 'ReadWrite'
    }
  }
}

resource pullIdentity 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: 'id-${appName}-pull'
  location: location
}

module acrPullRole './acr-pull-role.bicep' = if (!empty(acrName)) {
  name: 'acr-pull-role-${take(uniqueSuffix, 8)}'
  scope: resourceGroup(effectiveAcrResourceGroup)
  params: {
    acrName: acrName
    principalId: pullIdentity.properties.principalId
    roleAssignmentName: guid(resourceGroup().id, appName, effectiveAcrResourceGroup, acrName, 'AcrPull')
  }
}

var effectivePublicUrl = empty(customPublicUrl)
  ? 'https://${appName}.${managedEnv.properties.defaultDomain}'
  : customPublicUrl

var baseSecrets = [
  {
    name: 'hub-signing-secret'
    value: hubSigningSecret
  }
]

var allSecrets = empty(hubDevToken)
  ? baseSecrets
  : concat(baseSecrets, [
      {
        name: 'hub-dev-token'
        value: hubDevToken
      }
    ])

var baseEnv = [
  { name: 'HUB_HOST', value: '0.0.0.0' }
  { name: 'HUB_PORT', value: '8080' }
  { name: 'HUB_PUBLIC_URL', value: effectivePublicUrl }
  { name: 'HUB_DB_PATH', value: '/tmp/ghcp-mesh.db' }
  { name: 'HUB_BACKUP_PATH', value: '/mnt/data/ghcp-mesh.db' }
  { name: 'HUB_BACKUP_DEBOUNCE_MS', value: '2500' }
  { name: 'HUB_SQLITE_JOURNAL_MODE', value: 'WAL' }
  { name: 'HUB_AUTH_MODE', value: hubAuthMode }
  { name: 'HUB_GITHUB_OAUTH_CLIENT_ID', value: githubOAuthClientId }
  { name: 'HUB_ALLOWED_GITHUB_USER_IDS', value: allowedGithubUserIds }
  { name: 'HUB_ALLOWED_GITHUB_LOGINS', value: allowedGithubLogins }
  { name: 'HUB_ALLOW_GH_TOKEN_EXCHANGE', value: allowGhTokenExchange ? 'true' : 'false' }
  { name: 'HUB_SIGNING_SECRET', secretRef: 'hub-signing-secret' }
  { name: 'HUB_SSE_PING_INTERVAL_MS', value: '15000' }
  { name: 'HUB_SSE_MAX_DURATION_MS', value: '210000' }
]

var allEnv = empty(hubDevToken)
  ? baseEnv
  : concat(baseEnv, [
      { name: 'HUB_DEV_TOKEN', secretRef: 'hub-dev-token' }
    ])

resource containerApp 'Microsoft.App/containerApps@2025-01-01' = {
  name: appName
  location: location
  identity: !empty(acrName)
    ? {
        type: 'UserAssigned'
        userAssignedIdentities: {
          '${pullIdentity.id}': {}
        }
      }
    : {
        type: 'None'
      }
  dependsOn: [
    envStorage
    acrPullRole
  ]
  properties: {
    managedEnvironmentId: managedEnv.id
    workloadProfileName: 'Consumption'
    configuration: {
      // Single active revision prevents concurrent SQLite writers during rollout.
      activeRevisionsMode: 'Single'
      ingress: {
        external: true
        targetPort: 8080
        transport: 'auto'
        allowInsecure: false
      }
      registries: !empty(acrName)
        ? [
            {
              server: '${acrName}.azurecr.io'
              identity: pullIdentity.id
            }
          ]
        : []
      secrets: allSecrets
    }
    template: {
      containers: [
        {
          name: 'hub'
          image: containerImage
          resources: {
            cpu: json('0.25')
            memory: '0.5Gi'
          }
          env: allEnv
          volumeMounts: [
            {
              volumeName: 'meshdata'
              mountPath: '/mnt/data'
            }
          ]
          probes: [
            {
              type: 'Startup'
              httpGet: {
                path: '/healthz'
                port: 8080
                scheme: 'HTTP'
              }
              initialDelaySeconds: 2
              periodSeconds: 5
              failureThreshold: 12
            }
            {
              type: 'Liveness'
              httpGet: {
                path: '/healthz'
                port: 8080
                scheme: 'HTTP'
              }
              initialDelaySeconds: 15
              periodSeconds: 30
              failureThreshold: 3
            }
          ]
        }
      ]
      volumes: [
        {
          name: 'meshdata'
          storageName: fileShareName
          storageType: 'AzureFile'
          // Match node:24-slim non-root node user (uid=1000, gid=1000).
          mountOptions: 'uid=1000,gid=1000,dir_mode=0755,file_mode=0644,nobrl'
        }
      ]
      scale: {
        minReplicas: minReplicas
        // Single-writer SQLite requires maxReplicas = 1.
        maxReplicas: 1
        cooldownPeriod: cooldownPeriod
      }
    }
  }
}

output hubUrl string = 'https://${containerApp.properties.configuration.ingress.fqdn}'
output mcpUrl string = 'https://${containerApp.properties.configuration.ingress.fqdn}/mcp'
output storageAccountName string = storageAccount.name
output containerAppName string = containerApp.name
