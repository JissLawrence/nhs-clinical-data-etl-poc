# Azure Data Platform Infrastructure
# Terraform Configuration for Healthcare Organization Clinical Data ETL

terraform {
  required_version = ">= 1.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.0"
    }
  }
  backend "azurerm" {
    resource_group_name  = "rg-terraform-state"
    storage_account_name = "sttfstate"
    container_name       = "tfstate"
    key                  = "clinical-data-platform.tfstate"
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
}

# Variables
variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "location" {
  description = "Azure region"
  type        = string
  default     = "UK South"
}

variable "project_name" {
  description = "Project name"
  type        = string
  default     = "healthcare-clinical-data"
}

# Resource Group
resource "azurerm_resource_group" "main" {
  name     = "rg-${var.project_name}-${var.environment}"
  location = var.location

  tags = {
    Environment = var.environment
    Project     = var.project_name
    ManagedBy   = "Terraform"
  }
}

# Azure Data Lake Storage Gen2
resource "azurerm_storage_account" "datalake" {
  name                     = "st${replace(var.project_name, "-", "")}${var.environment}"
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "ZRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true

  network_rules {
    default_action = "Deny"
    ip_rules       = ["0.0.0.0/0"] # Replace with specific IPs in production
    bypass         = ["AzureServices"]
  }

  tags = azurerm_resource_group.main.tags
}

# Storage Containers for Medallion Architecture
resource "azurerm_storage_data_lake_gen2_filesystem" "bronze" {
  name               = "bronze"
  storage_account_id = azurerm_storage_account.datalake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "silver" {
  name               = "silver"
  storage_account_id = azurerm_storage_account.datalake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "gold" {
  name               = "gold"
  storage_account_id = azurerm_storage_account.datalake.id
}

# Azure Key Vault
resource "azurerm_key_vault" "main" {
  name                = "kv-${var.project_name}-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"

  purge_protection_enabled   = true
  soft_delete_retention_days = 7

  network_acls {
    default_action = "Deny"
    bypass         = "AzureServices"
  }

  tags = azurerm_resource_group.main.tags
}

data "azurerm_client_config" "current" {}

# Key Vault Secrets
resource "azurerm_key_vault_secret" "storage_key" {
  name         = "storage-account-key"
  value        = azurerm_storage_account.datalake.primary_access_key
  key_vault_id = azurerm_key_vault.main.id
}

# Azure Databricks Workspace
resource "azurerm_databricks_workspace" "main" {
  name                = "dbw-${var.project_name}-${var.environment}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "premium"

  tags = azurerm_resource_group.main.tags
}

# Azure Data Factory
resource "azurerm_data_factory" "main" {
  name                = "adf-${var.project_name}-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name

  identity {
    type = "SystemAssigned"
  }

  tags = azurerm_resource_group.main.tags
}

# Linked Service: Azure Data Lake Storage
resource "azurerm_data_factory_linked_service_data_lake_storage_gen2" "main" {
  name                = "ls_datalake_gen2"
  data_factory_id     = azurerm_data_factory.main.id
  service_principal_id = data.azurerm_client_config.current.client_id
  tenant              = data.azurerm_client_config.current.tenant_id
  url                 = azurerm_storage_account.datalake.primary_dfs_endpoint
}

# Linked Service: Azure Databricks
resource "azurerm_data_factory_linked_service_azure_databricks" "main" {
  name            = "ls_databricks"
  data_factory_id = azurerm_data_factory.main.id
  adb_domain      = "https://${azurerm_databricks_workspace.main.workspace_url}"

  existing_cluster_id = var.databricks_cluster_id
}

variable "databricks_cluster_id" {
  description = "Databricks cluster ID"
  type        = string
  default     = ""
}

# Azure Synapse Analytics (Optional)
resource "azurerm_synapse_workspace" "main" {
  name                                 = "syn-${var.project_name}-${var.environment}"
  resource_group_name                  = azurerm_resource_group.main.name
  location                             = azurerm_resource_group.main.location
  storage_data_lake_gen2_filesystem_id = azurerm_storage_data_lake_gen2_filesystem.gold.id
  sql_administrator_login              = "sqladmin"
  sql_administrator_login_password     = random_password.synapse_admin.result

  identity {
    type = "SystemAssigned"
  }

  tags = azurerm_resource_group.main.tags
}

resource "random_password" "synapse_admin" {
  length  = 16
  special = true
}

resource "azurerm_key_vault_secret" "synapse_admin_password" {
  name         = "synapse-admin-password"
  value        = random_password.synapse_admin.result
  key_vault_id = azurerm_key_vault.main.id
}

# Azure Monitor - Log Analytics Workspace
resource "azurerm_log_analytics_workspace" "main" {
  name                = "log-${var.project_name}-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "PerGB2018"
  retention_in_days   = 30

  tags = azurerm_resource_group.main.tags
}

# Application Insights
resource "azurerm_application_insights" "main" {
  name                = "appi-${var.project_name}-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  workspace_id        = azurerm_log_analytics_workspace.main.id
  application_type    = "other"

  tags = azurerm_resource_group.main.tags
}

# RBAC Assignments
resource "azurerm_role_assignment" "adf_storage" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.main.identity[0].principal_id
}

resource "azurerm_role_assignment" "synapse_storage" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_synapse_workspace.main.identity[0].principal_id
}

# Outputs
output "storage_account_name" {
  value       = azurerm_storage_account.datalake.name
  description = "Data Lake Storage Account Name"
}

output "databricks_workspace_url" {
  value       = azurerm_databricks_workspace.main.workspace_url
  description = "Databricks Workspace URL"
}

output "data_factory_name" {
  value       = azurerm_data_factory.main.name
  description = "Data Factory Name"
}

output "synapse_workspace_name" {
  value       = azurerm_synapse_workspace.main.name
  description = "Synapse Workspace Name"
}

output "key_vault_uri" {
  value       = azurerm_key_vault.main.vault_uri
  description = "Key Vault URI"
}
