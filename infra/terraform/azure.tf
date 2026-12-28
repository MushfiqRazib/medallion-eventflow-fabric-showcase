# Azure side: the landing zone and the ingestion function. Illustrative: not applied, not validated against a subscription.

locals {
  suffix = var.environment == "prod" ? "" : "-${var.environment}"
  # Production writes to the container root; other environments are prefixed, so one container can never mix them up.
  path_prefix = var.environment == "prod" ? "" : var.environment
  topics      = toset(var.topics)
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${var.name_prefix}${local.suffix}"
  location = var.location
}

resource "azurerm_storage_account" "landing" {
  name                            = "st${var.name_prefix}${var.environment}"
  resource_group_name             = azurerm_resource_group.this.name
  location                        = azurerm_resource_group.this.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
}

resource "azurerm_storage_container" "landing" {
  name                  = "landing"
  storage_account_id    = azurerm_storage_account.landing.id
  container_access_type = "private"
}

resource "azurerm_servicebus_namespace" "this" {
  name                = "sb-${var.name_prefix}${local.suffix}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  sku                 = "Standard"
}

resource "azurerm_servicebus_topic" "topic" {
  for_each     = local.topics
  name         = each.key
  namespace_id = azurerm_servicebus_namespace.this.id
}

resource "azurerm_servicebus_subscription" "ingestion" {
  for_each                                  = local.topics
  name                                      = "eventflow-ingestion"
  topic_id                                  = azurerm_servicebus_topic.topic[each.key].id
  max_delivery_count                        = 10    # after this the broker dead-letters instead of retrying forever
  dead_lettering_on_message_expiration      = true
  lock_duration                             = "PT1M"
}

resource "azurerm_service_plan" "function" {
  name                = "asp-${var.name_prefix}${local.suffix}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  os_type             = "Linux"
  sku_name            = "EP1"
}

resource "azurerm_storage_account" "function" {
  name                     = "stfn${var.name_prefix}${var.environment}"
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
}

resource "azurerm_linux_function_app" "ingestion" {
  name                       = "func-${var.name_prefix}-ingestion${local.suffix}"
  resource_group_name        = azurerm_resource_group.this.name
  location                   = azurerm_resource_group.this.location
  service_plan_id            = azurerm_service_plan.function.id
  storage_account_name       = azurerm_storage_account.function.name
  storage_account_access_key = azurerm_storage_account.function.primary_access_key

  identity {
    type = "SystemAssigned"
  }

  site_config {
    application_stack {
      python_version = "3.11"
    }
  }

  # Identity-based connections: no connection string to leak or rotate.
  app_settings = merge(
    {
      ENVIRONMENT                                          = local.path_prefix
      RAW_CONTAINER                                        = azurerm_storage_container.landing.name
      SERVICEBUS_CONNECTION__fullyQualifiedNamespace       = "${azurerm_servicebus_namespace.this.name}.servicebus.windows.net"
      STORAGE_ACCOUNT_URL                                  = azurerm_storage_account.landing.primary_blob_endpoint
    },
    { for t in local.topics : "SB_TOPIC_${upper(t)}" => t },
    { for t in local.topics : "SB_SUB_${upper(t)}" => azurerm_servicebus_subscription.ingestion[t].name },
  )

  lifecycle {
    # Lesson from go-live: settings are written at creation and owned by the deployment pipeline afterwards. If you
    # later add a topic, add its settings *before* the second apply, or it is silently ignored.
    ignore_changes = [app_settings]
  }
}

resource "azurerm_role_assignment" "function_receives" {
  scope                = azurerm_servicebus_namespace.this.id
  role_definition_name = "Azure Service Bus Data Receiver"
  principal_id         = azurerm_linux_function_app.ingestion.identity[0].principal_id
}

resource "azurerm_role_assignment" "function_writes" {
  scope                = azurerm_storage_account.landing.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_linux_function_app.ingestion.identity[0].principal_id
}

# ---- Temporary: one-off bulk load (go-live baseline). Remove by setting bulk_load_enabled = false. ----

resource "azurerm_servicebus_topic" "full_load" {
  count        = var.bulk_load_enabled ? 1 : 0
  name         = "materials-full-load"
  namespace_id = azurerm_servicebus_namespace.this.id
}

resource "azurerm_servicebus_subscription" "full_load" {
  count              = var.bulk_load_enabled ? 1 : 0
  name               = "eventflow-fullload"
  topic_id           = azurerm_servicebus_topic.full_load[0].id
  max_delivery_count = 10
}

resource "azurerm_linux_function_app" "full_load" {
  count                      = var.bulk_load_enabled ? 1 : 0
  name                       = "func-${var.name_prefix}-fullload${local.suffix}"
  resource_group_name        = azurerm_resource_group.this.name
  location                   = azurerm_resource_group.this.location
  service_plan_id            = azurerm_service_plan.function.id
  storage_account_name       = azurerm_storage_account.function.name
  storage_account_access_key = azurerm_storage_account.function.primary_access_key

  identity {
    type = "SystemAssigned"
  }

  site_config {
    application_stack {
      python_version = "3.11"
    }
  }

  app_settings = {
    ENVIRONMENT                                    = local.path_prefix
    RAW_CONTAINER                                  = azurerm_storage_container.landing.name
    SERVICEBUS_CONNECTION__fullyQualifiedNamespace = "${azurerm_servicebus_namespace.this.name}.servicebus.windows.net"
    SB_TOPIC_FULLLOAD_MATERIALS                    = azurerm_servicebus_topic.full_load[0].name
    SB_SUB_FULLLOAD_MATERIALS                      = azurerm_servicebus_subscription.full_load[0].name
  }
}

resource "azurerm_role_assignment" "full_load_receives" {
  count                = var.bulk_load_enabled ? 1 : 0
  scope                = azurerm_servicebus_namespace.this.id
  role_definition_name = "Azure Service Bus Data Receiver"
  principal_id         = azurerm_linux_function_app.full_load[0].identity[0].principal_id
}

resource "azurerm_role_assignment" "full_load_writes" {
  count                = var.bulk_load_enabled ? 1 : 0
  scope                = azurerm_storage_account.landing.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_linux_function_app.full_load[0].identity[0].principal_id
}
