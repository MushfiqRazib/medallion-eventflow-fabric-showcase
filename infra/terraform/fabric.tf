# Fabric side: one lakehouse, the notebooks, and the pipelines, all generated from ../../fabric (see `make fabric`).
# Illustrative: written against the microsoft/fabric provider's documented resources, not applied.

data "fabric_workspace" "this" {
  display_name = var.fabric_workspace_name
}

resource "fabric_lakehouse" "this" {
  display_name = "lh_eventflow${local.suffix}"
  workspace_id = data.fabric_workspace.this.id
}

locals {
  notebook_files = fileset("${path.module}/../../fabric/notebooks", "*.py")
  pipeline_files = fileset("${path.module}/../../fabric/pipelines", "*.json")
  main_pipeline  = "pl_hourly_main"
  pipeline_names = { for f in local.pipeline_files : trimsuffix(f, ".json") => f }
}

resource "fabric_notebook" "nb" {
  for_each     = { for f in local.notebook_files : trimsuffix(f, ".py") => f }
  display_name = each.key
  workspace_id = data.fabric_workspace.this.id
  format       = "py"
  definition = {
    "notebook-content.py" = { source = "${path.module}/../../fabric/notebooks/${each.value}" }
  }
}

locals {
  # The committed pipeline JSON carries named placeholders ({{notebook:nb_x}}, {{pipeline:pl_x}}, {{workspace_id}}).
  # Replacing text by *name* keeps nested activities (inside If Conditions) working; replacing by activity *index* does not.
  notebook_replacements = [for k, nb in fabric_notebook.nb : { type = "TextReplace", find = "{{notebook:${k}}}", value = nb.id }]
  workspace_replacement = [{ type = "TextReplace", find = "{{workspace_id}}", value = data.fabric_workspace.this.id }]
}

# Child pipelines first: the main pipeline refers to them by id.
resource "fabric_data_pipeline" "child" {
  for_each     = { for k, f in local.pipeline_names : k => f if k != local.main_pipeline }
  display_name = each.key
  workspace_id = data.fabric_workspace.this.id
  definition = {
    "pipeline-content.json" = {
      source          = "${path.module}/../../fabric/pipelines/${each.value}"
      processing_mode = "Parameters"
      parameters      = concat(local.notebook_replacements, local.workspace_replacement)
    }
  }
}

resource "fabric_data_pipeline" "main" {
  display_name = local.main_pipeline
  workspace_id = data.fabric_workspace.this.id
  definition = {
    "pipeline-content.json" = {
      source          = "${path.module}/../../fabric/pipelines/${local.main_pipeline}.json"
      processing_mode = "Parameters"
      parameters = concat(
        local.notebook_replacements,
        local.workspace_replacement,
        [for k, p in fabric_data_pipeline.child : { type = "TextReplace", find = "{{pipeline:${k}}}", value = p.id }],
      )
    }
  }
}
