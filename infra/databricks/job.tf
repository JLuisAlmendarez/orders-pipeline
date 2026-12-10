# Job de Databricks: cuando Firehose deja archivos nuevos en landing/orders/,
# corre bronze (Auto Loader) y luego `dbt build` en el SQL warehouse.
# Todo en cómputo serverless: solo gasta DBUs mientras corre.
#
# El código vive en el repo; OpenTofu lo sube a la carpeta orders-pipeline de tu usuario
# en el workspace. Si cambias ingest_bronze.py o un modelo de dbt, `make dbx-up` lo actualiza.

data "databricks_current_user" "me" {}

locals {
  workspace_dir = "${data.databricks_current_user.me.home}/orders-pipeline"
  repo          = "${path.module}/../.."

  # Proyecto de dbt sin profiles.yml: en el job, Databricks arma el perfil con el warehouse.
  dbt_files = setunion(
    ["dbt_project.yml"],
    fileset("${local.repo}/dbt", "{models,macros,seeds,tests}/**"),
  )
}

resource "databricks_workspace_file" "ingest_bronze" {
  source = "${local.repo}/spark/jobs/ingest_bronze.py"
  path   = "${local.workspace_dir}/ingest_bronze.py"
}

resource "databricks_workspace_file" "dbt" {
  for_each = local.dbt_files
  source   = "${local.repo}/dbt/${each.value}"
  path     = "${local.workspace_dir}/dbt/${each.value}"
}

resource "databricks_job" "orders" {
  name                = "${var.project}-orders"
  description         = "Bronze con Auto Loader y luego dbt build, al llegar archivos a landing/orders/"
  max_concurrent_runs = 1

  # Si llegan archivos mientras corre, la siguiente corrida espera en cola.
  queue {
    enabled = true
  }

  trigger {
    pause_status = "UNPAUSED"
    file_arrival {
      url = "${local.lake_url}/landing/orders/"
      # Firehose escribe varios archivos seguidos: espera a que deje de escribir.
      wait_after_last_change_seconds    = 120
      min_time_between_triggers_seconds = 120
    }
  }

  # Aviso por correo si falla (reemplaza al aviso de fallos de los DAGs locales).
  email_notifications {
    on_failure = [data.databricks_current_user.me.user_name]
  }

  environment {
    environment_key = "bronze"
    spec {
      client = "2"
    }
  }

  environment {
    environment_key = "dbt"
    spec {
      client       = "2"
      dependencies = ["dbt-core==1.11.17", "dbt-databricks==1.13.1"]
    }
  }

  task {
    task_key        = "bronze"
    environment_key = "bronze"
    timeout_seconds = 1800

    spark_python_task {
      python_file = databricks_workspace_file.ingest_bronze.path
      source      = "WORKSPACE"
      parameters = [
        "--landing", "${local.lake_url}/landing/orders/",
        "--checkpoint", "${local.lake_url}/checkpoints/bronze_orders/",
      ]
    }
  }

  task {
    task_key        = "dbt"
    environment_key = "dbt"
    timeout_seconds = 1800

    depends_on {
      task_key = "bronze"
    }

    dbt_task {
      source            = "WORKSPACE"
      project_directory = "${local.workspace_dir}/dbt"
      warehouse_id      = databricks_sql_endpoint.dbt.id
      catalog           = databricks_catalog.orders.name
      schema            = "default"
      commands          = ["dbt build"]
    }
  }

  depends_on = [databricks_workspace_file.dbt]
}
