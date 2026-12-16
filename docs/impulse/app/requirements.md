---
sidebar_position: 2
title: Requirements
---

# Requirements

## Workspace

- **Unity Catalog.**
- **[Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/) with user
  authorization**, so the app can act with the signed-in user's permissions.
- **A SQL warehouse** for the app's queries. Each user can choose another one under Settings.
- **Serverless jobs.** Every report runs as a serverless notebook job.
- **Chat models** for the assistant through [Unity Gateway](https://docs.databricks.com/aws/en/ai-gateway/)
  model services (in [Unity Gateway regions](https://docs.databricks.com/aws/en/resources/feature-region-support)), such as `system.ai.claude-sonnet-5`. The app uses the first Claude Sonnet or GPT
  model service the user can query; each user can choose another one under Settings, which offers the
  preferred model services the user can query. Set the app environment variable `IMPULSE_MODELS` to a
  comma-separated list to change that list and its order, for example to skip a model that needs
  cross-geo processing. To use a custom, external or provisioned throughput model, wrap it in a
  custom model service and add it to `IMPULSE_MODELS`. Legacy serving endpoints aren't supported.
- **Access from serverless compute to PyPI**, or to a Python package repository set up for the
  workspace. The Databricks Apps runtime installs the app's Python dependencies from it, and report
  jobs install `lz4`, the only dependency of the Impulse wheel that comes with the app.

## Data

A silver schema in the Impulse layout: `container_metrics`, `channel_metrics` and `channels`,
optionally `container_tags` and `channel_tags`, as described in
[Silver Layer Schema](/docs/data_model/silver_layer_schema). The Impulse demo data works
unchanged. Other layouts work through the app's [data model](install.md#data-model).

## Permissions

Users need:

- `USE CATALOG` and `USE SCHEMA` on the silver and gold catalogs and schemas, and `SELECT` on the
  silver tables.
- `CREATE TABLE` and `MODIFY` on the gold schema.
- `CAN_USE` on the app's SQL warehouse, or on the one they choose under Settings.
- `EXECUTE` on the chat model service, with `USE CATALOG` and `USE SCHEMA` on its catalog and schema
  (by default all account users have these on `system.ai`).

Report jobs run as the app's service principal. It needs `USE CATALOG`, `USE SCHEMA` and `SELECT`
on the silver data, and additionally `MODIFY` and `CREATE TABLE` on the gold schema; see
[Grant the service principal access](install.md#3-grant-the-service-principal-access).

## Tools for the installation

- Git.
- The [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/), authenticated against
  the workspace. The installation was tested with v1.21.0.

Without them, install the app [from the Databricks UI](install.md#install-from-the-databricks-ui).
Neither Node.js nor Python is needed: the built frontend is part of the repository, and the
Databricks Apps runtime installs the app's Python dependencies.
