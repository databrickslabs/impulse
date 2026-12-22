---
sidebar_position: 3
title: Install
---

# Install

Check the [requirements](requirements.md) first. The commands run on your machine with the
Databricks CLI authenticated against the workspace; `-p <profile>` selects the CLI profile. To
install without the CLI, see [Install from the Databricks UI](#install-from-the-databricks-ui).

## 1. Get the code

```bash
git clone https://github.com/databrickslabs/impulse.git
cd impulse/apps/adhoc-reporting
```

Use `main` or check out an app release tag (`git checkout adhoc-reporting-vX.Y.Z`); the app is
released separately from the framework's `vX.Y.Z` tags. Either way, `impulse.lock` pins the
Impulse release that report jobs install.

## 2. Deploy

```bash
databricks apps deploy --var warehouse_id=<warehouse id> -p <profile>
```

The command creates the app with its SQL warehouse, user authorization scopes and permissions,
uploads the code, starts the app and prints its URL. Run it again to update the app. The warehouse
id is shown on the warehouse's page in the workspace and by `databricks warehouses list -p <profile>`.
The bundle has these variables:

| Variable | Default | Meaning |
|---|---|---|
| `warehouse_id` | required | SQL warehouse the app runs user queries on |
| `app_name` | `impulse-app` | Name of the app, part of its URL |
| `end_user_group` | `users` | Group that gets `CAN_USE` on the app |

If the workspace only allows app deployments from Git, add `-t github` to the command, also for
later updates. The app then deploys the checked-out commit from GitHub instead of the uploaded
folder, so that commit must be in github.com/databrickslabs/impulse, for example an app release
tag. To switch an app that was deployed without `-t github`, first run
`databricks bundle deployment bind impulse_app <app name> -t github --var warehouse_id=<warehouse id> -p <profile>`.

## 3. Grant the service principal access

Report jobs run as the app's service principal. A catalog or schema owner grants it access once
per silver and gold schema:

```sql
GRANT USE CATALOG ON CATALOG <catalog> TO `<service principal application id>`;
GRANT USE SCHEMA, SELECT ON SCHEMA <catalog>.<silver schema> TO `<service principal application id>`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA <catalog>.<gold schema> TO `<service principal application id>`;
```

The application id is the `service_principal_client_id` in the output of
`databricks apps get impulse-app -p <profile>`. You can also skip this step and grant from the app:
before each run, the Review & run step checks the access of both the user and the service
principal. When the service principal lacks access, the step shows the exact statements to copy,
and **Grant and run** runs them as the signed-in user, if that user may grant them.

## Install from the Databricks UI

Without Git and the CLI, create the app from GitHub in the workspace:

1. Open **Databricks Apps** from the app switcher, click **Create app** and **Create a custom app**,
   and enter a name, for example `impulse-app`.
2. Under **Configure Git repository**, enter `https://github.com/databrickslabs/impulse` with the
   provider **GitHub**, an app release tag `adhoc-reporting-vX.Y.Z` with the reference type
   **Tag**, and the source code path `apps/adhoc-reporting`. Click **Next: Configure**; **Create
   app** on this page skips the next step.
3. Under **Configure**, add the resource **SQL warehouse** with the permission **Can use** and keep
   its resource key `sql-warehouse`. Add the user authorization scopes `sql`, `workspace.workspace`,
   `ai-gateway`, `catalog.catalogs:read`, `catalog.schemas:read` and `catalog.tables:read`.
4. Click **Create app**. The app deploys as soon as its compute is running.
5. Click **Share** and give the group `users` **Can use**.

Then grant the service principal access as in [step 3](#3-grant-the-service-principal-access).
Keep managing an app installed this way in the UI; the deploy command manages only apps it created.

## Data model

Schemas in the Impulse layout need no configuration. Otherwise, edit the shared data model on the
app's **Data model** page. It applies to every user of the app, and everyone who can use the app
can change it. The app keeps it in its service principal's workspace folder, so it changes only
through that page. List only the settings that differ, for example:

```yaml
silver_catalog: main
silver_schema: measurements
tables:
  channels: channel_data
uut:
  key: uut_id
solver_config:
  container_metrics:
    column_name_mapping:
      measurement_id: container_id
```

`solver_config` is passed to the Impulse query engine unchanged (see
[Configuration](/docs/config/configuration)). The page lists every setting with its default and
meaning, and tests the configuration against a schema with your permissions before saving.

## Upgrade

Pull the new version or check out a newer app release tag and run the deploy command again. For an
app installed from the UI, open the menu next to **Deploy** on the app's page, choose **Deploy
using a different source**, and deploy the new tag from Git with the source code path
`apps/adhoc-reporting`. Reports are stored in each user's workspace folder and keep working; each
report job uses the Impulse version pinned by the deployed app.

For an app installed from the UI, also check the release notes for changed user authorization
scopes and update them under **Edit** > **Configure**. For example, an upgrade to model services
needs `ai-gateway` and no longer `model-serving`. The CLI deploy applies the scopes from
`databricks.yml`.
