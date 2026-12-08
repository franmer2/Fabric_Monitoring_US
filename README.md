# Proactive Failure Monitoring in Microsoft Fabric: Detailed Teams and Email Alerts, and a Power BI Report

*By Franck Mercier — December 8, 2026*

![alt text](Pictures/01.png)
> 📸 **[SCREENSHOT 00 — Cover image]** *A "Fabric failure" Teams alert card alongside the Power BI failure report.*

---

## At a glance

Every morning, data teams open the Fabric Monitoring hub to find out what failed overnight. This guide shows you how to get notified **automatically, within minutes of an error**, in Teams and by email, with:

- the **start time** and **error time**, in local time;
- **precise error details**: failed activity, code, full message, and whether the error is retriable;
- the artifact's **location** (workspace and type) and a **direct link** to open it;
- a **Power BI report** showing run and failure history.

The solution covers **pipelines**, **notebooks**, **Dataflows Gen2**, and **semantic model refreshes** across multiple workspaces. It uses only native Fabric components: workspace monitoring, an Eventhouse, a Python notebook, Activator, and Power BI.

**Observed end-to-end delay: approximately 6½ minutes** between a pipeline failure and receipt of the Teams card. Allow 5 to 15 minutes, depending on when the failure occurs within the five-minute cycles.

> ℹ️ Technical names (tables, columns, and functions) are preserved. Executable code examples are reproduced unchanged from the French version, including their original comments, sample data, and diagnostic messages, so that both versions remain consistent with the same test artifacts and screenshots. Alert field identifiers are also unchanged.

---

## Contents

- [Proactive Failure Monitoring in Microsoft Fabric: Detailed Teams and Email Alerts, and a Power BI Report](#proactive-failure-monitoring-in-microsoft-fabric-detailed-teams-and-email-alerts-and-a-power-bi-report)
  - [At a glance](#at-a-glance)
  - [Contents](#contents)
  - [1. Architecture](#1-architecture)
    - [Why use an enrichment notebook?](#why-use-an-enrichment-notebook)
  - [2. Prerequisites and naming conventions](#2-prerequisites-and-naming-conventions)
    - [Prerequisites](#prerequisites)
    - [Naming conventions used](#naming-conventions-used)
  - [3. Step 0: Tenant settings](#3-step-0-tenant-settings)
  - [4. Step 1: Create the monitoring hub](#4-step-1-create-the-monitoring-hub)
  - [5. Step 2: Connect the source workspaces](#5-step-2-connect-the-source-workspaces)
  - [6. Step 3: Verify that telemetry is arriving](#6-step-3-verify-that-telemetry-is-arriving)
  - [7. Step 4: Create test artifacts that fail](#7-step-4-create-test-artifacts-that-fail)
    - [7.1 Pipeline `PL_Test_Fail`: Missing expected file (Caldova_Fresh)](#71-pipeline-pl_test_fail-missing-expected-file-caldova_fresh)
    - [7.2 Notebook `NB_Test_Fail`: Missing file (Caldova_Fresh)](#72-notebook-nb_test_fail-missing-file-caldova_fresh)
    - [7.3 Dataflow Gen2 `DF_Test_Fail`: Data without valid dates (Caldova_FineCheese)](#73-dataflow-gen2-df_test_fail-data-without-valid-dates-caldova_finecheese)
    - [7.4 Semantic model `SM_Test_Fail`: Renamed source table (Caldova_FineCheese)](#74-semantic-model-sm_test_fail-renamed-source-table-caldova_finecheese)
  - [8. Step 5: Eventhouse EH_OpsHub, table, and functions](#8-step-5-eventhouse-eh_opshub-table-and-functions)
  - [9. Step 6: Enrichment notebook NB_Ops_Enrich](#9-step-6-enrichment-notebook-nb_ops_enrich)
    - [Cell 1: Settings](#cell-1-settings)
    - [Cell 2: Helper functions and database discovery](#cell-2-helper-functions-and-database-discovery)
    - [Cell 3: Read completed runs and the failed activity](#cell-3-read-completed-runs-and-the-failed-activity)
    - [Cell 4: Enrich with the error message and link, and write to OpsRuns](#cell-4-enrich-with-the-error-message-and-link-and-write-to-opsruns)
    - [Cell 5: Semantic model refreshes](#cell-5-semantic-model-refreshes)
    - [First run](#first-run)
    - [Schedule the notebook (required)](#schedule-the-notebook-required)
  - [10. Step 7: Activator email and Teams alerts](#10-step-7-activator-email-and-teams-alerts)
    - [10.1 Alert query](#101-alert-query)
    - [10.2 Email rule](#102-email-rule)
    - [10.3 Teams rule](#103-teams-rule)
    - [10.4 Result](#104-result)
  - [11. Step 8: Power BI failure report](#11-step-8-power-bi-failure-report)
    - [11.1 Create the report from the Queryset](#111-create-the-report-from-the-queryset)
    - [11.2 Make the link clickable](#112-make-the-link-clickable)
    - [11.3 Build the pages with Copilot (optional)](#113-build-the-pages-with-copilot-optional)
    - [11.4 Manual finishing touches (about 5 minutes)](#114-manual-finishing-touches-about-5-minutes)
  - [12. Step 9: End-to-end validation](#12-step-9-end-to-end-validation)
  - [13. Bonus: AI-assisted diagnostics (Investigate)](#13-bonus-ai-assisted-diagnostics-investigate)
  - [14. Troubleshooting: Pitfalls we encountered](#14-troubleshooting-pitfalls-we-encountered)
  - [15. Limitations and production readiness](#15-limitations-and-production-readiness)
  - [16. Going further](#16-going-further)
  - [17. Glossary](#17-glossary)
  - [18. References](#18-references)

---

## 1. Architecture

![alt text](Pictures/02.png)
> 📸 **[SCREENSHOT 01 — Architecture diagram]** *The complete flow: source workspaces → hub → NB_Ops_Enrich → OpsRuns → Activator / Power BI.*

```
Source workspaces (Caldova_Fresh, Caldova_FineCheese)
   │  pipelines, notebooks, Dataflows Gen2, semantic models
   ▼
Workspace monitoring ── about 5 min ──► Hub Eventhouse (one KQL database per workspace)
                                                        │
                                                        ▼  every 5 min
                               NB_Ops_Enrich (Python notebook)
                               · 1 row per completed run
                               · failed activity (pipelines)
                               · exact error message (Fabric API)
                               · model refreshes (Power BI API)
                               · direct link to the artifact
                                                        │
                                                        ▼
                                     EH_OpsHub.OpsRuns (history, 365 days)
                                        │                         │
                                        ▼ every 5 min             ▼
                              Activator (ACT_Fabric_Ops)     Power BI report
                              → email + Teams               (RPT_Fabric_Ops)
```

| Component | Purpose | Location |
|---|---|---|
| Workspace monitoring | Collects run events from each source workspace | Each workspace's settings |
| Monitoring hub `Monitoring_item_Caldova_Monitoring` | Centralizes telemetry from all workspaces in an Eventhouse | Caldova_Monitoring |
| Eventhouse `EH_OpsHub` | Enriched history (`OpsRuns`) and KQL functions | Caldova_Monitoring |
| Notebook `NB_Ops_Enrich` | Deduplicates, enriches, and adds a direct link, every 5 min | Caldova_Monitoring |
| Activator `ACT_Fabric_Ops` | Sends an email and Teams alert for each new failure | Caldova_Monitoring |
| Report `RPT_Fabric_Ops` | Shows history, trends, and error details | Caldova_Monitoring |

### Why use an enrichment notebook?

The raw monitoring tables are not enough to produce an actionable alert. Our tests revealed four gaps:

- **The error message may be empty.** For a pipeline *Fail* activity, the activity table's `ErrorCode` and `ErrorMessage` columns were empty. The actual message was available only through the **Fabric API** (the job instance's `failureReason`).
- **A run produces multiple rows** (NotStarted, InProgress, Failed). Without deduplication, an alert is sent at every state.
- **No table provides a direct link** to the artifact.
- **Semantic models do not appear in the jobs table** (`ItemJobEventLogs`). Their refreshes are logged in `SemanticModelLogs`, and the exact error message is available only in the Power BI API's **refresh history**.

The notebook fills these four gaps and writes **one clean row per completed run** to `OpsRuns`. Both the alerts and the report read this table.

---

## 2. Prerequisites and naming conventions

### Prerequisites

| Prerequisite | Details |
|---|---|
| Fabric capacity | A trial capacity is sufficient for monitoring, alerts, and the report. **Copilot in Power BI requires a paid F2 or higher capacity** (see step 8). |
| Fabric administrator | Required to enable two tenant settings (step 0). |
| Workspace administrator | You must be an **administrator** of the hub and each source workspace. |
| Same region | Place the hub and source workspaces on capacities in the **same Azure region**. This guide was validated with all workspaces in the same region. |
| Teams and email | Alert recipients must have a mailbox and Teams access. |

### Naming conventions used

| Item | Name |
|---|---|
| Hub workspace | `Caldova_Monitoring` |
| Source workspaces | `Caldova_Fresh`, `Caldova_FineCheese` |
| Monitoring hub | `Monitoring_item_Caldova_Monitoring` (automatically assigned name) |
| History Eventhouse | `EH_OpsHub` (KQL database `EH_OpsHub`) |
| History table | `OpsRuns` |
| KQL functions | `OpsFailures()`, `OpsRunsReport()` |
| Enrichment notebook | `NB_Ops_Enrich` |
| Activator | `ACT_Fabric_Ops` |
| Alert rules | `ALR_Fabric_Failure_Email`, `ALR_Fabric_Failure_Teams` |
| Report | `RPT_Fabric_Ops` |
| Test lakehouses | `LH_Fresh`, `LH_FineCheese` |
| Test artifacts | `PL_Test_Fail`, `NB_Test_Fail`, `DF_Test_Fail`, `SM_Test_Fail` |

> 💡 All local times in this guide use the `America/Toronto` time zone (Eastern Time). To use another time zone, replace this value in the KQL functions.

---

## 3. Step 0: Tenant settings

Open the **Admin portal** → **Tenant settings** and enable **both** of the following settings:

| Setting | Effect |
|---|---|
| **Workspace admins can turn on monitoring for their workspaces** | Allows workspace administrators to enable monitoring (create the items). |
| **Allow monitoring data collection** | Authorizes data **collection**. Enable it for the entire organization or for a security group. |

![alt text](Pictures/03.png)
> 📸 **[SCREENSHOT 02]** *Admin portal → Tenant settings: "Workspace admins can turn on monitoring for their workspaces" enabled, "Allow monitoring data collection" enabled, then Apply.*

> ⚠️ **The main pitfall in this guide.** If only the first setting is enabled, all the infrastructure is created (hub, Eventhouse, KQL databases), but **no data is collected**. The tables remain empty, the hub settings show **Status: Disabled**, and the only clue is an **"Unable to update diagnostic data collection"** notification. Enable both settings **before** you begin.

After changing a tenant setting, allow a few minutes for it to take effect.

---

## 4. Step 1: Create the monitoring hub

1. Create the **Caldova_Monitoring** workspace on a Fabric capacity.
2. Open **Workspace settings** → **Monitoring** tab.
3. Enable monitoring by creating the monitoring item **in this workspace**.
4. Configure the options as follows:

| Option | Value | Why |
|---|---|---|
| Diagnostic data collection | ✅ Selected | Populates the log tables. |
| AI powered investigations | ✅ Selected | Enables the **Investigate** button (see section 13). |
| Custom endpoint | ❌ Cleared | In preview, it can be enabled **only at creation time**. Decide now; this guide does not require it. |

5. Click **Save**.

![alt text](Pictures/04.png)
> 📸 **[SCREENSHOT 03]** *Caldova_Monitoring → Workspace settings → Monitoring: options before clicking Save.*

**Expected result:** the workspace now contains `Monitoring_item_Caldova_Monitoring` and its components (Eventhouse, KQL database, EventStream, Activator, Operations agent).

![alt text](Pictures/05.png)
> 📸 **[SCREENSHOT 04]** *Caldova_Monitoring item list after creating the hub.*

**Verification:** in Workspace settings → Monitoring, the status must show **Enabled**, with the **Diagnostic data collection** capability.

![alt text](Pictures/06.png)
> 📸 **[SCREENSHOT 05]** *Workspace settings → Monitoring: Status Enabled, Diagnostic data collection.*

> ℹ️ The monitoring item's **Open** button does not open a configuration page. To change the settings, go through **Workspace settings → Monitoring → Manage settings**.
>
> ℹ️ Once the Operations agent is enabled, it cannot be disabled.

---

## 5. Step 2: Connect the source workspaces

Repeat this step for **each** workspace to monitor: Caldova_Fresh, then Caldova_FineCheese.

1. Open the source workspace → **Workspace settings** → **Monitoring**.
2. Enable monitoring and select **Monitoring item in another workspace**.
3. Select **Monitoring_item_Caldova_Monitoring**.
4. Configure the options:
   - **Diagnostic data collection**: ✅ selected;
   - **AI powered investigations**: ✅ selected. Do not clear it, or the Investigate button will disappear for this workspace;
   - **Custom endpoint**: ❌ cleared.
5. Click **Save**.

![alt text](Pictures/07.png)
> 📸 **[SCREENSHOT 06]** *Caldova_Fresh → Workspace settings → Monitoring: "Monitoring item in another workspace" → Monitoring_item_Caldova_Monitoring.*

**Expected result:**

| Where | What appears |
|---|---|
| Source workspace | A local `Monitoring_item_Caldova_Fresh` item (Activator, EventStream, Operations agent). **It has no Eventhouse, which is normal**: the data goes to the hub. |
| Hub Eventhouse | A new KQL database per workspace: `Caldova_Fresh_Monitoring_item_Caldova_Fresh_Database` |

![alt text](Pictures/08.png)
> 📸 **[SCREENSHOT 07]** *Caldova_Fresh: the local Monitoring_item_Caldova_Fresh item.*

![alt text](Pictures/09.png)
> 📸 **[SCREENSHOT 08]** *Hub Eventhouse: one KQL database per connected workspace.*

> ⚠️ **Do not add your own rules to the Activators automatically created** by monitoring. They are managed by the hub. Your rules will go in a dedicated Activator (step 7).
>
> ⚠️ **Monitoring does not backfill history.** Only runs **after** monitoring is enabled are collected. Allow approximately **5 minutes** of ingestion latency.

---

## 6. Step 3: Verify that telemetry is arriving

1. Run any pipeline in a source workspace and wait about 5 to 10 minutes.
2. In Caldova_Monitoring, open the hub's KQL database → **Query with code** (or create a KQL Queryset).
3. List the databases:

```kusto
.show databases
| project DatabaseName
```

4. Query the job logs across all workspaces:

```kusto
union isfuzzy=true
    database("Caldova_Fresh_Monitoring_item_Caldova_Fresh_Database").ItemJobEventLogs,
    database("Caldova_FineCheese_Monitoring_item_Caldova_FineCheese_Database").ItemJobEventLogs
| where Timestamp > ago(1d)
| summarize arg_max(Timestamp, *) by JobInstanceId
| project Timestamp, WorkspaceName, ItemName, ItemKind, JobType, JobInvokeType, JobStatus, JobInstanceId
| order by Timestamp desc
```

![alt text](Pictures/10.png)
> 📸 **[SCREENSHOT 09]** *ItemJobEventLogs query result with at least one run.*

**Values observed during our tests:**

| Column | Values |
|---|---|
| `ItemKind` | `Pipeline`, `SynapseNotebook`, `DataFlow` (Dataflow Gen2) |
| `JobType` | `Pipeline`, `RunNotebookInteractive` (interactive notebook run, excluded later) |
| `JobInvokeType` | `Manual`, `Scheduled` |
| `JobStatus` | `NotStarted` → `InProgress` → `Failed` (or a success status) |
| `JobInstanceId` | Identical across all states of the same run. `JobEndTime` is populated only in the final row. |

> ℹ️ **Semantic models do not appear in `ItemJobEventLogs`.** Their refreshes are logged in the `SemanticModelLogs` table in the same database. Notebook cell 5 (step 6) handles them.

> 💡 **If all the tables are empty**, run `.show tables details`: 0 rows everywhere almost always means that **Allow monitoring data collection** is disabled (step 0).

---

## 7. Step 4: Create test artifacts that fail

To validate the flow, you need **realistic, reproducible** failures. The four artifacts below simulate common incidents: a missing expected file, data without valid dates, and a renamed source table used by a semantic model.

### 7.1 Pipeline `PL_Test_Fail`: Missing expected file (Caldova_Fresh)

**Preparation:** create the **LH_Fresh** lakehouse and an empty `Files/landing` folder.

Create the **PL_Test_Fail** pipeline. In the pipeline's **Variables** tab, add a **String** variable named `v_FileName`.

| # | Activity | Type | Settings |
|---|---|---|---|
| 1 | `SET_FileName` | Set variable | Variable `v_FileName` = expression below (A) |
| 2 | `GM_CheckFile` | Get Metadata | Connection: **LH_Fresh**. Root folder: **Files**. Folder: `landing`. File name: `@variables('v_FileName')`. Field list: **Exists** |
| 3 | `If_FileMissing` | If Condition | Expression (B) |
| 3a | `FAIL_FileMissing` | Fail (**True** branch) | Error code: `FILE_MISSING_001`. Message: expression (C) |
| 3b | `Wait1` | Wait (**False** branch) | 1 second |

**(A) Expected file name:**

```
@concat('ventes_', formatDateTime(utcNow(), 'yyyyMMdd'), '.csv')
```

**(B) Condition:**

```
@not(activity('GM_CheckFile').output.exists)
```

**(C) Error message:**

```
@concat('Fichier attendu absent : Files/landing/', variables('v_FileName'), ' | Pipeline : ', pipeline().PipelineName, ' | RunId : ', pipeline().RunId, ' | Verifie a (UTC) : ', utcNow())
```

To edit the If Condition's True branch, click the branch's pencil icon: a nested canvas opens.

![alt text](Pictures/11.png)
> 📸 **[SCREENSHOT 10]** *PL_Test_Fail canvas: SET_FileName → GM_CheckFile → If_FileMissing.*

![alt text](Pictures/12.png)
> 📸 **[SCREENSHOT 11]** *True branch: Fail activity with code FILE_MISSING_001 and the dynamic message.*

> ⚠️ **Two common pitfalls:**
> - Activity names are **case-sensitive** in expressions: `activity('GM_CheckFile')` will not find an activity named `GM_Checkfile`.
> - `pipeline().PipelineName` returns the pipeline's **name**; `pipeline().Pipeline` returns its **ID**.

Save and run the pipeline (**Run**). It should fail on `FAIL_FileMissing`.

![alt text](Pictures/13.png)
> 📸 **[SCREENSHOT 12]** *Monitoring hub: PL_Test_Fail with status Failed.*

### 7.2 Notebook `NB_Test_Fail`: Missing file (Caldova_Fresh)

Create a **Python** notebook, attach **LH_Fresh** as the default lakehouse, and paste:

```python
import os
from datetime import datetime, timezone

chemin = f"/lakehouse/default/Files/landing/clients_{datetime.now(timezone.utc):%Y%m%d}.csv"

if not os.path.exists(chemin):
    raise FileNotFoundError(f"FILE_MISSING_002 - Fichier attendu absent : {chemin}")

print("Fichier présent :", chemin)
```

> ⚠️ **Do not test by running the cell manually: schedule the notebook or run it from a pipeline.** An interactive run appears as **Stopped** (JobType `RunNotebookInteractive`), not Failed. The solution deliberately excludes it. Trigger the notebook with a **schedule** (**…** menu → **Schedule**, for example every 10 minutes), then disable the schedule after the first failure. You can also call it from a pipeline.

![alt text](Pictures/15.png)
> 📸 **[SCREENSHOT 13]** *Monitoring hub: scheduled NB_Test_Fail run with status Failed.*

### 7.3 Dataflow Gen2 `DF_Test_Fail`: Data without valid dates (Caldova_FineCheese)

This dataflow simulates an incoming batch of cheese. A **quality check** verifies that every row has a valid production date. If a date is missing, the refresh stops with an explicit code and message rather than loading incomplete data.

This is a **two-phase** process, because **you cannot configure a destination for a query that is returning an error**:
1. a successful first run, which lets you configure the destination;
2. enabling the error.

**Phase 1: Successful run**

1. In Caldova_FineCheese, create the **LH_FineCheese** lakehouse.
2. **New item** → **Dataflow Gen2** → name **DF_Test_Fail** (keep the CI/CD option if offered).
3. **Get data** → **Blank query**, then paste:

```powerquery
let
    // Mettre à true pour simuler un fichier avec des dates manquantes ou invalides
    SimulateFailure = false,

    Source = #table(
        type table [LotId = text, Fromage = text, DateProduction = text, PoidsKg = number],
        {
            {"L-001", "Brie",      "2026-12-01", 12.5},
            {"L-002", "Camembert", "2026-12-02",  8.2},
            {"L-003", "Oka",       if SimulateFailure then "" else "2026-12-03", 15.0},
            {"L-004", "Cheddar",   if SimulateFailure then "2026-13-45" else "2026-12-03", 20.0}
        }),

    // Conversion contrôlée : une date absente ou invalide donne null
    WithDate = Table.AddColumn(Source, "DateProd",
        each try Date.FromText([DateProduction], [Format = "yyyy-MM-dd", Culture = "en-US"]) otherwise null,
        type nullable date),

    InvalidRows = Table.SelectRows(WithDate, each [DateProd] = null),
    InvalidCount = Table.RowCount(InvalidRows),

    Result =
        if InvalidCount > 0 then
            error Error.Record(
                "DATE_INVALID_001",
                "Controle qualite echoue : " & Text.From(InvalidCount)
                    & " ligne(s) sans date de production valide. Lots : "
                    & Text.Combine(InvalidRows[LotId], ", ")
                    & " | Dataflow : DF_Test_Fail | Espace : Caldova_FineCheese",
                [Controle = "DateProduction", NbLignes = InvalidCount])
        else
            Table.RemoveColumns(WithDate, {"DateProduction"})
in
    Result
```

4. Rename the query **Lots_Fromage**. The preview should show 4 rows.
5. **Data destination** → **Lakehouse** → **LH_FineCheese** → **New table** `Lots_Fromage`. Select **Update method: Replace**, confirm the mapping, then **Save settings**.
6. **Save and run.** The refresh history should show **Succeeded**.

![alt text](Pictures/14.png)
> 📸 **[SCREENSHOT 14]** *Dataflow Gen2 editor: Lots_Fromage query and configured LH_FineCheese destination.*

**Phase 2: Trigger the failure**

1. Replace `SimulateFailure = false` with **`SimulateFailure = true`**.
2. The preview shows error **DATE_INVALID_001**. This is intentional: save anyway.
3. **Save and run.** The history should show **Failed**, with the message *"Controle qualite echoue : 2 ligne(s) sans date de production valide. Lots : L-003, L-004"* (quality check failed: 2 rows without a valid production date; batches L-003 and L-004).

![alt text](Pictures/16.png)
> 📸 **[SCREENSHOT 15]** *DF_Test_Fail refresh history: Failed with the DATE_INVALID_001 message.*

> 💡 After testing, set `SimulateFailure = false` again to stop the alerts.

### 7.4 Semantic model `SM_Test_Fail`: Renamed source table (Caldova_FineCheese)

This test simulates a common incident: a table **renamed or deleted upstream**, breaking a **Direct Lake** semantic model refresh. Everything is done in the portal.

**Preparation: The source table**

1. Create a local file named `sm_test_lots.csv`:

```csv
LotId,Fromage,DateProd,Poids_kg
L-001,Brie,2026-11-28,12.5
L-002,Camembert,2026-11-29,8.2
L-003,Cheddar,2026-11-30,20.0
```

2. In **LH_FineCheese** → **Files** → **Upload** → **Upload files** → select the file.
3. On the file: **…** menu → **Load to Tables** → **New table** → name `sm_test_lots` → **Load**.

**Phase 1: Model and successful refresh**

1. In LH_FineCheese, click **New semantic model** → name **SM_Test_Fail**, workspace **Caldova_FineCheese** → select `sm_test_lots` → **Confirm**.
2. In the workspace, open SM_Test_Fail's **…** menu → **Refresh now**.
3. **…** menu → **Settings** → **Refresh history**: the status should be **Completed**.

![alt text](Pictures/SM_01.png)
> 📸 **[SCREENSHOT 16]** *SM_Test_Fail → Refresh history: Completed refresh (phase 1).*

**Phase 2: Trigger the failure**

1. In LH_FineCheese → **Tables** → `sm_test_lots` → **…** → **Rename** → `sm_test_lots_old`.
2. On SM_Test_Fail: **Refresh now**.
3. **Refresh history** should show **Failed**, with a message such as *"We cannot access the source Delta table 'sm_test_lots'… Either the source Delta table does not exist, or you don't have access permissions"*.

![alt text](Pictures/SM_02.png)
> 📸 **[SCREENSHOT 17]** *SM_Test_Fail → Refresh history: multiple Failed rows and the message "We cannot access the source Delta table…" (phase 2).*

> ⚠️ **Multiple failures from a single click are normal.** As long as the table is missing, Direct Lake retries automatically. During our tests, the history recorded **10 failures in 90 seconds** (approximately one every 10 seconds), all with code `DirectLake_TableNotFound`. The alert query in step 7 groups them into **a single alert per artifact**.

**Verification in the hub (after about 5 minutes):** in the hub's Queryset, run:

```kusto
database("Caldova_FineCheese_Monitoring_item_Caldova_FineCheese_Database").SemanticModelLogs
| where Timestamp > ago(1h)
| where ItemName == "SM_Test_Fail"
| where OperationName == "CommandBegin" or Level =~ "Error"
| project Timestamp, OperationName, Level, Status, Texte = substring(EventText, 0, 300)
| order by Timestamp asc
```

**Expected result:** a `CommandBegin` row whose text contains `<Refresh`, followed by `Error` rows (Level **Error**, Status **Failed**) naming the missing Delta table.

![alt text](Pictures/31.png)
> 📸 **[SCREENSHOT 18]** *SemanticModelLogs query result: a CommandBegin row followed by Error rows.*

> ℹ️ **There is no `CommandEnd` row when a refresh fails**: `Error` rows take its place. A filter on `CommandEnd` alone would therefore miss every failure.
>
> 💡 After testing, rename the table back to `sm_test_lots`, then select **Refresh now**: the status returns to **Completed** and retries stop.

---

## 8. Step 5: Eventhouse EH_OpsHub, table, and functions

Create a **new, dedicated Eventhouse** rather than writing to the hub's Eventhouse. The hub's Eventhouse is managed automatically by monitoring; yours remains under your control (schema, retention, and functions).

1. In **Caldova_Monitoring**: **New item** → **Eventhouse** → **EH_OpsHub**. A KQL database with the same name is created automatically.
2. Open the **EH_OpsHub** database → **Query with code**.
3. Run the commands below **one at a time**: select each block, then **Run**.

**3.1 History table**

```kusto
.create-merge table OpsRuns (
    DetectedUtc: datetime,
    ItemKind: string,
    ItemName: string,
    ItemId: string,
    WorkspaceName: string,
    WorkspaceId: string,
    CapacityId: string,
    JobInstanceId: string,
    JobType: string,
    InvokeType: string,
    Status: string,
    ExecutedById: string,
    StartUtc: datetime,
    EndUtc: datetime,
    DurationSec: real,
    FailedActivity: string,
    FailedActivityType: string,
    FailureType: string,
    ErrorCode: string,
    ErrorMessage: string,
    IsRetriable: bool,
    ItemUrl: string
)
```

> ⚠️ **Column order matters.** The notebook ingests CSV data by position: do not reorder this list.

**3.2 365-day retention**

```kusto
.alter-merge table OpsRuns policy retention softdelete = 365d
```

**3.3 `OpsFailures()` function: Failures in local time (used by alerts)**

```kusto
.create-or-alter function with (folder = "Ops", docstring = "Échecs enrichis en heure locale")
OpsFailures() {
    OpsRuns
    | where Status == "Failed"
    | extend StartLocal = datetime_utc_to_local(StartUtc, "America/Toronto"),
             EndLocal   = datetime_utc_to_local(EndUtc,   "America/Toronto")
}
```

> ℹ️ This function does **not** aggregate. This is intentional: the alert query uses `ingestion_time()`, which works only on unaggregated rows.

**3.4 `OpsRunsReport()` function: Source for the Power BI report**

```kusto
.create-or-alter function with (folder = "Report", docstring = "Source du rapport Power BI")
OpsRunsReport() {
    OpsRuns
    | summarize arg_max(DetectedUtc, *) by JobInstanceId
    | extend StartLocal = datetime_utc_to_local(StartUtc, "America/Toronto"),
             EndLocal   = datetime_utc_to_local(EndUtc,   "America/Toronto")
    | extend DateLocal    = startofday(StartLocal),
             HourLocal    = hourofday(StartLocal),
             IsFailure    = Status == "Failed",
             ShortMessage = iff(strlen(ErrorMessage) > 150,
                                strcat(substring(ErrorMessage, 0, 150), "…"), ErrorMessage)
}
```

![alt text](Pictures/17.png)
> 📸 **[SCREENSHOT 19]** *EH_OpsHub: OpsRuns table and Ops / Report function folders in the explorer.*

---

## 9. Step 6: Enrichment notebook NB_Ops_Enrich

In **Caldova_Monitoring**, create a **Python** notebook (not PySpark) named **NB_Ops_Enrich**, with **5 cells**. It does not need a lakehouse.

### Cell 1: Settings

```python
# ---------- Paramètres ----------
HUB_WS_ID    = "<ID de l'espace Caldova_Monitoring>"   # GUID visible dans l'URL : /groups/<ID>/...
MON_EH_NAME  = "Monitoring_item_Caldova_Monitoring_Eventhouse"   # Eventhouse du hub (vérifier le nom exact)
OPS_EH_NAME  = "EH_OpsHub"
OPS_DB       = "EH_OpsHub"

LOOKBACK_MIN = 1440            # 1440 (24 h) pour la 1re exécution, puis 30

EXCLUDE_JOBTYPES   = ["RunNotebookInteractive"]   # exécutions interactives de notebook
SKIP_SUCCESS_ITEMS = ["NB_Ops_Enrich"]            # ne pas historiser les succès de ces éléments
```

![alt text](Pictures/18.png)
> 📸 **[SCREENSHOT 20]** *Parameter settings.*

### Cell 2: Helper functions and database discovery

```python
import io, csv, json, requests
from datetime import datetime, timezone
import sempy.fabric as fabric
import notebookutils

fab = fabric.FabricRestClient()

def list_all(path):
    """Appel REST Fabric paginé (continuationUri)."""
    out, url = [], path
    while url:
        r = fab.get(url)
        r.raise_for_status()
        j = r.json()
        out += j.get("value", [])
        url = j.get("continuationUri")
    return out

_token = None
def kusto_token(uri):
    global _token
    if _token is None:
        try:
            _token = notebookutils.credentials.getToken("kusto")
        except Exception:
            _token = notebookutils.credentials.getToken(uri)
    return _token

def kql(uri, db, csl, mgmt=False):
    """Exécute une requête (ou une commande de gestion) KQL et renvoie une liste de dict."""
    endpoint = f"{uri}/v1/rest/{'mgmt' if mgmt else 'query'}"
    r = requests.post(
        endpoint,
        headers={"Authorization": f"Bearer {kusto_token(uri)}",
                 "Content-Type": "application/json; charset=utf-8"},
        data=json.dumps({"db": db, "csl": csl}).encode("utf-8"),
        timeout=300)
    if r.status_code >= 400:
        raise RuntimeError(f"KQL {r.status_code} : {r.text[:1500]}")
    t = r.json()["Tables"][0]
    cols = [c["ColumnName"] for c in t["Columns"]]
    return [dict(zip(cols, row)) for row in t["Rows"]]

# Découverte des Eventhouses et des bases KQL du hub
ehs = list_all(f"v1/workspaces/{HUB_WS_ID}/eventhouses")

def eh_info(name):
    eh = next((e for e in ehs if e["displayName"] == name), None)
    if eh is None:
        raise ValueError(f"Eventhouse introuvable : {name}. Disponibles : {[e['displayName'] for e in ehs]}")
    return eh["id"], eh["properties"]["queryServiceUri"]

MON_EH_ID, MON_URI = eh_info(MON_EH_NAME)
_, OPS_URI = eh_info(OPS_EH_NAME)

dbs = list_all(f"v1/workspaces/{HUB_WS_ID}/kqlDatabases")
MON_DBS = sorted(d["displayName"] for d in dbs
                 if (d.get("properties") or {}).get("parentEventhouseItemId") == MON_EH_ID)
print("Bases surveillées :", MON_DBS)

def u(table):
    """Union de la même table sur toutes les bases du hub."""
    return "union isfuzzy=true " + ", ".join(f'database("{d}").{table}' for d in MON_DBS)
```

> 💡 New workspaces connected to the hub are **discovered automatically** at each run: there is nothing to change in the notebook when you add a workspace.

### Cell 3: Read completed runs and the failed activity

```python
if not MON_DBS:
    raise RuntimeError("Aucune base de surveillance trouvée : vérifiez MON_EH_NAME et l'étape 2.")

JOBS_SRC = u("ItemJobEventLogs")
ACT_SRC  = u("FabricDataPipelinesActivityRunsLogs")
EXCL     = json.dumps(EXCLUDE_JOBTYPES)
SKIP     = json.dumps(SKIP_SUCCESS_ITEMS)

Q_JOBS = f"""
{JOBS_SRC}
| where Timestamp > ago({LOOKBACK_MIN}m)
| summarize arg_max(Timestamp, *) by JobInstanceId
| where isnotempty(JobEndTime)
| where JobType !in (dynamic({EXCL}))
| where not(JobStatus != "Failed" and ItemName in (dynamic({SKIP})))
| project ItemKind, ItemName, ItemId = tostring(ItemId), WorkspaceName,
          WorkspaceId = tostring(WorkspaceId), CapacityId = tostring(CapacityId),
          JobInstanceId = tostring(JobInstanceId), JobType, InvokeType = JobInvokeType,
          Status = JobStatus,
          ExecutedById = tostring(column_ifexists("ExecutingPrincipalId", "")),
          StartUtc = JobStartTime, EndUtc = JobEndTime,
          DurationSec = round(todouble(datetime_diff("millisecond", JobEndTime, JobStartTime)) / 1000.0, 1)
"""

# Activité « racine » en échec : on ignore les conteneurs (If, ForEach...) qui échouent par propagation
Q_ACT = f"""
{ACT_SRC}
| where Timestamp > ago({LOOKBACK_MIN + 60}m)
| summarize arg_max(Timestamp, *) by PipelineRunId, ActivityName
| where Status == "Failed"
| where ActivityType !in ("IfCondition", "ForEach", "Until", "Switch")
| summarize arg_min(OperationStartTime, ActivityName, ActivityType, FailureType, ErrorCode, ErrorMessage) by PipelineRunId
| project JobInstanceId = tostring(PipelineRunId), ActivityName, ActivityType, FailureType, ErrorCode, ErrorMessage
"""

jobs = kql(MON_URI, MON_DBS[0], Q_JOBS)

try:
    acts = {a["JobInstanceId"]: a for a in kql(MON_URI, MON_DBS[0], Q_ACT)}
except Exception as e:
    print("Journaux d'activités de pipeline indisponibles :", str(e)[:300])
    acts = {}

seen = {r["JobInstanceId"] for r in kql(OPS_URI, OPS_DB,
        "OpsRuns | where DetectedUtc > ago(3d) | distinct JobInstanceId")}
new_jobs = [j for j in jobs if j["JobInstanceId"] not in seen]
print(f"{len(jobs)} exécutions terminées lues, dont {len(new_jobs)} nouvelles")
```

> ℹ️ Job logs and activity logs are joined on `JobInstanceId` = `PipelineRunId`, after conversion to text (`tostring`), because `PipelineRunId` has type guid.
>
> ℹ️ The `ActivityInput` / `ActivityOutput` columns are **never** read: they may contain sensitive data.

### Cell 4: Enrich with the error message and link, and write to OpsRuns

```python
# Segment d'URL par type d'élément (pour le lien direct)
SEG = {"pipeline": "pipelines", "datapipeline": "pipelines",
       "synapsenotebook": "synapsenotebooks", "notebook": "synapsenotebooks",
       "dataflow": "dataflows-gen2",
       "semanticmodel": "datasets", "dataset": "datasets"}

def item_url(kind, ws, item):
    seg = SEG.get((kind or "").lower().replace(" ", ""))
    if seg is None:   # type inconnu : lien vers l'espace de travail
        return f"https://app.fabric.microsoft.com/groups/{ws}/list?experience=fabric-developer"
    return f"https://app.fabric.microsoft.com/groups/{ws}/{seg}/{item}?experience=fabric-developer"

def job_error(ws, item, job):
    """Message d'erreur exact via l'API Fabric (failureReason)."""
    try:
        r = fab.get(f"v1/workspaces/{ws}/items/{item}/jobs/instances/{job}")
        fr = (r.json() or {}).get("failureReason") or {}
        return fr.get("errorCode"), fr.get("message"), fr.get("isRetriable")
    except Exception as e:
        return "API_ERROR", f"Détail indisponible via l'API : {e}"[:500], None

def sm_error(ws, item):
    """Modèles sémantiques : dernier rafraîchissement (API Power BI)."""
    try:
        v = fabric.PowerBIRestClient().get(
            f"v1.0/myorg/groups/{ws}/datasets/{item}/refreshes?$top=1").json()["value"][0]
        sej = json.loads(v.get("serviceExceptionJson") or "{}")
        return sej.get("errorCode"), sej.get("errorDescription") or json.dumps(sej)[:2000], None
    except Exception as e:
        return "API_ERROR", f"Détail indisponible via l'API : {e}"[:500], None

COLS = ["DetectedUtc", "ItemKind", "ItemName", "ItemId", "WorkspaceName", "WorkspaceId", "CapacityId",
        "JobInstanceId", "JobType", "InvokeType", "Status", "ExecutedById", "StartUtc", "EndUtc", "DurationSec",
        "FailedActivity", "FailedActivityType", "FailureType", "ErrorCode", "ErrorMessage", "IsRetriable", "ItemUrl"]

now = datetime.now(timezone.utc).isoformat()
rows = []
for j in new_jobs:
    r = dict(j, DetectedUtc=now, ItemUrl=item_url(j["ItemKind"], j["WorkspaceId"], j["ItemId"]))
    if (j["Status"] or "").lower() in ("failed", "cancelled"):
        a = acts.get(j["JobInstanceId"], {})
        r.update(FailedActivity=a.get("ActivityName"), FailedActivityType=a.get("ActivityType"),
                 FailureType=a.get("FailureType"))
        kind = (j["ItemKind"] or "").lower()
        code, msg, retri = (sm_error(j["WorkspaceId"], j["ItemId"]) if kind in ("semanticmodel", "dataset")
                            else job_error(j["WorkspaceId"], j["ItemId"], j["JobInstanceId"]))
        r.update(ErrorCode=code or a.get("ErrorCode"), ErrorMessage=msg or a.get("ErrorMessage"),
                 IsRetriable=retri)
    rows.append(r)

def clean(v):
    if v is None: return ""
    if isinstance(v, bool): return "true" if v else "false"
    return str(v).replace("\r", " ").replace("\n", " ")[:4000]

for i in range(0, len(rows), 200):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    for r in rows[i:i + 200]:
        w.writerow([clean(r.get(c)) for c in COLS])
    kql(OPS_URI, OPS_DB, ".ingest inline into table OpsRuns <|\n" + buf.getvalue(), mgmt=True)

failed = sum(1 for r in rows if (r["Status"] or "").lower() == "failed")
print(f"{len(rows)} lignes ingérées dans OpsRuns, dont {failed} échecs")
```

### Cell 5: Semantic model refreshes

This cell reuses `kql`, `u`, `COLS`, and `clean` from cells 2 through 4. No other cell needs to be changed.

```python
# ---------- Cellule 5 : rafraîchissements de modèles sémantiques ----------
from datetime import timedelta

def to_dt(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None

# 1) Modèles ayant eu un rafraîchissement ou une erreur (tous les espaces du hub)
#    Un échec de rafraîchissement n'a PAS de CommandEnd : on filtre sur CommandBegin et sur Level.
Q_SM = f"""
{u("SemanticModelLogs")}
| where Timestamp > ago({LOOKBACK_MIN}m)
| where (OperationName == "CommandBegin" and EventText has "refresh")
     or Level =~ "Error"
| summarize arg_max(Timestamp, ItemName, WorkspaceName, CapacityId)
    by ItemId = tostring(ItemId), WorkspaceId = tostring(WorkspaceId)
"""
try:
    models = kql(MON_URI, MON_DBS[0], Q_SM)
except Exception as e:
    print("SemanticModelLogs indisponible :", str(e)[:300]); models = []
print(f"{len(models)} modèle(s) avec activité de rafraîchissement")

# 2) Statut et erreur exacts via l'historique des rafraîchissements (API Power BI)
pbi   = fabric.PowerBIRestClient()
since = datetime.now(timezone.utc) - timedelta(minutes=LOOKBACK_MIN + 15)
seen_sm = {r["JobInstanceId"] for r in kql(OPS_URI, OPS_DB,
           "OpsRuns | where DetectedUtc > ago(3d) and ItemKind == 'SemanticModel' | distinct JobInstanceId")}

now, sm_rows = datetime.now(timezone.utc).isoformat(), []
for m in models:
    ws, item = m["WorkspaceId"], m["ItemId"]
    try:
        hist = pbi.get(f"v1.0/myorg/groups/{ws}/datasets/{item}/refreshes?$top=50").json().get("value", [])
    except Exception as e:
        print(f"Historique indisponible pour {m['ItemName']} : {str(e)[:200]}"); continue
    for h in hist:
        st, en = to_dt(h.get("startTime")), to_dt(h.get("endTime"))
        rid = str(h.get("requestId") or h.get("id"))
        if (en is None or en < since or rid in seen_sm
                or h.get("status") not in ("Completed", "Failed", "Cancelled")):
            continue   # en cours, trop ancien ou déjà historisé
        r = dict(DetectedUtc=now, ItemKind="SemanticModel", ItemName=m["ItemName"], ItemId=item,
                 WorkspaceName=m["WorkspaceName"], WorkspaceId=ws, CapacityId=m["CapacityId"],
                 JobInstanceId=rid, JobType="Refresh", InvokeType=h.get("refreshType"),
                 Status=h["status"], StartUtc=st.isoformat(), EndUtc=en.isoformat(),
                 DurationSec=round((en - st).total_seconds(), 1),
                 ItemUrl=f"https://app.fabric.microsoft.com/groups/{ws}/datasets/{item}/details?experience=fabric-developer")
        if h["status"] == "Failed":
            sej = json.loads(h.get("serviceExceptionJson") or "{}")
            r.update(FailureType="RefreshFailed", ErrorCode=sej.get("errorCode"),
                     ErrorMessage=sej.get("errorDescription") or json.dumps(sej))
        sm_rows.append(r)

# 3) Écriture dans OpsRuns
for i in range(0, len(sm_rows), 200):
    buf = io.StringIO(); w = csv.writer(buf, lineterminator="\n")
    for r in sm_rows[i:i + 200]:
        w.writerow([clean(r.get(c)) for c in COLS])
    kql(OPS_URI, OPS_DB, ".ingest inline into table OpsRuns <|\n" + buf.getvalue(), mgmt=True)

print(f"{len(sm_rows)} rafraîchissement(s) ingéré(s), dont "
      f"{sum(r['Status'] == 'Failed' for r in sm_rows)} échec(s)")
```

**How this cell works**

| Step | Source | Purpose |
|---|---|---|
| 1. Detection | `SemanticModelLogs` (hub) | Identifies models with a refresh or an error during the `LOOKBACK_MIN` window |
| 2. Details | Power BI API: refresh history | Provides the status (Completed, Failed, Cancelled), trigger type, and exact message (`serviceExceptionJson`) |
| 3. Write | `OpsRuns` | One row per completed refresh, with `ItemKind = "SemanticModel"` and `JobInstanceId` = refresh request ID |

> ℹ️ `Error` rows caused by report queries only trigger a read of the history. Only refreshes actually marked **Failed** in the API are recorded as failures: this broad filter does not introduce false alerts.
>
> ℹ️ `$top=50` covers bursts of Direct Lake retries (approximately one every 10 seconds while a table is missing). Without the parameter, the API returns the latest 60 entries.
>
> ℹ️ `FailedActivity` and `IsRetriable` remain empty for models: these concepts apply only to pipelines and jobs.
>
> ℹ️ The `sm_error` function in cell 4 never runs, because models do not go through `ItemJobEventLogs`. You can leave it in place: it has no effect.

### First run

1. Keep `LOOKBACK_MIN = 1440` and click **Run all**.
2. Cell 2 should display the list of databases (one per connected workspace).
3. Cell 4 should display, for example, **"3 lignes ingérées dans OpsRuns, dont 3 échecs"** (3 rows ingested into OpsRuns, including 3 failures).
4. Cell 5 should display **"1 modèle(s) avec activité de rafraîchissement"** (1 model with refresh activity), followed, for example, by **"10 rafraîchissement(s) ingéré(s), dont 10 échec(s)"** (10 refreshes ingested, including 10 failures), reflecting successive Direct Lake retries.
5. Rerun cells 3 through 5: you should get **"0 nouvelles"** (0 new runs) and **"0 rafraîchissement(s) ingéré(s)"** (0 refreshes ingested). Deduplication is working.

![alt text](Pictures/19.png)
> 📸 **[SCREENSHOT 21]** *Cell 2 output: list of monitored databases.*

![alt text](Pictures/20.png)
> 📸 **[SCREENSHOT 22]** *Cell 4 output: rows ingested into OpsRuns.*

![alt text](Pictures/32.png)
> 📸 **[SCREENSHOT 23]** *Cell 5 output: 1 model with refresh activity, and ingested refreshes.*

Check in EH_OpsHub:

```kusto
OpsFailures()
| project StartLocal, EndLocal, WorkspaceName, ItemName, FailedActivity, FailureType,
          ErrorCode, ErrorMessage, IsRetriable, ItemUrl
```

![alt text](Pictures/21.png)
> 📸 **[SCREENSHOT 24]** *OpsFailures() result: PL_Test_Fail / FAIL_FileMissing / FILE_MISSING_001 with the full message.*

**Expected result for PL_Test_Fail:**

| Column | Expected value |
|---|---|
| FailedActivity | `FAIL_FileMissing` (not `If_FileMissing`) |
| FailureType | `UserError` |
| ErrorCode | `FILE_MISSING_001` (not `API_ERROR`) |
| ErrorMessage | *Operation on target FAIL_FileMissing failed: Fichier attendu absent : Files/landing/ventes_AAAAMMJJ.csv \| Pipeline : PL_Test_Fail \| …* ("Fichier attendu absent" means "Expected file missing"; AAAAMMJJ represents YYYYMMDD) |
| IsRetriable | `false` |
| ItemUrl | Opens the pipeline when clicked |

**Expected result for SM_Test_Fail** (`OpsFailures() | where ItemKind == "SemanticModel"`):

| Column | Expected value |
|---|---|
| ItemKind | `SemanticModel` |
| InvokeType | `OnDemand` (clicking Refresh now), or another type for automatic retries |
| FailureType | `RefreshFailed` |
| ErrorCode | `DirectLake_TableNotFound` |
| ErrorMessage | *We cannot access the source Delta table 'sm_test_lots'…* |
| ItemUrl | Opens the model's details page |

![alt text](Pictures/33.png)
> 📸 **[SCREENSHOT 25]** *OpsFailures() | where ItemKind == "SemanticModel": SM_Test_Fail / RefreshFailed / DirectLake_TableNotFound.*

### Schedule the notebook (required)

Until the notebook is scheduled, `OpsRuns` receives no new rows and **no alerts are sent**.

1. In cell 1, set **`LOOKBACK_MIN = 30`**.
2. In the workspace, open NB_Ops_Enrich's **…** menu → **Schedule**:

| Setting | Value |
|---|---|
| Scheduled run | On |
| Repeat | **By the minute**, every **5** minutes |
| Start / End | Now / a date far in the future |
| Time zone | Your time zone (for example UTC-05:00 Eastern Time) |
| Failure notifications | Yourself or a team: you are notified if enrichment fails |

![alt text](Pictures/22.png)
> 📸 **[SCREENSHOT 26]** *NB_Ops_Enrich Schedule window: every 5 minutes, with failure notifications.*

> ⚠️ **Execution identity.** A scheduled notebook runs under the identity of the person who last created or modified the schedule. This account must have at least the **Viewer** role on **each source workspace**, or you will get `ErrorCode = API_ERROR`. **Monitoring semantic models requires the Contributor role**: the refresh history API requires write permission on the model. The account must also have access to the hub and EH_OpsHub.
>
> ⚠️ **Expiration.** A schedule expires if its owner does not sign in to Fabric for 90 consecutive days.

**Verification:** in the Monitoring hub, filter on NB_Ops_Enrich. A **Succeeded** run should appear approximately every 5 minutes.

---

## 10. Step 7: Activator email and Teams alerts

Create the alerts **from a KQL Queryset**. Activator reruns the query every 5 minutes and sends **one alert per returned row**. The query groups failures by artifact: **1 failed artifact = 1 notification per evaluation**, even during a burst.

### 10.1 Alert query

In EH_OpsHub, open a Queryset and paste:

```kusto
OpsFailures()
| extend IngestedAt = ingestion_time()       // calculé AVANT le regroupement (lignes non agrégées)
| where IngestedAt > ago(5m)                 // seulement les échecs ajoutés depuis le dernier passage
| summarize arg_max(EndUtc, *), NbEchecs = count() by ItemId   // anti-rafale : 1 ligne par artefact
| project
    Artefact      = ItemName,
    Type          = ItemKind,
    Espace        = WorkspaceName,
    Debut         = strcat(format_datetime(StartLocal, 'yyyy-MM-dd HH:mm:ss'), " (HE)"),
    Erreur        = strcat(format_datetime(EndLocal,   'yyyy-MM-dd HH:mm:ss'), " (HE)"),
    Duree         = strcat(tostring(round(DurationSec, 0)), " s"),
    Activite      = iff(isempty(FailedActivity), "—", FailedActivity),
    TypeActivite  = iff(isempty(FailedActivityType), "—", FailedActivityType),
    TypeEchec     = iff(isempty(FailureType), "—", FailureType),
    Code          = ErrorCode,
    Message       = substring(ErrorMessage, 0, 1500),
    Relancable    = iff(IsRetriable == true, "Oui", "Non"),
    Declenchement = InvokeType,
    Lien          = ItemUrl,
    RunId         = JobInstanceId,
    NbEchecs
```

> ℹ️ **Why group the failures?** A Direct Lake model whose source table is missing fails approximately every 10 seconds. Without grouping, each failure would trigger its own Teams card and email. The alert displays the artifact's **latest** failure (times, message, and link) and **NbEchecs**, the number of grouped failures. All rows remain in `OpsRuns`: the report retains the full history.

> 💡 **Test with `ago(1d)` first**: your test failures should appear. Then switch back to **`ago(5m)`** before creating the alert. "No rows to show" is normal with `ago(5m)` when there are no recent failures.

### 10.2 Email rule

Run the query, then click **Add alert** in the ribbon.

| Section | Value |
|---|---|
| Rule name | `ALR_Fabric_Failure_Email` |
| Run query every | **5 minutes** |
| Condition → Check | **On each event** |
| Action | **Email** → To: your address or a distribution list |
| Subject | `🔴 Fabric failure: @Artefact (@Espace) – @Code` |
| Headline | `@Type @Artefact has failed` |
| Notes | Template below |
| Context | Select **all** columns |
| Save location | Workspace **Caldova_Monitoring** → Item: **Create a new item** → `ACT_Fabric_Ops` |

**Notes template:**

```
Start: @Debut | Error: @Erreur | Duration: @Duree
Workspace: @Espace | Trigger: @Declenchement
Failed activity: @Activite (@TypeActivite) | Type: @TypeEchec
Code: @Code | Retriable: @Relancable
Details: @Message
Open artifact: @Lien
RunId: @RunId
Failures grouped in this interval: @NbEchecs
```

> ⚠️ **The pasted-field pitfall.** If you paste this template, the `@Field` references remain **plain text**, and the message will literally display "@Erreur". Each field must become a **gray pill with an ×**. Type **@** and select the field from the list, or use the tag button to the right of the text box.

![alt text](Pictures/23.png)
> 📸 **[SCREENSHOT 27]** *Add rule pane (email): Subject, Headline, and Notes with field pills, and Save location ACT_Fabric_Ops.*

> ⚠️ **Do not save the rule in the hub's Activator** (`Monitoring_item_Caldova_Monitoring_Activator`). Create a dedicated Activator named `ACT_Fabric_Ops`.
>
> ⚠️ **Check the recipient.** An administrator account without a mailbox will not receive anything.

### 10.3 Teams rule

In the **Rules** pane → **Add rule**:

| Section | Value |
|---|---|
| Rule name | `ALR_Fabric_Failure_Teams` |
| Run query every / Check | 5 minutes / On each event |
| Action | **Teams** → **Channel post** (recommended, for example in a `Fabric-Alertes` channel), **Group chat message**, or **Message to individuals** |
| Headline / Notes / Context | Same as the email rule, **reentered using @** |
| Save location | Caldova_Monitoring → **ACT_Fabric_Ops** (⚠️ existing; do not create another one) |

![alt text](Pictures/24.png)
> 📸 **[SCREENSHOT 28]** *Add rule pane (Teams): Headline and Notes with field pills, and Save location ACT_Fabric_Ops.*

> ℹ️ Each rule keeps **its own copy** of the query. If you change the query, update it in both rules (Rules → … → Edit).

### 10.4 Result

![alt text](Pictures/Notifications.png)
> 📸 **[SCREENSHOT 29]** *"Fabric Activator" Teams card: 🔴 Fabric failure: PL_Test_Fail (Caldova_Fresh) – FILE_MISSING_001, with all fields and the link, alongside the received alert email.*

![alt text](Pictures/34.png)
> 📸 **[SCREENSHOT 30]** *Alert for SM_Test_Fail: a single notification despite the burst, with "Failures grouped in this interval: 10".*

| Required information | Alert field |
|---|---|
| Start time | Debut (local time) |
| Error time | Erreur (local time) |
| Error details | Activite, TypeActivite, TypeEchec, Code, Message |
| Location | Espace, Type |
| Direct link | Lien (clickable) |
| Other | Duree, Declenchement, Relancable, RunId, NbEchecs (grouped failures) |

> ℹ️ The **Activation Time** field added by Activator is in **UTC**. This is why the query's times are labeled "(HE)" (the French abbreviation for Eastern Time).
>
> 💡 **During testing**, stop the rules (toggle in the Rules pane) after receiving a few alerts.

---

## 11. Step 8: Power BI failure report

Everything is done **in the Fabric portal**, without Power BI Desktop.

### 11.1 Create the report from the Queryset

1. Open **EH_OpsHub_queryset** (created automatically with the Eventhouse) and verify that the active database is **EH_OpsHub**. In an empty tab, enter `OpsRunsReport()`, then click **Run**. This function, created in step 5 (section 3.4), returns all runs in a report-ready format.
2. Select the query, then click **Power BI report** in the ribbon.
3. Add a visual, then **File** → **Save this report** → name **RPT_Fabric_Ops**, workspace **Caldova_Monitoring**. A semantic model is created at the same time.

> 💡 Using the `OpsRunsReport()` function rather than a long query lets you evolve the KQL logic without changing the semantic model.

![alt text](Pictures/25.png)
> 📸 **[SCREENSHOT 31]** *Queryset: Power BI report button and report preview.*

### 11.2 Make the link clickable

1. In Caldova_Monitoring, open the semantic model's **…** menu → **Open semantic model** → switch to **Editing** mode.
2. Select the **ItemUrl** column → Properties pane → **Data category: Web URL**.
3. Add the measures (**New measure**). Replace `'Kusto Query Result'` with the table name in your model:

```dax
Runs = COUNTROWS('Kusto Query Result')
Failures = CALCULATE([Runs], 'Kusto Query Result'[Status] = "Failed")
Failure rate = DIVIDE([Failures], [Runs])
Failed items = CALCULATE(DISTINCTCOUNT('Kusto Query Result'[ItemId]), 'Kusto Query Result'[Status] = "Failed")
Last failure = CALCULATE(MAX('Kusto Query Result'[EndLocal]), 'Kusto Query Result'[Status] = "Failed")
Item link = SELECTEDVALUE('Kusto Query Result'[ItemUrl])
```

> ⚠️ Model changes are **saved immediately**, with no undo option. If **Open semantic model** is grayed out, enable **Users can edit data models in the Power BI service** in the workspace settings (Power BI → General).

![alt text](Pictures/26.png)
> 📸 **[SCREENSHOT 32]** *Semantic model in Editing mode: ItemUrl with the Web URL category.*

### 11.3 Build the pages with Copilot (optional)

Requirements:
- a **paid F2 or higher capacity** (trial capacities are not supported);
- **Q&A enabled** on the model;
- report in **Edit** mode → **Copilot** icon.

Copilot creates **one page at a time**. The prompts are in English for better alignment with the column names.

**Page 1: Overview**

```
Create a report page named "Overview" to monitor Microsoft Fabric job runs and failures.
Add:
- Cards: count of JobInstanceId (total runs), count of JobInstanceId where Status is "Failed" (failures), distinct count of ItemName where Status is "Failed" (failed items), latest EndLocal where Status is "Failed" (last failure).
- A stacked column chart of failures by DateLocal, stacked by ItemKind.
- A bar chart of failures by WorkspaceName.
- A bar chart of the top 10 ErrorCode by number of failures.
- Slicers for DateLocal, WorkspaceName and ItemKind.
- A table of the 10 most recent failures with EndLocal, WorkspaceName, ItemName, ErrorCode and ItemUrl, sorted by EndLocal descending.
```

**Page 2: Error details**

```
Create a new report page named "Error details" showing only runs where Status is "Failed".
Add a table with these columns in this order: StartLocal, EndLocal, DurationSec, WorkspaceName, ItemKind, ItemName, FailedActivity, FailedActivityType, FailureType, ErrorCode, ShortMessage, IsRetriable, ItemUrl.
Sort the table by EndLocal descending.
Add slicers for WorkspaceName, ItemKind, ErrorCode and FailureType.
```

**Page 3: Failure card**

```
Create a new report page named "Failure card" for one failed run.
Add a multi-row card showing ItemName, WorkspaceName, ItemKind, StartLocal, EndLocal, DurationSec, FailedActivity, FailureType, ErrorCode, IsRetriable, InvokeType and JobInstanceId.
Add a table with the full ErrorMessage and ItemUrl.
```

### 11.4 Manual finishing touches (about 5 minutes)

Copilot does not handle formatting. Finish manually:

1. **Link icon:** in each table, Format → Values → **URL icon: On**.
2. **Drill-through:** on the "Failure card" page, add **JobInstanceId** to the **Drill through** field well. Then right-click a row in "Error details" → **Drill through → Failure card**.
3. **"Open artifact" button:** Insert → Button → Action → **Web URL** → **fx** → measure `[Item link]`.
4. **Formats:** `Failure rate` as a percentage, `Last failure` as date and time.

![alt text](Pictures/27.png)
> 📸 **[SCREENSHOT 33]** *Report page.*

> 💡 **Without a paid capacity**, build the three pages manually using the same structure.

---

## 12. Step 9: End-to-end validation

Run the four test artifacts, then check off the following:

| # | Check | Expected result |
|---|---|---|
| 1 | Hub settings | Status **Enabled**, Diagnostic data collection |
| 2 | `ItemJobEventLogs` | Runs appear in about 5 minutes |
| 3 | NB_Ops_Enrich | A **Succeeded** run every 5 minutes (Monitoring hub) |
| 4 | `OpsFailures()` | One row per failure, with the exact code and message |
| 5 | Pipeline | `FAIL_FileMissing` / `FILE_MISSING_001` / IsRetriable = false |
| 6 | Notebook | Scheduled failure with `FileNotFoundError` and `FILE_MISSING_002` in the message |
| 7 | Dataflow Gen2 | `DATE_INVALID_001` with the list of batches L-003, L-004 |
| 8 | Semantic model | `SM_Test_Fail` / `RefreshFailed` / `DirectLake_TableNotFound`, link to the model's details page |
| 9 | Teams | One card per failed artifact, within 5 to 15 minutes |
| 10 | Email | One message per failed artifact |
| 11 | Burst suppression | SM_Test_Fail's 10 Direct Lake failures produce **a single** alert, with NbEchecs = 10 (or are spread across no more than two evaluations) |
| 12 | Links | Each link opens the failed artifact |
| 13 | Report | Failures appear with a clickable link, including the `SemanticModel` type |
| 14 | New workspace | After completing step 2 for a new workspace, its failures arrive **without changing** the notebook, alerts, or report |

![alt text](Pictures/35.png)
> 📸 **[SCREENSHOT 34]** *Power BI report: failures for all four test types, including SemanticModel, with clickable links.*

---

## 13. Bonus: AI-assisted diagnostics (Investigate)

With **AI powered investigations** selected (steps 1 and 2), the **Monitoring hub** provides an **Investigate** button for failed runs. The Operations agent analyzes the run and produces a diagnostic report.

During our tests on PL_Test_Fail, the diagnosis correctly identified:
- the missing file;
- the `FAIL_FileMissing` activity;
- code `FILE_MISSING_001`.

![alt text](Pictures/28.png)
> 📸 **[SCREENSHOT 35]** *Diagnostic report produced by Investigate.*

It is a useful complement to alerts: the alert notifies you; Investigate helps you understand.

---

## 14. Troubleshooting: Pitfalls we encountered

| Symptom | Cause | Solution |
|---|---|---|
| Empty tables, hub shows **Status: Disabled**, "Unable to update diagnostic data collection" notification | **Allow monitoring data collection** tenant setting is disabled | Enable it (step 0), then reenable collection in the hub |
| The Monitoring item's **Open** button does nothing | Normal behavior | Workspace settings → Monitoring → Manage settings |
| No **Investigate** button | AI powered investigations is cleared in the source workspace | Select it in Workspace settings → Monitoring |
| Earlier runs do not appear | No historical backfill | Normal: only runs after monitoring is enabled are collected |
| Notebook shows **Stopped** instead of Failed | Interactive run (`RunNotebookInteractive`) | Trigger it through a schedule or pipeline |
| "activity not found" expression error | Activity name has different capitalization | Match the case exactly (`GM_CheckFile`) |
| Message shows a GUID instead of the pipeline name | `pipeline().Pipeline` was used | Use `pipeline().PipelineName` |
| Empty `ErrorMessage` in activity logs | Behavior of Fail activities | The notebook reads the message through the Fabric API (`failureReason`) |
| `ErrorCode = API_ERROR` in OpsRuns | Notebook identity has no access to the source workspace | Grant it at least the Viewer role on the workspace |
| No new rows in OpsRuns | Notebook not scheduled, or `LOOKBACK_MIN` is too short | Schedule it every 5 minutes, `LOOKBACK_MIN = 30` |
| OpsRuns full of NB_Ops_Enrich successes | The hub monitors itself | `SKIP_SUCCESS_ITEMS = ["NB_Ops_Enrich"]` |
| Alert displays the literal text "@Erreur" | Field was pasted instead of inserted | Retype **@** and select the field (pill) |
| "Retriable: 0" | Boolean displayed as a number | `iff(IsRetriable == true, "Oui", "Non")` ("Oui" = Yes; "Non" = No) |
| Confusion over times | Activation Time is in UTC | Local times are labeled "(HE)" in the query |
| Alert change has no effect | Each rule has its own copy of the query | Update both rules |
| Cannot set the dataflow destination | Query is returning an error | Use two phases (success, then failure) |
| No Copilot button in Power BI | Trial capacity or Q&A disabled | F2 or higher capacity and Q&A enabled, or build manually |
| Semantic model failure missing from OpsRuns | Models do not appear in `ItemJobEventLogs` | Add notebook cell 5 |
| Cell 5: "0 modèle" (0 models) despite a failure | Filter only on `CommandEnd` (absent on failure), or refresh outside the `LOOKBACK_MIN` window | Keep the `CommandBegin` + `Level =~ "Error"` filter; check `LOOKBACK_MIN` |
| Cell 5: "Historique indisponible" (history unavailable), 401 or 403 error | History API requires write permission on the model | Grant the notebook identity the **Contributor** role on the source workspace |
| Multiple alerts for the same model | Direct Lake retries approximately every 10 seconds while the table is missing | Burst-suppression alert query (section 10.1), in **both** rules |
| Scheduled runs have stopped | Schedule expired (90 days without its owner signing in) | Use a service account; see section 15 |

---

## 15. Limitations and production readiness

| Topic | Recommendation |
|---|---|
| **Ingestion** | `.ingest inline` is suitable for low volumes (demo, a few dozen failures per evaluation). For large volumes, prefer queued ingestion or use an Eventstream or a lakehouse table. |
| **Identity** | Do not tie the schedule to a personal account. Use a **workspace identity** or **service principal**. |
| **Cost** | A query every 5 minutes keeps the Eventhouse **always active**. Adjust the frequency (10 to 15 minutes) to match the actual urgency. |
| **Semantic models** | Validated with a Direct Lake model whose source table was renamed. Detection depends on `SemanticModelLogs`, and cell 5 reads at most the latest 50 refreshes per model on each run. The notebook identity must have the **Contributor** role on source workspaces. |
| **Region** | Keep the hub and source workspaces in the same region. |
| **Custom endpoint** | It can be enabled only when the hub is created (preview). |
| **Preview features** | Some features are in preview: the interface and behavior may change. |
| **Privacy** | Do not expose `ActivityInput` / `ActivityOutput` in alerts or the report. |

---

## 16. Going further

- **Daily summary at 7 a.m.:** a scheduled notebook and pipeline that send a summary of the last 24 hours' runs and failures every morning, by email and Teams.
- **Advanced rules in an Operations agent:** for example, 3 or more failures in 24 hours for the same artifact, a duration greater than twice the median, a burst of failures in a workspace, or no success in 26 hours.
- **Automatic retry** only if `IsRetriable = true` or `FailureType = SystemError`, using Activator's "Run Fabric activities" action.
- **Extend coverage:** connect more workspaces (step 2). The notebook, alerts, and report include them automatically.

---

## 17. Glossary

| Term | Definition |
|---|---|
| **Workspace monitoring** | Fabric feature that collects a workspace's run logs in a KQL database. |
| **Monitoring item** (hub) | Item that centralizes monitoring for one or more workspaces. It includes an Eventhouse, an EventStream, an Activator, and an Operations agent. |
| **Eventhouse** | Fabric's real-time analytics engine, which contains KQL databases. |
| **KQL database** | Database queried using Kusto Query Language (KQL). |
| **KQL Queryset** | Editor for saved KQL queries. Activator alerts can be created from it. |
| **Activator** | Fabric service that triggers actions (email, Teams, running an item) when a condition is met. |
| **Operations agent / Investigate** | AI agent that diagnoses a failed run from the Monitoring hub. |
| **ItemJobEventLogs** | Monitoring table for job events (pipelines, notebooks, dataflows, etc.). |
| **FabricDataPipelinesActivityRunsLogs** | Table of pipeline activity runs. |
| **JobInstanceId** | Unique run identifier. For a pipeline, it equals `PipelineRunId`. |
| **failureReason** | Fabric API object containing the error code, message, and retriable status. |
| **SemanticModelLogs** | Monitoring table that logs semantic model engine operations (queries, refreshes, errors). |
| **Direct Lake** | Semantic model storage mode that reads Delta tables directly from OneLake without importing the data. |
| **Refresh history** | List of model refreshes exposed by the Power BI API. Its `serviceExceptionJson` field contains the error code and message. |
| **Dataflow Gen2** | Power Query data transformation tool in Fabric. |
| **Job Scheduler** | Fabric's built-in scheduler (minute, hour, day, week, month). |
| **Drill-through** | Power BI navigation from a row to a filtered details page. |

---

## 18. References

- Enable workspace monitoring: https://learn.microsoft.com/en-us/fabric/fundamentals/enable-workspace-monitoring
- Create Activator alerts from a KQL Queryset: https://learn.microsoft.com/en-us/fabric/real-time-intelligence/data-activator/activator-alert-queryset
- Job Scheduler in Microsoft Fabric: https://learn.microsoft.com/en-us/fabric/fundamentals/job-scheduler
- Use notebooks (execution security context): https://learn.microsoft.com/en-us/fabric/data-engineering/how-to-use-notebook
- Run, schedule, or trigger a pipeline: https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-runs
- Create a Power BI report from a KQL Queryset: https://learn.microsoft.com/en-us/fabric/real-time-intelligence/create-powerbi-report
- Connect a KQL database to Power BI Desktop: https://learn.microsoft.com/en-us/fabric/real-time-intelligence/power-bi-data-connector
- Edit semantic models in the Power BI service: https://learn.microsoft.com/en-us/power-bi/transform-model/service-edit-data-models
- Create and edit Power BI reports with Copilot: https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-create-reports
- Copilot for Power BI overview (capacity prerequisites): https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-introduction
- Semantic model operation logs (SemanticModelLogs): https://learn.microsoft.com/en-us/fabric/enterprise/powerbi/semantic-model-operations
- Power BI API: Model refresh history (Get Refresh History In Group): https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/get-refresh-history-in-group

---

*This guide was tested in a demo workspace in December 2026. Some features are in preview and may change. Feedback is welcome in the comments.*

#MicrosoftFabric #PowerBI #DataEngineering #RealTimeIntelligence #Activator #DataOps #Observability
