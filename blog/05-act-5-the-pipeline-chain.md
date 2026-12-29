# The pipeline chain: orchestration, environments, go-live, and what I would tell myself before starting

**Part 5 of 5 · Act V: Running it for real · A Medallion architecture that survived go-live**
*The main pipeline and its parameters, the "refresh the SQL endpoint, then look up what is due" step, session sharing, infrastructure as code, a go-live checklist, and the lessons.*

> Fictional data and fictional names throughout. Code: `github.com/MushfiqRazib/medallion-eventflow-fabric-showcase` · tag `act-5-the-pipeline-chain`.
> The Fabric artefacts in `fabric/` and `infra/` are **sanitised sketches** generated from the same code the tests run. The pipeline JSON and the Terraform are
> illustrative: the logic is tested locally, the Fabric and Azure wiring is not applied by the test suite.

**The series:** 1 Foundations · 2 Modeling the truth · 3 Serving a consumer · 4 Reliability and testing · **5 The pipeline chain**.

---

## 1. The chain on one page

Parts 1–4 built the layers and the safety nets. This part is the thing that runs them every hour.

![The hourly chain as a Fabric data pipeline: lock, Bronze, due flags, refresh, lookup, gated layers, optional checks, release](images/05-main-pipeline.png)

The main pipeline, `pl_hourly_main`, is a short list of activities:

| Step | What it is | Why it exists |
|---|---|---|
| `nb_lock_acquire` + `If lock acquired` | a notebook and a condition | an overlapping run stands down (Part 4) |
| `Invoke pl_bronze` | a child pipeline: four notebooks, one per topic | Bronze always runs; it is cheap when nothing arrived |
| `nb_due_flags` | a notebook | decides which layers have work and records it in `pipeline_due` |
| `Refresh SQL analytics endpoint` | a Web activity | makes the table written one step ago visible to SQL |
| `Lookup_Due` | a Lookup on the SQL endpoint | one row of flags |
| `If silver_due … data_product_due` | four If Conditions, each invoking a child pipeline | a layer with nothing to do is skipped |
| `If run_quick_checks` | an If Condition | the invariant checks, on a validation schedule |
| `nb_lock_release`, `Fail_if_chain_failed` | always / only on failure | free the lock; keep a failed run red |

The pipeline takes five parameters, and all of them reach a notebook as a plain base parameter:

| Parameter | Default | Purpose |
|---|---|---|
| `force_run` | `false` | run every layer whether or not it looks due (after a deploy, or while debugging) |
| `daily_pass_hour_utc` | `3` | one unconditional pass per day: the safety net for a gate that is wrong in a way nobody noticed |
| `shuffle_partitions` | `16` | hourly batches are small; 200 near-empty partitions only cost time |
| `run_quick_checks` | `false` | the invariant checks (they cost minutes at scale) |
| `lock_lease_seconds` | `5400` | a crashed run frees the lock by itself after this long |

The child pipelines are deliberately dull: `pl_bronze`, `pl_silver` and `pl_generic_gold` chain four notebooks each; `pl_assembly` and `pl_data_product` run one.
All the intelligence is in the notebooks (tested) and in the gates (a few lines of expression).

## 2. "Refresh the SQL endpoint, then look up what is due"

Why a Lookup at all? Because deciding *whether a layer should run* is cheap and should not start a Spark session per layer. Why a refresh step? Because the Lookup reads
through the lakehouse's **SQL analytics endpoint**, which is a SQL view *of* the Delta tables, not the tables themselves. Anything written a moment ago may not
be visible there yet. A Lookup straight after a write can read yesterday's state and conclude, wrongly, that nothing is due. So the pipeline refreshes the endpoint's metadata
first, then asks.

In this repository the flags are computed by a notebook (`nb_due_flags`) from Delta table versions and stored in a one-row table, `pipeline_due`, that the Lookup reads.
That is testable locally, because a SQL endpoint is not available on a laptop. In production we ran the same decisions as a **T-SQL view over watermark tables**, and the
five tricks in it are worth copying (`fabric/sql/vw_pipeline_due.sql` has the fictionalised version):

```sql
CASE WHEN EXISTS (SELECT 1 FROM dbo.bronze_materials b
                  WHERE b.event_ts <= SYSUTCDATETIME()                              -- (1) a future-dated event must not keep a layer due forever
                    AND b.event_ts > COALESCE((SELECT last_event_ts FROM wm         -- (2) a layer that never ran has no watermark: due, never NULL
                                               WHERE pipeline_key = 'silver_materials'),
                                              CAST('2026-01-01' AS datetime2(6)))) THEN 1 ELSE 0 END AS s_materials,
...
s_materials | s_products | daily_pass                              AS silver_due,
g_materials | g_products | s_materials | s_products | daily_pass    AS generic_gold_due,   -- (3) downstream is due when its feeder is due
f_state | g_materials | s_materials | daily_pass                    AS data_product_due,   -- (4) the feed gate opens on material news or a failed delivery
```

and (5) a `daily_pass` term (`DATEPART(hour, SYSUTCDATETIME()) = 3`) ORed into everything.

Trick (3) is the one that matters architecturally. After Silver runs, Gold's flag would change; if each layer asked again, the pipeline would need a Lookup between every layer.
Because a layer is *also* due whenever anything upstream is due, **one Lookup after Bronze decides the whole chain.**

![The due flags: each layer has its own state, anything upstream implies downstream, and force_run or the daily pass opens everything](images/05-due-logic.png)

The same decisions in Python (`pipeline.due_flags`), which the tests exercise:

```python
silver_due = everything or silver_state
gold_due   = everything or gold_state or silver_due            # upstream work implies downstream work
assembly_due = everything or assembly_state or gold_due
data_product_due = everything or feed_state or assembly_due    # feed_state = anyone is owed a message (Part 4)
```

The two implementations differ in *where the state lives* (watermark tables versus Delta versions) and agree on the shape of the decision. If you keep both, keep a
test or a monitoring query that compares them.

## 3. Sessions and environments: where the first minutes went

A notebook activity normally starts its own Spark session, and starting one costs tens of seconds. A pipeline with a dozen notebooks pays that a dozen times. Fabric can run
sequential notebook activities in **one shared (high-concurrency) session** when they agree on a *session tag*, and when the sessions are compatible: the same user, workspace,
default lakehouse, **Environment** and Spark properties. So the generated pipelines use one tag (`eventflow-hourly`) on every notebook activity, and the hourly notebooks should all
use one Environment.

Two consequences to design for:

- **Put the Spark settings in the Environment, not in notebooks.** A notebook that sets session-start properties differently from its neighbour silently gets a *separate* session.
  Runtime SQL settings (like the shuffle partition count, which the notebooks set through `tune()`) do not affect compatibility.
- **Verify it, do not assume it.** Print `spark.sparkContext.applicationId` in two consecutive notebooks. The same id means the session was reused.

Parallel branches beyond the high-concurrency limit queue instead of sharing, so the hourly chain is deliberately sequential. It is fast because it skips layers with nothing to do, not because it fans out.

## 4. Infrastructure as code

Everything above is generated or committed, so it can be deployed the same way to every environment.

![One definition, two environments: Terraform builds the Azure side and the Fabric side, with environment-specific paths](images/05-environments.png)

`infra/terraform` has two files that matter:

- **`azure.tf`**: the landing storage account and container, the Service Bus namespace with a topic and subscription per topic, the Function App with a **system-assigned identity**, and the role
  assignments that let it receive from the namespace and write to the container. Identity-based connections mean there is no connection string to leak or rotate.
  Non-production paths carry the environment name as a prefix; production has none.
- **`fabric.tf`**: the lakehouse, every generated notebook, and every generated pipeline. The committed pipeline JSON contains **named placeholders**
  (`{{notebook:nb_bronze_materials}}`, `{{pipeline:pl_silver}}`, `{{workspace_id}}`), and Terraform replaces them with the ids of the target environment. A non-production run can therefore only ever
  orchestrate non-production notebooks.

**Replace by name, not by position.** The approach we started with was to rewrite `activities[3].typeProperties.notebookId` by index. That works until a pipeline has an *If Condition*, whose child activities
live at a different path, and an index-based rewrite does not follow them. Named placeholders do not care where an activity sits, which is exactly what the gated chain needs.

Child pipelines are created first and the main pipeline refers to them, so there is no cycle in the dependency graph.

## 5. The go-live bulk load: more than 350,000 materials through a temporary topic

An hourly feed carries *changes*. On the day you switch it on, the consumer needs a *baseline*: every material in scope, as of now. Without one, Gold would contain only the
materials that happened to change after go-live. So before the first live hour, the pipeline had to build the initial production state for materials, in Generic Gold and in the data product.

**It was a joint decision, not an engineering detail.** Four parties had to agree: the source-system team, the data-services team that publishes the topics, our platform team and the consumer's team.
The agreement: the source side would publish **more than 350,000 material full-load events to a temporary topic**, using the same event contract as the live topic, and we would ingest them
through our normal pipeline instead of building a second, special ingestion path. Reusing the contract is what made the baseline replayable, testable and idempotent for free.

How it was built:

- **A dedicated Function App for the temporary topic** (`ingestion_fullload/`: one trigger, the same handler, the same landing folder). A burst of that size must not share a backlog, concurrency or scale settings with the
  hourly app, and the whole app can be deleted once the topic is drained.
- **Sequence number 0.** Every file from that topic carries `sequence_number: 0`, and keeps the real number in `original_sequence_number`. Generic Gold orders a key's history by sequence number (Part 2), so the baseline
  sorts below every live event: it fills what no live event said and never overwrites what one did. Live traffic kept flowing during the load, so this was not optional. (Test: `tests/test_fullload.py`.)
- **Hourly runs, in batches.** The baseline was not loaded in one run. Each hourly run took a capped slice (a limit on files per batch and on minutes per run), so a bulk run could never overrun its schedule or starve the live topics;
  Silver and Generic Gold then built the baseline up hour by hour. The demo repository does not include the cap, only the ordering rule that makes any batching safe.
- **A cursor that moves with the work.** A capped run must advance its arrival cursor to what it actually loaded, not to the time it started, or the unloaded remainder falls behind the cursor and is skipped forever. We found this on the bulk path and fixed it permanently.
- **Settings for the window, with a revert note.** Silver and Generic Gold for materials ran with a higher shuffle-partition count and a longer run limit while the load was in progress. Both went on a revert list (the checklist below).
- **The data product's first pass.** Once Generic Gold held the baseline, the first data-product runs classified those materials as `FULL` (Part 3: never delivered before), which is the initial consumer state and the starting point for every delta after it.
- **Retire it.** When the topic was drained, the temporary topic, its subscription, its connection setting and the extra app were removed.

Two lessons. First, **a baseline is a different kind of event with a different precedence**, so give it one explicitly rather than hoping arrival order does the right thing. Second,
**the hardest part was not code**: agreeing who publishes what, when live traffic may overlap, and who owns the revert list took more calls than the function did.

## 6. What the first weeks looked like

The numbers below are from the real pipeline this series is modelled on (names changed), read from the Fabric Monitor hub.

- **Before tuning**, one busy-hour run of the whole chain took **78 minutes**. Profiling its Spark event logs (ten Spark applications per run) showed where the time went:
  session start paid by every notebook, validation cells that ran on every hour, idle topics that still did DDL and control commits, and many tiny Delta jobs.
- **After go-live**, in the 24 hours I checked, **all 17 completed hourly runs finished in under 50 minutes** (the longest was 49 minutes 28 seconds; busy hours ran 40 to 49 minutes).
  Hours with no new events ran in **about 10 to 11 minutes**, with the transition hours in between at 22 to 23 minutes.

That shape is the point of the due flags. The pipeline does not get faster at doing the same work; it stops doing work that is not there. The 10-minute floor is the fixed cost of the
chain (Bronze listing, the due check, the endpoint refresh, the lookup); everything above it is proportional to what actually arrived.

## 7. The go-live checklist

Written backwards from what went wrong, in a form you can reuse. Each line is a thing that was either caught late or nearly caught late.

| Check | Why |
|---|---|
| **No environment name hard-coded in any notebook.** Paths use a prefix parameter that is empty in production. | A notebook that says `uat` will happily write to the wrong place in production. |
| **Required variables have no default.** | A production variable that silently defaults to the non-production value is the most dangerous kind of default. |
| **The topic list is configuration, in one place.** Adding a topic is a setting in the function, a secret, a table and a test. | The temporary bulk-load topic (section 5) was a fifth feed agreed by four teams; it had to be added when app settings were already create-time only. |
| **Function app settings: decide who owns them after creation.** | With `ignore_changes` on settings, a topic added later is silently ignored by the next apply. |
| **Secrets live in Key Vault; notebooks read them at run time.** | Nothing sensitive in notebook source or pipeline JSON. |
| **The first run is not an hourly run.** It reads everything (no cursor yet). | Raise shuffle partitions for the bulk window and write the revert on the checklist. |
| **Every setting that exists for a window has a revert note.** Include the temporary topic, its subscription, its connection setting and the extra Function App. | Bulk-load settings stay forever if nobody wrote down that they were temporary. |
| **Compare the committed pipeline with the live one before every apply.** | A timeout changed by hand in the UI is reverted by the next deploy. |
| **A replay procedure exists and has been rehearsed.** | Part 4: forget the checkpoints, run again, fingerprint. |
| **A daily unconditional pass is on.** | It is the safety net for a gate bug you have not met yet. |

## 8. Lessons

These are the ones I would tell myself on day one. Each is a sentence I now believe, with the incident behind it.

1. **Hash what the sender said, not what you stored.** Hashing the whole file made every redelivery look like a conflict once we added our own metadata. Another version kept bookkeeping markers in the last-sent state, so every "move" looked like a data change and re-sent the whole record. Keep bookkeeping out of anything you compare.
2. **Make decisions level-triggered.** An event cursor answers "what changed since I last looked?", and a single missed run turns that into a permanent gap. "Who is owed something right now?" cannot be missed.
3. **A gate that never closes is a bug with a bill.** One gate stayed open every hour because its watermark advanced only to the newest *delivered* item, so items that were suppressed, invalid or pending stayed "newer" forever and were re-evaluated every run. The watermark must move to the end of the *evaluated window*; the ledger remembers what is still owed.
4. **Late data is normal; design the overlap.** Re-read a small window behind the watermark and let idempotent writes absorb the repeats. Watermarks never move backwards.
5. **Never swallow an upload error.** A path that logged a failure, appended to the manifest and advanced the watermark lost data silently. Raise before you advance state; put the failure in a ledger.
6. **Nulls are values.** An explicit `null` that clears a field and an absent field are different facts (Part 2). Every layer that treats them alike is a bug waiting for the right data.
7. **Fix the symptom you can reproduce, then ask what the test should have been.** Every bug above became a fixture in the scenario library. That library, not the pipeline, is the most reusable thing we built.
8. **Write the decision down with the alternative you rejected.** Ten ADRs in this repo; the rejected alternatives are what a new colleague actually needs.
9. **Capacity thinking applies to your tests.** A suite that dies at the 44th test is a production incident in miniature (Part 4).
10. **Be honest about what you did not test.** The Fabric wiring and the Terraform in this series are sketches; the logic under them is tested. Say which is which.

## What I would change

- **State in one place.** Two implementations of the due check (a SQL view over watermarks, and a notebook over Delta versions) is one too many in a real system. I would pick one and make the other a test oracle.
- **Move the lock out of the data path if the stakes rise.** A lease in a Delta table is a good pragmatic default; fencing tokens would make a slow run's late write harmless instead of merely unlikely.
- **Field-level deltas for the largest blocks**, if the consumer ever cares about bandwidth more than simplicity.
- **Treat quarantine and the pending ledger as products**, with an owner and a weekly look. Ledgers nobody reads are just a slower way to lose data.

## See it work

```bash
git checkout act-5-the-pipeline-chain
make setup && make demo                  # the chain twice; the second run skips every layer
make fabric                              # regenerate notebooks, pipeline definitions
scripts/export_diagrams.sh               # regenerate the PNGs used in this series
ls infra/terraform fabric/pipelines fabric/sql
```

That is the series: from a Service Bus message to a consumer feed, on an Azure Function and a Fabric lakehouse, with the decisions, the Spark code that carried them,
and the tests that keep them true.
