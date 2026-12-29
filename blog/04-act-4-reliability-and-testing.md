# When the pipeline itself fails: locks, level-triggered recovery, invariant checks, and tests you can trust

**Part 4 of 5 · Act IV: Reliability and testing · A Medallion architecture that survived go-live**
*A lease lock built from one Delta `MERGE`, why "version changed" is not "there is news", a dry-run that names who is owed a message, replay as a feature, and how to test a Spark pipeline against a simulated clock.*

> Fictional data throughout. Code: `github.com/MushfiqRazib/medallion-eventflow-fabric-showcase` · tag `act-4-reliability-and-testing`.

**The series:** 1 Foundations · 2 Modeling the truth · 3 Serving a consumer · **4 Reliability and testing** · 5 The pipeline chain.

---

## Where Part 3 left us

The chain works when everything works. A production pipeline spends most of its life in the other cases: a run that overlaps the next one,
a run that dies half-way, a delivery that fails, a bug that corrupts a table, a replay you did not plan for. This part is about those cases,
and about proving the answers with tests instead of hoping.

| What goes wrong | Mechanism | Proved by |
|---|---|---|
| Two runs overlap and write the same tables | a **lease lock** (one conditional `MERGE`) | two threads race; exactly one wins |
| A run crashes and never releases | the lease **expires**; release is **owner-checked** | a simulated clock jumps past the lease |
| A layer looks busy but has nothing to do | **idle gates** based on real inserts, not versions | a run with nothing new skips every layer |
| A delivery fails, or an upstream run stood down | **level-triggered** due flags and `reconcile` | the next run delivers exactly what is owed |
| Everything must be rebuilt | **replay**: forget the checkpoints, run again | the tables fingerprint identically |
| A bug or a manual edit corrupts a table | **invariant checks** | injected corruption is caught by name |

## 1. Architect's decision: nothing may depend on "this ran exactly once"

Every mechanism here follows one rule: **either the operation is idempotent, or the decision to do it is recomputed from the data every time.**
Inserts are `MERGE … WHEN NOT MATCHED`. Checkpoints advance only after the write. The feed compares with delivered state instead of following a cursor.
That is why a crash is boring: re-running is always safe, so recovery is "run it again".

The locks, the gates and the checks below are the *belt*; idempotency is the *braces*. We still want the belt, because two idempotent runs
writing at once are slow, can conflict, and make logs unreadable.

## 2. A run lock with a lease, from one `MERGE`

An hourly schedule does not wait for the previous run. If last hour's run is still going, a second run starts and both write the same
Delta tables. We need a lock, and we want it without a new service.

![A lease lock: A takes it, B stands down, A crashes, the lease expires, B takes over, A's late release is refused](images/04-lock-lease.png)

The lock is a row in a Delta table: `(lock_name, owner, acquired_at, expires_at)`. Taking it is a conditional `MERGE`:

**Spark turning point 1 — update, never insert.**

```python
(DeltaTable.forPath(spark, path).alias("t")
   .merge(mine.alias("s"), "t.lock_name = s.lock_name")
   .whenMatchedUpdate(condition="t.owner IS NULL OR t.expires_at <= s.acquired_at OR t.owner = s.owner",
                      set={"owner": "s.owner", "acquired_at": "s.acquired_at", "expires_at": "s.expires_at"})
   .execute())
held = spark.read.format("delta").load(path).where(f"lock_name = '{name}'").first()
return held["owner"] == owner            # did *I* end up holding it?
```

The tempting version also has `whenNotMatchedInsert`, so the very first run can create the lock. It looks right and is wrong. Delta's
optimistic concurrency detects two transactions that **modify the same file**; two concurrent **inserts** of the same key add two separate files, no
conflict is detected, and both runs "win". So the lock row is created ahead of time (`ensure`, idempotent) and every acquisition is an *update* of that
one row. Two concurrent updates rewrite the same file, so exactly one commit succeeds; the loser either sees an already-taken row (the condition is false) or
gets a concurrent-modification error, which we catch and read as "someone else has it".

Three properties make it safe to use:

- **It is a lease.** The row carries an expiry, so a crashed run cannot hold the lock forever. The condition `expires_at <= now` lets the next run take it.
- **Renewal is the same statement.** `owner = mine` is one of the conditions, so a long run can extend its lease.
- **Release is owner-checked.** A run that lost its lease (it was slow, the lease expired, a successor took over) must not free the successor's lock:

```python
table.update(condition=f"lock_name = '{name}' AND owner = '{owner}'", set={"owner": "NULL", "acquired_at": "NULL", "expires_at": "NULL"})
```

The test is the interesting part, because a lock that has only been tested sequentially has not been tested:

```python
gate = threading.Barrier(2)
def contender(owner):
    gate.wait()                                    # both start at the same instant
    results[owner] = locks.acquire(spark, lake, "chain", owner, 600, now)
...
assert sorted(results.values()) == [False, True]   # exactly one winner, four rounds in a row
```

`run_pipeline` takes the lock first, returns `{"status": "LOCKED"}` if it cannot, and releases in a `finally`. A test makes the first stage raise and then
checks that the lock is free. Time is a parameter, not `datetime.now()`, so "the lease expired" is a line of test code: `now + timedelta(seconds=700)`.

### In Fabric: the lock is an activity pair, and a green run can lie

The main pipeline starts with `nb_lock_acquire` (it exits with `{"acquired": true|false}`), wraps the whole chain in an *If Condition* on that value, and ends with
`nb_lock_release`. Two details are easy to get wrong:

- **The release must run whatever happened**, so it depends on the If with `Succeeded`, `Failed` and `Skipped`. It passes the pipeline's run id as the owner, so a run that never got the lock frees nothing.
- **A pipeline's result is decided by its leaf activities.** If the release is the only leaf, a failed chain followed by a successful release looks like a green run.
  So a `Fail` activity, dependent on the If's `Failed` outcome, keeps the run red. (Check this against your own tenant's behaviour: it is the kind of rule you only trust after seeing a red run.)

## 3. Idle gates: a new version is not news

A layer is "due" when its source has something it has not processed. The first idea is to compare Delta versions: Silver last saw version 41 of Bronze,
Bronze is at 42, so run. Delta disagrees. `MERGE` that inserts nothing, `OPTIMIZE` and `VACUUM` all create versions. Comparing versions makes a quiet
hour look busy forever.

**Spark turning point 2 — ask the change feed for actual inserts.**

```python
def has_new_rows(spark, lake, table, checkpoint):
    latest = latest_version(spark, lake, table)
    if checkpoint is not None and checkpoint >= latest:
        return False
    return not read_increment(spark, lake, table, checkpoint, latest).isEmpty()      # inserts, not versions
```

`isEmpty()` stops at the first row, so on a quiet hour it costs one tiny job. The test runs the chain twice with nothing new in between and expects every layer to report
`NOT_DUE` (`silver_due=False generic_gold_due=False assembly_due=False data_product_due=False`); `--force-run` and a daily pass hour are the safety nets
for a gate that is wrong in a way nobody has noticed.

## 4. Level-triggered recovery: a bug our own test found

The data product (Part 3) decides what to send by comparing today's truth with the last-delivered state. `reconcile` runs exactly that comparison as a **dry run** and returns how
many materials are owed a message, per scenario:

```python
product.reconcile(spark, lake)      # {'UNCHANGED': n, 'BLOCKED': m}                 nothing is owed
# ... a new material arrives and the chain runs without an output configured ...
product.reconcile(spark, lake)      # {'FULL': 1, 'UNCHANGED': n, 'BLOCKED': m}       one material is owed
```

It shares its code with the real run (`classified_view`), so the dry run cannot disagree with what the real run would do.

Writing this test found a real flaw. The due flag for the feed was "due when upstream did work, or when a delivery failed". In the test, a run *without a writer*
processed the new material upstream but could not deliver. The next hour, nothing upstream had changed, the failure ledger was empty, and the feed reported
`NOT_DUE`: **a material was owed a message and nothing would ever send it.** The fix is the principle of this whole act:

```python
feed_state = assembled_exists and (feed_state_missing or any(n for s, n in reconcile(...).items() if s in SENDABLE))
```

The feed is due *whenever anyone is owed a message*, whatever happened before. A failed upload needs no special case any more: the state was not advanced, so the
same material is owed again. We deleted a code path and a class of bugs with it.

## 5. Replay is a feature

If a bug is found in Silver, you want to fix it and rebuild. That should be a non-event.

```python
for control in (silver.CONTROL, gold.CONTROL):
    shutil.rmtree(lake / control)                 # forget what was processed ...
silver.run(spark, lake); gold.run(spark, lake); assembly.run(spark, lake)    # ... and run again
assert fingerprint(after) == fingerprint(before)
```

It passes because every write is insert-if-absent or a replace-by-key `MERGE`, and because Gold is a fold of Silver *history* rather than a patch on the previous Gold.
The comparison needs an **order-independent checksum of the business columns**, not a row-by-row diff and not load timestamps:

**Spark turning point 3 — an order-independent fingerprint.**

```python
table.agg(F.count("*").alias("n"), F.sum(F.hash(*business_columns)).alias("h")).first()
```

`sum(hash(...))` is commutative, so row order and partitioning do not matter; including the count catches a duplicated row that a hash sum could miss.
This is also how you prove a refactor did not change behaviour: fingerprint, change, fingerprint.

## 6. Invariant checks: a smoke alarm that does not trust the pipeline

Some things must always be true, whatever happened in the last run. Each is one small query (`checks.py`):

| Check | What it says |
|---|---|
| `one_row_per_key` (Bronze, Gold, assembled) | no duplicate event ids or business keys |
| `silver_accounts_for_bronze` | Bronze rows = Silver rows + rejects, when Silver is up to date |
| `assembled_matches_gold` | assembly neither dropped nor invented materials |
| `ledger_matches_assembled` | the open unresolved links equal a fresh recomputation |
| `feed_in_sync` | the number owed a message equals the known failed deliveries |

A check that does not apply yet (a layer has not run) reports *skipped*, never failed. In Fabric they run in `nb_health_checks`, switched on by the pipeline parameter
`run_quick_checks` (off by default: on a large lake they cost real minutes, and they belong on a validation schedule, not every hour). With the flag on, the notebook
raises when anything fails, so the pipeline fails.

The test breaks things on purpose, in a copy of the lake: it appends a duplicate Gold row and deletes a Silver row, and asserts that the checks name
`one_row_per_key:gold_materials` and `silver_accounts_for_bronze:materials`. A check that has never failed is a check you do not know works.

## 7. Testing a Spark pipeline

The suite has three layers, and the cheap one does the most work:

1. **Fast tests (seconds, no Spark).** The generator, file naming, the ingestion handler, the shape of the generated Fabric pipelines (every dependency resolves; the chain is acyclic; the lock is always released; the generated notebooks are current) and a guard that the replica plan contains only invented references.
2. **Scenario tests (minutes, a local Spark).** One fictional scenario per failure mode (S0–S13), run through the real layers. Each test states the business fact it protects: *"a channel id of `0` and `"00"` are the same designated channel"*.
3. **Chain tests.** The notebooks run locally, in order, with the base parameters a pipeline would inject, and their results are compared with the same chain as one local call.

Four techniques make the Spark tests trustworthy:

- **Time is a parameter.** Every engine takes a clock; a test says `clock_at(12.02)` and "two minutes later" is exact. File arrival times are set with `os.utime`, because Bronze discovers files by arrival.
- **Failure is injected, not hoped for.** A writer that raises for one file name tests the whole failure path: reported, state not advanced, retried next hour.
- **A gotcha worth a paragraph:** a test helper that runs on the executors must be pickled *by value*. Defined at module level, a class is pickled by reference, and the worker process cannot import your test module. Defining it inside a function fixes it.
- **Share the expensive part.** A module-scoped fixture builds the chain once and several tests assert on it; the destructive tests work on a *copy* of the lake.

### The test suite that ran out of memory

The full suite passed file by file and failed when run together: around the 44th test, `Not enough memory to build and broadcast the table`, then a refused
connection. It was not a logic bug. One Spark session had run thousands of jobs, and the driver (default heap: 1 GB) was holding their status and cached plans.
The fixes were three lines of configuration (a bigger driver heap, a cap on retained UI jobs and stages, `catalog.clearCache()` after every test) and one lesson:
**test infrastructure needs the same capacity thinking as production.** The suite went from dying at the 44th test to passing in one run.

## Trade-offs we accepted

- **The lock lives next to the data.** It is only as available as the lakehouse. For this workload that is fine; for a hard real-time guarantee you would use a service with fencing tokens.
- **A lease can expire under a slow run.** If a run outlives its lease, a successor starts. Idempotent writes make the overlap safe; the lease is sized well above a normal run and the run renews it.
- **Checks cost.** They are off by default on the hourly path and on in validation runs.
- **`reconcile` reads the whole current state.** That is fine for this size; at a much larger scale you would restrict it to keys touched since the last run and keep a full reconcile for the daily pass.

## See it work

```bash
git checkout act-4-reliability-and-testing
make setup && make test-fast                      # seconds: no Spark
python -m pytest tests/test_reliability.py       # lock lease and race, stand-down, replay, checks, reconcile
python -m eventflow.pipeline --landing lake/landing --lake lake/delta --out lake/feed --quick-checks
```

## Next

**Part 5 — The pipeline chain.** The orchestration around all of this: the main pipeline and its parameters, the "refresh the SQL endpoint, then look up what is due" step,
session sharing, one environment per stage, infrastructure as code, the go-live checklist, and the lessons I would give myself before starting.
