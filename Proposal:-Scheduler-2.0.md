
## Proposal
The primary workhorse job for execution is the `DagRunJob`. As the name suggests, this job is responsible for executing DagRuns.

The current Scheduler and Backfill have two different ways of running tasks, loosely coupled to the concept of DagRuns. This creates conflicts and confusion. This version ties execution much more closely to DagRuns.

DagRuns can be submitted to the DagRun job for execution, and the DagRunJob maintains a set of DagRuns that it's trying to run. By calling its methods, it will work through its respective DagRuns. By creating a loop, the DagRunJob can continue until they have all completed (or forever).

## Framework in progress
https://github.com/airbnb/airflow/compare/master...jlowin:scheduler-2
## Questions/Changes
- (major changes are tracked in `UPDATING.md`)
- Scheduler behavior
  - Scheduling logic

     1. if `schedule_interval` == @once and has never been scheduled, run the dag now
     2. **PREVIOUSLY:**if the DAG has never been scheduled, see if it's ever been run at all. If it has run, the first scheduled date is 4 `schedule_intervals` prior to that run. If it's never run, use the earliest task start date (but not the dag start date?) 

        **NOW:** if the DAG has never been scheduled, figure out the first date that SHOULD have been scheduled (probably `dag.start_date + schedule_interval`)
     3. if the DAG has been scheduled, add `schedule_interval` to the last scheduled date
     4. make sure the next run date is >= the dag's start_date
     5. make sure the next run date PLUS `schedule_interval` is <= now, indicating that the entire period has passed

  - In addition to scheduling new DagRuns, Scheduler tries to run ANY active DagRun (possibly restricted to specific dag_ids). This means Scheduler will try to run backfills and subdags, if they have created DagRuns. 

  - Scheduler used to prioritize ALL queued tasks. Now it only prioritizes tasks that correspond to its active DagRuns (which could potentially mean ALL, but not necessarily)

- DagRuns
  - DagRuns can be locked (and unlocked). DagRunJob locks DagRuns when it's trying to execute them, and won't try to execute DagRuns if they are locked. This means multiple DagRunJobs can all run at the same time without stepping on each other. In particular, a BackfillJob might create DagRuns that are actually executed by the Scheduler. This is ok.

## Classes 
### `DagRunJob`
`DagRunJob` is a Job that has methods for executing and managing DagRuns. It has the following `_execute` structure:

```python
    # dagruns are submitted by calling dagrunjob.submit_dagruns(*drs)
    def _execute(self):

        self.executor.start()

        while self.dagruns:
            self.process_dagruns()
            self.executor.heartbeat()
            self.heartbeat()

        self.executor.end()
```
#### Methods
- `submit_dagrun()`
Submit a DagRun for execution (stored in `self.dagruns`)

- `process_dagruns()`
Attempt to execute any DagRuns in `self.dagruns`. DagRuns that aren't `RUNNING` are removed from the set. Also calls `prioritize_queued()`.

- `prioritize_queued()`
Collect all queued tasks across all DagRuns and attempt to run them in the order implied by their priority weights.

- `manage_slas()`
Manage SLAs and send notification emails

### `SchedulerJob`

`SchedulerJob` is a subclass of DagRunJob with the following `_execute` pseudo-structure:
```python
while [loop criteria]:
    runs = self.schedule_dags()
    self.submit_dagruns(*runs)
    self.process_dagruns()
    self.manage_slas()
```
The Scheduler runs in a loop, just as the current Scheduler does, exiting when `num_runs` is hit or possibly never.

#### Methods
- `schedule_dags()`
Examine all Dags (either in a specific list or in the DAGS_FOLDER` and schedule new dagruns. The list of new runs is returned.

### `BackfillJob`

`BackfillJob ` is a subclass of DagRunJob with the same _execute structure as the base class. Before running _execute, however, it first submits all of the required DagRuns to itself:
```python
    # runs = a list of new dagruns that represent the requested backfill
    self.submit_dagruns(*runs)    
    super()._execute()

    # as a reminder, execute looks like this:
    while self.dagruns:
        self.process_dagruns()
        self.executor.heartbeat()
        self.heartbeat()
```