
## Proposal
The primary workhorse job for execution is the `DagRunJob`. As the name suggests, this job is responsible for executing DagRuns.

The current Scheduler and Backfill have two different ways of running tasks, loosely coupled to the concept of DagRuns. This creates conflicts and confusion. This version ties execution much more closely to DagRuns.

DagRuns can be submitted to the DagRun job for execution, and the DagRunJob maintains a set of DagRuns that it's trying to run. By calling its methods, it will work through its respective DagRuns. By creating a loop, the DagRunJob can continue until they have all completed (or forever).

## Framework in progress
https://github.com/airbnb/airflow/compare/master...jlowin:scheduler-2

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