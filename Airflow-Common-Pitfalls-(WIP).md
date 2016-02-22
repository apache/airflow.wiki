# Overview

Airflow has a lot of great features and is a fast moving project. As such, there are some common pitfalls that are worth noting. 

***

# Details

* Run your entire Airflow infrastructure in UTC. Airflow was developed at Airbnb, where every system runs on UTC (GMT). As a result, various parts of Airflow assume that the system (and database) timezone is UTC (GMT). This includes:
  * Webserver
  * Metadata DB
  * Scheduler
  * Workers (possibly)

* Start Date vs. Execution Date

When setting a schedule, align the start date with the schedule. If a schedule is to run at 2am UTC, the start-date should also be at 2am UTC

* Bash Operator
- Run in UTC
- When setting a schedule, align the start date with the schedule. If a schedule is to run at 2am UTC, the start-date should also be at 2am UTC
- When needing to change your start_date, change the name of the dag (a.k.a. dag_id) - I follow the convention : my_dag_v1, my_dag_v2,my_dag_v3, my_dag_v4,etc...
- Skipped and Depends on Past : explain this!
- Jinja templating and the bash commands

- When needing to change your start_date, change the name of the dag (a.k.a. dag_id) - I follow the convention : my_dag_v1, my_dag_v2,my_dag_v3, my_dag_v4,etc...
- Skipped and Depends on Past : explain this!
- Jinja templating and the bash commands

