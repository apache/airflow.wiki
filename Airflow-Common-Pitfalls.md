# Overview

Airflow has a lot of great features and is a fast moving project. As such, there are some common pitfalls that are worth noting.  


***

# Details

* Run your entire Airflow infrastructure in UTC. Airflow was developed at Airbnb, where every system runs on UTC (GMT). As a result, various parts of Airflow assume that the system (and database) timezone is UTC (GMT). This includes:
  * Webserver
  * Metadata DB
  * Scheduler
  * Workers (possibly)

* Bash Operator




