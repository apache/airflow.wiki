# Overview

The following wiki is meant to be a place to document best practices to alleviate some of the urgent needs of the community. This page may move into regular documentation.

# Best Practices
* Run your entire Airflow infrastructure in UTC. In other words, it depends on the system timezone being UTC. This includes:
  * Webserver
  * Metadata DB
  * Scheduler
  * Workers



