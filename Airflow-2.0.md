This entry is based on https://github.com/apache/airflow/issues/10085 as we are experimenting with using Wiki for storing more "permanent" information.  #10085

# Release date/scope

We need to specify the release date and determine the scope of work. The scope of work used to be described here 
but we moved it to this wiki page [Original CWiki page](https://cwiki.apache.org/confluence/display/AIRFLOW/Airflow+2.0)

[Devlist Link](https://lists.apache.org/thread.html/r0abba3669962f101d787ad793611ba436d35c8e022aa565705778b7d%40%3Cdev.airflow.apache.org%3E)

Status: **WIP**

# Complete the roadmap
Apart from defining the scope of work, we should also complete these tasks.

**High-level features**

Feaature | Status | More information
-- | -- | --
KEDA |  Done  | ?  
Improve Webserver performance | ?  |  
Enhanced real-time UI | ?  |  
Improve Scheduler performance and reliability | ?  |  
Extend/finish the API | WIP  |  [Link](https://github.com/apache/airflow/issues/8107) 
Production Docker image | WIP |  [Project](https://github.com/apache/airflow/projects/3) 
Production Helm chart | ? | ? 

**AIPs**

| Feaature | Statuss | Meta-issue |
|-|-|-|
| [AIP-10: Multi-layered and multi-stage official Airflow CI image](https://cwiki.apache.org/confluence/display/AIRFLOW/AIP-10+Multi-layered+and+multi-stage+official+Airflow+CI+image) | ✅  | ? |
| [AIP-21: Changes in import paths](https://cwiki.apache.org/confluence/display/AIRFLOW/AIP-21%3A+Changes+in+import+paths) | ✅  |  |
| [AIP-16: Use nested commands in CLI](https://cwiki.apache.org/confluence/display/AIRFLOW/AIP-16%3A+Use+nested+commands+in+CLI) | ✅  |  |
| [AIP-15 Support Multiple-Schedulers for HA & Better Scheduling Performance](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=103092651) | WIP | [Link](https://github.com/apache/airflow/issues/9630) |
| [AIP-32: Airflow REST API](https://cwiki.apache.org/confluence/display/AIRFLOW/AIP-32%3A+Airflow+REST+API) | WIP | [Link](https://github.com/apache/airflow/issues/8107) |
| [AIP-26 Production-ready Airflow Docker Image and helm chart](https://cwiki.apache.org/confluence/display/AIRFLOW/AIP-26+Production-ready+Airflow+Docker+Image+and+helm+chart) | WIP |  |
| [AIP-3 Drop support for Python 2](https://cwiki.apache.org/confluence/display/AIRFLOW/AIP-3+Drop+support+for+Python+2) | ✅  |  |

# Migration to Airflow 2.0

The 2.0 release of the Airflow is a significant upgrade and includes substantial major changes, For this reason, we must take additional steps to facilitate migration.

We discussed the migration path that a user should do in order to start using Airflow 2.0 easily
1. When the user is using Python 2.7, they need to migrate to Python 3.6+.
2. When the user is using Python 3.6+, they can start to use new operators and hooks from Python 3.6 thanks to backport packages.
3. When the user is on the latest Airflow 1.10 release, they can use the `airflow upgrade-check` command to see if they can migrate to the new Airflow version. This command checks for common incompatibility problems.
4. In the next step, the user installs the latest version of Airflow and will migrate the database
5. Once the migration is successful the user can happily use Airflow 2.0.

**Backport packages:**
We released packages that will allow us to use operators/hooks from Airflow 2.0 in Airflow 1.10.

Link:  https://cwiki.apache.org/confluence/display/AIRFLOW/Backported+providers+packages+for+Airflow+1.10.*+series
Status: **DONE**

**Migration guide:**
We have a lot of entries in `UPDATING.md`, but there is **no full procedure** that will answer the most important question - how to update Airflow to the latest version.  Users expect step-by-step instructions from us that will explain what they should do. The guide should contain information about `airflow upgrade-check`, `airflow db upgrade`, backport package, etc.

More information: https://github.com/apache/airflow/issues/10089
Status: **WIP**

Additionally, we should make other changes to the documentation.

| Feature | Status | Issue |
|-|-|-|
| Prepare migration guide for CLI |WIP  | https://github.com/apache/airflow/issues/10089 |
| Prepare migration guide for REST API | ✅ | https://github.com/apache/airflow/issues/8121 |
| Double check UPDATING.md for "2.0" doesn't include things already released | Not started  | https://github.com/apache/airflow/issues/9641|
| Double check UPDATING.md for "2.0" doesn't include breaking changes in import paths | Not started |  https://github.com/apache/airflow/issues/10104 

**Runtime warnings:**

For each type of change, we should add notifications at the time of use so that the user doesn't have to read the documentation::
Name | Status | Issue | Description
-- | -- | -- | --
Python | **Done** | ? | In Airflow 1.10, there is a message announcing that the next release will not support Python 2.7.
Python API | *WIP**  | [#8765](https://github.com/apache/airflow/issues/8765)  |  Most of the changes have DeprecationWarning, but we can also detect common issues with upgrade-check.
CLI |  WIP | [#10109](https://github.com/apache/airflow/issues/10109)  |  We can detect the use of the old command and propose to use the new one.
REST API |   | [#9888](https://github.com/apache/airflow/issues/9888)  |  We send the message in HTTP headers.
Database schema |   | [#8765](https://github.com/apache/airflow/issues/8765)  | We can also detect known issues with upgrade-check. 
Configuration |   | [#8765](https://github.com/apache/airflow/issues/8765)  | We can also detect known issues with upgrade-check. 

# Detailed list of issues left

All the issues that are targeted for Airflow 2.0 are added to [Airflow 2.0 Milestone](https://github.com/apache/airflow/milestone/3).

# Task-force group

We are planning to set up regular meetings to discuss the necessary work to be able to release Airflow 2.0. 

More information: ?
Status: **WIP**
