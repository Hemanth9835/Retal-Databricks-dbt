# dbt project in Airflow

The `source_freshness` task in `airflow/dags/orchestrate.py` runs dbt from
the Airflow worker. Docker Compose mounts this project at
`/opt/airflow/wallmart_data_engineering`, so the task passes that path as both the dbt
project directory and the profiles directory.

Keep `dbt_project.yml` and `profiles.yml` in this directory. The profile name
in `dbt_project.yml` must match the top-level key in `profiles.yml`.

The task runs:

```shell
dbt source freshness \
  --project-dir /opt/airflow/wallmart_data_engineering \
  --profiles-dir /opt/airflow/wallmart_data_engineering
```

Specifying `--profiles-dir` prevents dbt from falling back to
`/home/airflow/.dbt`, which is not the mounted profile location in the
Airflow container. Do not remove the dbt `target` directory before this task;
source freshness does not require that cleanup.

After changing the DAG, allow Airflow to parse it, then retry the failed task
from the Airflow UI. Check the task log for successful profile loading and the
source freshness result.
