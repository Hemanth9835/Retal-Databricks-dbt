from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator
#from dbt import task
from databricks.sdk import WorkspaceClient
import time
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import pendulum


@dag(
        dag_id = "orchestrate",
        schedule="0 11 * * *",
        catchup = True, # to run the dag for all the missed intervals since the start date
        start_date = pendulum.datetime(year = 2026, month = 11, day = 22, tz="America/Halifax")
        
)
def orchestrate():

    @task
    def ingest_cdc():
        ws = WorkspaceClient(
        host="dbc-6ab4996e-bf58.cloud.databricks.com",
        token= "dapia071162beec9e7e38f8a2ba8afc97c1c"
        )

        job_trigger = ws.jobs.run_now(job_id=937080324080759)

        while True:

            job_run = ws.jobs.get_run(job_trigger.run_id)

            if job_run.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    print("Job completed successfully!")
                    break 
                else:
                    raise Exception(f"Job failed with state: {job_run.state.result_state}")
                    
            time.sleep(5)  # Wait for 5 seconds before checking the job status again
         
        return "CDC Ingestion Completed"

    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/wallmart_data_engineering/target && rm -rf /opt/airflow/wallmart_data_engineering/logs"

    @task.bash
    def source_freshness():
        return (
            "dbt source freshness "
            "--project-dir /opt/airflow/wallmart_data_engineering "
            "--profiles-dir /opt/airflow/wallmart_data_engineering"
        )

#    source_freshness = BashOperator(
#        task_id = 'source_f'
#    )

    silver_technical = BashOperator(
        task_id = 'silver_technical',
        cwd = '/opt/airflow/wallmart_data_engineering',
        bash_command = 'dbt run --select silver_t'
    )

    silver_technical_tests = BashOperator(
            task_id = 'silver_technical_tests',
            cwd = '/opt/airflow/wallmart_data_engineering',
            bash_command = 'dbt test --select silver_t'
        )

    silver_business = BashOperator(
            task_id = 'silver_business',
            cwd = '/opt/airflow/wallmart_data_engineering',
            bash_command = 'dbt run --select silver_b'
        )

    silver_business_tests = BashOperator(
        task_id = 'silver_business_tests',
        cwd = '/opt/airflow/wallmart_data_engineering',
        bash_command = 'dbt test --select silver_b'
    )

    gold_ephermeral = BashOperator(
        task_id = 'gold_ephermeral',
        cwd = '/opt/airflow/wallmart_data_engineering',
        bash_command = 'dbt run --select gold/ephermeral'
    )

    gold_dimensions = BashOperator(
            task_id = 'gold_dimensions',
            cwd = '/opt/airflow/wallmart_data_engineering',
            bash_command = 'dbt snapshot'
        )

    gold_fact = BashOperator(
            task_id = 'gold_facts',
            cwd = '/opt/airflow/wallmart_data_engineering',
            bash_command = 'dbt run --select gold/fact'
        )

    
#creating dependencies among tasks, like waiting for one task to complete before another starts
    ingest_cdc() >> clean_target() >>  source_freshness() >> silver_technical >> silver_technical_tests >> silver_business >> silver_business_tests >> gold_ephermeral >> gold_dimensions >> gold_fact

#register the dag
orchestrate_dag = orchestrate()

