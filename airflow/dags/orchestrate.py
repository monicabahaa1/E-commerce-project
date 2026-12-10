from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import os
@dag
def orchestrate():


    @task
    def ingest_cdc():

        ws = WorkspaceClient(
            host=os.environ["DATABRICKS_HOST"],
            token=os.environ["DATABRICKS_TOKEN"]
      )

        job_trigger = ws.jobs.run_now(job_id=int(os.environ["DATABRICKS_JOB_ID"])
        )
        while True:
            job_run = ws.jobs.get_run(run_id=job_trigger.run_id)

            print(job_run.state.life_cycle_state, job_run.state.result_state)

            if job_run.state.life_cycle_state in [
                RunLifeCycleState.TERMINATED,
                RunLifeCycleState.SKIPPED,
                RunLifeCycleState.INTERNAL_ERROR
            ]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    return "CDC ingestion completed successfully!"
                else:
                    raise Exception(
                        f"Job failed with state: {job_run.state.result_state}"
                    )

            time.sleep(5)


    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/ecommerce_depi/target && rm -rf /opt/airflow/ecommerce_depi/logs"

    @task.bash
    def source_freshness():
        # Manually set the working directory using the 'cd' command before running
        return "cd /opt/airflow/ecommerce_depi && dbt source freshness --profiles-dir /opt/airflow/ecommerce_depi"

    silver_technical = BashOperator(
        task_id='silver_technical',
        cwd='/opt/airflow/ecommerce_depi',
        bash_command='dbt run --select silver_t'
    )

    silver_technical_tests = BashOperator(
    task_id='silver_technical_tests',
    cwd='/opt/airflow/ecommerce_depi',
    bash_command='dbt test --select silver_t'
    )
    silver_business = BashOperator(
    task_id='silver_business',
    cwd='/opt/airflow/ecommerce_depi',
    bash_command='dbt run --select silver_b'
 )
    silver_business_tests = BashOperator(
    task_id='silver_business_tests',
    cwd='/opt/airflow/ecommerce_depi',
    bash_command='dbt test --select silver_b'
    )
    gold_ephemeral = BashOperator(
    task_id='gold_ephemeral',
    cwd='/opt/airflow/ecommerce_depi',
    bash_command='dbt run --select gold ephemeral'
    )
    gold_dimensions = BashOperator(
    task_id='gold_dimensions',
    cwd='/opt/airflow/ecommerce_depi',
    bash_command='dbt snapshot'
    )
    gold_facts = BashOperator(
    task_id='gold_facts',
    cwd='/opt/airflow/ecommerce_depi',
    bash_command='dbt run --select gold fact'
    )

    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_tests >> silver_business >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_facts
orchestrate_dag = orchestrate()
