from airflow.sdk import dag, task

@dag
def orchestrate():

    @task
    def ingest_cdc():
        return "CDC data ingested"

    @task.bash
    def source_freshness():
        # Manually set the working directory using the 'cd' command before running
        return "cd /opt/airflow/ecommerce_depi && dbt source freshness"

    ingest_cdc() >> source_freshness()

orchestrate_dag = orchestrate()