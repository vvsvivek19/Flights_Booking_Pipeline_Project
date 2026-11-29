from datetime import timedelta
from pendulum import datetime
import uuid
from airflow.decorators import dag
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.models import Variable

default_args = {
    'owner': 'airflow',
    'depends_on_past':False,
    'retries':1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 11, 28)
}

@dag(
    dag_id='flights_booking_pipeline',
    description='This dag will take daily flights booking data and process it in dataproc serverless',
    start_date= datetime(year=2026,month=11,day=29,tz="Asia/Kolkata"),
    catchup= False,
    is_paused_upon_creation=True,
    schedule='@daily',
    tags = ["airflow_project"],
    default_args = default_args
)

def flights_booking():
    
    # Fetch environment variables
    env = Variable.get("env",default_var="dev")
    gcs_bucket = Variable.get("gcs_bucket",default_var="project-1-flight-booking-analysis")
    bq_project = Variable.get("bq_project",default_var="project-86f9f620-7340-4e1c-921")
    bq_dataset = Variable.get("bq_dataset",default_var="flight_data_dev")
    tables = Variable.get("tables",deserialize_json=True)
    
    # Extract Table names from tables variable
    transformed_table = tables["transformed_table"]
    route_insights_table = tables["route_insights_table"]
    origin_insights_table = tables["origin_insights_table"]
    
    # Generate unique batch ID using UUID
    job_batch_id = f"flight-booking-batch-{env}-{str(uuid.uuid4())[:8]}"
    
    # Task 1 - File Sensor Task - Check for new daily CSV files in GCS bucket
    file_sensor = GCSObjectExistenceSensor(
        task_id = "check_for_new_csv_file",
        bucket=gcs_bucket,
        object=f"project-1-flight-booking-analysis/source-{env}/flight_booking.csv",
        google_cloud_conn_id="google_cloud_default",
        timeout = 300,
        poke_interval = 30,
        mode = "poke" # blocking mode
    )
    
    # PySpark Job Parameters
    pyspark_job_parameters = {
        "pyspark_batch": {
            "main_python_file_uri": f"gs://{gcs_bucket}/spark-job/spark_job.py",  # Main Python file
            "python_file_uris": [],  # Python WHL files
            "jar_file_uris": [],  # JAR files
            "args": [
                f"--env={env}",
                f"--bq_project={bq_project}",
                f"--bq_dataset={bq_dataset}",
                f"--transformed_table={transformed_table}",
                f"--route_insights_table={route_insights_table}",
                f"--origin_insights_table={origin_insights_table}",
            ]
        },
        "runtime_config": {
            "version": "2.2",  # Specify Dataproc version (if needed)
        },
        "environment_config": {
            "execution_config": {
                "service_account": "944544269405-compute@developer.gserviceaccount.com",
                "network_uri": f"projects/{bq_project}/global/networks/default",
                "subnetwork_uri": f"projects/{bq_project}/regions/us-east4/subnetworks/default",
            }
        },
    }
    
    pyspark_task = DataprocCreateBatchOperator(
        task_id = "spark_job_on_dataproc_serverless",
        batch=pyspark_job_parameters,
        batch_id=job_batch_id,
        project_id=bq_project,
        gcp_conn_id="google_cloud_default",
        region="us-east4"
    )
    
    file_sensor >> pyspark_task

# Instantiating the Dag
flights_booking()
    
    
    
    