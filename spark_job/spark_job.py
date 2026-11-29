import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, when, lit, expr
import logging
import sys

# Initialise Logging - 
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def job_process(env,bq_project,bq_dataset,transformed_table,route_insights_table,origin_insights_table):
    
    try:
        # create spark session
        spark= SparkSession.builder.appName(f'flight_booking_analysis_{env}')\
        .config("spark.sql.catalogImplementation", "hive") \
        .getOrCreate()
        logger.info("Spark Session Initialised")
        
        # Setup paths for reading data
        input_path = f"gs://project-1-flight-booking-analysis/source-{env}"
        logger.info(f"Input Path Resolved: {input_path}")

        # Read data from GCS
        df = spark.read.csv(input_path,header=True,inferSchema=True)
        logger.info("Reading Data from Source Directory")
        
        # Creating new dataframes with new columns
        transformed_data = df.withColumn(
            "is_weekend",when(col("flight_day").isin("Sat","Sub"),lit(1)).otherwise(lit(0))
        ).withColumn(
            "lead_time_category", when(col("purchase_lead") < 7, lit("Last-Minute"))
                                  .when((col("purchase_lead") >= 7) & (col("purchase_lead") < 30), lit("Short-Term"))
                                  .otherwise(lit("Long-Term"))
        ).withColumn(
            "booking_success_rate",expr("booking_complete / num_passengers")
        )
        
        # Aggregation for insights
        route_insights = transformed_data.groupBy("route").agg(
            count("*").alias("total_bookings"),
            avg("flight_duration").alias("avg_flight_duration"),
            avg("length_of_stay").alias("avg_stay_length")
        )
        
        booking_origin_insights = transformed_data.groupBy("booking_origin").agg(
            count("*").alias("total_bookings"),
            avg("booking_success_rate").alias("success_rate"),
            avg("purchase_lead").alias("avg_purchase_lead")
        )
        
        logger.info("Transformations and Insights Calculated")
        
        # write transformed data to big query table
        logger.info(f"Writing Transformed Data to BigQuery Table: {bq_project}.{bq_dataset}.{transformed_table}")
        transformed_data.write.format("bigquery")\
        .option("table",f"{bq_project}.{bq_dataset}.{transformed_table}")\
        .option("writeMethod","direct")\
        .mode("overwrite")\
        .save()
        
        # write route insights to big query
        logger.info(f"Writing Route Insights to BigQuery Table: {bq_project}.{bq_dataset}.{route_insights_table}")
        route_insights.write.format("bigquery")\
        .option("table",f"{bq_project}.{bq_dataset}.{route_insights_table}")\
        .option("writeMethod","direct")\
        .mode("overwrite")\
        .save()

        # write booking origin insights to big query
        logger.info(f"Writing Booking Origin Insights to BigQuery Table: {bq_project}.{bq_dataset}.{origin_insights_table}")
        booking_origin_insights.write.format("bigquery")\
        .option("table",f"{bq_project}.{bq_dataset}.{origin_insights_table}")\
        .option("writeMethod","direct")\
        .mode("overwrite")\
        .save()

        logger.info("All Data Written to BigQuery Tables Successfully")
    
    except Exception as e:
        logger.error(f"An error occurred: {e}")
        sys.exit(1)
    finally:
        spark.stop()
        logger.info("Spark Session Stopped")

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Flight Booking Analysis Spark Job')
    parser.add_argument("--env",required=True, help="Environment name (dev/prod)")
    parser.add_argument("--bq_project",required=True, help="BigQuery Project ID")
    parser.add_argument("--bq_dataset",required=True, help="BigQuery Dataset Name")
    parser.add_argument("--transformed_table",required=True, help="Transformed Table Name")
    parser.add_argument("--route_insights_table",required=True, help="Route Insights Table Name")
    parser.add_argument("--origin_insights_table",required=True, help="Origin Insights Table Name")
    
    args = parser.parse_args()
    # Calling main function with parsed arguments
    job_process(
        args.env,
        args.bq_project,
        args.bq_dataset,
        args.transformed_table,
        args.route_insights_table,
        args.origin_insights_table
    )