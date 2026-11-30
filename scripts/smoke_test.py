from pyspark.sql import SparkSession
from datetime import datetime, timezone


def main():

    spark = SparkSession.builder.appName("UberLakehouse-SmokeTest").getOrCreate()

    print("=" * 50)
    print("UBER LAKEHOUSE - SMOKE TEST")
    print("=" * 50)

    print(f"Spark Version: {spark.version}")

    data = [
        (1, "Uber Ride 1", 15.5),
        (2, "Uber Ride 2", 22.0),
        (3, "Uber Ride 3", 10.5),
    ]

    columns = ["ride_id", "description", "fare"]

    df = spark.createDataFrame(data, columns)

    df.show()

    print(f"Total records: {df.count()}")

    output_path = "s3://uber-lakehouse-processed/" "validation/smoke-test/"

    df.write.mode("overwrite").parquet(output_path)

    print(f"Successfully written to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
