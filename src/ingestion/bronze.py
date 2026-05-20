"""
Author: Kyle Schmidt
Date: 5/19/2026
Description: Bronze Layer - raw data table creation

Source data is an excel file with 2 sheets. Reads both sheets, unions and writes to delta table
"""
from functools import reduce
import pandas as pd
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip



def union_excel_sheets(spark, xlsx_path, sheets):
    dfs = []
    for sheet in sheets:
        pdf = pd.read_excel(xlsx_path, sheet_name=sheet, engine="openpyxl")
        sdf = spark.createDataFrame(pdf)
        dfs.append(sdf)

    final_df = reduce(
        lambda left, right: left.unionByName(right, allowMissingColumns=True),
        dfs
    )
    return dfs, final_df


def check_row_counts(source_dfs, final_df):
    source_count = sum(df.count() for df in source_dfs)
    final_count = final_df.count()

    print(f"Source rows: {source_count}")
    print(f"Final rows:  {final_count}")

    if source_count != final_count:
        raise ValueError(
            f"Row count mismatch! Source={source_count}, Final={final_count}"
        )
    else:
        print("row counts match")


def remove_column_spaces(df):
    for col in df.columns:
        df = df.withColumnRenamed(col, col.replace(" ", ""))
    return df


def main():
    XLSX_PATH    = r"data\raw\online_retail_II.xlsx"
    BRONZE_PATH  = r"data\delta_lake\bronze\sales"
    SHEETS       = ["Year 2009-2010", "Year 2010-2011"]

    print('Begin Bronze Ingestion...')

    builder = (
    SparkSession.builder
    .appName("bronze_ingest")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    source_dfs, final_df = union_excel_sheets(spark, XLSX_PATH, SHEETS)

    check_row_counts(source_dfs, final_df)

    final_df = remove_column_spaces(final_df)

    print("\nSchema:")
    final_df.printSchema()

    print("\nSample:")
    final_df.show(5)

    final_df.write.format("delta").mode("overwrite").save(BRONZE_PATH)
    print("Bronze table sucessfully written")

    spark.stop()


if __name__ == "__main__":
    main()