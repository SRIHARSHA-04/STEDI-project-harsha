import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

trusted_customer_df=spark.read.json("s3://stedi-human-balance-sri/trusted/trusted_customer/")

trusted_accelerometer_df=spark.read.json("s3://stedi-human-balance-sri/trusted/trusted_accelerometer/")

customer_curated_df=trusted_customer_df.join(
    trusted_accelerometer_df,trusted_customer_df.email==trusted_accelerometer_df.user,"inner").select(
    *trusted_customer_df.columns
).dropDuplicates()

customer_curated_df.write.mode("overwrite").json("s3://stedi-human-balance-sri/curated/curated_customer/")
job.commit()