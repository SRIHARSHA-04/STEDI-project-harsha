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

customer_df=spark.read.json("s3://stedi-human-balance-sri/trusted/trusted_customer/")
accelerometer_df=spark.read.json("s3://stedi-human-balance-sri/landing/accelerometer/")

trusted_accelerometer_df=accelerometer_df.join(customer_df,accelerometer_df.user==customer_df.email,"inner").select(accelerometer_df["*"])

trusted_accelerometer_df.write.mode("overwrite").json("s3://stedi-human-balance-sri/trusted/trusted_accelerometer/")

job.commit()