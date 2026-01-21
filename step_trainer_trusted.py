import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

step_trainer_df=spark.read.json("s3://stedi-human-balance-sri/landing/step_trainer/")

curated_customer_df=spark.read.json("s3://stedi-human-balance-sri/curated/curated_customer/")

step_trainer_trusted_df=step_trainer_df.join(curated_customer_df,step_trainer_df.serialNumber==curated_customer_df.serialNumber,"inner").select(
    step_trainer_df.serialNumber,
    step_trainer_df.sensorReadingTime,
    step_trainer_df.distanceFromObject)
    
step_trainer_trusted_df.write.mode("overwrite").json("s3://stedi-human-balance-sri/trusted/trusted_step_trainer/")
job.commit()