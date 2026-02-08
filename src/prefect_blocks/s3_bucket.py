import os

from dotenv import load_dotenv
from prefect_aws import AwsCredentials
from prefect_aws.s3 import S3Bucket
from pydantic import SecretStr

load_dotenv()

S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY_ID"]
S3_SECRET_KEY = os.environ["S3_SECRET_ACCESS_KEY"]
S3_REGION = os.environ["S3_REGION"]
S3_BUCKET_NAME = os.environ["S3_BUCKET_NAME"]
S3_BUCKET_FOLDER = os.environ["S3_BUCKET_FOLDER"]

BUCKET_BLOCK_NAME = "s3-bucket-block"

bucket_block = S3Bucket(
    bucket_name=S3_BUCKET_NAME,
    credentials=AwsCredentials(
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=SecretStr(S3_SECRET_KEY),
        region_name=S3_REGION,
    ),
    bucket_folder=S3_BUCKET_FOLDER,
).save(BUCKET_BLOCK_NAME, overwrite=True)
