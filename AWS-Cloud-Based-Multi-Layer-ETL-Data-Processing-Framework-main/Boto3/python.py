import boto3
import pandas as pd
from io import BytesIO

# creating aws session
try:
    session = boto3.Session(
        region_name='ap-south-1')

    # create s3 client
    s3_client = session.client('s3')

    # test aws connetion
    bucket_list = s3_client.list_buckets()

    print("Available Buckets:")

    for bucket in bucket_list['Buckets']:
        print(f'  {bucket["Name"]}')

except Exception as e:
    print(f"Error connecting to AWS: {e}")


# connect to s3
s3 = boto3.client('s3', region_name='ap-south-1')

# list of object inside the bucket
bucket_name = "yt-data-pipeline-bronze-varun"

file_key = "youtube/raw_statistics/region=in/INvideos.csv"

response = s3_client.get_object(
    Bucket=bucket_name,
    Key=file_key
)

# Print file names
for obj in response.get("Contents", []):
    print(obj["Key"])

# read file content
file_content = response["Body"].read()

# convert csv into pandas dataframe
df = pd.read_csv(BytesIO(file_content))

print (df.head(5))

print(f" Data frame shape: {df.shape}")