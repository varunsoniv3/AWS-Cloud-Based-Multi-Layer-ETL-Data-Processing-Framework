
import boto3
import pandas as pd
from io import BytesIO


def extract_from_s3(bucket_name, file_key):

    # Create AWS session
    session = boto3.Session(region_name="ap-south-1")
    s3_client = session.client("s3")

    print("Connecting to S3...")

    # Download file from S3
    response = s3_client.get_object(
        Bucket=bucket_name,
        Key=file_key
    )

    # Get file metadata
    file_size = response["ContentLength"]
    last_modified = response["LastModified"]

    print(f"File size: {file_size} bytes")
    print(f"Last modified: {last_modified}")

    # Read file content
    file_content = response["Body"].read()

    # Convert CSV into DataFrame
    df = pd.read_csv(BytesIO(file_content))

    # Store metadata
    metadata = {
        "bucket": bucket_name,
        "file_key": file_key,
        "file_size": file_size,
        "row_count": len(df),
        "column_count": len(df.columns)
    }

    return df, metadata
