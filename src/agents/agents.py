# import boto3
import pandas as pd
# from io import BytesIO
import os
import json



# [AI-STEP 2] Helper: lets every agent hand a structured report back to the pipeline
def _fill(report, name, issues, warnings, stats=None):
    if report is None:
        return
    report.update({
        "agent": name,
        "status": "FAILED" if issues else "PASSED",
        "issues": list(issues),
        "warnings": list(warnings),
        "stats": stats or {},
    })


def check_extraction(df, metadata, report=None):

    print("\n--- EXTRACTION AGENT ---")

    issues = []

    # Check whether data is empty
    if df.empty:
        issues.append("Extracted DataFrame is empty")

    # Check whether columns exist
    if len(df.columns) == 0:
        issues.append("No columns found")

    # Check whether source file has data
    if metadata["file_size"] <= 0:
        issues.append("Source file is empty")

    _fill(report, 'extraction', issues, [], {'rows': int(len(df)), 'columns': int(len(df.columns))})

    # Generate agent report
    if issues:
        print("STATUS: FAILED")

        for issue in issues:
            print(f"ISSUE: {issue}")

        return False

    print("STATUS: PASSED")
    print(f"Rows extracted: {metadata['row_count']}")
    print(f"Columns extracted: {metadata['column_count']}")

    return True

def check_data_quality(df, report=None):

    print("--- Data Quality Agent ---")

    issues = []
    warnings = []

    expected_columns = [
        "video_id",
        "trending_date",
        "title",
        "channel_title",
        "category_id",
        "publish_time",
        "tags",
        "views",
        "likes",
        "dislikes",
        "comment_count",
        "thumbnail_link",
        "comments_disabled",
        "ratings_disabled",
        "video_error_or_removed",
        "description"
    ]

    # 1. Check for missing columns
    missing_columns = [
        col for col in expected_columns
        if col not in df.columns.to_list()
    ]

    if missing_columns:
        issues.append(f"Missing columns: {missing_columns}")

    # 2. Check null values
    null_counts = df.isnull().sum()
    null_columns = null_counts[null_counts > 0]

    # If there are column with null values then 
    if not null_columns.empty:
        warnings.append(f"Columns with null values: {null_columns.to_dict()}")

    # 3. Check duplicate rows
    duplicate_count = df.duplicated().sum()

    if duplicate_count > 0:
        warnings.append(f"Duplicate rows found: {duplicate_count}")

    # 4. Check numeric columns
    numeric_columns = [
        "category_id",
        "views",
        "likes",
        "dislikes",
        "comment_count"
    ]

    for column in numeric_columns:
        if column in df.columns and not pd.api.types.is_numeric_dtype(df[column]):
            issues.append(f"Column '{column}' is not numeric")

    # 5. Generate report

    print(" --- Data Quality Report ---")

    # Checking the status
    print(f"Status: {'FAILED' if issues else 'PASSED'}")

    # if status is failed then print the issues
    for issue in issues:
        print(f"Issue: {issue}")

    # Display warnings if any
    for warning in warnings:
        print(f"Warning: {warning}")

    # Dataset summary
    print(f"Total rows: {len(df)}")
    print(f"Total columns: {len(df.columns)}")
    print(f"Duplicate rows: {duplicate_count}")

    _fill(report, 'data_quality', issues, warnings,
          {'rows': int(len(df)), 'columns': int(len(df.columns)), 'duplicate_rows': int(duplicate_count)})

    return len(issues) == 0  # Return True if no issues, else False

def check_silver_data(file_path, report=None):

    print("\n--- SILVER DATA AGENT ---")
    stats = {}

    issues = []
    warnings = []

    # 1. Check if file exists
    if not os.path.exists(file_path):
        issues.append(f"File not found: {file_path}")

    else:

        # 2. Check file size
        file_size = os.path.getsize(file_path)

        if file_size <= 0:
            issues.append(f"File is empty: {file_path}")

        else:
            print(f"File size: {file_size} bytes")

            # 3. Read Parquet file
            try:
                silver_df = pd.read_parquet(file_path)

                print("Parquet file read successfully!")

                # 4. Validate expected columns
                expected_columns = [
                    "video_id", "trending_date", "title",
                    "channel_title", "category_id", "publish_time",
                    "tags", "views", "likes", "dislikes",
                    "comment_count", "thumbnail_link",
                    "comments_disabled", "ratings_disabled",
                    "video_error_or_removed", "description"
                ]

                missing_columns = [
                    column for column in expected_columns
                    if column not in silver_df.columns
                ]

                if missing_columns:
                    issues.append(
                        f"Missing columns in Silver data: {missing_columns}"
                    )

                # 5. Check missing values
                null_count = silver_df.isnull().sum().sum()

                if null_count > 0:
                    warnings.append(
                        f"Missing values found: {null_count}"
                    )

                # 6. Check duplicate rows
                duplicate_count = silver_df.duplicated().sum()

                if duplicate_count > 0:
                    warnings.append(
                        f"Duplicate rows found: {duplicate_count}"
                    )

                # 7. Display dataset summary
                print("Columns found:", silver_df.columns.tolist())
                print(f"Total rows: {len(silver_df)}")
                print(f"Total columns: {len(silver_df.columns)}")
                print(f"Duplicate rows: {duplicate_count}")
                print(f"Missing values: {null_count}")
                stats.update(rows=int(len(silver_df)), columns=int(len(silver_df.columns)),
                             duplicate_rows=int(duplicate_count), missing_values=int(null_count))

            except Exception as e:
                issues.append(f"Error reading Parquet file: {e}")

    # 8. Generate validation report
    print("\n--- SILVER VALIDATION REPORT ---")

    if issues:

        print("STATUS: FAILED")

        for issue in issues:
            print("ISSUE:", issue)

    else:

        print("STATUS: PASSED")

    for warning in warnings:
        print("WARNING:", warning)

    _fill(report, 'silver', issues, warnings, stats)

    # 9. Return validation status
    return len(issues) == 0


def check_gold_data(file_path, report=None):

    print("\n--- GOLD DATA AGENT ---")
    stats = {}

    issues = []
    warnings = []

    # 1. Check if file exists
    if not os.path.exists(file_path):
        issues.append(f"File not found: {file_path}")

    else:

        # 2. Check file size
        file_size = os.path.getsize(file_path)

        if file_size <= 0:
            issues.append("Gold file is empty")

        else:

            try:
                gold_df = pd.read_parquet(file_path)

                print("Gold Parquet file read successfully!")

                # 3. Validate expected columns
                expected_columns = [
                    "category_id",
                    "total_trending_records",
                    "total_unique_videos",
                    "average_views",
                    "average_likes",
                    "average_comments",
                    "average_engagement_rate"
                ]

                missing_columns = [
                    col for col in expected_columns
                    if col not in gold_df.columns
                ]

                if missing_columns:
                    issues.append(
                        f"Missing columns: {missing_columns}"
                    )

                # 4. Check missing values
                null_count = gold_df.isnull().sum().sum()

                if null_count > 0:
                    issues.append(
                        f"Missing values found: {null_count}"
                    )

                # 5. Check duplicate categories
                if "category_id" in gold_df.columns:

                    duplicate_count = gold_df["category_id"].duplicated().sum()

                    if duplicate_count > 0:
                        issues.append(
                            f"Duplicate categories found: {duplicate_count}"
                        )

                # 6. Validate numeric columns
                numeric_columns = [
                    "total_trending_records",
                    "total_unique_videos",
                    "average_views",
                    "average_likes",
                    "average_comments",
                    "average_engagement_rate"
                ]

                for column in numeric_columns:

                    if column in gold_df.columns:

                        if not pd.api.types.is_numeric_dtype(gold_df[column]):
                            issues.append(
                                f"Column '{column}' is not numeric"
                            )

                # 7. Display summary
                print("\n--- GOLD DATA SUMMARY ---")
                print("Total categories:", len(gold_df))
                print("Total columns:", len(gold_df.columns))
                print("Missing values:", null_count)
                stats.update(categories=int(len(gold_df)), columns=int(len(gold_df.columns)),
                             missing_values=int(null_count))

            except Exception as e:
                issues.append(f"Error reading Gold Parquet: {e}")

    # 8. Generate validation report
    print("\n--- GOLD VALIDATION REPORT ---")

    if issues:
        print("STATUS: FAILED")

        for issue in issues:
            print("ISSUE:", issue)

    else:
        print("STATUS: PASSED")

    for warning in warnings:
        print("WARNING:", warning)

    _fill(report, 'gold', issues, warnings, stats)

    return len(issues) == 0


# [AI-STEP 3] Schema drift: approved columns now live in a JSON file so they persist
DEFAULT_APPROVED_COLUMNS = {
    "video_id", "trending_date", "title", "channel_title", "category_id",
    "publish_time", "tags", "views", "likes", "dislikes", "comment_count",
    "thumbnail_link", "comments_disabled", "ratings_disabled",
    "video_error_or_removed", "description"
}
APPROVED_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                             "config", "approved_columns.json")


def load_approved_columns():
    if os.path.exists(APPROVED_FILE):
        with open(APPROVED_FILE, encoding="utf-8") as f:
            return set(json.load(f))
    return set(DEFAULT_APPROVED_COLUMNS)


def save_approved_columns(columns):
    os.makedirs(os.path.dirname(APPROVED_FILE), exist_ok=True)
    with open(APPROVED_FILE, "w", encoding="utf-8") as f:
        json.dump(sorted(columns), f, indent=2)


def check_new_columns(df, report=None):
    print("--- SCHEMA EVOLUTION CHECK ---")

    new_columns = sorted(set(df.columns) - load_approved_columns())

    if new_columns:
        print("Alert: New Column Detected")
        dtypes = {col: str(df[col].dtype) for col in new_columns}     # bug fixed here
        print(dtypes)
        _fill(report, 'schema', [f"New columns detected: {new_columns}"], [])
        if report is not None:
            report["new_columns"] = dtypes
        return False

    print("Schema check passed. No new columns detected.")
    _fill(report, 'schema', [], [])
    return True
