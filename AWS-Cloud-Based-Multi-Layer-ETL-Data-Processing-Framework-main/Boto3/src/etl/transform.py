import pandas as pd

def transform_data(df):

    print("--- Data Transformation ---")

    clean_df = df.copy()
    original_rows_count = len(clean_df)

    # 1. Remove duplicates
    clean_df = clean_df.drop_duplicates(inplace=False)

    duplicates_removed = original_rows_count - len(clean_df)
    print(f"Duplicated rows removed: {duplicates_removed}")

    # 2. Handle missing values

    # Total number of rows with missing values
    missing_descriptions = clean_df['description'].isnull().sum()
    print(f"Rows with missing descriptions: {missing_descriptions}")

    # Fill missing descriptions with a Unknown
    clean_df['description'] = clean_df['description'].fillna('Unknown')

    print(f"Missing descriptions handled: {missing_descriptions}")

    # 3. Removed unnecessary spaces from string columns
    for column in clean_df:
        if pd.api.types.is_string_dtype(clean_df[column]):
            clean_df[column] = clean_df[column].str.strip()

    # 4. Display transformation summary
    print(" --- Transformation Summary ---")
    print(f"Original rows count: {original_rows_count}")
    print(f"cleaned rows count: {len(clean_df)}")
    print(f"Total duplicates removed: {duplicates_removed}")
    print(f" remaining rows with missing values: {clean_df.isnull().sum()}")

    return clean_df