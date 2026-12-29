import pandas as pd

from etl.transform import transform_data


def test_transform_removes_duplicates():
    row = {
        "video_id": "a1",
        "category_id": 10,
        "views": 100,
        "likes": 8,
        "comment_count": 2,
        "description": "test",
    }

    df = pd.DataFrame([row, row])

    result = transform_data(df)

    assert len(result) == 1
