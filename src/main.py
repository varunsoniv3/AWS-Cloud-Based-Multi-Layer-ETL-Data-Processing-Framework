
# from etl.extract import extract_from_s3
# from agents.agents import check_extraction
# from agents.agents import check_data_quality
# from agents.agents import check_silver_data
# from etl.transform import transform_data
# from etl.gold import create_gold_category_performance
# from agents.agents import check_gold_data

from workflow.graph import build_graph


# STEP 1: Build LangGraph workflow
app = build_graph()


# STEP 2: Define initial pipeline state
initial_state = {}


# STEP 3: Execute the pipeline
print("\n========== STARTING ETL PIPELINE ==========")

result = app.invoke(initial_state)


# STEP 4: Display final pipeline status
print("\n========== PIPELINE RESULT ==========")

print("Pipeline Status:", result.get("pipeline_status"))


# STEP 5: Display failure details if pipeline fails
if result.get("pipeline_status") == "FAILED":

    print("Failed Node:", result.get("failed_node"))
    print("Error:", result.get("error_message"))
