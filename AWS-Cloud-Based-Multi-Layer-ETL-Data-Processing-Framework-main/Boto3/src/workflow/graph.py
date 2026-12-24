import os
from typing import TypedDict, Any

from etl.extract import extract_from_s3
from etl.transform import transform_data
from etl.gold import create_gold_category_performance
from agents.agents import (
    check_extraction,
    check_data_quality,
    check_silver_data,
    check_gold_data,
    check_new_columns
)

from langgraph.graph import StateGraph, START, END


class PipelineState(TypedDict, total=False):

    # Bronze layer
    bronze_df: Any
    metadata: dict
    extraction_status: bool
    schema_status: bool
    quality_status: bool
    

    # Silver layer
    silver_df: Any
    silver_file_path: str
    silver_status: bool

    # Gold layer
    gold_df: Any
    gold_file_path: str
    gold_status: bool

    # [STEP 2B] Reports saved by each validation agent
    validation_reports: dict

    # Pipeline tracking
    pipeline_status: str
    error_message: str
    failed_node: str


# s3 source details
BUCKET_NAME = "yt-data-pipeline-bronze-varun"
FILE_KEY = "youtube/raw_statistics/region=in/INvideos.csv"

# [STEP 2B] Helper: add one agent's report into the shared state
def add_report(state, name, report):
    reports = dict(state.get("validation_reports", {}))
    reports[name] = report
    return reports


# First LangGraph node

def run_safely(node_function, node_name):

    def safe_node(state: PipelineState):

        try:
            # execute the original node function
            return node_function(state)

        except Exception as error:
            print(f"error in {node_name}: {error}")

            # retyrn failure information to LangGraph State
            return {
                "pipeline_status": "FAILED",
                "error_message": str(error),
                "failed_node": node_name
            }
    return safe_node

def route_after_error_check(state: PipelineState):

    if state.get("pipeline_status") == "FAILED":
        return "failed"

    return "continue"

def extract_node(state: PipelineState):

    print("\n--- LANGGRAPH: EXTRACT NODE ---")


    # Call existing extraction function
    bronze_df, metadata = extract_from_s3(
        BUCKET_NAME,
        FILE_KEY
    )

    print("Extraction completed successfully!")
    print(f"Extracted rows: {len(bronze_df)}")

    # Return updates to LangGraph State
    return {
        "bronze_df": bronze_df,
        "metadata": metadata
    }


# Second LangGraph node
def validate_extraction_node(state: PipelineState):

    print("\n--- LANGGRAPH: EXTRACTION VALIDATION ---")

    bronze_df = state["bronze_df"]
    metadata = state["metadata"]
    reports = dict(state.get("validation_reports", {}))

    # 1. Check for new columns
    schema_report = {}
    schema_status = check_new_columns(bronze_df, schema_report)
    reports["schema"] = schema_report

    if not schema_status:
        return {
            "schema_status": False,
            "extraction_status": False,
            "validation_reports": reports
        }

    # 2. Check extraction
    extraction_report = {}
    extraction_status = check_extraction(bronze_df, metadata, extraction_report)
    reports["extraction"] = extraction_report

    return {
        "schema_status": True,
        "extraction_status": extraction_status,
        "validation_reports": reports
    }


# Conditional routing after extraction validation
def route_after_extraction(state: PipelineState):

    print("--- LANGGRAPH: EXTRACTION ROUTING ---")

    if state.get("pipeline_status") == 'FAILED':
        return "error"
    
    if state["extraction_status"]:
        print("Extraction passed. Moving to data quality validation.")
        return "continue"

    else:
        print("Extraction failed. Stopping the pipeline.")
        return "stop"


# Third LangGraph node
def data_quality_node(state: PipelineState):

    print("\n--- LANGGRAPH: DATA QUALITY NODE ---")

    # Get Bronze DataFrame from State
    bronze_df = state["bronze_df"]

    # Run existing data quality validation
    quality_report = {}
    quality_status = check_data_quality(bronze_df, quality_report)

    # Return result to State
    return {
        "quality_status": quality_status,
        "validation_reports": add_report(state, "data_quality", quality_report)
    }


# Conditional routing after data quality validation
def route_after_quality(state: PipelineState):

    print("\n--- LANGGRAPH: DATA QUALITY ROUTING ---")

    if state.get("pipeline_status") == "FAILED":
        return "error"
    
    if state["quality_status"]:
        print("Data quality passed. Moving to Silver transformation.")
        return "continue"

    return "stop"



# Silver transformation node
def silver_transformation_node(state: PipelineState):

    print("\n--- LANGGRAPH: SILVER TRANSFORMATION NODE ---")

    # 1. Get Bronze DataFrame from State
    bronze_df = state["bronze_df"]

    # 2. Transform Bronze into Silver
    silver_df = transform_data(bronze_df)

    # 3. Create local Silver folder
    silver_folder = "silver"
    os.makedirs(silver_folder, exist_ok=True)

    # 4. Define output file path
    silver_file_path = os.path.join(
        silver_folder,
        "silver_data.parquet"
    )

    # 5. Save Silver DataFrame locally
    silver_df.to_parquet(
        silver_file_path,
        engine="pyarrow",
        index=False
    )

    print("Silver data saved successfully!")
    print(f"File location: {silver_file_path}")

    # 6. Update LangGraph State
    return {
        "silver_df": silver_df,
        "silver_file_path": silver_file_path
    }


# Conditional routing after Silver validation
def route_after_silver(state: PipelineState):

    print("\n--- LANGGRAPH: SILVER ROUTING ---")

    if state.get("pipeline_status") == "FAILED":
        return "error"
    
    if state["silver_status"]:
        print("Silver validation passed. Moving to Gold transformation.")
        return "continue"

    return "stop"


# Silver validation node
def silver_validation_node(state: PipelineState):

    print("\n--- LANGGRAPH: SILVER VALIDATION NODE ---")

    # Get Silver file path from State
    silver_file_path = state["silver_file_path"]

    # Run Silver validation agent
    silver_report = {}
    silver_status = check_silver_data(silver_file_path, silver_report)

    # Return validation result
    return {
        "silver_status": silver_status,
        "validation_reports": add_report(state, "silver", silver_report)
    }


# Gold transformation node
def gold_transformation_node(state: PipelineState):

    print("\n--- LANGGRAPH: GOLD TRANSFORMATION NODE ---")

    # 1. Get Silver DataFrame from State
    silver_df = state["silver_df"]

    # 2. Create Gold category performance dataset
    gold_df = create_gold_category_performance(silver_df)

    # 3. Create local Gold folder
    gold_folder = "gold"
    os.makedirs(gold_folder, exist_ok=True)

    # 4. Define Gold file path
    gold_file_path = os.path.join(
        gold_folder,
        "gold_category_performance.parquet"
    )

    # 5. Save Gold DataFrame locally
    gold_df.to_parquet(
        gold_file_path,
        engine="pyarrow",
        index=False
    )

    print("Gold data saved successfully!")
    print(f"File location: {gold_file_path}")

    # 6. Update LangGraph State
    return {
        "gold_df": gold_df,
        "gold_file_path": gold_file_path
    }



# Gold validation node
def gold_validation_node(state: PipelineState):

    print("\n--- LANGGRAPH: GOLD VALIDATION NODE ---")

    # Get Gold file path from State
    gold_file_path = state["gold_file_path"]

    # Run existing Gold validation agent
    gold_report = {}
    gold_status = check_gold_data(gold_file_path, gold_report)

    # Return validation result
    return {
        "gold_status": gold_status,
        "validation_reports": add_report(state, "gold", gold_report)
    }



# Conditional routing after Gold validation
def route_after_gold(state: PipelineState):

    print("\n--- LANGGRAPH: GOLD ROUTING ---")

    if state.get("pipeline_status") == "FAILED":
        return "error"
    
    if state["gold_status"]:
        print("Gold validation passed. Pipeline completed successfully.")
        return "success"

    
    return "failed"


# Pipeline success node
def pipeline_success_node(state: PipelineState):

    print("\n--- PIPELINE COMPLETED ---")

    return {
        "pipeline_status": "SUCCESS"
    }


# Pipeline failure node
def pipeline_failed_node(state: PipelineState):

    print("\n--- PIPELINE STOPPED ---")

    update = {"pipeline_status": "FAILED"}

    # [STEP 2B] Validation failures used to leave failed_node empty.
    # Now we read it from the first validation report that FAILED.
    if not state.get("failed_node"):
        for name, report in state.get("validation_reports", {}).items():
            if report.get("status") == "FAILED":
                update["failed_node"] = name
                update["error_message"] = "; ".join(report.get("issues", []))
                break

    return update


# Building langGraph workflow
def build_graph():

    # Create workflow using PipelineState
    workflow = StateGraph(PipelineState)

    # 1. Register all nodes
    workflow.add_node("extract", run_safely(extract_node, "extract"))
    workflow.add_node("validate_extraction", run_safely(validate_extraction_node, "validate_extraction"))
    workflow.add_node("data_quality", run_safely(data_quality_node, "data_quality"))

    workflow.add_node("silver_transformation", run_safely(silver_transformation_node, "silver_transformation"))
    workflow.add_node("silver_validation", run_safely(silver_validation_node, "silver_validation"))

    workflow.add_node("gold_transformation", run_safely(gold_transformation_node, "gold_transformation"))
    workflow.add_node("gold_validation", run_safely(gold_validation_node, "gold_validation"))

    workflow.add_node("pipeline_success", pipeline_success_node)
    workflow.add_node("pipeline_failed", pipeline_failed_node)

    # 2. Define starting point
    workflow.add_edge(START, "extract")

    # 3. Connect extraction to extraction validation
    workflow.add_conditional_edges(
    "extract",
    route_after_error_check,
    {
        "continue": "validate_extraction",
        "failed": "pipeline_failed",
        "error": "pipeline_failed"
    }
)

    # 4. Conditional routing after extraction
    workflow.add_conditional_edges(
        "validate_extraction",route_after_extraction,
        {
            "continue": "data_quality",
            "stop": "pipeline_failed",
            "error": "pipeline_failed"
        }
    )

    # 5. Conditional routing after data quality
    workflow.add_conditional_edges(
        "data_quality",route_after_quality,
        {
            "continue": "silver_transformation",
            "stop": "pipeline_failed",
            "error": "pipeline_failed"
        }
    )

    # 6. Connect Silver transformation and validation
    workflow.add_conditional_edges(
    "silver_transformation",
    route_after_error_check,
    {
        "continue": "silver_validation",
        "failed": "pipeline_failed"
    }
)

    # 7. Conditional routing after Silver validation
    workflow.add_conditional_edges(
        "silver_validation", route_after_silver,
        {
            "continue": "gold_transformation",
            "stop": "pipeline_failed",
            "error": "pipeline_failed"
        }
    )

    # 8. Connect Gold transformation and validation
    workflow.add_conditional_edges(
    "gold_transformation",
    route_after_error_check,
    {
        "continue": "gold_validation",
        "failed": "pipeline_failed",
        "error": "pipeline_failed"
    }
)

    # 9. Conditional routing after Gold validation
    workflow.add_conditional_edges(
        "gold_validation", route_after_gold,
        {
            "success": "pipeline_success",
            "failed": "pipeline_failed",
            "error": "pipeline_failed"
        }
    )

    # 10. Connect final nodes to END
    workflow.add_edge("pipeline_success", END)
    workflow.add_edge("pipeline_failed", END)

    # 11. Compile workflow
    app = workflow.compile()

    return app