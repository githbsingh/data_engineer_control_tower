
import csv
import json
import uuid

from pathlib import Path
from datetime import datetime, timezone

from airflow.sdk import dag, task, get_current_context


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

DATA_DIR = Path("/opt/airflow/dags/data")

SOURCE_FILE = DATA_DIR / "customers.csv"
OUTPUT_FILE = DATA_DIR / "processed_customers.csv"
INCIDENT_DIR = DATA_DIR / "incidents"

EXPECTED_COLUMNS = {
    "customer_id",
    "full_name",
    "email",
    "country"
}


# --------------------------------------------------
# HELPER: GET FAILURE SCENARIO
# --------------------------------------------------

def get_failure_scenario():

    context = get_current_context()
    dag_run = context.get("dag_run")

    if dag_run and dag_run.conf:
        return dag_run.conf.get("failure_scenario", "none")

    return "none"


# --------------------------------------------------
# HELPER: GENERATE INCIDENT EVENT
# --------------------------------------------------

def publish_incident_event(context):

    exception = context.get("exception")
    task_instance = context.get("task_instance")

    error_message = (
        str(exception)
        if exception
        else "Unknown pipeline error"
    )

    # Classify error
    if "TABLE_NOT_FOUND" in error_message:
        error_type = "TABLE_NOT_FOUND"

    elif "SCHEMA_MISMATCH" in error_message:
        error_type = "SCHEMA_MISMATCH"

    elif "UPSTREAM_FAILURE" in error_message:
        error_type = "UPSTREAM_FAILURE"

    else:
        error_type = "PIPELINE_FAILURE"

    # Standardized incident event
    event = {
        "event_id": str(uuid.uuid4()),

        "event_type": "PIPELINE_FAILURE",

        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "source": "AIRFLOW",

        "environment": "DEV",

        "pipeline": {
            "dag_id": task_instance.dag_id,
            "task_id": task_instance.task_id,
            "run_id": task_instance.run_id,
            "status": "FAILED"
        },

        "error": {
            "error_type": error_type,
            "error_message": error_message,
            "severity": "HIGH"
        },

        "metadata": {
            "retry_count": task_instance.try_number - 1,
            "business_domain": "CUSTOMER"
        }
    }

    # Persist incident locally
    INCIDENT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    incident_file = (
        INCIDENT_DIR /
        f"{event['event_id']}.json"
    )

    with open(
        incident_file,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(event, file, indent=4)

    print(f"Incident generated: {incident_file}")


# --------------------------------------------------
# DAG DEFINITION
# --------------------------------------------------

@dag(
    dag_id="customer_daily_pipeline",

    description="Customer ingestion, transformation and validation pipeline",

    schedule=None,

    start_date=datetime(
        2026, 1, 1,
        tzinfo=timezone.utc
    ),

    catchup=False,

    tags=[
        "data-engineering",
        "customer",
        "ai-control-tower"
    ]
)

def customer_daily_pipeline():

    # ----------------------------------------------
    # TASK 1: EXTRACT
    # ----------------------------------------------

    @task(
        on_failure_callback=publish_incident_event
    )
    def extract_customers():

        scenario = get_failure_scenario()

        # Simulate upstream failure
        if scenario == "upstream_failure":

            raise RuntimeError(
                "UPSTREAM_FAILURE: "
                "Customer source unavailable"
            )

        if not SOURCE_FILE.exists():

            raise FileNotFoundError(
                f"Source file not found: {SOURCE_FILE}"
            )

        with open(
            SOURCE_FILE,
            "r",
            encoding="utf-8"
        ) as file:

            reader = csv.DictReader(file)

            records = list(reader)

        # Inject unexpected column for testing
        if scenario == "schema_mismatch":

            for record in records:

                record["unexpected_field"] = "INVALID"

        print(
            f"Extracted {len(records)} customer records"
        )

        return records

    # ----------------------------------------------
    # TASK 2: TRANSFORM
    # ----------------------------------------------

    @task(
        on_failure_callback=publish_incident_event
    )
    def transform_customers(records):

        transformed = []

        for record in records:
            print(record)

            first_name = record["first_name"].strip()

            last_name = record["last_name"].strip()

            customer = {
                "customer_id": record["customer_id"],

                "full_name": (
                    f"{first_name} {last_name}"
                ),

                "email": record["email"].strip().lower(),

                "country": record["country"].strip()
            }

            # Preserve unexpected columns for
            # downstream schema validation
            if "unexpected_field" in record:

                customer["unexpected_field"] = (
                    record["unexpected_field"]
                )

            transformed.append(customer)

        print(
            f"Transformed {len(transformed)} records"
        )

        return transformed

    # ----------------------------------------------
    # TASK 3: VALIDATE
    # ----------------------------------------------

    @task(
        on_failure_callback=publish_incident_event
    )
    def validate_customers(records):

        if not records:

            raise ValueError(
                "No customer records found"
            )

        for record in records:

            actual_columns = set(record.keys())

            if actual_columns != EXPECTED_COLUMNS:

                raise ValueError(
                    "SCHEMA_MISMATCH: "
                    f"Expected {EXPECTED_COLUMNS}, "
                    f"received {actual_columns}"
                )

            if not record["customer_id"]:

                raise ValueError(
                    "Missing customer ID"
                )

            if not record["email"]:

                raise ValueError(
                    "Missing customer email"
                )

            if "@" not in record["email"]:

                raise ValueError(
                    "Invalid customer email"
                )

        print(
            "Customer data validation successful"
        )

        return records

    # ----------------------------------------------
    # TASK 4: LOAD
    # ----------------------------------------------

    @task(
        on_failure_callback=publish_incident_event
    )
    def load_customers(records):

        scenario = get_failure_scenario()

        # Simulate missing target table
        if scenario == "missing_table":

            raise FileNotFoundError(
                "TABLE_NOT_FOUND: "
                "customer_staging table does not exist"
            )

        with open(
            OUTPUT_FILE,
            "w",
            newline="",
            encoding="utf-8"
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "customer_id",
                    "full_name",
                    "email",
                    "country"
                ]
            )

            writer.writeheader()

            writer.writerows(records)

        print(
            f"Loaded {len(records)} customer records"
        )

        return str(OUTPUT_FILE)

    # ----------------------------------------------
    # TASK DEPENDENCIES
    # ----------------------------------------------

    extracted = extract_customers()

    transformed = transform_customers(extracted)

    validated = validate_customers(transformed)

    load_customers(validated)


# Register DAG
customer_daily_pipeline()
