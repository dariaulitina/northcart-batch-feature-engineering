# Feature Engineering for Northcart

## Project description

The project implements batch feature calculation for users of the NorthCart online platform using Airflow.

The `batch_features` DAG performs the following steps:

1. Retrieves the calculation date `run_date` from an Airflow Variable;
2. Loads source data from PostgreSQL;
3. Calculates user batch features;
4. Saves the calculated features to CSV;
5. Uploads the CSV file to S3-compatible storage;
6. Verifies that the result has been successfully saved to S3 and that the file is not empty.

The calculation uses the PostgreSQL tables `customers`, `sessions`, `events`, and `orders`.

## Calculated features

Features are calculated for users as of the snapshot date `run_date`.

| Feature | Calculation logic |
|:---|:---|
| `cnt_page_view_7d` | Number of `page_view` events over the last 7 days |
| `cnt_page_view_30d` | Number of `page_view` events over the last 30 days |
| `cnt_add_to_cart_7d` | Number of `add_to_cart` events over the last 7 days |
| `cnt_add_to_cart_30d` | Number of `add_to_cart` events over the last 30 days |
| `cr_pv_to_atc_7d` | Page-view-to-cart conversion over 7 days: `add_to_cart / page_view` |
| `cr_pv_to_atc_30d` | Page-view-to-cart conversion over 30 days: `add_to_cart / page_view` |
| `cr_atc_to_purchase_7d` | Cart-to-purchase conversion over 7 days: `purchase / add_to_cart` |
| `cr_atc_to_purchase_30d` | Cart-to-purchase conversion over 30 days: `purchase / add_to_cart` |
| `cnt_unique_products_7d` | Number of unique `product_id` values the user interacted with over the last 7 days |
| `cnt_unique_products_30d` | Number of unique `product_id` values the user interacted with over the last 30 days |
| `avg_session_duration_sec_30d` | Average session duration over the last 30 days, in seconds |
| `cnt_sessions_7d` | Number of user sessions over the last 7 days |
| `cnt_sessions_30d` | Number of user sessions over the last 30 days |
| `days_since_last_purchase` | Number of days between the user's last purchase and `run_date` |
| `cnt_orders_30d` | Number of user orders over the last 30 days |
| `sum_total_usd_30d` | Sum of `total_usd` across user orders over the last 30 days |
| `avg_total_usd_30d` | Average `total_usd` across user orders over the last 30 days |

The resulting dataset also includes `customer_id` — the user identifier — and `run_date` — the snapshot date.

If the denominator is missing, conversion is set to zero. If the user has no purchases before `run_date`, `days_since_last_purchase` is set to `-1`.

## Project structure and main files

```
.
├── dags/
│   ├── batch_features.py
│   └── calculate_batch_features.py
├── .gitignore
├── requirements.txt
└── README.md
```

* `dags/batch_features.py` — DAG definition, retrieval of Airflow parameters, calculation execution, upload to S3, and result validation.
* `dags/calculate_batch_features.py` — loading source tables, calculating batch features, and saving the result to CSV.
* `requirements.txt` — Python dependencies required by the project.
* `README.md` — project description and launch instructions.

## Environment and dependency installation

Project dependencies are listed in `requirements.txt`.

The DAG and its Python modules must be located in a directory accessible to Airflow.

## Airflow configuration

Before running the DAG, create an Airflow Variable and two Airflow Connections.

### Airflow Variable

Create the variable `batch_features_run_date` with a value in `YYYY-MM-DD` format.

### Airflow Connection 1: PostgreSQL Connection

To retrieve source data, create a Connection containing the PostgreSQL connection parameters:

- Connection ID: `ecommerce_db`
- Database: `<database-name>`
- Schema: `public`

### Airflow Connection 2: S3 Connection

To save the result, create a Connection for S3:

- Connection ID: `student_s3`
- `Extra` field:
```json
{
  "bucket": "<bucket-name>",
  "aws_access_key_id": "<access-key>",
  "aws_secret_access_key": "<secret-key>",
  "endpoint_url": "https://storage.yandexcloud.net"
}
```

## Running the DAG

To run the DAG:

1. Ensure that the `batch_features` DAG appears in Airflow;
2. Set the target value of `batch_features_run_date` in Airflow Variables;
3. Verify that the `ecommerce_db` and `student_s3` Connections exist;
4. Trigger the DAG manually through the Airflow UI.

The DAG consists of two sequential tasks:

- Task 1. `build_and_upload_features` loads source data, calculates features, and saves the result.
- Task 2. `validate_saved_result` validates the saved result.

## Calculation result

Before uploading to S3, the CSV file is temporarily saved on the Airflow worker. The result is then uploaded to the S3 bucket specified in the `student_s3` Connection. Results for different `run_date` values are stored separately and do not overwrite each other.

## Result validation

A successful Airflow run should finish with the following statuses:

* build_and_upload_features → success
* validate_saved_result → success

To test the DAG for multiple dates, change `batch_features_run_date` and trigger a new run. Results will be stored independently:

* `run_date=<date_1>/batch_features.csv`
* `run_date=<date_2>/batch_features.csv`

## Data Access and Reproducibility

The original datasets are not included in this repository. Full project execution requires authorized access to the PostgreSQL database and S3 storage, as well as appropriate environment configuration.
