"""Verification script for the Redshift example.

Run after seeding, ingesting and starting the server (``RS_SCHEMA``: the schema the seeder wrote to, the first of the
user's ``search_path``, which is ``public`` unless a schema named after the user exists):
    python examples/seed.py "redshift+redshift_connector://$RS_USER:$RS_PASSWORD@$RS_HOST:5439/$RS_DATABASE"
    slayer datasources create 'redshift://${RS_USER}:${RS_PASSWORD}@${RS_HOST}:5439/${RS_DATABASE}' --name demo \
        --schema "$RS_SCHEMA" --ingest
    slayer serve &
    python examples/redshift/verify.py
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from verify_common import (  # ALLOW(import-not-top): sys.path bootstrap for the shared verify_common helper
    check,
    check_corr_covar,
    check_field_types,
    check_median_percentile,
    check_rollup,
    check_stddev_var,
    run_common_checks,
    summary,
)

if __name__ == "__main__":
    datasets = run_common_checks()
    check("4 datasets", len(datasets) == 4)
    # Redshift reports its declared foreign keys, so the rollup relationships are discovered.
    check_rollup(expect_rollup=True)
    # INTEGER → INT; TEXT (VARCHAR(256)) → TEXT; NUMERIC(10,2) → DECIMAL; TIMESTAMP → TIMESTAMP.
    check_field_types(
        dataset_name="orders",
        expected_types={
            "id": "Integer",
            "customer_id": "Integer",
            "product_id": "Integer",
            "quantity": "Integer",
            "status": "String",
            "created_at": "DateTime",
        },
    )
    check_field_types(
        dataset_name="customers",
        expected_types={"id": "Integer", "name": "String", "email": "String", "region_id": "Integer"},
    )
    check_field_types(
        dataset_name="products",
        expected_types={"id": "Integer", "name": "String", "category": "String", "price": "Decimal"},
    )
    check_field_types(dataset_name="regions", expected_types={"id": "Integer", "name": "String"})
    check_median_percentile()
    check_stddev_var()
    # Redshift has no CORR / COVAR_*: SLayer computes them from centred deviations.
    check_corr_covar()
    summary()
