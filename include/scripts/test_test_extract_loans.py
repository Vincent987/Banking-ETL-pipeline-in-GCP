# include/scripts/extract_loans.py
import os
import json
import random

def extract_loans(output_path="/usr/local/airflow/include/scripts/raw_loans.ndjson"):
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    loans = [
        {
            "loan_id": i,
            "customer_id": random.randint(1, 500),
            "amount": random.randint(5000, 100000),
            "status": random.choice(["paid", "late", "default"]),
            "issue_date": "2025-01-01"
        }
        for i in range(1, 11)
    ]
    with open(output_path, "w") as f:
        for loan in loans:
            f.write(json.dumps(loan) + "\n")
    print(f"Extracted {len(loans)} loans → {output_path}")
    return output_path
