import json
import random
import os

def extract_loans(output_path="/usr/local/airflow/include/scripts/raw_loans.json"):
    loans = [
        {
            "loan_id": i,
            "customer_id": random.randint(1, 500),
            "amount": random.randint(5000, 100000),
            "status": random.choice(["paid", "late", "default"])
        }
        for i in range(1, 11)
    ]
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(loans, f)
    print(f"Extracted {len(loans)} loans → {output_path}")
    return output_path
