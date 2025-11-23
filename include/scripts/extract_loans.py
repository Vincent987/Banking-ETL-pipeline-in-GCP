import json, os, random
from datetime import datetime, timedelta

def extract_loans(output_path: str) -> str:
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    if not os.path.exists(output_path):
        data = []
        for i in range(10):
            data.append({
                "loan_id": f"L{i+1:03}",
                "customer_id": f"C{i+1:03}",
                "loan_amount": round(random.uniform(1000, 10000), 2),
                "interest_rate": round(random.uniform(3.0, 10.0), 2),
                "start_date": (datetime.now() - timedelta(days=random.randint(30, 400))).strftime("%Y-%m-%d"),
                "loan_status": random.choice(["active", "closed", "defaulted"]),
            })
        with open(output_path, "w") as f:
            for row in data:
                f.write(json.dumps(row) + "\n")

    print(f"✅ Loans data ready at {output_path}")
    return output_path
