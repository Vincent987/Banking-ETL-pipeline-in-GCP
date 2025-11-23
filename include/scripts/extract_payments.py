import json, os, random
from datetime import datetime, timedelta

def extract_payments(output_path: str) -> str:
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    if not os.path.exists(output_path):
        data = []
        for i in range(20):
            data.append({
                "payment_id": f"P{i+1:03}",
                "loan_id": f"L{random.randint(1, 10):03}",
                "payment_date": (datetime.now() - timedelta(days=random.randint(1, 100))).strftime("%Y-%m-%d"),
                "payment_amount": round(random.uniform(100, 1000), 2),
                "payment_method": random.choice(["transfer", "cash", "virtual_account"]),
                "payment_status": random.choice(["success", "failed"]),
            })
        with open(output_path, "w") as f:
            for row in data:
                f.write(json.dumps(row) + "\n")

    print(f"✅ Payments data ready at {output_path}")
    return output_path
