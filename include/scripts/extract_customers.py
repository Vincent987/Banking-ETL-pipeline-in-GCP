import json, os, random

def extract_customers(output_path: str) -> str:
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    if not os.path.exists(output_path):
        data = []
        for i in range(10):
            data.append({
                "customer_id": f"C{i+1:03}",
                "name": f"Customer {i+1}",
                "age": random.randint(20, 60),
                "region": random.choice(["Jakarta", "Bandung", "Surabaya", "Medan"]),
                "income": round(random.uniform(3000, 15000), 2),
            })
        with open(output_path, "w") as f:
            for row in data:
                f.write(json.dumps(row) + "\n")

    print(f"✅ Customers data ready at {output_path}")
    return output_path
