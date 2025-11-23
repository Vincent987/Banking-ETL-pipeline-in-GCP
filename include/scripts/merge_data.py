import json
import os

def merge_data(loans_path: str, customers_path: str, payments_path: str) -> str:
    """Merge loan, customer, and payment datasets by matching customer_id / loan_id."""
    with open(loans_path) as lf, open(customers_path) as cf, open(payments_path) as pf:
        loans = json.load(lf)
        customers = json.load(cf)
        payments = json.load(pf)

    # Create lookup dictionaries for join
    customer_lookup = {c["customer_id"]: c for c in customers}
    payment_lookup = {}
    for p in payments:
        payment_lookup.setdefault(p["loan_id"], []).append(p)

    merged_records = []
    for loan in loans:
        customer = customer_lookup.get(loan["customer_id"], {})
        loan_payments = payment_lookup.get(loan["loan_id"], [])
        merged_records.append({
            **loan,
            "customer_name": customer.get("full_name"),
            "customer_city": customer.get("city"),
            "payments": loan_payments,
        })

    merged_path = os.path.join(os.path.dirname(loans_path), "merged_data.json")
    with open(merged_path, "w") as f:
        json.dump(merged_records, f, indent=2)

    print(f"✅ Merged dataset created at {merged_path}")
    return merged_path
