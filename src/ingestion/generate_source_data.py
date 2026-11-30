
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

# Always write files relative to the project root.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

random.seed(42)


def write_csv(filename, rows, columns):
    """Write a list of dictionaries to a CSV file."""
    file_path = RAW_DIR / filename

    with file_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Created {file_path} ({len(rows)} rows)")


def generate_customers(count=100):
    customers = []

    for customer_id in range(1, count + 1):
        customers.append({
            "customer_id": customer_id,
            "first_name": f"Customer{customer_id}",
            "last_name": f"Test{customer_id}",
            "email": f"customer{customer_id}@example.com",
            "city": random.choice(
                ["Mumbai", "Pune", "Delhi", "Bengaluru", "Hyderabad"]
            ),
            "created_at": (
                datetime(2025, 1, 1) +
                timedelta(days=random.randint(0, 300))
            ).isoformat()
            })

    # Intentionally introduce a missing email for data-quality practice.
    customers[4]["email"] = ""

    # Intentionally add a duplicate record.
    customers.append(customers[0].copy())

    return customers


def generate_products(count=30):
    categories = ["Electronics", "Fashion", "Books", "Home", "Sports"]
    products = []

    for product_id in range(1, count + 1):
        products.append({
            "product_id": product_id,
            "product_name": f"Product {product_id}",
            "category": random.choice(categories),
            "price": round(random.uniform(100, 5000), 2)
        })

    return products


def generate_orders(count=250, customer_count=100):
    orders = []
    start_date = datetime(2025, 1, 1)

    for order_id in range(1, count + 1):
        order_date = start_date + timedelta(
            days=random.randint(0, 300),
            hours=random.randint(0, 23)
        )

        orders.append({
            "order_id": order_id,
            "customer_id": random.randint(1, customer_count),
            "order_date": order_date.isoformat(),
            "status": random.choice(
                ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]
            )
        })

    return orders


def generate_order_items(orders, product_count=30):
    order_items = []
    item_id = 1

    for order in orders:
        number_of_items = random.randint(1, 4)

        for _ in range(number_of_items):
            quantity = random.randint(1, 5)
            price = round(random.uniform(100, 5000), 2)

            order_items.append({
                "order_item_id": item_id,
                "order_id": order["order_id"],
                "product_id": random.randint(1, product_count),
                "quantity": quantity,
                "unit_price": price
            })

            item_id += 1

    return order_items


def generate_payments(orders):
    payments = []

    for payment_id, order in enumerate(orders, start=1):
        payments.append({
            "payment_id": payment_id,
            "order_id": order["order_id"],
            "payment_method": random.choice(
                ["CARD", "UPI", "NET_BANKING", "COD"]
            ),
            "payment_status": random.choice(
                ["SUCCESS", "PENDING", "FAILED"]
            ),
            "amount": round(random.uniform(100, 15000), 2)
        })

    return payments


def main():
    customers = generate_customers()
    products = generate_products()
    orders = generate_orders()
    order_items = generate_order_items(orders)
    payments = generate_payments(orders)

    write_csv(
        "customers.csv",
        customers,
        ["customer_id", "first_name", "last_name", "email", "city", "created_at"]
    )

    write_csv(
        "products.csv",
        products,
        ["product_id", "product_name", "category", "price"]
    )

    write_csv(
        "orders.csv",
        orders,
        ["order_id", "customer_id", "order_date", "status"]
    )

    write_csv(
        "order_items.csv",
        order_items,
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price"]
    )

    write_csv(
        "payments.csv",
        payments,
        ["payment_id", "order_id", "payment_method", "payment_status", "amount"]
    )

    print("\nSource data generation completed.")


if __name__ == "__main__":
    main()
