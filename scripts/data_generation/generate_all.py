# scripts/data_generation/generate_all.py

import argparse
import os
import random
import uuid
import pandas as pd
from datetime import datetime, timedelta
from faker import Faker
from typing import List, Dict, Any

fake = Faker()

def generate_customers(n: int) -> List[str]:
    return [str(uuid.uuid4()) for _ in range(n)]

def generate_orders(customers: List[str], days: int, scale: str) -> pd.DataFrame:
    scales = {"small": 100, "medium": 1000, "large": 10000}
    n_orders = scales.get(scale, 1000) * days // 30
    
    orders = []
    start_date = datetime.utcnow() - timedelta(days=days)
    
    for _ in range(n_orders):
        created_at = fake.date_time_between(start_date=start_date)
        updated_at = created_at + timedelta(hours=random.randint(0, 48))
        
        orders.append({
            "order_id": str(uuid.uuid4()),
            "customer_id": random.choice(customers),
            "created_at": created_at.isoformat(),
            "updated_at": updated_at.isoformat(),
            "status": random.choice(['pending', 'confirmed', 'shipped', 'delivered', 'cancelled']),
            "total_amount": round(random.uniform(10.0, 500.0), 2),
            "currency": random.choice(['EUR', 'USD', 'GBP']),
            "shipping_country": fake.country_code(),
            "payment_method": random.choice(['credit_card', 'paypal', 'apple_pay', 'bank_transfer']),
            "discount_code": random.choice([None, 'PROMO10', 'WELCOME5', 'SUMMER20'])
        })
        
    return pd.DataFrame(orders)

def generate_sessions(customers: List[str], orders: pd.DataFrame, days: int) -> pd.DataFrame:
    sessions = []
    start_date = datetime.utcnow() - timedelta(days=days)
    
    # Generate some sessions related to orders
    for _, order in orders.iterrows():
        started_at = datetime.fromisoformat(order["created_at"]) - timedelta(minutes=random.randint(5, 60))
        ended_at = datetime.fromisoformat(order["created_at"]) + timedelta(minutes=random.randint(1, 10))
        
        sessions.append({
            "session_id": f"sess_{uuid.uuid4().hex[:8]}",
            "user_id": order["customer_id"],
            "started_at": started_at.isoformat(),
            "ended_at": ended_at.isoformat(),
            "device_type": random.choice(['mobile', 'desktop', 'tablet']),
            "source": random.choice(['organic', 'paid', 'email', 'direct']),
            "converted": True,
            "order_id": order["order_id"]
        })
    
    # Generate random non-converting sessions
    n_random = len(orders) * 3
    for _ in range(n_random):
        started_at = fake.date_time_between(start_date=start_date)
        ended_at = started_at + timedelta(minutes=random.randint(2, 30))
        
        sessions.append({
            "session_id": f"sess_{uuid.uuid4().hex[:8]}",
            "user_id": random.choice(customers),
            "started_at": started_at.isoformat(),
            "ended_at": ended_at.isoformat(),
            "device_type": random.choice(['mobile', 'desktop', 'tablet']),
            "source": random.choice(['organic', 'paid', 'email', 'direct']),
            "converted": False,
            "order_id": None
        })
        
    return pd.DataFrame(sessions)

def generate_products(n: int) -> pd.DataFrame:
    categories = {
        'Electronics': ['Audio', 'Video', 'Computers', 'Smart Home'],
        'Home & Garden': ['Furniture', 'Decor', 'Kitchen', 'Tools'],
        'Fashion': ['Clothing', 'Shoes', 'Accessories'],
        'Sports': ['Fitness', 'Outdoor', 'Team Sports']
    }
    
    products = []
    for _ in range(n):
        cat = random.choice(list(categories.keys()))
        subcat = random.choice(categories[cat])
        
        products.append({
            "product_id": f"prod_{random.randint(100, 999)}",
            "name": fake.catch_phrase(),
            "category": cat,
            "subcategory": subcat,
            "price": round(random.uniform(5.0, 1000.0), 2),
            "stock_quantity": random.randint(0, 500),
            "supplier_id": f"sup_{random.randint(1, 20)}",
            "created_at": fake.date_time_this_year().isoformat()
        })
        
    return pd.DataFrame(products)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--scale", type=str, default="medium", choices=["small", "medium", "large"])
    parser.add_argument("--output-dir", type=str, default="data")
    args = parser.parse_args()
    
    os.makedirs(args.output_dir, exist_ok=True)
    
    print(f"Generating data for {args.days} days (scale: {args.scale})...")
    
    n_customers = {"small": 50, "medium": 500, "large": 5000}[args.scale]
    customers = generate_customers(n_customers)
    
    orders_df = generate_orders(customers, args.days, args.scale)
    orders_df.to_csv(os.path.join(args.output_dir, "orders.csv"), index=False)
    
    sessions_df = generate_sessions(customers, orders_df, args.days)
    sessions_df.to_json(os.path.join(args.output_dir, "sessions.json"), orient="records", indent=2)
    
    products_df = generate_products(100)
    products_df.to_csv(os.path.join(args.output_dir, "products.csv"), index=False)
    
    print(f"Data generated in {args.output_dir}/")

if __name__ == "__main__":
    main()
