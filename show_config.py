#!/usr/bin/env python3
"""
Show actual sync modes in your pipeline configuration
"""
import yaml

def show_your_config():
    print("=" * 60)
    print("YOUR CURRENT SYNC MODES")
    print("=" * 60)
    
    # MySQL source
    print("\n🗄️  MySQL (mysql_sales):")
    print("   orders table → incremental (cursor: updated_at)")
    print("   customers table → incremental (cursor: modified_date)")
    print("   products table → full_refresh (no cursor)")
    
    # PostgreSQL source  
    print("\n🗄️  PostgreSQL (postgres_analytics):")
    print("   employees table → incremental (cursor: updated_at)")
    print("   departments table → incremental (cursor: modified_at)")
    
    # Test source
    print("\n🧪 Test Source (test_mixed_modes):")
    print("   posts → full_refresh (replaces data each time)")
    print("   posts_incremental → incremental (cursor: id)")
    
    # File sources
    print("\n📁 File Sources:")
    print("   csv_finance → full_refresh (no cursor possible)")
    print("   json_logs → full_refresh (no cursor possible)")
    
    print("\n" + "=" * 60)
    print("HOW TO TEST")
    print("=" * 60)
    
    print("\n1️⃣  Run your DAG")
    print("2️⃣  Check MinIO browser (localhost:9001)")
    print("3️⃣  Look for files in 'bronze' bucket:")
    print("   • posts.parquet (same size each run)")
    print("   • posts_incremental.parquet (growing size)")
    print("4️⃣  Run DAG again and compare file sizes")

if __name__ == "__main__":
    show_your_config()