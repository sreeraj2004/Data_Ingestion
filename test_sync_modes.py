#!/usr/bin/env python3
"""
Simple test to demonstrate incremental vs full load behavior
"""

def explain_sync_modes():
    print("=" * 60)
    print("SYNC MODE EXPLANATION")
    print("=" * 60)
    
    print("\n🔄 FULL REFRESH MODE:")
    print("  • Downloads ALL data every time")
    print("  • Deletes old data, replaces with new")
    print("  • Example: 100 records → delete all → download 100 records")
    print("  • Result: Always same number of records")
    
    print("\n📈 INCREMENTAL MODE:")
    print("  • Downloads only NEW data since last sync")
    print("  • Keeps old data, adds new data")
    print("  • Example: 100 records → keep 100 → download 5 new → 105 total")
    print("  • Result: Growing number of records")
    
    print("\n" + "=" * 60)
    print("CONFIGURATION EXAMPLES")
    print("=" * 60)
    
    print("\n📋 Full Refresh Table:")
    print("""
    - name: products
      sync_mode: full_refresh  # ← This means FULL LOAD
      primary_key: ["id"]
    """)
    
    print("📋 Incremental Table:")
    print("""
    - name: orders
      sync_mode: incremental   # ← This means INCREMENTAL
      cursor_field: updated_at # ← Field to track "what's new"
      primary_key: ["id"]
    """)
    
    print("\n" + "=" * 60)
    print("WHAT HAPPENS IN YOUR PIPELINE")
    print("=" * 60)
    
    print("\n🎯 Your test_mixed_modes source has BOTH:")
    print("  1. 'posts' stream → full_refresh → replaces data each time")
    print("  2. 'posts_incremental' stream → incremental → adds new data")
    
    print("\n📊 After running sync multiple times:")
    print("  • posts.parquet → always ~100 records (same data)")
    print("  • posts_incremental.parquet → 100, 200, 300... (growing)")

if __name__ == "__main__":
    explain_sync_modes()