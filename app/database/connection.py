"""
Database connection and configuration
"""

import os
from supabase import create_client, Client
from dotenv import load_dotenv

load_dotenv()

# Supabase configuration
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

# Initialize Supabase client
if os.getenv("LOCAL_GUARD_DB_URL"):
    from .local_split import SplitClient
    supabase = SplitClient(SUPABASE_URL, SUPABASE_KEY, os.environ["LOCAL_GUARD_DB_URL"], os.environ["LOCAL_GUARD_DB_KEY"])
else:
    supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

def init_database():
    """Initialize database connection"""
    try:
        # Check required environment variables
        if not SUPABASE_URL or not SUPABASE_KEY:
            print("❌ Missing required environment variables: SUPABASE_URL, SUPABASE_KEY")
            return False
            
        # Test Supabase connection
        result = supabase.table('idx_dividend').select("*").limit(1).execute()
        print("✅ Supabase connection successful")
        
        # Check if validation tables exist
        try:
            supabase.table('validation_results').select("*").limit(1).execute()
            print("✅ Validation tables exist")
        except Exception as e:
            print(f"⚠️  Validation tables missing: {e}")
            print("💡 Run 'python init_database.py' to create required tables")
        
        return True
    except Exception as e:
        print(f"❌ Database connection failed: {e}")
        return False

def get_supabase_client() -> Client:
    """Get Supabase client instance"""
    return supabase
