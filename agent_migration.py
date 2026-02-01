"""
Database Migration Script for Agent Tables (UPDATED)
This script creates all agent-related tables in the database.
Run this before deploying agent features.

CHANGES:
- agent_served_areas: Now stores as JSONB array in single row
- agent_mls: Now stores as JSONB array in single row

Usage:
    python migration.py up
    
The script will:
1. Connect to the database using DB_CONFIG
2. Create all agent tables with proper indexes
3. Log success/failure messages
4. Handle existing tables gracefully (idempotent)
"""

import psycopg2
import logging
from psycopg2 import sql

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Database Configuration
DB_CONFIG = {
    'host': 'localhost',
    'database': 'buymlsDev',
    'user': 'postgres',
    'password': '1234',
    'port': 5432
}

# Agent Database Tables
AGENT_TABLES = {
    "agent_profiles": """
        CREATE TABLE IF NOT EXISTS agent_profiles (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            agent_id VARCHAR(255),
            nrds_id VARCHAR(255),
            fullname VARCHAR(500),
            email VARCHAR(255),
            bio TEXT,
            license_number VARCHAR(100),
            license_state VARCHAR(10),
            is_realtor BOOLEAN,
            is_paid BOOLEAN,
            is_empty_profile BOOLEAN,
            website VARCHAR(2000),
            languages JSONB,
            intent_type JSONB,
            designations JSONB,
            phones JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_agent_profiles_id ON agent_profiles(fulfillment_id);
        CREATE INDEX IF NOT EXISTS idx_agent_profiles_nrds ON agent_profiles(nrds_id);
    """,
    
    "agent_avatar": """
        CREATE TABLE IF NOT EXISTS agent_avatar (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            initials VARCHAR(10),
            url VARCHAR(2000),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
    
    "agent_broker": """
        CREATE TABLE IF NOT EXISTS agent_broker (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            broker_fulfillment_id VARCHAR(255),
            broker_name VARCHAR(500),
            broker_website VARCHAR(2000),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
    
    "agent_experience": """
        CREATE TABLE IF NOT EXISTS agent_experience (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            first_year VARCHAR(10),
            first_month VARCHAR(20),
            label VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
    
    "agent_office": """
        CREATE TABLE IF NOT EXISTS agent_office (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            office_name VARCHAR(500),
            office_website VARCHAR(2000),
            address_line_1 VARCHAR(500),
            address_line_2 VARCHAR(500),
            city VARCHAR(255),
            postal_code VARCHAR(20),
            state_code VARCHAR(10),
            phones JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
    
    "agent_ratings": """
        CREATE TABLE IF NOT EXISTS agent_ratings (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            average_rating NUMERIC(5, 2),
            reviews_count INTEGER,
            recommendations_count INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
    
    "agent_listing_stats": """
        CREATE TABLE IF NOT EXISTS agent_listing_stats (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            combined_annual_min NUMERIC(15, 2),
            combined_annual_max NUMERIC(15, 2),
            for_sale_count INTEGER,
            for_sale_last_listing_date TIMESTAMP,
            for_sale_min NUMERIC(15, 2),
            for_sale_max NUMERIC(15, 2),
            recently_sold_count INTEGER,
            recently_sold_last_sold_date TIMESTAMP,
            recently_sold_min NUMERIC(15, 2),
            recently_sold_max NUMERIC(15, 2),
            recently_sold_annual_count INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
    
    "agent_mls": """
        CREATE TABLE IF NOT EXISTS agent_mls (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            mls_list JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_agent_mls ON agent_mls(fulfillment_id);
    """,
    
    "agent_served_areas": """
        CREATE TABLE IF NOT EXISTS agent_served_areas (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            areas_list JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_agent_served_areas ON agent_served_areas(fulfillment_id);
    """,
    
    "agent_jsonb_data": """
        CREATE TABLE IF NOT EXISTS agent_jsonb_data (
            fulfillment_id VARCHAR(255) PRIMARY KEY,
            listing_stats_details JSONB,
            served_areas_details JSONB,
            social_media JSONB,
            specializations JSONB,
            mls_list JSONB,
            phones_list JSONB,
            about_video JSONB,
            services JSONB,
            questions_and_answers JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (fulfillment_id) REFERENCES agent_profiles(fulfillment_id) ON DELETE CASCADE
        );
    """,
}


def get_db_connection():
    """Create and return a database connection."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        logger.info("Connected to database successfully")
        return conn
    except psycopg2.Error as e:
        logger.error(f"Failed to connect to database: {e}")
        raise


def migrate_up():
    """
    Run migrations: Create all agent tables.
    This is idempotent - can be run multiple times safely.
    """
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        logger.info("Starting database migrations...")
        
        # Create tables in order (agent_profiles first, others depend on it)
        for table_name, create_sql in AGENT_TABLES.items():
            try:
                cursor.execute(create_sql)
                conn.commit()
                logger.info(f"✓ Table '{table_name}' created/verified successfully")
            except psycopg2.Error as e:
                conn.rollback()
                logger.error(f"✗ Failed to create table '{table_name}': {e}")
                raise
        
        cursor.close()
        logger.info("=" * 60)
        logger.info("All migrations completed successfully!")
        logger.info("=" * 60)
        logger.info(f"Created {len(AGENT_TABLES)} tables:")
        for table_name in AGENT_TABLES.keys():
            logger.info(f"  - {table_name}")
        
        return True
        
    except Exception as e:
        logger.error(f"Migration failed: {e}")
        return False
    finally:
        if conn:
            conn.close()
            logger.info("Database connection closed")


def migrate_down():
    """
    Rollback migrations: Drop all agent tables.
    WARNING: This will delete all agent data!
    """
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        logger.warning("=" * 60)
        logger.warning("WARNING: Rolling back agent tables!")
        logger.warning("This will DELETE all agent data!")
        logger.warning("=" * 60)
        
        # Confirm before dropping
        confirm = input("Type 'yes' to confirm rollback: ")
        if confirm.lower() != 'yes':
            logger.info("Rollback cancelled")
            return False
        
        logger.info("Starting rollback...")
        
        # Drop tables in reverse order (respecting foreign keys)
        tables_in_order = list(reversed(list(AGENT_TABLES.keys())))
        
        for table_name in tables_in_order:
            try:
                cursor.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
                conn.commit()
                logger.info(f"✓ Table '{table_name}' dropped successfully")
            except psycopg2.Error as e:
                conn.rollback()
                logger.error(f"✗ Failed to drop table '{table_name}': {e}")
                raise
        
        cursor.close()
        logger.info("=" * 60)
        logger.info("All tables rolled back successfully!")
        logger.info("=" * 60)
        
        return True
        
    except Exception as e:
        logger.error(f"Rollback failed: {e}")
        return False
    finally:
        if conn:
            conn.close()
            logger.info("Database connection closed")


def check_tables():
    """
    Check if all agent tables exist in the database.
    Returns a dictionary with table names and their existence status.
    """
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        results = {}
        
        for table_name in AGENT_TABLES.keys():
            cursor.execute("""
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.tables 
                    WHERE table_name = %s
                )
            """, (table_name,))
            
            exists = cursor.fetchone()[0]
            results[table_name] = exists
        
        cursor.close()
        
        logger.info("=" * 60)
        logger.info("Table Status Check:")
        logger.info("=" * 60)
        
        for table_name, exists in results.items():
            status = "✓ EXISTS" if exists else "✗ MISSING"
            logger.info(f"{table_name:30} {status}")
        
        all_exist = all(results.values())
        logger.info("=" * 60)
        logger.info(f"Status: {'All tables exist' if all_exist else 'Some tables missing'}")
        logger.info("=" * 60)
        
        return results
        
    except Exception as e:
        logger.error(f"Table check failed: {e}")
        return {}
    finally:
        if conn:
            conn.close()


def get_table_info():
    """
    Get detailed information about all agent tables.
    Shows column count, row count, and size.
    """
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        logger.info("=" * 80)
        logger.info("Detailed Table Information:")
        logger.info("=" * 80)
        logger.info(f"{'Table Name':<30} {'Columns':<10} {'Rows':<10} {'Size':<15}")
        logger.info("-" * 80)
        
        for table_name in AGENT_TABLES.keys():
            # Get column count
            cursor.execute("""
                SELECT COUNT(*) FROM information_schema.columns 
                WHERE table_name = %s
            """, (table_name,))
            col_count = cursor.fetchone()[0]
            
            # Get row count
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            row_count = cursor.fetchone()[0]
            
            # Get table size
            cursor.execute("""
                SELECT pg_size_pretty(pg_total_relation_size(%s)) as size
            """, (table_name,))
            size = cursor.fetchone()[0]
            
            logger.info(f"{table_name:<30} {col_count:<10} {row_count:<10} {size:<15}")
        
        cursor.close()
        logger.info("-" * 80)
        
    except Exception as e:
        logger.error(f"Failed to get table info: {e}")
    finally:
        if conn:
            conn.close()


def print_usage():
    """Print usage information."""
    usage = """
    Database Migration Script
    ========================
    
    Usage:
        python migration.py <command>
    
    Commands:
        up          Create all agent tables (safe to run multiple times)
        down        Drop all agent tables (destructive - requires confirmation)
        status      Check if tables exist and get table info
        reset       Drop and recreate all tables (down + up)
    
    Examples:
        python migration.py up          # Create all tables
        python migration.py status      # Check table status
        python migration.py down        # Delete all agent data
        python migration.py reset       # Recreate everything
    
    Tables Created:
        1. agent_profiles            - Basic agent information
        2. agent_avatar              - Agent profile picture
        3. agent_broker              - Broker/company details
        4. agent_experience          - Years of experience
        5. agent_office              - Office information
        6. agent_ratings             - Reviews and ratings
        7. agent_listing_stats       - Property statistics
        8. agent_mls                 - MLS registrations (JSONB array)
        9. agent_served_areas        - Served areas/cities (JSONB array)
        10. agent_jsonb_data         - Complex JSON structures
    
    Notes:
        - All tables use fulfillment_id as the primary key
        - agent_mls and agent_served_areas now store as JSONB arrays (single row per agent)
        - Foreign keys ensure referential integrity
        - Indexes on common query fields
        - Timestamps (created_at, updated_at) on all tables
        - Cascade delete for referential integrity
    """
    
    print(usage)
    sys.exit(0)


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1:
        command = sys.argv[1].lower()
        
        if command == "up":
            logger.info("Running: migrate up")
            success = migrate_up()
            sys.exit(0 if success else 1)
            
        elif command == "down":
            logger.info("Running: migrate down")
            success = migrate_down()
            sys.exit(0 if success else 1)
            
        elif command == "status":
            logger.info("Running: status check")
            check_tables()
            get_table_info()
            
        elif command == "reset":
            logger.info("Running: reset (down then up)")
            down_success = migrate_down()
            if down_success:
                up_success = migrate_up()
                sys.exit(0 if up_success else 1)
            else:
                logger.error("Reset failed: rollback was cancelled or failed")
                sys.exit(1)
        else:
            print_usage()
    else:
        print_usage()


def print_usage():
    """Print usage information."""
    usage = """
    Database Migration Script
    ========================
    
    Usage:
        python migration.py <command>
    
    Commands:
        up          Create all agent tables (safe to run multiple times)
        down        Drop all agent tables (destructive - requires confirmation)
        status      Check if tables exist and get table info
        reset       Drop and recreate all tables (down + up)
    
    Examples:
        python migration.py up          # Create all tables
        python migration.py status      # Check table status
        python migration.py down        # Delete all agent data
        python migration.py reset       # Recreate everything
    
    Tables Created:
        1. agent_profiles            - Basic agent information
        2. agent_avatar              - Agent profile picture
        3. agent_broker              - Broker/company details
        4. agent_experience          - Years of experience
        5. agent_office              - Office information
        6. agent_ratings             - Reviews and ratings
        7. agent_listing_stats       - Property statistics
        8. agent_mls                 - MLS registrations (JSONB array)
        9. agent_served_areas        - Served areas/cities (JSONB array)
        10. agent_jsonb_data         - Complex JSON structures
    
    Notes:
        - All tables use fulfillment_id as the primary key
        - agent_mls and agent_served_areas now store as JSONB arrays (single row per agent)
        - Foreign keys ensure referential integrity
        - Indexes on common query fields
        - Timestamps (created_at, updated_at) on all tables
        - Cascade delete for referential integrity
    """
    
    print(usage)
    sys.exit(0)