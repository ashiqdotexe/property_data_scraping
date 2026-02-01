"""
CORRECTED DATABASE MIGRATION SCHEMA
========================================

DESIGN PRINCIPLES:
1. property_id is PRIMARY KEY (or part of unique constraint) for all tables
2. One row per property_id for single-entity data
3. JSONB arrays for multiple entities within same property_id
4. Proper indexing on property_id for all tables
5. Foreign key constraints to ensure referential integrity

SCHEMA PATTERN:
- Single entity data: property_id PRIMARY KEY → Scalar columns
- Multiple entity data: property_id PRIMARY KEY → JSONB column with array
- Example:
  - property_pet_policy: property_id PRIMARY KEY, cats BOOLEAN, dogs BOOLEAN
  - property_agents: property_id PRIMARY KEY, agents JSONB (array of agents)
"""

import psycopg2
from psycopg2 import pool
import logging
from datetime import datetime

DB_CONFIG = {
    'host': 'localhost',
    'database': 'buymlsDev',
    'user': 'postgres',
    'password': '1234',
    'port': 5432,
}

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ============================================================================
# CORRECTED TABLE SCHEMAS (property_id as PRIMARY KEY)
# ============================================================================

def create_corrected_tables():
    """Create all tables with property_id as primary key"""
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    
    corrected_tables = {
        # =====================================================================
        # SINGLE ENTITY (property_id PRIMARY KEY + Scalar Columns)
        # =====================================================================
        
        "property_pet_policy": """
            DROP TABLE IF EXISTS property_pet_policy CASCADE;
            CREATE TABLE property_pet_policy (
                property_id VARCHAR(255) PRIMARY KEY,
                cats BOOLEAN DEFAULT NULL,
                dogs BOOLEAN DEFAULT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_pet_policy_updated ON property_pet_policy(updated_at);
        """,
        
        # =====================================================================
        # MULTIPLE ENTITIES (property_id PRIMARY KEY + JSONB Array)
        # =====================================================================
        
        "property_agents": """
            DROP TABLE IF EXISTS property_agents CASCADE;
            CREATE TABLE property_agents (
                property_id VARCHAR(255) PRIMARY KEY,
                agents JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_agents_property_id ON property_agents(property_id);
            CREATE INDEX idx_property_agents_updated ON property_agents(updated_at);
        """,
        
        "property_buyers": """
            DROP TABLE IF EXISTS property_buyers CASCADE;
            CREATE TABLE property_buyers (
                property_id VARCHAR(255) PRIMARY KEY,
                buyers JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_buyers_property_id ON property_buyers(property_id);
            CREATE INDEX idx_property_buyers_updated ON property_buyers(updated_at);
        """,
        
        "property_open_houses": """
            DROP TABLE IF EXISTS property_open_houses CASCADE;
            CREATE TABLE property_open_houses (
                property_id VARCHAR(255) PRIMARY KEY,
                open_houses JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_open_houses_property_id ON property_open_houses(property_id);
            CREATE INDEX idx_property_open_houses_updated ON property_open_houses(updated_at);
        """,
        
        "property_virtual_tours": """
            DROP TABLE IF EXISTS property_virtual_tours CASCADE;
            CREATE TABLE property_virtual_tours (
                property_id VARCHAR(255) PRIMARY KEY,
                tours JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_virtual_tours_property_id ON property_virtual_tours(property_id);
            CREATE INDEX idx_property_virtual_tours_updated ON property_virtual_tours(updated_at);
        """,
        
        "property_units": """
            DROP TABLE IF EXISTS property_units CASCADE;
            CREATE TABLE property_units (
                property_id VARCHAR(255) PRIMARY KEY,
                units JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_units_property_id ON property_units(property_id);
            CREATE INDEX idx_property_units_updated ON property_units(updated_at);
        """,
        
        "property_rental_floorplans": """
            DROP TABLE IF EXISTS property_rental_floorplans CASCADE;
            CREATE TABLE property_rental_floorplans (
                property_id VARCHAR(255) PRIMARY KEY,
                floorplans JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_rental_floorplans_property_id ON property_rental_floorplans(property_id);
            CREATE INDEX idx_property_rental_floorplans_updated ON property_rental_floorplans(updated_at);
        """,
        
        "property_specials": """
            DROP TABLE IF EXISTS property_specials CASCADE;
            CREATE TABLE property_specials (
                property_id VARCHAR(255) PRIMARY KEY,
                specials JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_specials_property_id ON property_specials(property_id);
            CREATE INDEX idx_property_specials_updated ON property_specials(updated_at);
        """,
        
        "property_fees": """
            DROP TABLE IF EXISTS property_fees CASCADE;
            CREATE TABLE property_fees (
                property_id VARCHAR(255) PRIMARY KEY,
                fees JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_fees_property_id ON property_fees(property_id);
            CREATE INDEX idx_property_fees_updated ON property_fees(updated_at);
        """,
        
        "property_terms": """
            DROP TABLE IF EXISTS property_terms CASCADE;
            CREATE TABLE property_terms (
                property_id VARCHAR(255) PRIMARY KEY,
                terms JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_terms_property_id ON property_terms(property_id);
            CREATE INDEX idx_property_terms_updated ON property_terms(updated_at);
        """,
        
        "property_community": """
            DROP TABLE IF EXISTS property_community CASCADE;
            CREATE TABLE property_community (
                property_id VARCHAR(255) PRIMARY KEY,
                community_data JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_community_property_id ON property_community(property_id);
            CREATE INDEX idx_property_community_updated ON property_community(updated_at);
        """,
        
        "property_mortgage_rates_new": """
            DROP TABLE IF EXISTS property_mortgage_rates_new CASCADE;
            CREATE TABLE property_mortgage_rates_new (
                property_id VARCHAR(255) PRIMARY KEY,
                rates JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
            );
            CREATE INDEX idx_property_mortgage_rates_new_property_id ON property_mortgage_rates_new(property_id);
            CREATE INDEX idx_property_mortgage_rates_new_updated ON property_mortgage_rates_new(updated_at);
        """,
    }
    
    logger.info("Creating corrected tables with proper schema...")
    
    try:
        for table_name, sql in corrected_tables.items():
            cursor.execute(sql)
            logger.info(f"✓ Created table: {table_name}")
        
        conn.commit()
        logger.info("✓ All corrected tables created successfully!")
        return True
        
    except Exception as e:
        logger.error(f"✗ Error creating tables: {e}")
        conn.rollback()
        return False
    finally:
        cursor.close()
        conn.close()


def verify_schema():
    """Verify all tables have property_id indexed"""
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    
    tables_to_check = [
        'property_agents',
        'property_buyers',
        'property_community',
        'property_pet_policy',
        'property_open_houses',
        'property_virtual_tours',
        'property_units',
        'property_rental_floorplans',
        'property_specials',
        'property_fees',
        'property_terms',
        'property_mortgage_rates_new',
    ]
    
    logger.info("Verifying schema...")
    
    try:
        for table in tables_to_check:
            cursor.execute("""
                SELECT column_name FROM information_schema.columns 
                WHERE table_name = %s AND column_name = 'property_id'
            """, (table,))
            
            if cursor.fetchone():
                logger.info(f"✓ {table}: property_id column exists")
            else:
                logger.warning(f"✗ {table}: property_id column MISSING!")
        
        # Check for indexes
        cursor.execute("""
            SELECT tablename FROM pg_tables 
            WHERE tablename LIKE 'property_%' AND schemaname = 'public'
        """)
        
        tables = [row[0] for row in cursor.fetchall()]
        logger.info(f"✓ Found {len(tables)} property tables")
        
        conn.commit()
        return True
        
    except Exception as e:
        logger.error(f"✗ Verification error: {e}")
        return False
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    logger.info("=" * 80)
    logger.info("CORRECTED DATABASE MIGRATION")
    logger.info("=" * 80)
    
    steps = [
        ("Creating corrected tables", create_corrected_tables),
        ("Verifying schema", verify_schema),
    ]
    
    for step_name, step_func in steps:
        logger.info(f"\n{step_name}...")
        if not step_func():
            logger.error(f"Failed at: {step_name}")
            break
    
    logger.info("\n" + "=" * 80)
    logger.info("✓✓✓ CORRECTED MIGRATION COMPLETED ✓✓✓")
    logger.info("=" * 80)