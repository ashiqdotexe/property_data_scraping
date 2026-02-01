import os
import json
import logging
import psycopg2
import psycopg2.extras
from psycopg2 import pool
from flask import Flask, request, jsonify, abort, redirect, send_from_directory, url_for
from functools import wraps, lru_cache
from datetime import date, datetime
from decimal import Decimal
import time
import requests
from collections import OrderedDict
import re
from dotenv import load_dotenv

load_dotenv()

PRIMARY_API_KEY = os.getenv("PRIMARY_API_KEY")
SECONDARY_API_KEY = os.getenv("SECONDARY_API_KEY")

# =============================================================================
# CONFIGURATION
# =============================================================================
API_KEYS = {
    PRIMARY_API_KEY: {  # Primary key with full access
        "name": "primary_key",
        "include_photos": True,
        "description": "Full access - includes photos in responses"
    },
    SECONDARY_API_KEY: {  # Secondary key with limited access
        "name": "secondary_key",
        "include_photos": False,
        "description": "Limited access - photos hidden from responses"
    }
}

DB_CONFIG = {
    'host': 'localhost',
    'database': 'buymlsDev',
    'user': 'postgres',
    'password': '1234',
    'port': 5432
}

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

app = Flask(__name__)
# At app startup

# WITH this:
db_pool = None

def get_db_pool():
    """Get or create database connection pool."""
    global db_pool
    if db_pool is None:
        db_pool = psycopg2.pool.SimpleConnectionPool(5, 20, **DB_CONFIG)
        logger.info("Database pool initialized (5-20 connections)")
    return db_pool

def get_db():
    """Get a database connection from the pool."""
    pool = get_db_pool()
    return pool.getconn()

def put_db(conn):
    """Return connection to pool."""
    try:
        pool = get_db_pool()
        pool.putconn(conn)
    except Exception as e:
        logger.error(f"Error returning connection: {e}")
# =============================================================================
# Database CONFIGURATION
# =============================================================================

DATABASE_TABLES = {
    "property_listings": """
        CREATE TABLE IF NOT EXISTS property_listings (
            property_id VARCHAR(255) PRIMARY KEY,
            source VARCHAR(50),
            status VARCHAR(50),
            list_price NUMERIC(15, 2),
            list_price_min NUMERIC(15, 2),
            list_price_max NUMERIC(15, 2),
            price_per_sqft NUMERIC(10, 2),
            href VARCHAR(2000),
            address VARCHAR(500),
            city VARCHAR(255),
            state VARCHAR(255),
            state_code VARCHAR(10),
            postal_code VARCHAR(20),
            country_code VARCHAR(10),
            county_name VARCHAR(255),
            county_code VARCHAR(50),
            lat NUMERIC(12, 8),
            lon NUMERIC(12, 8),
            p_name VARCHAR(500),
            p_type VARCHAR(100),
            sub_type VARCHAR(100),
            beds NUMERIC(5, 1),
            beds_min NUMERIC(5, 1),
            beds_max NUMERIC(5, 1),
            baths NUMERIC(5, 1),
            baths_consolidated NUMERIC(5, 1),
            baths_min NUMERIC(5, 1),
            baths_max NUMERIC(5, 1),
            sqft NUMERIC(10, 2),
            sqft_min NUMERIC(10, 2),
            sqft_max NUMERIC(10, 2),
            lot_sqft NUMERIC(15, 2),
            year_built INTEGER,
            garage NUMERIC(5, 1),
            stories NUMERIC(5, 1),
            list_date TIMESTAMP,
            last_update_date TIMESTAMP,
            sold_date TIMESTAMP,
            last_sold_date TIMESTAMP,
            last_sold_price NUMERIC(15, 2),
            last_price_change_date TIMESTAMP,
            last_price_change_amount NUMERIC(15, 2),
            listing_id VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_property_listings_id ON property_listings(property_id);
        """,
    
    "property_flags": """
        CREATE TABLE IF NOT EXISTS property_flags (
            property_id VARCHAR(255) PRIMARY KEY,
            is_contingent BOOLEAN,
            is_new_construction BOOLEAN,
            is_pending BOOLEAN,
            is_foreclosure BOOLEAN,
            is_price_reduced BOOLEAN,
            is_new_listing BOOLEAN,
            is_under_contract BOOLEAN,
            is_coming_soon BOOLEAN,
            is_deal_available BOOLEAN,
            is_subdivision BOOLEAN,
            is_plan BOOLEAN,
            is_usda_eligible BOOLEAN,
            pool BOOLEAN,
            patio BOOLEAN,
            basement BOOLEAN,
            fireplace BOOLEAN,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_advertisers": """
        CREATE TABLE IF NOT EXISTS property_advertisers (
            property_id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255),
            type VARCHAR(100),
            email VARCHAR(255),
            phone VARCHAR(50),
            fulfillment_id VARCHAR(100),
            nrds_id VARCHAR(100),
            state_license VARCHAR(100),
            office_name VARCHAR(255),
            office_phone VARCHAR(50),
            office_fulfillment_id VARCHAR(100),
            city VARCHAR(255),
            state VARCHAR(255),
            state_code VARCHAR(10),
            zip_code VARCHAR(20),
            country_code VARCHAR(10),
            county_name VARCHAR(255),
            county_code VARCHAR(50),
            agent_image VARCHAR(2000),
            broker_name VARCHAR(255),
            broker_fulfillment_id VARCHAR(100),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_photos": """
        CREATE TABLE IF NOT EXISTS property_photos (
            property_id VARCHAR(255) PRIMARY KEY,
            photo_count INTEGER,
            photo_urls JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_lead_attributes": """
        CREATE TABLE IF NOT EXISTS property_lead_attributes (
            property_id VARCHAR(255) PRIMARY KEY,
            lead_type VARCHAR(100),
            show_lead_form BOOLEAN,
            disclaimer_text TEXT,
            is_tcpa_message_enabled BOOLEAN,
            show_text_leads BOOLEAN,
            is_premium_ldp BOOLEAN,
            is_schedule_a_tour BOOLEAN,
            flip_the_market_enabled BOOLEAN,
            cashback_enabled BOOLEAN,
            show_contact_a_lender BOOLEAN,
            show_veterans_united BOOLEAN,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_schools": """
        CREATE TABLE IF NOT EXISTS property_schools (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            school_id VARCHAR(255),
            school_name VARCHAR(500),
            grade_range VARCHAR(50),
            distance_in_miles NUMERIC(10, 2),
            district_id VARCHAR(255),
            district_name VARCHAR(500),
            funding_type VARCHAR(50),
            rating NUMERIC(5, 1),
            student_count INTEGER,
            lat NUMERIC(12, 8),
            lon NUMERIC(12, 8),
            education_levels JSONB,
            grades JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_schools ON property_schools(property_id);
        """,
    
    "property_tax_history": """
        CREATE TABLE IF NOT EXISTS property_tax_history (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            year INTEGER,
            tax_amount NUMERIC(15, 2),
            building_assessment NUMERIC(15, 2),
            land_assessment NUMERIC(15, 2),
            total_assessment NUMERIC(15, 2),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_tax ON property_tax_history(property_id);
        """,
    
    "property_history": """
        CREATE TABLE IF NOT EXISTS property_history (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            event_date TIMESTAMP,
            event_name VARCHAR(255),
            price NUMERIC(15, 2),
            source_name VARCHAR(255),
            sqft NUMERIC(10, 2),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_history ON property_history(property_id);
        """,
    
    "property_neighborhoods": """
        CREATE TABLE IF NOT EXISTS property_neighborhoods (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            name VARCHAR(500),
            median_price_per_sqft NUMERIC(10, 2),
            median_sold_price NUMERIC(15, 2),
            median_listing_price NUMERIC(15, 2),
            median_days_on_market INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_neighborhoods ON property_neighborhoods(property_id);
        """,
    
    "property_estimates": """
        CREATE TABLE IF NOT EXISTS property_estimates (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            source_type VARCHAR(100),
            source_name VARCHAR(255),
            estimate_type VARCHAR(50),
            estimate_date TIMESTAMP,
            estimate_value NUMERIC(15, 2),
            is_best BOOLEAN,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_estimates ON property_estimates(property_id);
        """,
    
    "property_details": """
        CREATE TABLE IF NOT EXISTS property_details (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            category VARCHAR(255),
            text_details JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_details ON property_details(property_id);
        """,
    
    "property_mortgage": """
        CREATE TABLE IF NOT EXISTS property_mortgage (
            property_id VARCHAR(255) PRIMARY KEY,
            is_listing_price_eligible_for_fha BOOLEAN,
            is_dpa_eligible BOOLEAN,
            county_fha_loan_limit NUMERIC(15, 2),
            property_tax_rate NUMERIC(10, 6),
            rates_url VARCHAR(2000),
            estimate_loan_amount NUMERIC(15, 2),
            estimate_monthly_payment NUMERIC(10, 2),
            estimate_total_payment NUMERIC(15, 2),
            estimate_down_payment NUMERIC(15, 2),
            average_rate NUMERIC(10, 6),
            rate_term INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_mortgage_rates": """
        CREATE TABLE IF NOT EXISTS property_mortgage_rates (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            loan_id VARCHAR(100),
            rate NUMERIC(10, 6),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_mortgage_rates ON property_mortgage_rates(property_id);
        """,
    
    "property_mortgage_payment_details": """
        CREATE TABLE IF NOT EXISTS property_mortgage_payment_details (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            payment_type VARCHAR(100),
            amount NUMERIC(10, 2),
            display_name VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_payment_details ON property_mortgage_payment_details(property_id);
        """,
    
    "property_local_info": """
        CREATE TABLE IF NOT EXISTS property_local_info (
            property_id VARCHAR(255) PRIMARY KEY,
            noise_score NUMERIC(5, 2),
            noise_categories JSONB,
            flood_fsid VARCHAR(255),
            flood_factor_score INTEGER,
            flood_trend_paragraph TEXT,
            firststreet_url VARCHAR(2000),
            fema_zone JSONB,
            flood_insurance_text TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_branding": """
        CREATE TABLE IF NOT EXISTS property_branding (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            type VARCHAR(100),
            name VARCHAR(500),
            phone VARCHAR(50),
            photo VARCHAR(2000),
            slogan VARCHAR(500),
            accent_color VARCHAR(20),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_branding ON property_branding(property_id);
        """,
    
    "property_consumer_advertisers": """
        CREATE TABLE IF NOT EXISTS property_consumer_advertisers (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            advertiser_id VARCHAR(100),
            office_id VARCHAR(100),
            agent_id VARCHAR(100),
            name VARCHAR(255),
            phone VARCHAR(50),
            type VARCHAR(100),
            href VARCHAR(2000),
            photo VARCHAR(2000),
            show_realtor_logo BOOLEAN,
            hours VARCHAR(500),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_consumer_advertisers ON property_consumer_advertisers(property_id);
        """,
    
    "property_source_info": """
        CREATE TABLE IF NOT EXISTS property_source_info (
            property_id VARCHAR(255) PRIMARY KEY,
            source_id VARCHAR(50),
            source_name VARCHAR(255),
            source_type VARCHAR(50),
            feed_type VARCHAR(100),
            disclaimer_text TEXT,
            disclaimer_href VARCHAR(2000),
            listing_id VARCHAR(255),
            plan_id VARCHAR(255),
            spec_id VARCHAR(255),
            community_id VARCHAR(255),
            agents_list JSONB,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
    
    "property_products": """
        CREATE TABLE IF NOT EXISTS property_products (
            id SERIAL PRIMARY KEY,
            property_id VARCHAR(255),
            product_name VARCHAR(100),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_property_products ON property_products(property_id);
        """,
    
    "property_hoa_info": """
        CREATE TABLE IF NOT EXISTS property_hoa_info (
            property_id VARCHAR(255) PRIMARY KEY,
            hoa_fee NUMERIC(10, 2),
            association_name VARCHAR(255),
            association_type VARCHAR(100),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (property_id) REFERENCES property_listings(property_id) ON DELETE CASCADE
        );
        """,
}


# ============================================
# INITIALIZATION FUNCTION
# ============================================

def init_property_tables(db):
    """Initialize all property tables in database."""
    try:
        cursor = db.cursor()
        for table_name, create_sql in DATABASE_TABLES.items():
            cursor.execute(create_sql)
        db.commit()
        cursor.close()
        logger.info("All property tables initialized successfully")
    except Exception as e:
        logger.error(f"Error initializing property tables: {e}")
        db.rollback()


# ============================================
# MAIN SAVE FUNCTION
# ============================================

"""
UPDATED SAVE FUNCTIONS FOR FLASK APP
Add these functions to your app.py to save all missing data

This file contains comprehensive save functions for:
1. Multiple agents/advertisers
2. Buyers
3. Community
4. Pet policy
5. Open houses
6. Virtual tours
7. Units
8. Rental floorplans
9. Specials
10. Fees
11. Terms
12. Mortgage rates
"""

import json
import logging

logger = logging.getLogger(__name__)

# ============================================================================
# THESE FUNCTIONS SHOULD BE ADDED TO YOUR save_property_to_db() CALL
# ============================================================================

def save_property_to_db(property_data, property_id, source_type):
    """
    UPDATED main save function - includes ALL missing tables
    Replace your existing save_property_to_db() with this version
    """
    db = None
    try:
        db = get_db()
        cursor = db.cursor()
        
        listing = property_data.get('data', {})
        
        # Existing tables (already working)
        save_listing_data(cursor, db, property_id, listing, source_type)
        save_flags_data(cursor, db, property_id, listing)
        save_photos_data(cursor, db, property_id, listing)
        save_lead_attributes_data(cursor, db, property_id, listing)
        
        # Existing JSONB tables (already working)
        save_schools_data_jsonb(cursor, db, property_id, listing)
        save_tax_history_data_jsonb(cursor, db, property_id, listing)
        save_property_history_data_jsonb(cursor, db, property_id, listing)
        save_neighborhoods_data_jsonb(cursor, db, property_id, listing)
        save_estimates_data_jsonb(cursor, db, property_id, listing)
        save_details_data_jsonb(cursor, db, property_id, listing)
        save_mortgage_data_jsonb(cursor, db, property_id, listing)
        save_local_info_data_jsonb(cursor, db, property_id, listing)
        save_branding_data_jsonb(cursor, db, property_id, listing)
        save_consumer_advertisers_data_jsonb(cursor, db, property_id, listing)
        save_source_info_data_jsonb(cursor, db, property_id, listing)
        save_products_data_jsonb(cursor, db, property_id, listing)
        save_hoa_info_data_jsonb(cursor, db, property_id, listing)
        
        # ===== NEW FUNCTIONS FOR MISSING DATA =====
        save_agents_data(cursor, db, property_id, listing)           # Multiple agents
        save_buyers_data(cursor, db, property_id, listing)           # Buyers
        save_community_data(cursor, db, property_id, listing)        # Community
        save_pet_policy_data(cursor, db, property_id, listing)       # Pet policy
        save_open_houses_data(cursor, db, property_id, listing)      # Open houses
        save_virtual_tours_data(cursor, db, property_id, listing)    # Virtual tours
        save_units_data(cursor, db, property_id, listing)            # Units
        save_rental_floorplans_data(cursor, db, property_id, listing)  # Rental floorplans
        save_specials_data(cursor, db, property_id, listing)         # Specials
        save_fees_data(cursor, db, property_id, listing)             # Fees
        save_terms_data(cursor, db, property_id, listing)            # Terms
        save_mortgage_rates_data(cursor, db, property_id, listing)   # Mortgage rates
        
        # Commit the transaction
        db.commit()
        cursor.close()
        logger.info(f"Property {property_id} saved to database successfully (ALL DATA)")
        return True
        
    except Exception as e:
        logger.error(f"Error saving property {property_id} to database: {e}", exc_info=True)
        if db:
            try:
                db.rollback()
            except:
                pass
        return False
    finally:
        if db:
            put_db(db)


# ============================================================================
# UPDATED: Existing table save functions (keep most as-is, just add new columns)
# ============================================================================

def save_listing_data(cursor, db, property_id, listing, source_type):
    """Save property listing data - UPDATED for new columns."""
    location = listing.get('location', {})
    address = location.get('address', {})
    description = listing.get('description', {})
    county = location.get('county', {})
    coord = address.get('coordinate', {})
    
    sql = """
        INSERT INTO property_listings 
        (property_id, source, status, list_price, list_price_min, list_price_max, price_per_sqft,
         href, address, city, state, state_code, postal_code, country_code,
         county_name, county_code, lat, lon, p_name, p_type, sub_type,
         beds, beds_min, beds_max, baths, baths_consolidated, baths_min, baths_max,
         sqft, sqft_min, sqft_max, lot_sqft, year_built, garage, stories,
         list_date, last_update_date, last_sold_date, last_sold_price,
         last_price_change_date, last_price_change_amount, listing_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (property_id) DO UPDATE SET
        source=EXCLUDED.source, status=EXCLUDED.status, list_price=EXCLUDED.list_price, 
        list_price_min=EXCLUDED.list_price_min, list_price_max=EXCLUDED.list_price_max,
        price_per_sqft=EXCLUDED.price_per_sqft, href=EXCLUDED.href, address=EXCLUDED.address, 
        city=EXCLUDED.city, state=EXCLUDED.state, state_code=EXCLUDED.state_code, 
        postal_code=EXCLUDED.postal_code, country_code=EXCLUDED.country_code,
        county_name=EXCLUDED.county_name, county_code=EXCLUDED.county_code,
        lat=EXCLUDED.lat, lon=EXCLUDED.lon, p_name=EXCLUDED.p_name, p_type=EXCLUDED.p_type,
        sub_type=EXCLUDED.sub_type, beds=EXCLUDED.beds, beds_min=EXCLUDED.beds_min,
        beds_max=EXCLUDED.beds_max, baths=EXCLUDED.baths, baths_consolidated=EXCLUDED.baths_consolidated,
        baths_min=EXCLUDED.baths_min, baths_max=EXCLUDED.baths_max, sqft=EXCLUDED.sqft,
        sqft_min=EXCLUDED.sqft_min, sqft_max=EXCLUDED.sqft_max, lot_sqft=EXCLUDED.lot_sqft,
        year_built=EXCLUDED.year_built, garage=EXCLUDED.garage, stories=EXCLUDED.stories,
        list_date=EXCLUDED.list_date, last_update_date=EXCLUDED.last_update_date,
        last_sold_date=EXCLUDED.last_sold_date, last_sold_price=EXCLUDED.last_sold_price,
        last_price_change_date=EXCLUDED.last_price_change_date,
        last_price_change_amount=EXCLUDED.last_price_change_amount,
        listing_id=EXCLUDED.listing_id, updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        property_id,                              
        source_type,                              
        listing.get('status'),                    
        listing.get('list_price'),                
        listing.get('list_price_min'),            
        listing.get('list_price_max'),            
        listing.get('price_per_sqft'),            
        listing.get('href'),                      
        address.get('line'),                      
        address.get('city'),                      
        address.get('state'),                     
        address.get('state_code'),                
        address.get('postal_code'),               
        None,                                     # country_code
        county.get('name'),                       
        county.get('fips_code'),                  
        coord.get('lat'),                         
        coord.get('lon'),                         
        description.get('name'),                  
        description.get('type'),                  
        description.get('sub_type'),              # NEW
        description.get('beds'),                  
        description.get('beds_min'),              
        description.get('beds_max'),              
        description.get('baths'),                 # NEW
        description.get('baths_consolidated'),    
        description.get('baths_min'),             
        description.get('baths_max'),             
        description.get('sqft'),                  
        description.get('sqft_min'),              
        description.get('sqft_max'),              
        description.get('lot_sqft'),              
        description.get('year_built'),            
        description.get('garage'),                
        description.get('stories'),               # NEW
        listing.get('list_date'),                 
        listing.get('last_update_date'),          
        listing.get('last_sold_date'),            
        listing.get('last_sold_price'),           
        listing.get('last_price_change_date'),    # NEW
        listing.get('last_price_change_amount'),  # NEW
        listing.get('listing_id')                 # NEW
    )
    
    cursor.execute(sql, values)


def save_flags_data(cursor, db, property_id, listing):
    """Save property flags - UPDATED with new columns."""
    flags = listing.get('flags', {})
    sql = """
        INSERT INTO property_flags 
        (property_id, is_contingent, is_new_construction, is_pending, is_foreclosure,
         is_price_reduced, is_new_listing, is_under_contract, is_coming_soon,
         is_deal_available, is_subdivision, is_plan, is_usda_eligible, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            is_contingent=EXCLUDED.is_contingent,
            is_new_construction=EXCLUDED.is_new_construction,
            is_pending=EXCLUDED.is_pending,
            is_foreclosure=EXCLUDED.is_foreclosure,
            is_price_reduced=EXCLUDED.is_price_reduced,
            is_new_listing=EXCLUDED.is_new_listing,
            is_under_contract=EXCLUDED.is_under_contract,
            is_coming_soon=EXCLUDED.is_coming_soon,
            is_deal_available=EXCLUDED.is_deal_available,
            is_subdivision=EXCLUDED.is_subdivision,
            is_plan=EXCLUDED.is_plan,
            is_usda_eligible=EXCLUDED.is_usda_eligible,
            updated_at=CURRENT_TIMESTAMP
    """
    values = (
        property_id, flags.get('is_contingent'), flags.get('is_new_construction'),
        flags.get('is_pending'), flags.get('is_foreclosure'),
        flags.get('is_price_reduced'), flags.get('is_new_listing'),
        flags.get('is_under_contract'), flags.get('is_coming_soon'),
        flags.get('is_deal_available'), flags.get('is_subdivision'),  # NEW
        flags.get('is_plan'), flags.get('is_usda_eligible')           # NEW
    )
    cursor.execute(sql, values)


def save_advertisers_data(cursor, db, property_id, listing):
    """Save property advertiser/agent data - UPDATED for new columns."""
    advertisers = listing.get('advertisers', [])
    if not advertisers:
        return
    
    advertiser = advertisers[0]
    office = advertiser.get('office', {}) or {}
    broker = advertiser.get('broker', {}) or {}
    
    phones = advertiser.get('phones', [])
    phone = phones[0].get('number') if phones else None
    office_phones = office.get('phones', [])
    office_phone = office_phones[0].get('number') if office_phones else None
    office_address = office.get('address', {}) or {}
    
    sql = """
        INSERT INTO property_advertisers
        (property_id, name, type, email, phone, fulfillment_id, nrds_id, state_license,
         office_name, office_phone, office_fulfillment_id, city, state_code,
         broker_name, broker_fulfillment_id, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            name=EXCLUDED.name,
            type=EXCLUDED.type,
            email=EXCLUDED.email,
            phone=EXCLUDED.phone,
            fulfillment_id=EXCLUDED.fulfillment_id,
            nrds_id=EXCLUDED.nrds_id,
            state_license=EXCLUDED.state_license,
            office_name=EXCLUDED.office_name,
            office_phone=EXCLUDED.office_phone,
            office_fulfillment_id=EXCLUDED.office_fulfillment_id,
            city=EXCLUDED.city,
            state_code=EXCLUDED.state_code,
            broker_name=EXCLUDED.broker_name,
            broker_fulfillment_id=EXCLUDED.broker_fulfillment_id,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        property_id, advertiser.get('name'), advertiser.get('type'),
        advertiser.get('email'), phone,
        advertiser.get('fulfillment_id'), advertiser.get('nrds_id'),
        advertiser.get('state_license'),  # NEW
        office.get('name'), office_phone,
        office.get('fulfillment_id'),     # NEW
        office_address.get('city'),
        office_address.get('state_code'),
        broker.get('name'),                # NEW
        broker.get('fulfillment_id')       # NEW
    )
    cursor.execute(sql, values)


def save_photos_data(cursor, db, property_id, listing):
    """Save property photos - UPDATED with photo_count."""
    photos = listing.get('photos', [])
    photo_urls = [p.get('href') for p in photos] if photos else []
    
    sql = """
        INSERT INTO property_photos (property_id, photo_count, photo_urls, updated_at)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            photo_count=EXCLUDED.photo_count,
            photo_urls=EXCLUDED.photo_urls,
            updated_at=CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, len(photos), json.dumps(photo_urls)))


def save_lead_attributes_data(cursor, db, property_id, listing):
    """Save lead attributes - UPDATED with timestamps."""
    lead_attrs = listing.get('lead_attributes', {})
    opcity = lead_attrs.get('opcity_lead_attributes', {}) or {}
    ready = lead_attrs.get('ready_connect_mortgage', {}) or {}
    
    sql = """
        INSERT INTO property_lead_attributes
        (property_id, lead_type, show_lead_form, disclaimer_text,
         is_tcpa_message_enabled, show_text_leads, is_premium_ldp, is_schedule_a_tour,
         flip_the_market_enabled, cashback_enabled, show_contact_a_lender, show_veterans_united,
         updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            lead_type=EXCLUDED.lead_type,
            show_lead_form=EXCLUDED.show_lead_form,
            disclaimer_text=EXCLUDED.disclaimer_text,
            is_tcpa_message_enabled=EXCLUDED.is_tcpa_message_enabled,
            show_text_leads=EXCLUDED.show_text_leads,
            is_premium_ldp=EXCLUDED.is_premium_ldp,
            is_schedule_a_tour=EXCLUDED.is_schedule_a_tour,
            flip_the_market_enabled=EXCLUDED.flip_the_market_enabled,
            cashback_enabled=EXCLUDED.cashback_enabled,
            show_contact_a_lender=EXCLUDED.show_contact_a_lender,
            show_veterans_united=EXCLUDED.show_veterans_united,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        property_id, lead_attrs.get('lead_type'), lead_attrs.get('show_lead_form'),
        lead_attrs.get('disclaimer_text'), lead_attrs.get('is_tcpa_message_enabled'),
        lead_attrs.get('show_text_leads'), lead_attrs.get('is_premium_ldp'),
        lead_attrs.get('is_schedule_a_tour'), opcity.get('flip_the_market_enabled'),
        opcity.get('cashback_enabled'), ready.get('show_contact_a_lender'),
        ready.get('show_veterans_united')
    )
    cursor.execute(sql, values)


# ============================================================================
# NEW JSONB TABLE SAVE FUNCTIONS
# ============================================================================

def save_schools_data_jsonb(cursor, db, property_id, listing):
    """Save schools as JSONB (single row per property)."""
    schools_data = listing.get('nearby_schools', {}).get('schools', [])
    
    sql = """
        INSERT INTO property_schools (property_id, schools, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            schools=EXCLUDED.schools,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(schools_data)))


def save_tax_history_data_jsonb(cursor, db, property_id, listing):
    """Save tax history as JSONB."""
    tax_history = listing.get('tax_history', [])
    
    sql = """
        INSERT INTO property_tax_history (property_id, tax_history, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            tax_history=EXCLUDED.tax_history,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(tax_history)))


def save_property_history_data_jsonb(cursor, db, property_id, listing):
    """Save property history as JSONB."""
    prop_history = listing.get('property_history', [])
    
    sql = """
        INSERT INTO property_history (property_id, history, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            history=EXCLUDED.history,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(prop_history)))


def save_neighborhoods_data_jsonb(cursor, db, property_id, listing):
    """Save neighborhoods as JSONB."""
    location = listing.get('location', {})
    neighborhoods = location.get('neighborhoods', [])
    
    sql = """
        INSERT INTO property_neighborhoods (property_id, neighborhoods, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            neighborhoods=EXCLUDED.neighborhoods,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(neighborhoods)))


def save_estimates_data_jsonb(cursor, db, property_id, listing):
    """Save all estimates as JSONB."""
    estimates = listing.get('estimates', {})
    
    sql = """
        INSERT INTO property_estimates (property_id, estimates, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            estimates=EXCLUDED.estimates,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(estimates)))


def save_details_data_jsonb(cursor, db, property_id, listing):
    """Save property details as JSONB."""
    details = listing.get('details', [])
    
    sql = """
        INSERT INTO property_details (property_id, details, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            details=EXCLUDED.details,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(details)))


def save_mortgage_data_jsonb(cursor, db, property_id, listing):
    """Save all mortgage data as JSONB."""
    mortgage = listing.get('mortgage', {})
    
    sql = """
        INSERT INTO property_mortgage (property_id, mortgage_data, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            mortgage_data=EXCLUDED.mortgage_data,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(mortgage)))


def save_local_info_data_jsonb(cursor, db, property_id, listing):
    """Save local info as JSONB."""
    local = listing.get('local', {})
    
    sql = """
        INSERT INTO property_local_info (property_id, local_data, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            local_data=EXCLUDED.local_data,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(local)))


def save_branding_data_jsonb(cursor, db, property_id, listing):
    """Save branding data as JSONB."""
    branding = listing.get('branding', [])
    
    sql = """
        INSERT INTO property_branding (property_id, branding, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            branding=EXCLUDED.branding,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(branding)))


def save_consumer_advertisers_data_jsonb(cursor, db, property_id, listing):
    """Save consumer advertisers as JSONB."""
    consumer_ads = listing.get('consumer_advertisers', [])
    
    sql = """
        INSERT INTO property_consumer_advertisers (property_id, consumer_advertisers, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            consumer_advertisers=EXCLUDED.consumer_advertisers,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(consumer_ads)))


def save_source_info_data_jsonb(cursor, db, property_id, listing):
    """Save source info as JSONB."""
    source = listing.get('source', {})
    
    sql = """
        INSERT INTO property_source_info (property_id, source_data, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            source_data=EXCLUDED.source_data,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(source)))


def save_products_data_jsonb(cursor, db, property_id, listing):
    """Save products as JSONB."""
    products = listing.get('products', {}).get('products', [])
    
    sql = """
        INSERT INTO property_products (property_id, products, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            products=EXCLUDED.products,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(products)))


def save_hoa_info_data_jsonb(cursor, db, property_id, listing):
    """Save HOA info as JSONB."""
    hoa = listing.get('hoa', {})
    
    sql = """
        INSERT INTO property_hoa_info (property_id, hoa_data, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET 
            hoa_data=EXCLUDED.hoa_data,
            updated_at=CURRENT_TIMESTAMP
    """
    cursor.execute(sql, (property_id, json.dumps(hoa)))



def save_agents_data(cursor, db, property_id, listing):
    """
    Save ALL agents/advertisers (handles multiple rows)
    FIXES: Only saving first agent
    """
    advertisers = listing.get('advertisers', [])
    
    # First, delete old agents for this property to avoid duplicates
    cursor.execute("DELETE FROM property_agents WHERE property_id = %s", (property_id,))
    
    for agent_index, advertiser in enumerate(advertisers):
        office = advertiser.get('office', {}) or {}
        broker = advertiser.get('broker', {}) or {}
        builder = advertiser.get('builder', {}) or {}
        phones = advertiser.get('phones', [])
        office_phones = office.get('phones', [])
        
        phone = phones[0].get('number') if phones else None
        office_phone = office_phones[0].get('number') if office_phones else None
        office_address = office.get('address', {}) or {}
        
        sql = """
            INSERT INTO property_agents
            (property_id, agent_index, fulfillment_id, nrds_id, name, type, email,
             phone, state_license, builder_name, builder_href, office_id, office_name,
             office_phone, office_fulfillment_id, office_email, office_href,
             office_address, office_phones, office_photo, broker_fulfillment_id,
             broker_name, photo, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        """
        
        values = (
            property_id,
            agent_index,
            advertiser.get('fulfillment_id'),
            advertiser.get('nrds_id'),
            advertiser.get('name'),
            advertiser.get('type'),
            advertiser.get('email'),
            phone,
            advertiser.get('state_license'),
            builder.get('name'),
            builder.get('href'),
            office.get('fulfillment_id'),
            office.get('name'),
            office_phone,
            office.get('fulfillment_id'),
            office.get('email'),
            office.get('href'),
            json.dumps(office_address),
            json.dumps(office_phones),
            office.get('photo', {}).get('href') if office.get('photo') else None,
            broker.get('fulfillment_id'),
            broker.get('name'),
            advertiser.get('photo', {}).get('href') if advertiser.get('photo') else None,
        )
        
        cursor.execute(sql, values)
    
    # logger.info(f"✓ Saved {len(advertisers)} agent(s) for property {property_id}")


def save_agents_data(cursor, db, property_id, listing):
    """
    Save ALL agents as JSONB array (one row per property)
    property_id → PRIMARY KEY
    agents → JSONB array of all agents
    """
    advertisers = listing.get('advertisers') or []
    
    if not advertisers:
        logger.info(f"✓ No agents for property {property_id}")
        return
    
    # Process agents
    agents_array = []
    for agent_index, advertiser in enumerate(advertisers):
        office = advertiser.get('office', {}) or {}
        broker = advertiser.get('broker', {}) or {}
        builder = advertiser.get('builder', {}) or {}
        phones = advertiser.get('phones', []) or []
        office_phones = office.get('phones', []) or []
        
        phone = phones[0].get('number') if phones else None
        office_phone = office_phones[0].get('number') if office_phones else None
        office_address = office.get('address', {}) or {}
        
        agent = {
            'agent_index': agent_index,
            'fulfillment_id': advertiser.get('fulfillment_id'),
            'nrds_id': advertiser.get('nrds_id'),
            'name': advertiser.get('name'),
            'type': advertiser.get('type'),
            'email': advertiser.get('email'),
            'phone': phone,
            'state_license': advertiser.get('state_license'),
            'builder_name': builder.get('name'),
            'builder_href': builder.get('href'),
            'office_id': office.get('fulfillment_id'),
            'office_name': office.get('name'),
            'office_phone': office_phone,
            'office_email': office.get('email'),
            'office_href': office.get('href'),
            'office_address': office_address,
            'office_phones': office_phones,
            'office_photo': office.get('photo', {}).get('href') if office.get('photo') else None,
            'broker_fulfillment_id': broker.get('fulfillment_id'),
            'broker_name': broker.get('name'),
            'photo': advertiser.get('photo', {}).get('href') if advertiser.get('photo') else None,
        }
        agents_array.append(agent)
    
    sql = """
        INSERT INTO property_agents (property_id, agents, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            agents = EXCLUDED.agents,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(agents_array)))
    # logger.info(f"✓ Saved {len(agents_array)} agent(s) for property {property_id}")

def save_buyers_data(cursor, db, property_id, listing):
    """
    Save all buyers as JSONB array (one row per property)
    """
    buyers = listing.get('buyers') or []
    
    if not buyers:
        logger.info(f"✓ No buyers for property {property_id}")
        return
    
    buyers_array = []
    for buyer_index, buyer in enumerate(buyers):
        if not buyer:
            continue
        
        office = buyer.get('office', {}) or {}
        office_phones = office.get('phones', []) or []
        
        buyer_obj = {
            'buyer_index': buyer_index,
            'name': buyer.get('name'),
            'href': buyer.get('href'),
            'state_license': buyer.get('state_license'),
            'photo': buyer.get('photo', {}).get('href') if buyer.get('photo') else None,
            'office_fulfillment_id': office.get('fulfillment_id'),
            'office_name': office.get('name'),
            'office_email': office.get('email'),
            'office_href': office.get('href'),
            'office_phones': office_phones,
            'office_photo': office.get('photo', {}).get('href') if office.get('photo') else None,
        }
        buyers_array.append(buyer_obj)
    
    sql = """
        INSERT INTO property_buyers (property_id, buyers, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            buyers = EXCLUDED.buyers,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(buyers_array)))
    # logger.info(f"✓ Saved {len(buyers_array)} buyer(s) for property {property_id}")


def save_open_houses_data(cursor, db, property_id, listing):
    """
    Save all open houses as JSONB array (one row per property)
    """
    open_houses = listing.get('open_houses') or []
    
    if not open_houses:
        logger.info(f"✓ No open houses for property {property_id}")
        return
    
    open_houses_array = []
    for oh_index, open_house in enumerate(open_houses):
        oh_obj = {
            'open_house_index': oh_index,
            'start_date': open_house.get('start_date'),
            'end_date': open_house.get('end_date'),
            'time_zone': open_house.get('time_zone'),
            'methods': open_house.get('methods', []),
        }
        open_houses_array.append(oh_obj)
    
    sql = """
        INSERT INTO property_open_houses (property_id, open_houses, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            open_houses = EXCLUDED.open_houses,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(open_houses_array)))
    # logger.info(f"✓ Saved {len(open_houses_array)} open house(es) for property {property_id}")


def save_virtual_tours_data(cursor, db, property_id, listing):
    """
    Save all virtual tours as JSONB array (one row per property)
    Combines: virtual_tours, matterport, home_tours
    """
    virtual_tours = listing.get('virtual_tours') or []
    matterport = listing.get('matterport')
    home_tours = listing.get('home_tours', {}) or {}
    
    tours_array = []
    tour_index = 0
    
    # Generic virtual tours
    if virtual_tours:
        for tour in virtual_tours:
            tour_obj = {
                'tour_index': tour_index,
                'tour_type': 'generic',
                'href': tour.get('href') if isinstance(tour, dict) else tour,
            }
            tours_array.append(tour_obj)
            tour_index += 1
    
    # Matterport videos
    if matterport and matterport.get('videos'):
        for video in matterport.get('videos', []):
            tour_obj = {
                'tour_index': tour_index,
                'tour_type': 'matterport',
                'href': video.get('href'),
            }
            tours_array.append(tour_obj)
            tour_index += 1
    
    # Home tours
    if home_tours and home_tours.get('virtual_tours'):
        for tour in home_tours.get('virtual_tours', []):
            tour_obj = {
                'tour_index': tour_index,
                'tour_type': 'home_tour',
                'href': tour.get('href'),
                'label': tour.get('label'),
                'category': tour.get('category'),
            }
            tours_array.append(tour_obj)
            tour_index += 1
    
    if not tours_array:
        logger.info(f"✓ No virtual tours for property {property_id}")
        return
    
    sql = """
        INSERT INTO property_virtual_tours (property_id, tours, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            tours = EXCLUDED.tours,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(tours_array)))
    # logger.info(f"✓ Saved {len(tours_array)} virtual tour(s) for property {property_id}")


def save_units_data(cursor, db, property_id, listing):
    """
    Save all units as JSONB array (one row per property)
    """
    units = listing.get('units') or []
    
    if not units:
        logger.info(f"✓ No units for property {property_id}")
        return
    
    units_array = []
    for unit_index, unit in enumerate(units):
        description = unit.get('description', {}) or {}
        photos = unit.get('photos', []) or []
        availability = unit.get('availability', {}) or {}
        
        unit_obj = {
            'unit_index': unit_index,
            'list_price': unit.get('list_price'),
            'name': description.get('name'),
            'beds': description.get('beds'),
            'beds_min': description.get('beds_min'),
            'beds_max': description.get('beds_max'),
            'baths': description.get('baths'),
            'baths_half': description.get('baths_half'),
            'baths_full_calc': description.get('baths_full_calc'),
            'baths_partial_calc': description.get('baths_partial_calc'),
            'baths_min': description.get('baths_min'),
            'baths_max': description.get('baths_max'),
            'sqft': description.get('sqft'),
            'text': description.get('text'),
            'photos': photos,
            'availability': availability,
        }
        units_array.append(unit_obj)
    
    sql = """
        INSERT INTO property_units (property_id, units, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            units = EXCLUDED.units,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(units_array)))
    # logger.info(f"✓ Saved {len(units_array)} unit(s) for property {property_id}")


def save_rental_floorplans_data(cursor, db, property_id, listing):
    """
    Save all rental floorplans as JSONB array (one row per property)
    """
    floorplans = listing.get('community_rental_floorplans') or []
    
    if not floorplans:
        logger.info(f"✓ No rental floorplans for property {property_id}")
        return
    
    floorplans_array = []
    for fp_index, floorplan in enumerate(floorplans):
        description = floorplan.get('floorplan_description', {}) or {}
        photos = floorplan.get('photos', []) or []
        availability = floorplan.get('availability', {}) or {}
        units = floorplan.get('floorplan_units', []) or []
        
        fp_obj = {
            'floorplan_index': fp_index,
            'list_price': floorplan.get('list_price'),
            'floorplan_id': floorplan.get('floorplan_id'),
            'floorplan_name': description.get('name'),
            'floorplan_text': description.get('text'),
            'beds': description.get('beds'),
            'baths': description.get('baths'),
            'sqft': description.get('sqft'),
            'photos': photos,
            'availability': availability,
            'floorplan_units': units,
        }
        floorplans_array.append(fp_obj)
    
    sql = """
        INSERT INTO property_rental_floorplans (property_id, floorplans, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            floorplans = EXCLUDED.floorplans,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(floorplans_array)))
    # logger.info(f"✓ Saved {len(floorplans_array)} rental floorplan(s) for property {property_id}")


def save_specials_data(cursor, db, property_id, listing):
    """
    Save all specials as JSONB array (one row per property)
    """
    specials = listing.get('specials') or []
    
    if not specials:
        logger.info(f"✓ No specials for property {property_id}")
        return
    
    specials_array = []
    for special_index, special in enumerate(specials):
        special_obj = {
            'special_index': special_index,
            'description': special.get('description') if isinstance(special, dict) else str(special),
        }
        specials_array.append(special_obj)
    
    sql = """
        INSERT INTO property_specials (property_id, specials, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            specials = EXCLUDED.specials,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(specials_array)))
    # logger.info(f"✓ Saved {len(specials_array)} special(s) for property {property_id}")


def save_fees_data(cursor, db, property_id, listing):
    """
    Save all fees as JSONB array (monthly + one-time)
    One row per property with fees array
    """
    monthly_fees = listing.get('monthly_fees') or []
    one_time_fees = listing.get('one_time_fees') or []
    
    fees_array = []
    fee_index = 0
    
    # Monthly fees
    for fee in monthly_fees:
        fee_obj = {
            'fee_index': fee_index,
            'fee_type': 'monthly',
            'description': fee.get('description') if isinstance(fee, dict) else None,
            'display_amount': fee.get('display_amount') if isinstance(fee, dict) else None,
        }
        fees_array.append(fee_obj)
        fee_index += 1
    
    # One-time fees
    for fee in one_time_fees:
        fee_obj = {
            'fee_index': fee_index,
            'fee_type': 'one_time',
            'description': fee.get('description') if isinstance(fee, dict) else None,
            'display_amount': fee.get('display_amount') if isinstance(fee, dict) else None,
        }
        fees_array.append(fee_obj)
        fee_index += 1
    
    if not fees_array:
        logger.info(f"✓ No fees for property {property_id}")
        return
    
    sql = """
        INSERT INTO property_fees (property_id, fees, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            fees = EXCLUDED.fees,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(fees_array)))
    # logger.info(f"✓ Saved {len(fees_array)} fee(s) for property {property_id}")


def save_terms_data(cursor, db, property_id, listing):
    """
    Save all terms as JSONB array (one row per property)
    """
    terms = listing.get('terms') or []
    
    if not terms:
        logger.info(f"✓ No terms for property {property_id}")
        return
    
    terms_array = []
    for term_index, term in enumerate(terms):
        term_obj = {
            'term_index': term_index,
            'category': term.get('category') if isinstance(term, dict) else None,
            'text': term.get('text') if isinstance(term, dict) else str(term),
        }
        terms_array.append(term_obj)
    
    sql = """
        INSERT INTO property_terms (property_id, terms, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            terms = EXCLUDED.terms,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(terms_array)))
    # logger.info(f"✓ Saved {len(terms_array)} term(s) for property {property_id}")


def save_community_data(cursor, db, property_id, listing):
    """
    Save community data as JSONB (one row per property)
    """
    community = listing.get('community')
    
    if not community:
        logger.info(f"✓ No community data for property {property_id}")
        return
    
    builder = community.get('builder', {}) or {}
    description = community.get('description', {}) or {}
    videos = community.get('videos', []) or []
    details = community.get('details', []) or []
    advertisers = community.get('advertisers', []) or []
    consumer_advertisers = community.get('consumer_advertisers', []) or []
    
    community_obj = {
        'community_id': community.get('property_id'),
        'name': description.get('name'),
        'href': community.get('href'),
        'builder_fulfillment_id': builder.get('fulfillment_id'),
        'builder_name': builder.get('name'),
        'builder_href': builder.get('href'),
        'builder_logo': builder.get('logo', {}).get('href') if builder.get('logo') else None,
        'description_name': description.get('name'),
        'description_text': description.get('text'),
        'description_type': description.get('type'),
        'videos': videos,
        'details': details,
        'advertisers': advertisers,
        'consumer_advertisers': consumer_advertisers,
    }
    
    sql = """
        INSERT INTO property_community (property_id, community_data, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            community_data = EXCLUDED.community_data,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(community_obj)))
    # logger.info(f"✓ Saved community data for property {property_id}")


def save_pet_policy_data(cursor, db, property_id, listing):
    """
    Save pet policy (single entity, scalar columns)
    """
    pet_policy = listing.get('pet_policy')
    
    if not pet_policy:
        logger.info(f"✓ No pet policy for property {property_id}")
        return
    
    sql = """
        INSERT INTO property_pet_policy (property_id, cats, dogs, updated_at)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            cats = EXCLUDED.cats,
            dogs = EXCLUDED.dogs,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (
        property_id,
        pet_policy.get('cats'),
        pet_policy.get('dogs'),
    ))
    # logger.info(f"✓ Saved pet policy for property {property_id}")


def save_mortgage_rates_data(cursor, db, property_id, listing):
    """
    Save all mortgage rates as JSONB array (one row per property)
    """
    mortgage = listing.get('mortgage', {})
    average_rates = mortgage.get('average_rates') or []
    
    if not average_rates:
        logger.info(f"✓ No mortgage rates for property {property_id}")
        return
    
    rates_array = []
    for rate_index, rate_obj in enumerate(average_rates):
        loan_type = rate_obj.get('loan_type', {})
        
        rate_entry = {
            'rate_index': rate_index,
            'loan_id': loan_type.get('loan_id'),
            'rate': rate_obj.get('rate'),
            'term': loan_type.get('term'),
        }
        rates_array.append(rate_entry)
    
    sql = """
        INSERT INTO property_mortgage_rates_new (property_id, rates, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (property_id) DO UPDATE SET
            rates = EXCLUDED.rates,
            updated_at = CURRENT_TIMESTAMP
    """
    
    cursor.execute(sql, (property_id, json.dumps(rates_array)))
    # logger.info(f"✓ Saved {len(rates_array)} mortgage rate(s) for property {property_id}")




"""
==============================
Updated Agent Save Functions
==============================
"""



logger = logging.getLogger(__name__)


def save_agent_to_db(agent_data, fulfillment_id):
    """
    Main save function for agent details.
    Saves all agent data to database (INSERT/UPDATE).
    """
    db = None
    try:
        db = get_db()
        cursor = db.cursor()
        
        # Save to all relevant tables in order
        save_agent_profile_data(cursor, db, fulfillment_id, agent_data)
        save_agent_avatar_data(cursor, db, fulfillment_id, agent_data)
        save_agent_broker_data(cursor, db, fulfillment_id, agent_data)
        save_agent_experience_data(cursor, db, fulfillment_id, agent_data)
        save_agent_office_data(cursor, db, fulfillment_id, agent_data)
        save_agent_ratings_data(cursor, db, fulfillment_id, agent_data)
        save_agent_listing_stats_data(cursor, db, fulfillment_id, agent_data)
        save_agent_mls_data(cursor, db, fulfillment_id, agent_data)
        save_agent_served_areas_data(cursor, db, fulfillment_id, agent_data)
        save_agent_jsonb_data(cursor, db, fulfillment_id, agent_data)
        
        # Commit the transaction
        db.commit()
        cursor.close()
        logger.info(f"Agent {fulfillment_id} saved to database successfully")
        return True
        
    except Exception as e:
        logger.error(f"Error saving agent {fulfillment_id} to database: {e}", exc_info=True)
        if db:
            try:
                db.rollback()
            except:
                pass
        return False
    finally:
        # CRITICAL: Return connection to pool
        if db:
            put_db(db)


def save_agent_profile_data(cursor, db, fulfillment_id, agent_data):
    """Save agent profile basic information."""
    sql = """
        INSERT INTO agent_profiles 
        (fulfillment_id, agent_id, nrds_id, fullname, email, bio, license_number, 
         license_state, is_realtor, is_paid, is_empty_profile, website,
         languages, intent_type, designations, phones, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            agent_id=EXCLUDED.agent_id,
            nrds_id=EXCLUDED.nrds_id,
            fullname=EXCLUDED.fullname,
            email=EXCLUDED.email,
            bio=EXCLUDED.bio,
            license_number=EXCLUDED.license_number,
            license_state=EXCLUDED.license_state,
            is_realtor=EXCLUDED.is_realtor,
            is_paid=EXCLUDED.is_paid,
            is_empty_profile=EXCLUDED.is_empty_profile,
            website=EXCLUDED.website,
            languages=EXCLUDED.languages,
            intent_type=EXCLUDED.intent_type,
            designations=EXCLUDED.designations,
            phones=EXCLUDED.phones,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        agent_data.get('id'),
        agent_data.get('nrds_id'),
        agent_data.get('fullname'),
        agent_data.get('email'),
        agent_data.get('bio'),
        agent_data.get('license_number'),
        agent_data.get('license_state'),
        agent_data.get('is_realtor'),
        agent_data.get('is_paid'),
        agent_data.get('is_empty_profile'),
        agent_data.get('website'),
        json.dumps(agent_data.get('languages', [])),
        json.dumps(agent_data.get('intent_type', [])),
        json.dumps(agent_data.get('designations', [])),
        json.dumps(agent_data.get('phones', []))  # Save phones from top-level
    )
    cursor.execute(sql, values)


def save_agent_avatar_data(cursor, db, fulfillment_id, agent_data):
    """Save agent avatar information."""
    avatar = agent_data.get('avatar', {})
    
    sql = """
        INSERT INTO agent_avatar (fulfillment_id, initials, url, updated_at)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            initials=EXCLUDED.initials,
            url=EXCLUDED.url,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        avatar.get('initials'),
        avatar.get('url')
    )
    cursor.execute(sql, values)


def save_agent_broker_data(cursor, db, fulfillment_id, agent_data):
    """Save agent broker information."""
    broker = agent_data.get('broker', {})
    
    sql = """
        INSERT INTO agent_broker 
        (fulfillment_id, broker_fulfillment_id, broker_name, broker_website, updated_at)
        VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            broker_fulfillment_id=EXCLUDED.broker_fulfillment_id,
            broker_name=EXCLUDED.broker_name,
            broker_website=EXCLUDED.broker_website,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        broker.get('fulfillment_id'),
        broker.get('name'),
        broker.get('website')
    )
    cursor.execute(sql, values)


def save_agent_experience_data(cursor, db, fulfillment_id, agent_data):
    """Save agent experience information."""
    experience = agent_data.get('experience', {})
    
    sql = """
        INSERT INTO agent_experience 
        (fulfillment_id, first_year, first_month, label, updated_at)
        VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            first_year=EXCLUDED.first_year,
            first_month=EXCLUDED.first_month,
            label=EXCLUDED.label,
            updated_at=CURRENT_TIMESTAMP
    """
    
    # Convert first_year to string
    first_year = str(experience.get('first_year')) if experience.get('first_year') else None
    
    values = (
        fulfillment_id,
        first_year,
        experience.get('first_month'),
        experience.get('label')
    )
    cursor.execute(sql, values)


def save_agent_office_data(cursor, db, fulfillment_id, agent_data):
    """Save agent office information with office phones."""
    office = agent_data.get('office', {})
    address = office.get('address', {})
    office_phones = office.get('phones', [])  # Get phones from office object
    
    sql = """
        INSERT INTO agent_office 
        (fulfillment_id, office_name, office_website, address_line_1, address_line_2,
         city, postal_code, state_code, phones, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            office_name=EXCLUDED.office_name,
            office_website=EXCLUDED.office_website,
            address_line_1=EXCLUDED.address_line_1,
            address_line_2=EXCLUDED.address_line_2,
            city=EXCLUDED.city,
            postal_code=EXCLUDED.postal_code,
            state_code=EXCLUDED.state_code,
            phones=EXCLUDED.phones,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        office.get('name'),
        office.get('website'),
        address.get('address_formatted_line_1'),
        address.get('address_formatted_line_2'),
        address.get('city'),
        address.get('postal_code'),
        address.get('state_code'),
        json.dumps(office_phones)  # Save office phones as JSONB
    )
    cursor.execute(sql, values)


def save_agent_ratings_data(cursor, db, fulfillment_id, agent_data):
    """Save agent ratings and reviews."""
    ratings = agent_data.get('ratings_reviews', {})
    
    sql = """
        INSERT INTO agent_ratings 
        (fulfillment_id, average_rating, reviews_count, recommendations_count, updated_at)
        VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            average_rating=EXCLUDED.average_rating,
            reviews_count=EXCLUDED.reviews_count,
            recommendations_count=EXCLUDED.recommendations_count,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        ratings.get('average_rating'),
        ratings.get('reviews_count'),
        ratings.get('recommendations_count')
    )
    cursor.execute(sql, values)


def save_agent_listing_stats_data(cursor, db, fulfillment_id, agent_data):
    """Save agent listing statistics (scalar values)."""
    listing_stats = agent_data.get('listing_stats', {})
    combined_annual = listing_stats.get('combined_annual', {})
    for_sale = listing_stats.get('for_sale', {})
    recently_sold = listing_stats.get('recently_sold', {})
    recently_sold_annual = listing_stats.get('recently_sold_annual', {})
    
    sql = """
        INSERT INTO agent_listing_stats 
        (fulfillment_id, combined_annual_min, combined_annual_max, for_sale_count,
         for_sale_last_listing_date, for_sale_min, for_sale_max, recently_sold_count,
         recently_sold_last_sold_date, recently_sold_min, recently_sold_max,
         recently_sold_annual_count, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            combined_annual_min=EXCLUDED.combined_annual_min,
            combined_annual_max=EXCLUDED.combined_annual_max,
            for_sale_count=EXCLUDED.for_sale_count,
            for_sale_last_listing_date=EXCLUDED.for_sale_last_listing_date,
            for_sale_min=EXCLUDED.for_sale_min,
            for_sale_max=EXCLUDED.for_sale_max,
            recently_sold_count=EXCLUDED.recently_sold_count,
            recently_sold_last_sold_date=EXCLUDED.recently_sold_last_sold_date,
            recently_sold_min=EXCLUDED.recently_sold_min,
            recently_sold_max=EXCLUDED.recently_sold_max,
            recently_sold_annual_count=EXCLUDED.recently_sold_annual_count,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        combined_annual.get('min'),
        combined_annual.get('max'),
        for_sale.get('count'),
        for_sale.get('last_listing_date'),
        for_sale.get('min'),
        for_sale.get('max'),
        recently_sold.get('count'),
        recently_sold.get('last_sold_date'),
        recently_sold.get('min'),
        recently_sold.get('max'),
        recently_sold_annual.get('count')
    )
    cursor.execute(sql, values)


def save_agent_mls_data(cursor, db, fulfillment_id, agent_data):
    """
    Save agent MLS information as JSONB array in single row.
    
    CHANGED: Now saves entire mls array as JSONB instead of multiple rows
    """
    mls_list = agent_data.get('mls', [])
    
    sql = """
        INSERT INTO agent_mls 
        (fulfillment_id, mls_list, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            mls_list=EXCLUDED.mls_list,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        json.dumps(mls_list)
    )
    cursor.execute(sql, values)


def save_agent_served_areas_data(cursor, db, fulfillment_id, agent_data):
    """
    Save agent served areas as JSONB array in single row.
    
    CHANGED: Now saves entire served_areas array as JSONB instead of multiple rows
    """
    served_areas = agent_data.get('served_areas', [])
    
    sql = """
        INSERT INTO agent_served_areas 
        (fulfillment_id, areas_list, updated_at)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            areas_list=EXCLUDED.areas_list,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        json.dumps(served_areas)
    )
    cursor.execute(sql, values)


def save_agent_jsonb_data(cursor, db, fulfillment_id, agent_data):
    """Save complex nested JSON data as JSONB."""
    sql = """
        INSERT INTO agent_jsonb_data 
        (fulfillment_id, listing_stats_details, served_areas_details, social_media,
         specializations, mls_list, phones_list, about_video, services,
         questions_and_answers, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (fulfillment_id) DO UPDATE SET
            listing_stats_details=EXCLUDED.listing_stats_details,
            served_areas_details=EXCLUDED.served_areas_details,
            social_media=EXCLUDED.social_media,
            specializations=EXCLUDED.specializations,
            mls_list=EXCLUDED.mls_list,
            phones_list=EXCLUDED.phones_list,
            about_video=EXCLUDED.about_video,
            services=EXCLUDED.services,
            questions_and_answers=EXCLUDED.questions_and_answers,
            updated_at=CURRENT_TIMESTAMP
    """
    
    values = (
        fulfillment_id,
        json.dumps(agent_data.get('listing_stats', {})),
        json.dumps(agent_data.get('served_areas', [])),
        json.dumps(agent_data.get('social_media')),
        json.dumps(agent_data.get('specializations', [])),
        json.dumps(agent_data.get('mls', [])),
        json.dumps(agent_data.get('phones', [])),
        json.dumps(agent_data.get('about_video')),
        json.dumps(agent_data.get('services')),
        json.dumps(agent_data.get('questions_and_answers'))
    )
    cursor.execute(sql, values)






# JSON Provider for special types
from flask.json.provider import DefaultJSONProvider

class CustomJSONProvider(DefaultJSONProvider):
    def default(self, obj):
        if isinstance(obj, (date, datetime)):
            return obj.isoformat()
        if isinstance(obj, Decimal):
            return float(obj)
        return super().default(obj)

app.json = CustomJSONProvider(app)

# =============================================================================
# DATABASE POOL & CACHING
# =============================================================================
db_pool = None

def get_db_pool():
    global db_pool
    if db_pool is None:
        db_pool = psycopg2.pool.SimpleConnectionPool(5, 20, **DB_CONFIG)
        logger.info("Database pool initialized (5-20 connections)")
    return db_pool

# Cache schema information
@lru_cache(maxsize=10)
def get_valid_columns(table_name):
    """Cached column definitions per table."""
    columns = {
        "property_listings": [
            "property_id", "status", "list_price", "list_price_min", "list_price_max", 
            "href", "address", "city", "state", "state_code", "postal_code", "country_code", 
            "county_name", "county_code", "lat", "lon", "p_name", "p_type", "sub_type", 
            "beds", "beds_min", "beds_max", "baths_consolidated", "baths_min", "baths_max", 
            "sqft", "sqft_min", "sqft_max", "lot_sqft", "year_built", "garage", 
            "list_date", "last_update_date", "sold_date", "last_sold_date", "last_sold_price"
        ],
        "property_advertisers": [
            "property_id", "name", "type", "email", "phone", 
            "fulfillment_id", "nrds_id", "office_name", "office_phone", 
            "address", "city", "state", "state_code", "zip_code", "country_code", 
            "county_name", "county_code", "last_sold_date", "last_sold_price", 
            "advertiser_website", "agent_image"
        ],
        "property_lead_attributes": [
            "property_id", "lead_type", "show_lead_form", "disclaimer_text", 
            "is_tcpa_message_enabled", "show_text_leads", "is_premium_ldp", 
            "is_schedule_a_tour", "flip_the_market_enabled", "cashback_enabled", 
            "show_contact_a_lender", "show_veterans_united"
        ],
        "property_flags": [
            "property_id", "is_contingent", "is_new_construction", "is_pending", 
            "is_foreclosure", "is_price_reduced", "is_new_listing", "is_under_contract", 
            "is_coming_soon", "pool", "patio", "basement", "fireplace"
        ]
    }
    return columns.get(table_name, [])

@lru_cache(maxsize=10)
def get_select_cols(table_name):
    """Cached SELECT statement for each table."""
    cols = get_valid_columns(table_name)
    return ", ".join(cols)

# Prepared statement templates (reduced string concatenation)
QUERIES = {
    'stats': """
        SELECT source, COUNT(*) as count 
        FROM property_listings 
        GROUP BY source
        UNION ALL
        SELECT 'TOTAL' as source, COUNT(*) as count 
        FROM property_listings
    """,
    'property_listings': "SELECT {cols} FROM property_listings {where} ORDER BY property_id LIMIT %s OFFSET %s",
    'property_flags': "SELECT {cols} FROM property_flags LIMIT %s OFFSET %s",
    'property_lead_attributes': "SELECT {cols} FROM property_lead_attributes LIMIT %s OFFSET %s",
    'property_advertisers': "SELECT {cols} FROM property_advertisers {where} ORDER BY property_id LIMIT %s OFFSET %s"
}

# Helper for efficient DB queries
def query_db(query, args=(), one=False, fetch_size=None):
    """Execute query with connection pooling."""
    pool = get_db_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            # Set array size for large result sets
            if fetch_size:
                cur.arraysize = fetch_size
            cur.execute(query, args)
            rv = cur.fetchall()
            return (rv[0] if rv else None) if one else rv
    except psycopg2.Error as e:
        logger.error(f"Database error: {e}")
        raise
    finally:
        pool.putconn(conn)

# ==================== API KEY VALIDATION ====================
def require_api_key(f):
    """
    Decorator to validate API key and attach key info to request context.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        # Get API key from headers or query params
        provided_key = request.headers.get('X-API-KEY') or request.args.get('api_key')
        
        if not provided_key:
            return jsonify({
                "error": "Unauthorized",
                "message": "Missing API key. Provide via X-API-KEY header or api_key query parameter."
            }), 401
        
        # Check if key exists in our API_KEYS dictionary
        if provided_key not in API_KEYS:
            return jsonify({
                "error": "Unauthorized",
                "message": "Invalid API key."
            }), 401
        
        # Store key info in request context for use in the route
        request.api_key_info = API_KEYS[provided_key]
        request.provided_api_key = provided_key
        
        return f(*args, **kwargs)
    
    return decorated_function

# ==================== RESPONSE FILTERING ====================
def filter_response_by_permissions(response_data, api_key_info):
    """
    Filters the response data based on API key permissions.
    
    Args:
        response_data: The property data response
        api_key_info: Dictionary containing key permissions
    
    Returns:
        Filtered response data
    """
    if not api_key_info.get('include_photos', True):
        # Remove photos from the response
        if 'data' in response_data:
            data = response_data['data']
            
            # Set photos to null
            data['photos'] = None
            data['photo_count'] = 0
            
            # Remove photos from property history
            if 'property_history' in data and data['property_history']:
                for history_item in data['property_history']:
                    if 'listing' in history_item:
                        history_item['listing']['photos'] = None
            
            # Remove photos from matterport
            if 'matterport' in data:
                data['matterport'] = None
            
            # Remove photos from consumer advertisers
            if 'consumer_advertisers' in data and data['consumer_advertisers']:
                for advertiser in data['consumer_advertisers']:
                    if 'photo' in advertiser:
                        advertiser['photo'] = None
            
            # Remove photos from branding
            if 'branding' in data and data['branding']:
                for brand in data['branding']:
                    if 'photo' in brand:
                        brand['photo'] = None
            
            # Remove photos from advertisers
            if 'advertisers' in data and data['advertisers']:
                for advertiser in data['advertisers']:
                    if 'photo' in advertiser:
                        advertiser['photo'] = None
                    if 'office' in advertiser and advertiser['office']:
                        if 'photo' in advertiser['office']:
                            advertiser['office']['photo'] = None
            
            # Remove street view URL
            if 'location' in data and data['location']:
                if 'street_view_url' in data['location']:
                    data['location']['street_view_url'] = None
    
    return response_data

# =============================================================================
# VALIDATION HELPERS
# =============================================================================
def validate_pagination(args):
    """Validate and return pagination parameters as (limit, per_page, page, error)."""
    try:
        page = int(args.get('page', 1))
        per_page = int(args.get('per_page', 10))
    except ValueError:
        return None, None, None, "Page and per_page must be integers."

    # Validate page
    if page < 1:
        return None, None, None, "Page must be at least 1."
    
    # Validate per_page
    if per_page < 1:
        return None, None, None, "Per_page must be at least 1."
    
    if per_page > 200:
        return None, None, None, "Per_page must not exceed 200."
    
    # Calculate offset
    offset = (page - 1) * per_page
    return per_page, offset, page, None

def group_results_by_pages(results):
    """Group flat result list into pages of 10 items each, starting from page 1."""
    chunk_size = 10
    pages = []
    for i in range(0, len(results), chunk_size):
        chunk = results[i:i + chunk_size]
        pages.append({
            "page_no": (i // chunk_size) + 1,
            "total_count": len(chunk),
            "data": chunk
        })
    return pages

def build_where_clause(args, valid_cols, range_cols):
    """Build WHERE clause efficiently with parameterized queries."""
    where_clauses = []
    values = []

    for key, value in args.items():
        if key in ['page', 'per_page', 'offset', 'api_key']:
            continue
        
        # Map property_type to p_type
        if key == 'property_type':
            key = 'p_type'
        
        operator = "="
        target_col = None
        
        # 1. Try to match column exactly
        if key in valid_cols:
            target_col = key
            if key in range_cols:
                if key.endswith('_min'): operator = ">="
                elif key.endswith('_max'): operator = "<="
        
        # 2. Try to match as a virtual range parameter for a base column
        if not target_col and (key.endswith('_min') or key.endswith('_max')):
            base_col = key[:-4]
            if base_col in valid_cols and base_col in range_cols:
                target_col = base_col
                operator = ">=" if key.endswith('_min') else "<="
        
        if not target_col:
            return None, None, f"Invalid filter: '{key}'"
            
        # Standard filter logic
        if target_col in range_cols:
            try:
                # Handle comma-separated values (OR condition)
                if ',' in str(value):
                    numeric_values = [float(v.strip()) for v in str(value).split(',')]
                    placeholders = ', '.join(['%s'] * len(numeric_values))
                    where_clauses.append(f"{target_col} IN ({placeholders})")
                    values.extend(numeric_values)
                else:
                    # Use numeric comparison for single values
                    where_clauses.append(f"{target_col} {operator} %s")
                    values.append(float(value))
            except ValueError:
                return None, None, f"Invalid numeric value for '{key}': {value}"
        else:
            # Case-insensitive matching for strings
            where_clauses.append(f"LOWER({target_col}::text) = LOWER(%s)")
            values.append(str(value))

    where_str = " WHERE " + " AND ".join(where_clauses) if where_clauses else ""
    return where_str, values, None



# =============================================================================
# VALID PARAMETERS PER ENDPOINT
# =============================================================================

VALID_PARAMS = {
    "/v4/get_property_list": {
        "required": ["api_key"],
        "optional": ["beds", "beds_min", "beds_max", "baths_consolidated", "baths_min", "baths_max", 
                    "sqft", "sqft_min", "sqft_max", "lot_sqft", "year_built",
                    "list_price", "list_price_min", "list_price_max", "last_sold_price",
                    "state_code", "state", "city", "address", "postal_code", "status", "source",
                    "property_type", "page", "per_page"],
        "description": "Get paginated property listings with optional filters"
    },
    "/v4/get_property_details": {
        "required": ["api_key", "property_id"],
        "optional": [],
        "description": "Get complete property details"
    },
    "/v4/get_agents_list": {
        "required": ["api_key"],
        "optional": ["property_id", "name", "type", "email", "phone", "fulfillment_id",
                    "nrds_id", "office_name", "office_phone", "address", "city", 
                    "state", "state_code", "zip_code", "country_code", "county_name",
                    "county_code", "advertiser_website", "agent_image", "page", "per_page"],
        "description": "Get paginated agent/advertiser list"
    },
    "/v4/get_agents_details": {
        "required": ["api_key"],
        "optional": ["profile_id", "fulfillment_id", "nrds_id"],
        "description": "Get agent details from external Realtor API (exactly one of profile_id, fulfillment_id, or nrds_id required)"
    },
    "/v4/get_property_attribute_lists": {
        "required": ["api_key"],
        "optional": ["limit"],
        "description": "Get paginated lead attributes"
    },
    "/v4/get_property_attribute_details": {
        "required": ["api_key", "property_id"],
        "optional": [],
        "description": "Get lead attributes for specific property"
    },
    "/v4/get_property_photos": {
        "required": ["api_key", "property_id"],
        "optional": [],
        "description": "Get photos for specific property"
    },
    "/v4/get_property_flag_list": {
        "required": ["api_key"],
        "optional": ["limit"],
        "description": "Get paginated property flags"
    },
    "/v4/get_property_flag_details": {
        "required": ["api_key", "property_id"],
        "optional": [],
        "description": "Get flags for specific property"
    }
    # "/v4/stats": {
    #     "required": [],
    #     "optional": [],
    #     "description": "Get database statistics (no authentication required)"
    # }
}

# Helper function to validate parameters
def validate_request_params(endpoint):
    """Decorator to validate request parameters against allowed params."""
    def decorator(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            if endpoint not in VALID_PARAMS:
                return f(*args, **kwargs)
            
            valid_config = VALID_PARAMS[endpoint]
            all_valid = set(valid_config["required"]) | set(valid_config["optional"])
            provided_params = set(request.args.keys())
            invalid_params = provided_params - all_valid
            
            if invalid_params:
                return jsonify({
                    "error": "Invalid parameter(s)",
                    "invalid_params": sorted(list(invalid_params)),
                    "endpoint_description": valid_config["description"],
                    "valid_parameters": {
                        "required": valid_config["required"],
                        "optional": valid_config["optional"]
                    }
                }), 400
            
            return f(*args, **kwargs)
        return decorated_function
    return decorator






# GraphQL Queries
AGENT_BRANDING_QUERY = 'query AgentBrandingProfile($agentBrandingInput: AgentBrandingInput) {\n  agent_branding(agent_branding_input: $agentBrandingInput) {\n    branding {\n      fulfillment_id\n      id\n      is_paid\n      is_realtor\n      designations\n      is_realtor\n      avatar {\n        initials\n        url\n      }\n      bio\n      fullname\n      website\n      intent_type\n      broker {\n        name\n        website\n        fulfillment_id\n      }\n      languages\n      specializations {\n        name\n      }\n      experience {\n        first_year\n        first_month\n        label\n      }\n      ratings_reviews {\n        average_rating\n        reviews_count\n        recommendations_count\n      }\n      served_areas {\n        name\n        state_code\n      }\n      listing_stats {\n        combined_annual {\n          max\n          min\n        }\n        for_sale {\n          count\n          last_listing_date\n          min\n          max\n        }\n        recently_sold {\n          count\n          last_sold_date\n          min\n          max\n        }\n        recently_sold_annual {\n          count\n        }\n        recently_sold_listing_details {\n          listings {\n            baths\n            beds\n            city\n            photo\n            state_code\n          }\n          show_additional\n        }\n      }\n      mls {\n        mls_set\n        agent_id\n        id\n        primary\n        license_number\n        inactivation_date\n        status\n      }\n      office {\n        name\n        phones {\n          type\n          value\n        }\n        website\n        address {\n          address_formatted_line_1\n          address_formatted_line_2\n          city\n          postal_code\n          state_code\n        }\n      }\n      phones {\n        type\n        value\n      }\n      website\n      license_number\n      license_state\n      is_empty_profile\n      social_media {\n        facebook {\n          href\n        }\n        instagram {\n          href\n        }\n        linkedin {\n          href\n        }\n        tiktok {\n          href\n        }\n        x {\n          href\n        }\n        youtube {\n          href\n        }\n      }\n      about_video {\n        id\n        source\n        url\n      }\n      services {\n        buyer\n        seller\n      }\n      questions_and_answers {\n        question_text\n        answer_text\n      }\n    }\n  }\n}'

AGENT_PROPERTY_LISTING_QUERY = 'query AgentPropertyListing($query: HomeSearchCriteria!, $limit: Int!, $size: SizeStrategy, $photosLimit2: Int, $offset: Int) {\n  home_search(query: $query, limit: $limit, offset: $offset) {\n    count\n    total\n    results {\n      property_id\n      listing_id\n      status\n      description {\n        sold_date\n        baths_consolidated\n        beds\n        lot_sqft\n        sqft\n        stories\n        sold_price\n        __typename\n      }\n      location {\n        address {\n          postal_code\n          state\n          street_name\n          street_number\n          city\n          coordinate {\n            lat\n            lon\n            __typename\n          }\n          state_code\n          line\n          __typename\n        }\n        county {\n          state_code\n          __typename\n        }\n        search_areas {\n          city\n          state_code\n          county\n          __typename\n        }\n        __typename\n      }\n      list_price\n      photos(size: $size, limit: $photosLimit2) {\n        href\n        __typename\n      }\n      primary_photo(https: true, size: $size) {\n        href\n        __typename\n      }\n      href\n      permalink\n      advertisers {\n        fulfillment_id\n        type\n        __typename\n      }\n      flags {\n        is_coming_soon\n        is_contingent\n        is_garage_present\n        is_new_construction\n        is_pending\n        is_short_sale\n        is_foreclosure\n        is_senior_community\n        is_for_rent\n        is_deal_available\n        is_price_excludes_land\n        is_promotion_present\n        is_subdivision\n        is_plan\n        is_price_reduced\n        is_new_listing\n        is_sales_builder\n        is_usda_eligible\n        __typename\n      }\n      __typename\n    }\n    __typename\n  }\n}'

GET_LISTING_DETAIL_QUERY = 'query GetListingDetailQuery($property_id: ID!, $listing_id: ID) { home(property_id: $property_id, listing_id: $listing_id) { property_id last_update_date last_price_change_date last_price_change_amount listing_id status href list_date mortgage { is_listing_price_eligible_for_fha is_dpa_eligible county_fha_loan_limit property_tax_rate rates_url estimate { loan_amount monthly_payment total_payment down_payment average_rate { rate loan_type { term } } monthly_payment_details { type amount display_name } } average_rates { loan_type { loan_id } rate } } hoa { fee } buyers { name href state_license photo(https: true) { href } office { fulfillment_id name email href phones { number type ext } photo(https: true) { href } } } description { baths_consolidated baths baths_min baths_max heating cooling beds beds_min beds_max garage garage_min garage_max pool sqft sqft_min sqft_max styles lot_sqft units stories type text year_built name } pet_policy { cats dogs } nearby_schools(radius: 5.0, limit_per_level: 3) { schools { __typename ...schoolFragment } } schools { schools { __typename ...schoolFragment } } products { products } list_price list_price_min list_price_max price_per_sqft community { advertisers { builder { fulfillment_id } } property_id videos { href } details { category text } description { name text type } href builder { builder_id name href logo { href } } consumer_advertisers { type name hours address { line city postal_code state_code state country } } advertisers { type office { name hours address { line city postal_code state_code state country } phones { number type } } broker { fulfillment_id name } } } lead_attributes(caller: native_android) { opcity_lead_attributes { flip_the_market_enabled cashback_enabled phones { number category } } ready_connect_mortgage { show_contact_a_lender show_veterans_united } lead_type show_lead_form disclaimer_text is_tcpa_message_enabled show_text_leads is_premium_ldp is_schedule_a_tour } flags { is_contingent is_new_construction is_pending is_foreclosure is_deal_available is_subdivision is_plan is_price_reduced is_new_listing is_coming_soon is_usda_eligible } provider_url { href } source { id disclaimer { text href } listing_id plan_id spec_id community_id name type feed_type agents { agent_name } } details { category text } open_houses { start_date(timezone: utc) end_date(timezone: utc) time_zone methods } tax_history { tax year assessment { building land total } } location { address { line city state_code postal_code state coordinate { lat lon } } county { fips_code name state_code} street_view_url neighborhoods { name geo_statistics { housing_market { median_price_per_sqft median_sold_price median_listing_price median_days_on_market } } } } branding { type photo name phone slogan accent_color } consumer_advertisers { advertiser_id office_id agent_id name phone type href photo { href } show_realtor_logo hours } specials { description } advertisers { fulfillment_id nrds_id name type email href state_license phones { number type ext trackable primary } builder { name href logo } office { fulfillment_id name href photo(https: true) { href } email phones { number type ext trackable primary } address { city state_code } } broker { fulfillment_id name } photo(https: true) { href } rental_management { logo } } photo_count photos(https: true) { href type tags(version: v2) { label probability } } property_history { date event_name price source_name listing { photos(https: true) { href type tags(version: v2) { label probability } } description { sqft } } } local { noise { score noise_categories { type text } } flood { fsid flood_factor_score flood_trend_paragraph firststreet_url fema_zone flood_insurance_text insurance_rates { provider_url } } } last_sold_price last_sold_date estimates { current_values { source { type name } estimate isbest_homevalue } historical_values { source { type name } estimates { estimate date } } forecast_values { source { type name } estimates { estimate date } } } virtual_tours { href } home_tours { virtual_tours { href label category } } matterport { videos { href } } terms { category text } monthly_fees { description display_amount } one_time_fees { description display_amount } units { list_price description { name beds beds_max beds_min baths baths_half baths_full_calc baths_partial_calc baths_min baths_max sqft } photos(https: true) { href type } availability { date available } } community_rental_floorplans { list_price availability { date } floorplan_id floorplan_description { name beds baths sqft text } photos { href } floorplan_units { availability { date } unit_description { name beds baths baths_half unit_number price sqft } } } } } fragment schoolFragment on School { coordinate { lat lon } distance_in_miles district { id name } education_levels funding_type grades id name rating student_count }'

# Request Timeouts
PROPERTY_ID_TIMEOUT = 3
EMAIL_TIMEOUT = 10


# Proxy Configuration
PROXY_CONFIG = {
    "http": "http://rnvefjue-rotate:vltalliulpt3@p.webshare.io:80/",
    "https": "http://rnvefjue-rotate:vltalliulpt3@p.webshare.io:80/"
}

# Request Headers Configuration
AGENT_BRANDING_HEADERS = {
    'accept': '*/*',
    'accept-language': 'en-US,en;q=0.9,bn;q=0.8',
    'priority': 'u=1, i',
    'rdc-client-name': 'agent-branding-profile',
    'rdc-client-version': '0.0.675',
    'sec-ch-ua': '"Chromium";v="140", "Not=A?Brand";v="24", "Google Chrome";v="140"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36',
}

AGENT_EMAIL_HEADERS = {
    'accept': '*/*',
    'accept-language': 'en-US,en;q=0.9,bn;q=0.8',
    'content-type': 'application/json',
    'origin': 'https://www.realtor.com',
    'priority': 'u=1, i',
    'rdc-client-name': 'agent-branding-profile',
    'rdc-client-version': '0.0.675',
    'sec-ch-ua': '"Chromium";v="140", "Not=A?Brand";v="24", "Google Chrome";v="140"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'sec-fetch-site': 'same-origin',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36',
}

EMAIL_API_HEADERS = {
    'x-apollo-operation-name': 'GetListingDetailQuery',
    'rdc-client-name': 'RDC_NATIVE_MOBILE-Android',
    'rdc-client-version': '11.43.1',
    'user-agent': 'rdc_mobile_native,11.43.1,android',
    'content-type': 'application/json',
}

# API Endpoints
REALTOR_GRAPHQL_ENDPOINT = 'https://www.realtor.com/frontdoor/graphql'
REALTOR_API_ENDPOINT = 'https://api.frontdoor.realtor.com/graphql'

# Helper functions for agent details
def get_agent_details(key_to_search):
    json_data = {
        'operationName': 'AgentBrandingProfile',
        'variables': {
            'agentBrandingInput': {
                'profile_id': key_to_search,
                'fulfillment_id': None,
                'nrds_id': None,
            },
        },
        'query': AGENT_BRANDING_QUERY,
    }

    try:
        response = requests.post(REALTOR_GRAPHQL_ENDPOINT, headers=AGENT_BRANDING_HEADERS, json=json_data, proxies=PROXY_CONFIG)
        if response.status_code == 200:
            return response.json()['data']['agent_branding']['branding']
    except:
        return {"error": "Result did not found."}


def get_agent_email(fulfillment_id: str):
    property_id_json_data = {
        'operationName': 'AgentPropertyListing',
        'variables': {
            'query': {
                'status': ['for_sale', 'sold'],
                'fulfillment_id': fulfillment_id,
            },
            'limit': 100,
            'offset': 0,
            'size': 'WEB_PDP_CAROUSEL',
            'photosLimit2': 1,
        },
        'query': AGENT_PROPERTY_LISTING_QUERY,
    }

    try:
        property_id_response = requests.post(
            REALTOR_GRAPHQL_ENDPOINT,
            headers=AGENT_EMAIL_HEADERS,
            json=property_id_json_data,
            proxies=PROXY_CONFIG,
            timeout=PROPERTY_ID_TIMEOUT
        )
        property_id = property_id_response.json()['data']['home_search']['results'][0]['property_id']
        
        email_json_data = {
            'operationName': 'GetListingDetailQuery',
            'variables': {
                'property_id': property_id,
            },
            'query': GET_LISTING_DETAIL_QUERY,
        }
        
        # Make the request
        response = requests.post(
            REALTOR_API_ENDPOINT,
            json=email_json_data,
            headers=EMAIL_API_HEADERS,
            proxies=PROXY_CONFIG,
            timeout=EMAIL_TIMEOUT
        )
        
        response = response.json()
        email = response["data"]["home"]["advertisers"][0]["email"]
        return email
    except Exception as e:
        return None


# =============================================================================
# UI ROUTES
# =============================================================================

@app.route('/')
def root():
    """Serve the index.html file."""
    return send_from_directory('templates', 'index_replica.html')

@app.route('/index.html')
def serve_index():
    """Serve the index.html file."""
    return send_from_directory('templates', 'index_replica.html')

@app.route('/documentation')
def serve_documentation():
    """Serve the API Documentation.html file."""
    return send_from_directory('templates', 'API Documentation_replica.html')

# =============================================================================
# ENDPOINTS
# =============================================================================

# @app.route('/v4/stats', methods=['GET'])
# def get_stats():
#     """Get dynamic database statistics (no auth required)."""
#     try:
#         raw_stats = query_db(QUERIES['stats'])
        
#         stats = {
#             "total_properties": 0,
#             "sources": {}
#         }
        
#         for row in raw_stats:
#             source = row['source']
#             count = row['count']
            
#             # Handle None values and strip whitespace
#             if source is None:
#                 source = 'UNKNOWN'
#             else:
#                 source = source.strip()
            
#             if source == 'TOTAL':
#                 stats["total_properties"] = count
#             else:
#                 # Use source name as key, e.g., "realtor_count"
#                 key = f"{source.lower()}_count"
#                 stats[key] = count
#                 stats["sources"][source] = count
                
#         return jsonify(stats)
#     except Exception as e:
#         logger.error(f"Stats endpoint error: {e}")
#         return jsonify({"error": "Database error", "message": str(e)}), 500


@app.route('/v4/get_property_list', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_list')
def get_property_list():
    """Get paginated property listings with optional filters."""
    start_time = time.time()
    
    per_page, offset, page, error = validate_pagination(request.args)
    if error:
        return jsonify({"error": "Invalid Pagination", "message": error}), 400
    
    valid_cols = get_valid_columns("property_listings")
    range_cols = [
        "beds", "beds_min", "beds_max", 
        "baths_consolidated", "baths_min", "baths_max", 
        "sqft", "sqft_min", "sqft_max", 
        "lot_sqft", "year_built",
        "list_price", "list_price_min", "list_price_max",
        "last_sold_price"
    ]
    
    where_str, values, error = build_where_clause(request.args, valid_cols, range_cols)
    if error:
        return jsonify({"error": "Invalid Filter", "message": error}), 400
    
    try:
        # Get total count
        count_sql = f"SELECT COUNT(*) as total FROM property_listings {where_str}"
        count_result = query_db(count_sql, values, one=True)
        total_result_count = count_result['total'] if count_result else 0
        
        # Get paginated results with first photo
        cols = get_select_cols("property_listings")
        sql = f"""
            SELECT {cols},
                   (SELECT photo_urls FROM property_photos 
                    WHERE property_photos.property_id = property_listings.property_id 
                    LIMIT 1) as first_photo
            FROM property_listings {where_str} 
            ORDER BY property_listings.property_id 
            LIMIT %s OFFSET %s
        """
        values_with_limit = values + [per_page, offset]
        results = query_db(sql, values_with_limit)
        
        # Check if API key allows photos
        include_photos = request.api_key_info.get('include_photos', True)
        
        # Extract first URL from photo_urls array if it exists
        for result in results:
            if include_photos:
                # API key allows photos - include the photo
                if result.get('first_photo'):
                    try:
                        # Parse the photo_urls array and get first URL
                        photo_urls = result['first_photo']
                        if isinstance(photo_urls, str):
                            photo_urls = json.loads(photo_urls)
                        result['property_photo'] = photo_urls[0] if photo_urls else None
                    except (json.JSONDecodeError, IndexError, TypeError):
                        result['property_photo'] = None
                else:
                    result['property_photo'] = None
            else:
                # API key does NOT allow photos - set to None
                result['property_photo'] = None
            
            # Remove the raw first_photo field
            result.pop('first_photo', None)
        
        # Calculate processing time
        process_time = round(time.time() - start_time, 3)
        
        # Format response with page info and API key metadata
        response = {
            "page_no": page,
            "per_page": per_page,
            "data": results,
            "total_result_count": total_result_count,
            "execution_time": process_time
        }
        
        return jsonify(response)
    except Exception as e:
        logger.error(f"Property list error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500



@app.route('/v4/get_property_details', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_details')
def v4_get_property_details():
    """Get property details from either Realtor.com (GraphQL) or For Sale By Owner API."""
    start_time = time.time()
    
    property_id = request.args.get('property_id')
    if not property_id:
        return jsonify({
            "error": "Property ID is missing. Please provide a property_id parameter."
        }), 400
    
    # Detect property source based on ID format
    # Numeric-only IDs are from Realtor.com GraphQL
    # Alphanumeric IDs are from For Sale By Owner
    is_numeric = property_id.isdigit()
    
    try:
        if is_numeric:
            response_data = get_realtor_property(property_id, start_time)
        else:
            response_data = get_fsbo_property(property_id, start_time)
        
        # Handle error responses (when the functions return error dicts)
        if isinstance(response_data, tuple):  # Error tuple (dict, status_code)
            return response_data
        
        # Filter response based on API key permissions
        response_data = filter_response_by_permissions(response_data, request.api_key_info)
        
        # # Add key info metadata to response (optional)
        # response_data['_api_key_info'] = {
        #     'name': request.api_key_info['name'],
        #     'photos_included': request.api_key_info.get('include_photos', True)
        # }
        
        return jsonify(response_data)
        
    except Exception as e:
        logger.error(f"Property details error: {e}")
        return jsonify({
            "error": "Invalid property data, please try again or try another property_id"
        }), 400


def get_realtor_property(property_id, start_time):
    """Fetch property details from Realtor.com GraphQL API."""
    headers = {
        'x-apollo-operation-name': 'GetListingDetailQuery',
        'rdc-client-name': 'RDC_NATIVE_MOBILE-Android',
        'rdc-client-version': '11.43.1',
        'user-agent': 'rdc_mobile_native,11.43.1,android',
        'content-type': 'application/json',
    }
    
    json_data = {
        'operationName': 'GetListingDetailQuery',
        'variables': {
            'property_id': property_id,
        },
        'query': 'query GetListingDetailQuery($property_id: ID!, $listing_id: ID) { home(property_id: $property_id, listing_id: $listing_id) { property_id last_update_date last_price_change_date last_price_change_amount listing_id status href list_date mortgage { is_listing_price_eligible_for_fha is_dpa_eligible county_fha_loan_limit property_tax_rate rates_url estimate { loan_amount monthly_payment total_payment down_payment average_rate { rate loan_type { term } } monthly_payment_details { type amount display_name } } average_rates { loan_type { loan_id } rate } } hoa { fee } buyers { name href state_license photo(https: true) { href } office { fulfillment_id name email href phones { number type ext } photo(https: true) { href } } } description { baths_consolidated baths baths_min baths_max heating cooling beds beds_min beds_max garage garage_min garage_max pool sqft sqft_min sqft_max styles lot_sqft units stories type text year_built name } pet_policy { cats dogs } nearby_schools(radius: 5.0, limit_per_level: 3) { schools { __typename ...schoolFragment } } schools { schools { __typename ...schoolFragment } } products { products } list_price list_price_min list_price_max price_per_sqft community { advertisers { builder { fulfillment_id } } property_id videos { href } details { category text } description { name text type } href builder { builder_id name href logo { href } } consumer_advertisers { type name hours address { line city postal_code state_code state country } } advertisers { type office { name hours address { line city postal_code state_code state country } phones { number type } } broker { fulfillment_id name } } } lead_attributes(caller: native_android) { opcity_lead_attributes { flip_the_market_enabled cashback_enabled phones { number category } } ready_connect_mortgage { show_contact_a_lender show_veterans_united } lead_type show_lead_form disclaimer_text is_tcpa_message_enabled show_text_leads is_premium_ldp is_schedule_a_tour } flags { is_contingent is_new_construction is_pending is_foreclosure is_deal_available is_subdivision is_plan is_price_reduced is_new_listing is_coming_soon is_usda_eligible } provider_url { href } source { id disclaimer { text href } listing_id plan_id spec_id community_id name type feed_type agents { agent_name } } details { category text } open_houses { start_date(timezone: utc) end_date(timezone: utc) time_zone methods } tax_history { tax year assessment { building land total } } location { address { line city state_code postal_code state coordinate { lat lon } } county { fips_code name state_code} street_view_url neighborhoods { name geo_statistics { housing_market { median_price_per_sqft median_sold_price median_listing_price median_days_on_market } } } } branding { type photo name phone slogan accent_color } consumer_advertisers { advertiser_id office_id agent_id name phone type href photo { href } show_realtor_logo hours } specials { description } advertisers { fulfillment_id nrds_id name type email href state_license phones { number type ext trackable primary } builder { name href logo } office { fulfillment_id name href photo(https: true) { href } email phones { number type ext trackable primary } address { city state_code } } broker { fulfillment_id name } photo(https: true) { href } rental_management { logo } } photo_count photos(https: true) { href type tags(version: v2) { label probability } } property_history { date event_name price source_name listing { photos(https: true) { href type tags(version: v2) { label probability } } description { sqft } } } local { noise { score noise_categories { type text } } flood { fsid flood_factor_score flood_trend_paragraph firststreet_url fema_zone flood_insurance_text insurance_rates { provider_url } } } last_sold_price last_sold_date estimates { current_values { source { type name } estimate isbest_homevalue } historical_values { source { type name } estimates { estimate date } } forecast_values { source { type name } estimates { estimate date } } } virtual_tours { href } home_tours { virtual_tours { href label category } } matterport { videos { href } } terms { category text } monthly_fees { description display_amount } one_time_fees { description display_amount } units { list_price description { name beds beds_max beds_min baths baths_half baths_full_calc baths_partial_calc baths_min baths_max sqft } photos(https: true) { href type } availability { date available } } community_rental_floorplans { list_price availability { date } floorplan_id floorplan_description { name beds baths sqft text } photos { href } floorplan_units { availability { date } unit_description { name beds baths baths_half unit_number price sqft } } } } } fragment schoolFragment on School { coordinate { lat lon } distance_in_miles district { id name } education_levels funding_type grades id name rating student_count }',
    }
    
    response = requests.post('https://api.frontdoor.realtor.com/graphql', headers=headers, json=json_data, timeout=30)
    
    if response.status_code != 200:
        response = requests.post('https://api.frontdoor.realtor.com/graphql', headers=headers, json=json_data, timeout=30)
    
    if response.status_code != 200:
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    try:
        response_json = response.json()
    except json.JSONDecodeError:
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    if 'data' not in response_json or not response_json.get('data'):
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    home_data = response_json.get('data', {}).get('home')
    
    if not home_data or 'property_id' not in home_data:
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    response_data = OrderedDict([
        ("property_id", property_id),
        ("data", home_data),
        ("execution_time", time.time() - start_time),
    ])
    
    # SAVE TO DATABASE
    save_property_to_db(dict(response_data), property_id, "realtor")
    
    return response_data


def get_fsbo_property(property_id, start_time):
    """Fetch property details from For Sale By Owner API and normalize to Realtor.com format."""
    headers = {
        'accept': 'application/json, text/plain, */*',
        'accept-language': 'en-US,en;q=0.9',
        'origin': 'https://www.forsalebyowner.com',
        'referer': 'https://www.forsalebyowner.com/',
        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    }
    
    params = {
        'ts': str(int(time.time() * 1000)),
    }
    
    response = requests.get(
        f'https://directory.forsalebyowner.com/blueprint/listings/{property_id}',
        params=params,
        headers=headers,
        timeout=30
    )
    
    if response.status_code != 200:
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    try:
        fsbo_data = response.json().get('data')
    except (json.JSONDecodeError, AttributeError):
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    if not fsbo_data:
        return ({
            "error": "Invalid property data, please try again or try another property_id"
        }, 400)
    
    # Normalize FSBO data to match Realtor.com format
    normalized_data = normalize_fsbo_to_realtor_format(fsbo_data)
    
    response_data = OrderedDict([
        ("property_id", property_id),
        ("data", normalized_data),
        ("execution_time", time.time() - start_time),
    ])
    
    # SAVE TO DATABASE
    save_property_to_db(dict(response_data), property_id, "fsbo")
    
    return response_data


def normalize_fsbo_to_realtor_format(fsbo_data):
    """Convert FSBO data structure to match Realtor.com format."""
    listing = fsbo_data.get('listing', {})
    address_data = listing.get('address', {})
    contact = listing.get('contact', {})
    
    # Extract photos
    photos = []
    if listing.get('photos'):
        photos = [
            {
                "href": photo.get('url'),
                "type": "forsalebyowner_listing_image",
                "tags": []
            }
            for photo in listing.get('photos', [])
        ]
    
    # Parse activation date
    activated_date = listing.get('activatedDate')
    if activated_date:
        try:
            activated_date = datetime.strptime(activated_date, '%Y-%m-%d %H:%M:%S').isoformat() + 'Z'
        except:
            activated_date = None
    
    # Parse listing date
    listing_date = listing.get('listingDate')
    if listing_date:
        try:
            listing_date = datetime.strptime(listing_date, '%Y-%m-%d %H:%M:%S').isoformat() + 'Z'
        except:
            listing_date = None
    
    return {
        "property_id": fsbo_data.get('id'),
        "listing_id": fsbo_data.get('id'),
        "status": "for_sale" if listing.get('listingStatus') == 'Active' else listing.get('listingStatus', '').lower(),
        "href": f"https://www.forsalebyowner.com/property/{fsbo_data.get('id')}",
        "list_date": listing_date,
        "last_update_date": listing.get('updatedDate'),
        "last_price_change_date": None,
        "last_price_change_amount": None,
        
        "description": {
            "beds": listing.get('bedrooms', 0),
            "beds_min": None,
            "beds_max": None,
            "baths": listing.get('bathrooms', 0),
            "baths_consolidated": str(listing.get('bathrooms', 0)),
            "baths_min": None,
            "baths_max": None,
            "sqft": listing.get('livingArea'),
            "sqft_min": None,
            "sqft_max": None,
            "lot_sqft": listing.get('lotSize'),
            "garage": None,
            "garage_min": None,
            "garage_max": None,
            "year_built": listing.get('yearBuilt'),
            "stories": listing.get('stories'),
            "type": listing.get('propertyType', '').lower().replace(' ', '_'),
            "pool": listing.get('pool'),
            "heating": None,
            "cooling": None,
            "styles": None,
            "units": None,
            "text": listing.get('listingDescription'),
            "name": None,
        },
        
        "location": {
            "address": {
                "line": address_data.get('fullStreetAddress'),
                "city": address_data.get('city'),
                "state_code": address_data.get('stateOrProvince'),
                "postal_code": address_data.get('postalCode'),
                "state": address_data.get('stateName'),
                "coordinate": {
                    "lat": listing.get('center', {}).get('coordinates', [None, None])[1],
                    "lon": listing.get('center', {}).get('coordinates', [None, None])[0],
                }
            },
            "county": {
                "fips_code": None,
                "name": address_data.get('county'),
                "state_code": address_data.get('stateOrProvince'),
            },
            "street_view_url": None,
            "neighborhoods": []
        },
        
        "list_price": listing.get('listPrice'),
        "list_price_min": None,
        "list_price_max": None,
        "price_per_sqft": int(listing.get('listPrice', 0) / listing.get('livingArea', 1)) if listing.get('livingArea') else None,
        
        "hoa": {
            "fee": 0
        },
        
        "flags": {
            "is_contingent": None,
            "is_new_construction": listing.get('isNewConstruction', False),
            "is_pending": None,
            "is_foreclosure": None,
            "is_deal_available": None,
            "is_subdivision": None,
            "is_plan": None,
            "is_price_reduced": listing.get('isPriceReduced'),
            "is_new_listing": listing.get('new', False),
            "is_coming_soon": None,
            "is_usda_eligible": False
        },
        
        "photo_count": len(photos),
        "photos": photos,
        
        "nearby_schools": {
            "schools": normalize_schools(fsbo_data.get('schools', {}))
        },
        
        "schools": {
            "schools": normalize_schools(fsbo_data.get('schools', {}))
        },
        
        "source": {
            "id": "FSBO",
            "disclaimer": {
                "text": "For Sale By Owner",
                "href": None
            },
            "listing_id": fsbo_data.get('id'),
            "plan_id": None,
            "spec_id": None,
            "community_id": None,
            "name": "For Sale By Owner",
            "type": "fsbo",
            "feed_type": None,
            "agents": [{"agent_name": contact.get('ownerName')}] if contact.get('ownerName') else []
        },
        
        "branding": [],
        "consumer_advertisers": [],
        "advertisers": [
            {
                "fulfillment_id": None,
                "nrds_id": None,
                "name": contact.get('ownerName'),
                "type": "owner",
                "email": None,
                "href": "",
                "state_license": None,
                "phones": [],
                "builder": None,
                "office": None,
                "broker": None,
                "photo": {
                    "href": contact.get('pictureUrl')
                },
                "rental_management": None
            }
        ] if contact else [],
        
        "mortgage": {
            "is_listing_price_eligible_for_fha": None,
            "is_dpa_eligible": None,
            "county_fha_loan_limit": None,
            "property_tax_rate": None,
            "rates_url": None,
            "estimate": None,
            "average_rates": []
        },
        
        "pet_policy": None,
        "community": None,
        "lead_attributes": {
            "opcity_lead_attributes": {
                "flip_the_market_enabled": False,
                "cashback_enabled": False,
                "phones": None
            },
            "ready_connect_mortgage": {
                "show_contact_a_lender": False,
                "show_veterans_united": False
            },
            "lead_type": None,
            "show_lead_form": False,
            "disclaimer_text": None,
            "is_tcpa_message_enabled": None,
            "show_text_leads": False,
            "is_premium_ldp": None,
            "is_schedule_a_tour": False
        },
        
        "provider_url": None,
        "details": [],
        "open_houses": [],
        "tax_history": [],
        "property_history": [],
        "local": {
            "noise": {
                "score": None,
                "noise_categories": []
            },
            "flood": {
                "fsid": None,
                "flood_factor_score": None,
                "flood_trend_paragraph": None,
                "firststreet_url": None,
                "fema_zone": [],
                "flood_insurance_text": None,
                "insurance_rates": []
            }
        },
        "last_sold_price": None,
        "last_sold_date": None,
        "estimates": {
            "current_values": [],
            "historical_values": [],
            "forecast_values": []
        },
        "virtual_tours": None,
        "home_tours": {"virtual_tours": []},
        "matterport": None,
        "terms": None,
        "monthly_fees": None,
        "one_time_fees": None,
        "units": None,
        "community_rental_floorplans": None,
        "products": {
            "products": []
        },
        "buyers": None,
        "specials": None
    }


def normalize_schools(schools_dict):
    """Convert FSBO schools data to Realtor.com format."""
    schools_list = []
    
    for grade_key, school_data in schools_dict.items():
        if not school_data:
            continue
        
        schools_list.append({
            "__typename": "School",
            "coordinate": {
                "lat": school_data.get('center', {}).get('coordinates', [None, None])[1],
                "lon": school_data.get('center', {}).get('coordinates', [None, None])[0],
            },
            "distance_in_miles": school_data.get('distance'),
            "district": {
                "id": school_data.get('id'),
                "name": school_data.get('districtName')
            },
            "education_levels": [],
            "funding_type": school_data.get('funding_type'),
            "grades": school_data.get('gradeRange', '').split('-') if school_data.get('gradeRange') else [],
            "id": school_data.get('id'),
            "name": school_data.get('name'),
            "rating": school_data.get('greatSchoolsRating'),
            "student_count": school_data.get('totalPopulation')
        })
    
    return schools_list


@app.route('/v4/get_agents_list', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_agents_list')
def get_agents_list():
    """Get paginated agent/advertiser list with optional location filters."""
    start_time = time.time()
    
    per_page, offset, page, error = validate_pagination(request.args)
    if error:
        return jsonify({"error": "Invalid Pagination", "message": error}), 400
    
    valid_cols = get_valid_columns("property_advertisers")
    where_str, values, error = build_where_clause(request.args, valid_cols, [])
    if error:
        return jsonify({"error": "Invalid Filter", "message": error}), 400
    
    try:
        # Get total count
        count_sql = f"SELECT COUNT(*) as total FROM property_advertisers {where_str}"
        count_result = query_db(count_sql, values, one=True)
        total_result_count = count_result['total'] if count_result else 0
        
        # Get paginated results
        cols = get_select_cols("property_advertisers")
        sql = f"SELECT {cols} FROM property_advertisers {where_str} ORDER BY property_id LIMIT %s OFFSET %s"
        values_with_limit = values + [per_page, offset]
        results = query_db(sql, values_with_limit)
        
        if not results and where_str:
            return jsonify({"error": "Not Found", "message": "No agents found for specified filters"}), 404
        
        # Check if API key allows photos
        include_photos = request.api_key_info.get('include_photos', True)
        
        # Filter results based on API key permissions
        filtered_results = filter_agents_response_by_permissions(results, request.api_key_info)
        
        # Calculate processing time
        process_time = round(time.time() - start_time, 3)
        
        # Format response with page info and API key metadata
        response = {
            "page_no": page,
            "per_page": per_page,
            "data": filtered_results,
            "total_result_count": total_result_count,
            "execution_time": process_time
        }
        
        return jsonify(response)
    except Exception as e:
        logger.error(f"Agents list error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500


def filter_agents_response_by_permissions(agents_list, api_key_info):
    """
    Filter agents response data based on API key permissions.
    
    When include_photos = False, removes:
    - agent_image (agent photo)
    
    Args:
        agents_list: List of agent records from database
        api_key_info: API key permission information
    
    Returns:
        Filtered agents list
    """
    # Skip filtering if photos are allowed
    if api_key_info.get('include_photos', True):
        return agents_list
    
    # If photos not allowed, set agent_image to None for each agent
    if not agents_list:
        return agents_list
    
    filtered_agents = []
    for agent in agents_list:
        agent['agent_image'] = None
        filtered_agents.append(agent)
    
    return filtered_agents

@app.route("/v4/get_agent_details", methods=["GET"])
@require_api_key
@validate_request_params('/v4/get_agent_details')
def v4_get_agent_details():
    """Get agent details from Realtor.com or fallback to local database"""
    start_time = time.time()
    
    # Get the search parameter (one of profile_id, fulfillment_id, or nrds_id)
    profile_id = request.args.get("profile_id")
    fulfillment_id = request.args.get("fulfillment_id")
    nrds_id = request.args.get("nrds_id")
    
    # Ensure exactly one parameter is provided
    provided_params = [p for p in [profile_id, fulfillment_id, nrds_id] if p is not None]
    
    if not provided_params:
        return jsonify({
            "error": "Bad Request",
            "message": "Provide one of: profile_id, fulfillment_id, or nrds_id"
        }), 400
    
    if len(provided_params) > 1:
        return jsonify({
            "error": "Bad Request", 
            "message": "Provide only one of: profile_id, fulfillment_id, or nrds_id"
        }), 400
    
    search_key = provided_params[0]
    
    # Determine which parameter type was used
    if profile_id:
        param_type = "profile_id"
    elif fulfillment_id:
        param_type = "fulfillment_id"
    else:
        param_type = "nrds_id"
    
    try:
        # Try GraphQL endpoint first with timeout
        agent_data = get_agent_details_from_graphql(search_key, param_type)
        
        # If GraphQL failed or timed out, try fallback to property_advertisers table
        if agent_data is None:
            agent_data = get_agent_from_advertisers(search_key, param_type)
            if agent_data is None:
                return jsonify({
                    "error": "Not Found",
                    "message": "Agent details not found"
                }), 404
            # Map database result to agent details format
            agent_data = map_advertiser_to_agent_details(agent_data)
        
        # Get email if not already present - use caching if available
        if not agent_data.get("email") and agent_data.get("fulfillment_id"):
            try:
                email_value = get_agent_email_cached(str(agent_data.get("fulfillment_id")))
                if email_value:
                    agent_data["email"] = email_value
            except Exception as e:
                logger.warning(f"Failed to fetch email for agent: {e}")
                
        # Save agent data to database for caching
        save_agent_to_db(agent_data, agent_data.get("fulfillment_id"))
        
        # Filter response based on API key permissions
        agent_data = filter_agent_response_by_permissions(agent_data, request.api_key_info)
        
        # # Create ordered response with metadata
        response_data = {
            **agent_data,
            "execution_time": time.time() - start_time
        }
        
        return jsonify(response_data)
        
    except Exception as e:
        logger.error(f"Agent details error: {e}")
        return jsonify({
            "error": "Internal Server Error",
            "message": "Failed to fetch agent details"
        }), 500


def get_agent_details_from_graphql(search_key, param_type):
    """
    Fetch agent details from Realtor.com GraphQL API
    Optimized with timeout and error handling
    """
    agent_branding_input = {
        'profile_id': None,
        'fulfillment_id': None,
        'nrds_id': None,
    }
    agent_branding_input[param_type] = search_key
    
    json_data = {
        'operationName': 'AgentBrandingProfile',
        'variables': {
            'agentBrandingInput': agent_branding_input,
        },
        'query': AGENT_BRANDING_QUERY,
    }
    
    try:
        # OPTIMIZATION: Use shorter timeout (10 seconds instead of default 30)
        # If GraphQL takes too long, fall back to database
        response = requests.post(
            REALTOR_GRAPHQL_ENDPOINT,
            headers=AGENT_BRANDING_HEADERS,
            json=json_data,
            proxies=PROXY_CONFIG,
            timeout=10  # Reduced from 30 to 10 seconds
        )
        
        if response.status_code == 200:
            response_data = response.json()
            if 'data' in response_data and response_data['data']:
                branding_data = response_data['data'].get('agent_branding', {}).get('branding')
                if branding_data:
                    return branding_data
        
        return None
        
    except requests.Timeout:
        # If GraphQL times out, immediately fall back to database
        logger.warning(f"GraphQL timeout for {param_type}={search_key}, falling back to database")
        return None
    except Exception as e:
        logger.error(f"GraphQL request failed: {e}")
        return None


def get_agent_from_advertisers(search_key, param_type):
    """
    Fallback function to get agent data from property_advertisers table
    OPTIMIZED: Only select necessary columns
    """
    try:
        # Map param_type to column name in property_advertisers table
        column_map = {
            'fulfillment_id': 'fulfillment_id',
            'profile_id': 'property_id',
            'nrds_id': 'nrds_id'
        }
        
        search_column = column_map.get(param_type, param_type)
        
        # OPTIMIZATION: Select only necessary columns instead of all columns
        # This reduces data transfer and processing time
        sql = """
            SELECT 
                name,
                email,
                phone,
                office_phone,
                office_name,
                address,
                city,
                state,
                state_code,
                zip_code,
                county_name,
                agent_image,
                advertiser_website,
                fulfillment_id,
                nrds_id,
                last_sold_date,
                last_sold_price,
                type
            FROM property_advertisers
            WHERE {0} = %s
            LIMIT 1
        """.format(search_column)
        
        result = query_db(sql, [search_key], one=True)
        return result
        
    except Exception as e:
        logger.error(f"Error fetching from property_advertisers: {e}")
        return None


def map_advertiser_to_agent_details(advertiser_data):
    """
    Map property_advertisers table data to agent_details format
    OPTIMIZED: Removed unnecessary data processing
    """
    if not advertiser_data:
        return None
    
    # Create a structured response matching agent_details format
    # OPTIMIZATION: Only include essential fields, lazy-load optional ones
    mapped_data = {
        "about_video": None,
        "avatar": {
            "initials": get_initials(advertiser_data.get("name", "")),
            "url": advertiser_data.get("agent_image")
        },
        "bio": None,
        "broker": {
            "fulfillment_id": advertiser_data.get("fulfillment_id"),
            "name": advertiser_data.get("office_name"),
            "website": advertiser_data.get("advertiser_website")
        },
        "designations": [],
        "email": advertiser_data.get("email"),
        "experience": None,
        "fulfillment_id": advertiser_data.get("fulfillment_id"),
        "fullname": advertiser_data.get("name"),
        "id": None,
        "intent_type": [],
        "is_empty_profile": False,
        "is_paid": False,
        "is_realtor": True,
        "languages": [],
        "license_number": None,
        "license_state": None,
        "listing_stats": {
            "combined_annual": {"max": None, "min": None},
            "for_sale": {
                "count": 0,
                "last_listing_date": None,
                "max": None,
                "min": None
            },
            "recently_sold": {
                "count": 1,
                "last_sold_date": advertiser_data.get("last_sold_date"),
                "max": advertiser_data.get("last_sold_price"),
                "min": advertiser_data.get("last_sold_price")
            },
            "recently_sold_annual": {"count": 0},
            "recently_sold_listing_details": {"listings": [], "show_additional": False}
        },
        "mls": [],
        "office": {
            "address": {
                "address_formatted_line_1": advertiser_data.get("address"),
                "address_formatted_line_2": None,
                "city": advertiser_data.get("city"),
                "postal_code": advertiser_data.get("zip_code"),
                "state_code": advertiser_data.get("state_code")
            },
            "name": advertiser_data.get("office_name"),
            "phones": [{"type": "office", "value": advertiser_data.get("office_phone")}] 
                      if advertiser_data.get("office_phone") else [],
            "website": advertiser_data.get("advertiser_website")
        },
        "phones": [],
        "questions_and_answers": None,
        "ratings_reviews": {
            "average_rating": None,
            "recommendations_count": 0,
            "reviews_count": 0
        },
        "served_areas": [],
        "services": None,
        "social_media": None,
        "specializations": [],
        "website": advertiser_data.get("advertiser_website"),
        "nrds_id": advertiser_data.get("nrds_id")
    }
    
    # Add phone if available
    if advertiser_data.get("phone"):
        mapped_data["phones"].append({
            "type": "mobile",
            "value": advertiser_data.get("phone")
        })
    
    return mapped_data


def filter_agent_response_by_permissions(agent_data, api_key_info):
    """
    Filters the agent response data based on API key permissions.
    OPTIMIZED: Minimal processing, early returns
    
    When include_photos = False, removes:
    - avatar.url (agent photo)
    - about_video (video content)
    - All photos from listings in listing_stats
    """
    # OPTIMIZATION: Skip filtering if photos are allowed
    if api_key_info.get('include_photos', True):
        return agent_data
    
    # OPTIMIZATION: Only process if data exists
    if not agent_data:
        return agent_data
    
    # Remove avatar/photo
    if 'avatar' in agent_data and agent_data['avatar']:
        agent_data['avatar']['url'] = None
    
    # Remove video content
    if 'about_video' in agent_data:
        agent_data['about_video'] = None
    
    # Remove social media (may contain photos)
    if 'social_media' in agent_data:
        agent_data['social_media'] = None
    
    # Remove/null photos from listing stats if present
    if 'listing_stats' in agent_data and agent_data['listing_stats']:
        listing_stats = agent_data['listing_stats']
        
        # OPTIMIZATION: Only process if nested data exists
        if 'recently_sold_listing_details' in listing_stats:
            details = listing_stats['recently_sold_listing_details']
            if 'listings' in details and details['listings']:
                for listing in details['listings']:
                    if 'photo' in listing:
                        listing['photo'] = None
                    if 'photo_count' in listing:
                        listing['photo_count'] = 0
    
    return agent_data


def get_initials(name):
    """
    Extract initials from a name
    OPTIMIZED: Early return for empty strings
    
    Args:
        name: Full name string
    
    Returns:
        Initials string or None
    """
    if not name or not isinstance(name, str):
        return None
    
    # OPTIMIZATION: Avoid split if name is too short
    parts = name.split()
    if not parts:
        return None
    
    initials = "".join([part[0].upper() for part in parts if part])
    return initials if initials else None


# PERFORMANCE OPTIMIZATION: Add caching for email lookups
# This prevents repeated queries for the same agent
import functools
from datetime import datetime, timedelta

class EmailCache:
    """Simple in-memory cache for agent emails with TTL"""
    def __init__(self, ttl_seconds=3600):
        self.cache = {}
        self.ttl = ttl_seconds
    
    def get(self, key):
        """Get cached value if not expired"""
        if key in self.cache:
            value, timestamp = self.cache[key]
            if datetime.now() - timestamp < timedelta(seconds=self.ttl):
                return value
            else:
                # Expired, remove it
                del self.cache[key]
        return None
    
    def set(self, key, value):
        """Cache a value with timestamp"""
        self.cache[key] = (value, datetime.now())
    
    def clear(self):
        """Clear all cache"""
        self.cache.clear()


# Initialize cache (place this at module level)
email_cache = EmailCache(ttl_seconds=3600)  # 1 hour TTL


def get_agent_email_cached(fulfillment_id):
    """
    Get agent email with caching to avoid repeated lookups
    OPTIMIZATION: Cache results to reduce database queries
    """
    # OPTIMIZATION: Check cache first
    cached_email = email_cache.get(fulfillment_id)
    if cached_email is not None:
        return cached_email
    
    # If not in cache, try to get email
    try:
        email_value = get_agent_email(fulfillment_id)
        if email_value:
            # OPTIMIZATION: Cache the result
            email_cache.set(fulfillment_id, email_value)
        return email_value
    except Exception as e:
        logger.warning(f"Failed to fetch email for agent {fulfillment_id}: {e}")
        return None




@app.route('/v4/get_property_attribute_lists', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_attribute_lists')
def get_property_attribute_lists():
    """Get paginated lead attributes."""
    limit, skip, error = validate_pagination(request.args)
    if error:
        return jsonify({"error": "Invalid Pagination", "message": error}), 400
    
    try:
        cols = get_select_cols("property_lead_attributes")
        sql = QUERIES['property_lead_attributes'].format(cols=cols)
        results = query_db(sql, (limit, skip))
        
        # Group result into pages of 10, starting from page 1
        return jsonify(group_results_by_pages(results))
    except Exception as e:
        logger.error(f"Lead attributes list error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500

@app.route('/v4/get_property_attribute_details', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_attribute_details')
def get_property_attribute_details():
    """Get lead attributes for specific property."""
    pid = request.args.get('property_id')
    if not pid:
        return jsonify({"error": "Missing Param", "message": "property_id is required"}), 400
    
    try:
        cols = get_select_cols("property_lead_attributes")
        sql = f"SELECT {cols} FROM property_lead_attributes WHERE property_id = %s"
        res = query_db(sql, (pid,), one=True)
        if not res:
            return jsonify({"error": "Not Found", "message": "Lead attributes not found"}), 404
        return jsonify(res)
    except Exception as e:
        logger.error(f"Lead attribute details error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500

@app.route('/v4/get_property_photos', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_photos')
def get_property_photos():
    """Get photos for specific property."""
    pid = request.args.get('property_id')
    if not pid:
        return jsonify({"error": "Missing Param", "message": "property_id is required"}), 400
    
    try:
        res = query_db("SELECT photo_urls FROM property_photos WHERE property_id = %s", (pid,), one=True)
        if not res:
            return jsonify({"error": "Not Found", "message": "Photos not found"}), 404
        return jsonify(res)
    except Exception as e:
        logger.error(f"Photos error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500

@app.route('/v4/get_property_flag_list', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_flag_list')
def get_property_flag_list():
    """Get paginated property flags."""
    limit, skip, error = validate_pagination(request.args)
    if error:
        return jsonify({"error": "Invalid Pagination", "message": error}), 400
    
    try:
        cols = get_select_cols("property_flags")
        sql = QUERIES['property_flags'].format(cols=cols)
        results = query_db(sql, (limit, skip))
        
        # Group result into pages of 10, starting from page 1
        return jsonify(group_results_by_pages(results))
    except Exception as e:
        logger.error(f"Flags list error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500

@app.route('/v4/get_property_flag_details', methods=['GET'])
@require_api_key
@validate_request_params('/v4/get_property_flag_details')
def get_property_flag_details():
    """Get flags for specific property."""
    pid = request.args.get('property_id')
    if not pid:
        return jsonify({"error": "Missing Param", "message": "property_id is required"}), 400
    
    try:
        cols = get_select_cols("property_flags")
        sql = f"SELECT {cols} FROM property_flags WHERE property_id = %s"
        res = query_db(sql, (pid,), one=True)
        if not res:
            return jsonify({"error": "Not Found", "message": "Flags not found"}), 404
        return jsonify(res)
    except Exception as e:
        logger.error(f"Flag details error: {e}")
        return jsonify({"error": "Database error", "message": str(e)}), 500

# =============================================================================
# ERROR HANDLERS
# =============================================================================
@app.errorhandler(404)
def not_found(error):
    return jsonify({"error": "Not Found", "message": "Endpoint not found"}), 404

@app.errorhandler(500)
def server_error(error):
    return jsonify({"error": "Server Error", "message": "Internal server error"}), 500

# =============================================================================
# RUN
# =============================================================================
if __name__ == '__main__':
    with app.app_context():
        db = get_db()
        init_property_tables(db)
        put_db(db)
        logger.info("Database initialized successfully")
    
    app.run(host='0.0.0.0', port=8000, debug=False, threaded=True)
