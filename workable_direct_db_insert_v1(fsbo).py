import asyncio
import time
import json
from typing import Dict, Any, List, Tuple
import aiohttp
from aiohttp import ClientSession, TCPConnector
import psycopg2
from psycopg2.extras import execute_values
from psycopg2 import pool
import logging
from pathlib import Path
from datetime import datetime

# Configure logging
log_dir = Path(__file__).parent.resolve()
log_file = log_dir / f"fsbo_scraper_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file, encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Configuration
proxies = {
    "http": "http://rnvefjue-US-rotate:vltalliulpt3@p.webshare.io:80/",
    "https": "http://rnvefjue-US-rotate:vltalliulpt3@p.webshare.io:80/"
}

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Content-Type': 'application/json',
}

API_URL = 'https://directory.forsalebyowner.com/search/listings'

# Database Configuration
DB_CONFIG = {
    'host': 'localhost',
    'database': 'buymlsDev',
    'user': 'postgres',
    'password': '1234',
    'port': 5432
}

# Connection pool
connection_pool = None


def initialize_db_pool(min_conn=20, max_conn=100):
    """Initialize database connection pool."""
    global connection_pool
    connection_pool = psycopg2.pool.SimpleConnectionPool(
        min_conn,
        max_conn,
        **DB_CONFIG
    )
    logger.info(f"Database pool initialized with {min_conn}-{max_conn} connections")


def get_db_connection():
    """Get a connection from the pool."""
    return connection_pool.getconn()


def put_db_connection(conn):
    """Return a connection to the pool."""
    connection_pool.putconn(conn)


def create_tables():
    """Create necessary tables in PostgreSQL."""
    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        # Main listings table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS property_listings (
                property_id VARCHAR(255) PRIMARY KEY,
                source VARCHAR(50),
                status VARCHAR(50),
                list_price NUMERIC(15, 2),
                list_price_min NUMERIC(15, 2),
                list_price_max NUMERIC(15, 2),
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
                baths_consolidated NUMERIC(5, 1),
                baths_min NUMERIC(5, 1),
                baths_max NUMERIC(5, 1),
                sqft NUMERIC(10, 2),
                sqft_min NUMERIC(10, 2),
                sqft_max NUMERIC(10, 2),
                lot_sqft NUMERIC(15, 2),
                year_built INTEGER,
                garage NUMERIC(5, 1),
                list_date DATE,
                last_update_date DATE,
                sold_date DATE,
                last_sold_date DATE,
                last_sold_price NUMERIC(15, 2),
                data_last_refresh_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_postal_code ON property_listings(postal_code);
            CREATE INDEX IF NOT EXISTS idx_city_state ON property_listings(city, state);
            CREATE INDEX IF NOT EXISTS idx_source ON property_listings(source);
        ''')
        
        # Property flags table
        cursor.execute('''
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
                pool BOOLEAN,
                patio BOOLEAN,
                basement BOOLEAN,
                fireplace BOOLEAN
            );
        ''')
        
        # Property advertisers table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS property_advertisers (
                property_id VARCHAR(255) PRIMARY KEY,
                name VARCHAR(255),
                type VARCHAR(100),
                email VARCHAR(255),
                phone VARCHAR(50),
                fulfillment_id VARCHAR(100),
                nrds_id VARCHAR(100),
                office_name VARCHAR(255),
                office_phone VARCHAR(50),
                address VARCHAR(500),
                city VARCHAR(255),
                state VARCHAR(255),
                state_code VARCHAR(10),
                zip_code VARCHAR(20),
                country_code VARCHAR(10),
                county_name VARCHAR(255),
                county_code VARCHAR(50),
                last_sold_date DATE,
                last_sold_price NUMERIC(15, 2),
                advertiser_website VARCHAR(2000),
                agent_image VARCHAR(2000)
            );
        ''')
        
        # Property photos table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS property_photos (
                property_id VARCHAR(255) PRIMARY KEY,
                photo_urls JSONB
            );
        ''')
        
        # Property lead attributes table
        cursor.execute('''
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
                show_veterans_united BOOLEAN
            );
        ''')
        
        conn.commit()
        logger.info("All tables created successfully")
    except Exception as e:
        logger.error(f"Error creating tables: {e}")
        conn.rollback()
    finally:
        cursor.close()
        put_db_connection(conn)


def parse_listing(listing: Dict[str, Any], zip_code: str) -> Tuple[Dict, bool]:
    """Parse a single listing into normalized structure."""
    try:
        address = listing.get('address', {})
        contact = listing.get('contact', {})
        center = listing.get('center', {})
        coordinates = center.get('coordinates', [None, None])
        
        def to_str(val):
            if val is None:
                return None
            return str(val)
        
        def to_float(val):
            if val is None or val == '':
                return None
            try:
                val_str = str(val).strip()
                if not val_str:
                    return None
                # Remove any non-numeric characters except decimal point and minus
                cleaned = ""
                has_decimal = False
                for i, char in enumerate(val_str):
                    if char == '-' and i == 0:
                        cleaned += char
                    elif char == '.' and not has_decimal:
                        cleaned += char
                        has_decimal = True
                    elif char.isdigit():
                        cleaned += char
                    elif char in ['+', ' ']:
                        continue
                    else:
                        break
                
                if not cleaned or cleaned in ['-', '.', '-.']:
                    return None
                return float(cleaned)
            except (ValueError, TypeError):
                return None
        
        def to_date(val):
            if val is None or val == '':
                return None
            if isinstance(val, str):
                try:
                    date_str = val.split('T')[0] if 'T' in val else val[:10]
                    return date_str if date_str.strip() else None
                except:
                    return None
            try:
                date_str = str(val)[:10]
                return date_str if date_str.strip() else None
            except:
                return None
        
        listing_id = to_str(listing.get('id'))
        
        listing_data = {
            # Main table
            "main": {
                "property_id": listing_id,
                "source": "FSBO",
                "status": "fsbo",
                "list_price": to_float(listing.get('listPrice')),
                "list_price_min": None,
                "list_price_max": None,
                "href": to_str(listing.get('listingURL')),
                "address": to_str(address.get('fullStreetAddress')) if address else None,
                "city": to_str(address.get('city')) if address else None,
                "state": to_str(address.get('stateOrProvince')) if address else None,
                "state_code": None,  # FSBO doesn't provide state code directly
                "postal_code": to_str(address.get('postalCode')) if address else None,
                "country_code": "+1",
                "county_name": to_str(address.get('county')) if address else None,
                "county_code": None,
                "lat": to_float(coordinates[1]) if coordinates and len(coordinates) > 1 else None,
                "lon": to_float(coordinates[0]) if coordinates and len(coordinates) > 0 else None,
                "p_name": to_str(listing.get('listingTitle')),
                "p_type": None,
                "sub_type": None,
                "beds": to_float(listing.get('bedrooms')),
                "beds_min": None,
                "beds_max": None,
                "baths_consolidated": to_float(listing.get('bathrooms')),
                "baths_min": None,
                "baths_max": None,
                "sqft": to_float(listing.get('livingArea')),
                "sqft_min": None,
                "sqft_max": None,
                "lot_sqft": to_float(listing.get('lotSize')),
                "year_built": listing.get('yearBuilt'),
                "garage": None,
                "list_date": to_date(listing.get('listingDate')),
                "last_update_date": to_date(listing.get('updatedDate')),
                "sold_date": None,
                "last_sold_date": None,
                "last_sold_price": None,
            },
            # Flags table
            "flags": {
                "property_id": listing_id,
                "is_contingent": None,
                "is_new_construction": listing.get('isNewConstruction'),
                "is_pending": None,
                "is_foreclosure": None,
                "is_price_reduced": listing.get('isPriceReduced'),
                "is_new_listing": None,
                "is_under_contract": listing.get('isUnderContract'),
                "is_coming_soon": None,
                "pool": listing.get('pool'),
                "patio": listing.get('patio'),
                "basement": listing.get('basement'),
                "fireplace": listing.get('fireplace'),
            },
            # Advertisers table (FSBO uses contact as seller)
            "advertisers": {
                "property_id": listing_id,
                "name": to_str(contact.get('ownerName') or contact.get('firstName')) if contact else None,
                "type": "seller",  # FSBO listings are seller listings
                "email": to_str(contact.get('email')) if contact else None,
                "phone": to_str(contact.get('phone')) if contact else None,
                "fulfillment_id": None,
                "nrds_id": None,
                "office_name": None,
                "office_phone": None,
                "address": to_str(address.get('fullStreetAddress')) if address else None,
                "city": to_str(address.get('city')) if address else None,
                "state": to_str(address.get('stateOrProvince')) if address else None,
                "state_code": None,
                "zip_code": to_str(address.get('postalCode')) if address else None,
                "country_code": "+1",
                "county_name": to_str(address.get('county')) if address else None,
                "county_code": None,
                "last_sold_date": None,
                "last_sold_price": None,
                "advertiser_website": to_str(listing.get('listingURL')),
                "agent_image": None,
            },
            # Photos table
            "photos": {
                "property_id": listing_id,
                "photo_urls": json.dumps([photo.get('url') for photo in listing.get('photos', [])]) if listing.get('photos') else json.dumps([]),
            },
            # Lead attributes table
            "lead_attributes": {
                "property_id": listing_id,
                "lead_type": None,
                "show_lead_form": None,
                "disclaimer_text": None,
                "is_tcpa_message_enabled": None,
                "show_text_leads": None,
                "is_premium_ldp": None,
                "is_schedule_a_tour": None,
                "flip_the_market_enabled": None,
                "cashback_enabled": None,
                "show_contact_a_lender": None,
                "show_veterans_united": None,
            }
        }
        return listing_data, True
    except Exception as e:
        logger.debug(f"Parse error: {e}")
        return {}, False


def batch_insert_listings(listings_data: List[Dict]) -> int:
    """Batch insert listings across all tables."""
    if not listings_data:
        return 0
    
    conn = get_db_connection()
    cursor = conn.cursor()
    total_inserted = 0
    
    try:
        # Insert into main table
        main_values = []
        for d in listings_data:
            try:
                main = d.get('main', {})
                val = (
                    main.get('property_id'),
                    main.get('source'),
                    main.get('status'),
                    main.get('list_price'),
                    main.get('list_price_min'),
                    main.get('list_price_max'),
                    main.get('href'),
                    main.get('address'),
                    main.get('city'),
                    main.get('state'),
                    main.get('state_code'),
                    main.get('postal_code'),
                    main.get('country_code'),
                    main.get('county_name'),
                    main.get('county_code'),
                    main.get('lat'),
                    main.get('lon'),
                    main.get('p_name'),
                    main.get('p_type'),
                    main.get('sub_type'),
                    main.get('beds'),
                    main.get('beds_min'),
                    main.get('beds_max'),
                    main.get('baths_consolidated'),
                    main.get('baths_min'),
                    main.get('baths_max'),
                    main.get('sqft'),
                    main.get('sqft_min'),
                    main.get('sqft_max'),
                    main.get('lot_sqft'),
                    main.get('year_built'),
                    main.get('garage'),
                    main.get('list_date'),
                    main.get('last_update_date'),
                    main.get('sold_date'),
                    main.get('last_sold_date'),
                    main.get('last_sold_price')
                )
                main_values.append(val)
            except Exception as e:
                logger.debug(f"Error extracting main values: {e}")
                continue
        
        if main_values:
            execute_values(
                cursor,
                '''INSERT INTO property_listings 
                (property_id, source, status, list_price, list_price_min, list_price_max, href, 
                 address, city, state, state_code, postal_code, country_code, county_name, 
                 county_code, lat, lon, p_name, p_type, sub_type, beds, beds_min, beds_max, 
                 baths_consolidated, baths_min, baths_max, sqft, sqft_min, sqft_max, lot_sqft, 
                 year_built, garage, list_date, last_update_date, sold_date, last_sold_date, 
                 last_sold_price)
                VALUES %s
                ON CONFLICT (property_id) DO UPDATE SET
                    source=EXCLUDED.source, status=EXCLUDED.status, list_price=EXCLUDED.list_price,
                    list_price_min=EXCLUDED.list_price_min, list_price_max=EXCLUDED.list_price_max,
                    href=EXCLUDED.href, address=EXCLUDED.address, city=EXCLUDED.city,
                    state=EXCLUDED.state, state_code=EXCLUDED.state_code, postal_code=EXCLUDED.postal_code,
                    country_code=EXCLUDED.country_code, county_name=EXCLUDED.county_name, 
                    county_code=EXCLUDED.county_code, lat=EXCLUDED.lat, lon=EXCLUDED.lon,
                    p_name=EXCLUDED.p_name, p_type=EXCLUDED.p_type, sub_type=EXCLUDED.sub_type,
                    beds=EXCLUDED.beds, beds_min=EXCLUDED.beds_min, beds_max=EXCLUDED.beds_max,
                    baths_consolidated=EXCLUDED.baths_consolidated, baths_min=EXCLUDED.baths_min, 
                    baths_max=EXCLUDED.baths_max, sqft=EXCLUDED.sqft, sqft_min=EXCLUDED.sqft_min, 
                    sqft_max=EXCLUDED.sqft_max, lot_sqft=EXCLUDED.lot_sqft, year_built=EXCLUDED.year_built,
                    garage=EXCLUDED.garage, list_date=EXCLUDED.list_date,
                    last_update_date=EXCLUDED.last_update_date, sold_date=EXCLUDED.sold_date,
                    last_sold_date=EXCLUDED.last_sold_date, last_sold_price=EXCLUDED.last_sold_price,
                    data_last_refresh_date=CURRENT_TIMESTAMP
                ''',
                main_values,
                page_size=1000
            )
            total_inserted += cursor.rowcount
        
        # Insert into flags table
        flags_values = []
        for d in listings_data:
            try:
                flags = d.get('flags', {})
                val = (
                    flags.get('property_id'),
                    flags.get('is_contingent'),
                    flags.get('is_new_construction'),
                    flags.get('is_pending'),
                    flags.get('is_foreclosure'),
                    flags.get('is_price_reduced'),
                    flags.get('is_new_listing'),
                    flags.get('is_under_contract'),
                    flags.get('is_coming_soon'),
                    flags.get('pool'),
                    flags.get('patio'),
                    flags.get('basement'),
                    flags.get('fireplace'),
                )
                flags_values.append(val)
            except Exception as e:
                logger.debug(f"Error extracting flags values: {e}")
                continue
        
        if flags_values:
            execute_values(
                cursor,
                '''INSERT INTO property_flags 
                (property_id, is_contingent, is_new_construction, is_pending, is_foreclosure,
                 is_price_reduced, is_new_listing, is_under_contract, is_coming_soon, pool,
                 patio, basement, fireplace)
                VALUES %s
                ON CONFLICT (property_id) DO UPDATE SET
                    is_contingent=EXCLUDED.is_contingent, is_new_construction=EXCLUDED.is_new_construction,
                    is_pending=EXCLUDED.is_pending, is_foreclosure=EXCLUDED.is_foreclosure,
                    is_price_reduced=EXCLUDED.is_price_reduced, is_new_listing=EXCLUDED.is_new_listing,
                    is_under_contract=EXCLUDED.is_under_contract, is_coming_soon=EXCLUDED.is_coming_soon,
                    pool=EXCLUDED.pool, patio=EXCLUDED.patio, basement=EXCLUDED.basement,
                    fireplace=EXCLUDED.fireplace
                ''',
                flags_values,
                page_size=1000
            )
            total_inserted += cursor.rowcount
        
        # Insert into advertisers table
        adv_values = []
        for d in listings_data:
            try:
                adv = d.get('advertisers', {})
                val = (
                    adv.get('property_id'),
                    adv.get('name'),
                    adv.get('type'),
                    adv.get('email'),
                    adv.get('phone'),
                    adv.get('fulfillment_id'),
                    adv.get('nrds_id'),
                    adv.get('office_name'),
                    adv.get('office_phone'),
                    adv.get('address'),
                    adv.get('city'),
                    adv.get('state'),
                    adv.get('state_code'),
                    adv.get('zip_code'),
                    adv.get('country_code'),
                    adv.get('county_name'),
                    adv.get('county_code'),
                    adv.get('last_sold_date'),
                    adv.get('last_sold_price'),
                    adv.get('advertiser_website'),
                    adv.get('agent_image'),
                )
                adv_values.append(val)
            except Exception as e:
                logger.debug(f"Error extracting advertiser values: {e}")
                continue
        
        if adv_values:
            execute_values(
                cursor,
                '''INSERT INTO property_advertisers 
                (property_id, name, type, email, phone, fulfillment_id, nrds_id,
                 office_name, office_phone, address, city, state, state_code, zip_code, 
                 country_code, county_name, county_code, last_sold_date, last_sold_price, 
                 advertiser_website, agent_image)
                VALUES %s
                ON CONFLICT (property_id) DO UPDATE SET
                    name=EXCLUDED.name, type=EXCLUDED.type, email=EXCLUDED.email,
                    phone=EXCLUDED.phone, fulfillment_id=EXCLUDED.fulfillment_id,
                    nrds_id=EXCLUDED.nrds_id, office_name=EXCLUDED.office_name,
                    office_phone=EXCLUDED.office_phone, address=EXCLUDED.address,
                    city=EXCLUDED.city, state=EXCLUDED.state, state_code=EXCLUDED.state_code,
                    zip_code=EXCLUDED.zip_code, country_code=EXCLUDED.country_code,
                    county_name=EXCLUDED.county_name, county_code=EXCLUDED.county_code,
                    last_sold_date=EXCLUDED.last_sold_date, last_sold_price=EXCLUDED.last_sold_price,
                    advertiser_website=EXCLUDED.advertiser_website, agent_image=EXCLUDED.agent_image
                ''',
                adv_values,
                page_size=1000
            )
            total_inserted += cursor.rowcount
        
        # Insert into photos table
        photos_values = []
        for d in listings_data:
            try:
                photos = d.get('photos', {})
                val = (
                    photos.get('property_id'),
                    photos.get('photo_urls'),
                )
                photos_values.append(val)
            except Exception as e:
                logger.debug(f"Error extracting photos values: {e}")
                continue
        
        if photos_values:
            execute_values(
                cursor,
                '''INSERT INTO property_photos (property_id, photo_urls)
                VALUES %s
                ON CONFLICT (property_id) DO UPDATE SET
                    photo_urls=EXCLUDED.photo_urls
                ''',
                photos_values,
                page_size=1000
            )
            total_inserted += cursor.rowcount
        
        # Insert into lead attributes table
        lead_values = []
        for d in listings_data:
            try:
                lead = d.get('lead_attributes', {})
                val = (
                    lead.get('property_id'),
                    lead.get('lead_type'),
                    lead.get('show_lead_form'),
                    lead.get('disclaimer_text'),
                    lead.get('is_tcpa_message_enabled'),
                    lead.get('show_text_leads'),
                    lead.get('is_premium_ldp'),
                    lead.get('is_schedule_a_tour'),
                    lead.get('flip_the_market_enabled'),
                    lead.get('cashback_enabled'),
                    lead.get('show_contact_a_lender'),
                    lead.get('show_veterans_united'),
                )
                lead_values.append(val)
            except Exception as e:
                logger.debug(f"Error extracting lead values: {e}")
                continue
        
        if lead_values:
            execute_values(
                cursor,
                '''INSERT INTO property_lead_attributes 
                (property_id, lead_type, show_lead_form, disclaimer_text, is_tcpa_message_enabled,
                 show_text_leads, is_premium_ldp, is_schedule_a_tour, flip_the_market_enabled,
                 cashback_enabled, show_contact_a_lender, show_veterans_united)
                VALUES %s
                ON CONFLICT (property_id) DO UPDATE SET
                    lead_type=EXCLUDED.lead_type, show_lead_form=EXCLUDED.show_lead_form,
                    disclaimer_text=EXCLUDED.disclaimer_text,
                    is_tcpa_message_enabled=EXCLUDED.is_tcpa_message_enabled,
                    show_text_leads=EXCLUDED.show_text_leads, is_premium_ldp=EXCLUDED.is_premium_ldp,
                    is_schedule_a_tour=EXCLUDED.is_schedule_a_tour,
                    flip_the_market_enabled=EXCLUDED.flip_the_market_enabled,
                    cashback_enabled=EXCLUDED.cashback_enabled,
                    show_contact_a_lender=EXCLUDED.show_contact_a_lender,
                    show_veterans_united=EXCLUDED.show_veterans_united
                ''',
                lead_values,
                page_size=1000
            )
            total_inserted += cursor.rowcount
        
        conn.commit()
        return len(listings_data)
        
    except Exception as e:
        logger.error(f"Batch insert error: {e}")
        conn.rollback()
        return 0
    finally:
        cursor.close()
        put_db_connection(conn)


async def fetch_listings_async(session: ClientSession, zip_code: str, page: int = 1, limit: int = 500) -> Dict:
    """Async fetch with fast timeouts."""
    json_data = {
        'listing_search': {
            'slug': zip_code,
            'page': page,
            'limit': limit
        }
    }
    
    proxy_url = proxies.get('https')
    
    try:
        async with session.post(
            API_URL,
            headers=HEADERS,
            json=json_data,
            proxy=proxy_url,
            timeout=aiohttp.ClientTimeout(total=10, connect=3)
        ) as response:
            response.raise_for_status()
            return await response.json()
    except Exception:
        return {'data': {'listings': []}}


async def process_zip_code_async(
    session: ClientSession, 
    zip_code: str, 
    limit: int = 500,
    max_offset: int = 3000
) -> Tuple[int, int, int, float]:
    """Process single zip code with streaming results to DB."""
    zip_start = time.time()
    total_fetched = 0
    total_saved = 0
    total_failed = 0
    seen_ids = set()
    page = 1
    max_pages = (max_offset // limit) + 1
    
    while page <= max_pages:
        try:
            response_data = None
            
            for attempt in range(3):
                response_data = await fetch_listings_async(session, zip_code, page=page, limit=limit)
                if response_data and response_data.get('data', {}).get('listings'):
                    break
                if attempt < 2:
                    await asyncio.sleep(0.05)
            
            listings = response_data.get('data', {}).get('listings', [])
            
            if not listings:
                break
            
            has_valid_data = any(listing.get('activatedDate') for listing in listings)
            if not has_valid_data:
                break
            
            listings_to_insert = []
            for listing in listings:
                listing_data, success = parse_listing(listing, zip_code)
                
                if success and listing_data:
                    listing_id = listing_data.get('main', {}).get('property_id')
                    if listing_id and listing_id not in seen_ids:
                        seen_ids.add(listing_id)
                        listings_to_insert.append(listing_data)
                        total_fetched += 1
                else:
                    total_failed += 1
            
            if listings_to_insert:
                inserted = batch_insert_listings(listings_to_insert)
                total_saved += inserted
            
            page += 1
            await asyncio.sleep(0.02)
            
        except Exception:
            break
    
    zip_elapsed = time.time() - zip_start
    return total_fetched, total_saved, total_failed, zip_elapsed


async def process_zip_code_with_progress(
    session: ClientSession, 
    zip_code: str, 
    stats_lock: asyncio.Lock, 
    stats: Dict,
    limit: int = 500,
    max_offset: int = 3000
) -> Tuple[str, int, int, int, float, bool]:
    """Process zip and update stats."""
    try:
        fetched, saved, failed, elapsed = await process_zip_code_async(session, zip_code, limit=limit, max_offset=max_offset)
        async with stats_lock:
            stats['processed'] += 1
            stats['total_fetched'] += fetched
            stats['total_saved'] += saved
            stats['total_failed'] += failed
        return (zip_code, fetched, saved, failed, elapsed, True)
    except Exception as e:
        async with stats_lock:
            stats['failed'] += 1
        return (zip_code, 0, 0, 0, 0, False)


def read_zip_codes(filename: str) -> List[str]:
    """Read zip codes from file."""
    possible_paths = [
        Path(filename),
        Path(__file__).parent / filename,
        Path.home() / filename,
        Path.cwd() / filename,
    ]
    
    for filepath in possible_paths:
        try:
            if filepath.exists():
                with open(filepath, 'r', encoding='utf-8') as f:
                    zip_codes = [line.strip() for line in f if line.strip()]
                logger.info(f"Loaded zip codes from: {filepath}")
                return zip_codes
        except Exception as e:
            logger.debug(f"Error reading from {filepath}: {e}")
            continue
    
    logger.error(f"Could not find '{filename}' in any of these locations:")
    for path in possible_paths:
        logger.error(f"  - {path.absolute()}")
    return []


def format_time(seconds: float) -> str:
    """Format seconds to human-readable time."""
    if seconds < 60:
        return f"{seconds:.2f}s"
    elif seconds < 3600:
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes}m {secs:.2f}s"
    else:
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        secs = seconds % 60
        return f"{hours}h {minutes}m {secs:.2f}s"


async def get_table_counts(cursor) -> Dict:
    """Get counts from all tables."""
    counts = {}
    tables = ['property_listings', 'property_flags', 'property_advertisers', 
              'property_photos', 'property_lead_attributes']
    
    for table in tables:
        try:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            counts[table] = count
        except Exception as e:
            logger.debug(f"Error counting {table}: {e}")
            counts[table] = 0
    
    return counts


def check_duplicate_properties(cursor, property_ids: List[str]) -> Tuple[int, int]:
    """Check how many properties are new vs existing.
    Returns (new_count, existing_count)
    """
    if not property_ids:
        return 0, 0
    
    try:
        placeholders = ','.join(['%s'] * len(property_ids))
        cursor.execute(f"SELECT COUNT(*) FROM property_listings WHERE property_id IN ({placeholders})", property_ids)
        existing_count = cursor.fetchone()[0]
        new_count = len(property_ids) - existing_count
        return new_count, existing_count
    except Exception as e:
        logger.debug(f"Error checking duplicates: {e}")
        return 0, 0


def cleanup_invalid_advertisers(batch_size: int = 10000):
    """
    Delete records from property_advertisers where fulfillment_id is NULL or '0'.
    Uses batch deletion to avoid locking issues with large deletes.
    """
    logger.info("")
    logger.info("=" * 70)
    logger.info("CLEANUP PHASE: Removing invalid advertiser records")
    logger.info("=" * 70)
    
    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        # First, count how many records will be deleted
        count_query = """
        SELECT COUNT(*) FROM public.property_advertisers
        WHERE fulfillment_id IS NULL OR fulfillment_id = '0'
        """
        cursor.execute(count_query)
        count = cursor.fetchone()[0]
        logger.info(f"Found {count:,} records to delete (fulfillment_id IS NULL OR = '0')")
        
        if count == 0:
            logger.info("No records to delete. Cleanup complete.")
            logger.info("=" * 70)
            cursor.close()
            put_db_connection(conn)
            return {"deleted": 0, "success": True}
        
        # Delete in batches to avoid locking issues
        deleted_total = 0
        batch_num = 0
        start_cleanup_time = time.time()
        
        while True:
            batch_num += 1
            # Use subquery with LIMIT instead of DELETE LIMIT
            delete_query = f"""
            DELETE FROM public.property_advertisers
            WHERE property_id IN (
                SELECT property_id FROM public.property_advertisers
                WHERE fulfillment_id IS NULL OR fulfillment_id = '0'
                LIMIT {batch_size}
            )
            """
            
            batch_start = time.time()
            cursor.execute(delete_query)
            batch_elapsed = time.time() - batch_start
            
            deleted_in_batch = cursor.rowcount
            deleted_total += deleted_in_batch
            
            if deleted_in_batch == 0:
                # No more records to delete
                break
            
            logger.info(f"  Batch {batch_num}: Deleted {deleted_in_batch:,} records | Time: {format_time(batch_elapsed)}")
            conn.commit()
            
            # Small delay between batches to reduce lock contention
            time.sleep(0.1)
        
        cleanup_elapsed = time.time() - start_cleanup_time
        
        logger.info("-" * 70)
        logger.info(f"Total records deleted: {deleted_total:,}")
        logger.info(f"Total cleanup time: {format_time(cleanup_elapsed)}")
        
        # Verify deletion
        cursor.execute("""
        SELECT COUNT(*) FROM public.property_advertisers
        WHERE fulfillment_id IS NULL OR fulfillment_id = '0'
        """)
        verify_count = cursor.fetchone()[0]
        
        logger.info(f"Verification: {verify_count:,} invalid records remaining")
        
        if verify_count == 0:
            logger.info("✓ Cleanup successful - all invalid records removed")
        else:
            logger.warning(f"⚠ Warning: {verify_count:,} invalid records still remain")
        
        logger.info("=" * 70)
        logger.info("")
        
        return {"deleted": deleted_total, "success": True, "cleanup_time": cleanup_elapsed}
    
    except Exception as e:
        logger.error(f"Error during cleanup: {e}")
        conn.rollback()
        logger.info("=" * 70)
        return {"deleted": 0, "success": False, "error": str(e)}
    
    finally:
        cursor.close()
        put_db_connection(conn)


async def main_async():
    """Main async scraper."""
    start_time = time.time()
    
    zip_code_file = 'USA Zip Code.txt'
    limit = 500
    max_pages_per_zip = 5
    max_concurrent_zips = 40
    max_concurrent_offsets = 25
    
    logger.info("=" * 70)
    logger.info("FSBO PROPERTY SCRAPER → MULTI-TABLE INSERT")
    logger.info("=" * 70)
    logger.info(f"Log file: {log_file}")
    logger.info("Initializing database...")
    
    initialize_db_pool(min_conn=20, max_conn=100)
    create_tables()
    logger.info("Database initialized")
    
    logger.info(f"Reading zip codes from: {zip_code_file}")
    zip_codes = read_zip_codes(zip_code_file)
    
    if not zip_codes:
        logger.error("No zip codes found. Exiting.")
        return
    
    logger.info(f"Found {len(zip_codes)} zip codes to process")
    logger.info(f"Processing {max_concurrent_zips} zip codes concurrently")
    logger.info(f"Processing {max_concurrent_offsets} pages concurrently per zip code")
    logger.info("=" * 70)
    
    # Get initial counts
    conn = get_db_connection()
    cursor = conn.cursor()
    initial_counts = await get_table_counts(cursor)
    cursor.close()
    put_db_connection(conn)
    
    logger.info("INITIAL DATABASE STATISTICS")
    logger.info("-" * 70)
    total_initial = sum(initial_counts.values())
    for table, count in initial_counts.items():
        logger.info(f"{table:<35} {count:>15,}")
    logger.info("-" * 70)
    logger.info(f"{'TOTAL':<35} {total_initial:>15,}")
    logger.info("=" * 70)
    logger.info("")
    
    stats = {
        'processed': 0,
        'failed': 0,
        'total_fetched': 0,
        'total_saved': 0,
        'total_failed': 0
    }
    stats_lock = asyncio.Lock()
    completed_count = 0
    last_progress_time = time.time()
    
    connector = TCPConnector(
        limit=500,
        limit_per_host=200,
        ttl_dns_cache=300,
        force_close=False,
        enable_cleanup_closed=True
    )
    
    try:
        async with ClientSession(connector=connector) as session:
            zip_semaphore = asyncio.Semaphore(max_concurrent_zips)
            
            async def process_with_semaphore(zip_code):
                async with zip_semaphore:
                    return await process_zip_code_with_progress(
                        session, 
                        zip_code, 
                        stats_lock, 
                        stats,
                        limit=limit,
                        max_offset=max_pages_per_zip * limit
                    )
            
            tasks = [process_with_semaphore(zip_code) for zip_code in zip_codes]
            
            for coro in asyncio.as_completed(tasks):
                zip_code, fetched, saved, failed, zip_elapsed, success = await coro
                completed_count += 1
                
                current_time = time.time()
                elapsed_so_far = current_time - start_time
                
                should_show = (completed_count == 1 or 
                              completed_count % 10 == 0 or 
                              completed_count == len(zip_codes) or
                              (current_time - last_progress_time) >= 30)
                
                if should_show:
                    logger.info(f"\n[{completed_count}/{len(zip_codes)}] Completed: {zip_code}")
                    logger.info(f"  Elapsed time: {format_time(elapsed_so_far)}")
                    if success:
                        if fetched > 0:
                            lost = fetched - saved - failed
                            if lost > 0:
                                logger.info(f"  ⚠ {fetched} fetched → {saved} saved, {failed} errors, {lost} LOST")
                            else:
                                logger.info(f"  ✓ {fetched} fetched, {saved} saved, {failed} failed | {format_time(zip_elapsed)}")
                        else:
                            logger.info(f"  - No properties found | {format_time(zip_elapsed)}")
                    else:
                        logger.warning(f"  ✗ Error processing zip code")
                    last_progress_time = current_time
        
        # ============================================================================
        # CLEANUP PHASE - Delete records with invalid fulfillment_id
        # ============================================================================
        cleanup_result = cleanup_invalid_advertisers(batch_size=10000)
    
    finally:
        # Get final counts
        conn = get_db_connection()
        cursor = conn.cursor()
        final_counts = await get_table_counts(cursor)
        cursor.close()
        put_db_connection(conn)
        
        logger.info("")
        logger.info("=" * 70)
        logger.info("FINAL DATABASE STATISTICS (AFTER CLEANUP)")
        logger.info("-" * 70)
        total_final = sum(final_counts.values())
        for table, count in final_counts.items():
            logger.info(f"{table:<35} {count:>15,}")
        logger.info("-" * 70)
        logger.info(f"{'TOTAL':<35} {total_final:>15,}")
        logger.info("=" * 70)
        logger.info("")
        
        # Show records added
        logger.info("=" * 70)
        logger.info("RECORDS ADDED DURING THIS RUN")
        logger.info("=" * 70)
        for table, count in final_counts.items():
            added = count - initial_counts.get(table, 0)
            logger.info(f"{table:<35} +{added:>14,}")
        total_added = total_final - total_initial
        logger.info("-" * 70)
        logger.info(f"{'TOTAL ADDED':<35} +{total_added:>14,}")
        logger.info("=" * 70)
        logger.info("")
        
        logger.info("=" * 70)
        logger.info("DUPLICATE DETECTION")
        logger.info("=" * 70)
        logger.info(f"Total listings fetched: {stats['total_fetched']:,}")
        logger.info(f"Unique listings in DB: {final_counts.get('property_listings', 0):,}")
        duplicate_count = stats['total_fetched'] - final_counts.get('property_listings', 0)
        logger.info(f"Duplicate/Updated records: {duplicate_count:,}")
        if stats['total_fetched'] > 0:
            dup_percent = (duplicate_count / stats['total_fetched']) * 100
            logger.info(f"Duplicate rate: {dup_percent:.2f}%")
        logger.info("")
        logger.info("Note: Duplicates occur when the same property appears in multiple")
        logger.info("zip codes or is updated with new information. These records are")
        logger.info("updated with the latest information via ON CONFLICT clauses.")
        logger.info("=" * 70)
        logger.info("")
    
    total_elapsed = time.time() - start_time
    
    logger.info("=" * 70)
    logger.info("FINAL SUMMARY")
    logger.info("=" * 70)
    logger.info(f"TOTAL EXECUTION TIME: {format_time(total_elapsed)}")
    logger.info("-" * 70)
    logger.info(f"Total zip codes processed: {stats['processed']}")
    logger.info(f"Total zip codes failed: {stats['failed']}")
    logger.info(f"Grand total properties fetched: {stats['total_fetched']:,}")
    logger.info(f"Grand total properties saved to DB: {stats['total_saved']:,}")
    logger.info(f"Grand total parsing failures: {stats['total_failed']:,}")
    logger.info(f"Cleanup - Records deleted: {cleanup_result.get('deleted', 0):,}")
    if stats['processed'] > 0:
        avg_time_per_zip = total_elapsed / stats['processed']
        logger.info(f"Average time per zip code: {format_time(avg_time_per_zip)}")
    if total_elapsed > 0:
        rate = stats['total_fetched'] / total_elapsed
        logger.info(f"Fetching rate: {rate:.0f} properties/second")
    logger.info("All properties saved to PostgreSQL database")
    logger.info("=" * 70)
    
    connection_pool.closeall()


def main():
    """Entry point."""
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
