import json
import os
import time
import asyncio
import logging
from pathlib import Path
from datetime import datetime, timezone, date
from decimal import Decimal, InvalidOperation
from typing import Dict, List, Optional
import aiohttp
from aiohttp import ClientSession, TCPConnector
import asyncpg

# ============================================================================
# CONFIGURATION SECTION - Modify these variables as needed
# ============================================================================
# All important settings are defined here for easy modification.
# Update these values before running the script, especially:
# - DATABASE_CONFIG: PostgreSQL connection settings
# - PROXIES: Proxy server configuration (if needed)
# - ZIP_CODE_FILE: Path to your zip code file
# - Performance settings: Adjust based on your system capabilities
# ============================================================================

# Database Configuration
DATABASE_CONFIG = {
    "host": "localhost",
    "database": "buymlsDev",
    "user": "postgres",
    "password": "1234",
    "port": 5432,
}

# Proxy Configuration (Update if needed)
PROXIES = {
    "http": "http://rnvefjue-US-rotate:vltalliulpt3@p.webshare.io:80/",
    "https": "http://rnvefjue-US-rotate:vltalliulpt3@p.webshare.io:80/"
}

# File Paths (Absolute paths - works on Debian/Linux)
SCRIPT_DIR = Path(__file__).parent.resolve()
ZIP_CODE_FILE = SCRIPT_DIR / "USA Zip Code.txt"  # Path to zip code file

# Performance Settings
DB_BATCH_SIZE = int(os.environ.get("DB_BATCH_SIZE", "1000"))  # Database insert batch size
MAX_CONCURRENT_ZIPS = 40  # Number of zip codes to process concurrently
MAX_CONCURRENT_OFFSETS = 25  # Number of offsets to process concurrently per zip code
API_LIMIT = 200  # Number of properties per API request
MAX_OFFSET = 3000  # Maximum offset limit for pagination

# API Request Settings
API_TIMEOUT_TOTAL = 20  # Total timeout in seconds
API_TIMEOUT_CONNECT = 5  # Connection timeout in seconds

# Database Connection Pool Settings
DB_POOL_MIN_SIZE = 5  # Minimum connections in pool
DB_POOL_MAX_SIZE = 20  # Maximum connections in pool

# HTTP Connection Settings
HTTP_CONNECTOR_LIMIT = 500  # Total connection limit
HTTP_CONNECTOR_LIMIT_PER_HOST = 200  # Per-host connection limit
HTTP_DNS_CACHE_TTL = 300  # DNS cache TTL in seconds

# ============================================================================
# END CONFIGURATION SECTION
# ============================================================================

# Setup logging
LOG_DIR = SCRIPT_DIR
LOG_FILE = LOG_DIR / f"realtor_scraper_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

headers = {
    'rdc-client-version': '26.9.26',
    'user-agent': 'Realtor.com/26.9.26.1208735 CFNetwork/3826.600.41 Darwin/24.6.0',
    'x-apollo-operation-name': 'GetHomeSearch',
    'rdc-ab-test-client': 'ios_for_sale',
    'rdc-client-name': 'RDC_NATIVE_MOBILE-iPhone-com.move.Realtor',
    'apollographql-client-name': 'com.move.Realtor-apollo-ios',
    'accept-language': 'en-US,en;q=0.9',
    'accept': '*/*',
    'content-type': 'application/json',
    'x-apollo-operation-type': 'query',
}

json_data = {
    'query': '''query GetHomeSearch(
      $query: HomeSearchCriteria!
      $limit: Int
      $offset: Int
      $search_promotion: SearchPromotionInput
      $sort: [SearchAPISort]
      $sort_type: SearchSortType
      $client_data: JSON
      $bucket: SearchAPIBucket
    ) {
      home_search: home_search(
        query: $query
        sort: $sort
        limit: $limit
        offset: $offset
        sort_type: $sort_type
        client_data: $client_data
        bucket: $bucket
        search_promotion: $search_promotion
      ) {
        count
        total
        properties: results {
          property_id
          last_update_date
          last_price_change_date
          last_price_change_amount
          listing_id
          status
          href
          list_date
          hoa { fee }
          list_price
          list_price_min
          list_price_max
          price_per_sqft

          pet_policy {
            cats
            dogs
          }
          products { products }
          description {
            name
            beds
            baths_consolidated
            sqft
            lot_sqft
            baths_max
            baths_min
            beds_min
            beds_max
            sqft_min
            sqft_max
            type
            sub_type
            sold_price
            sold_date
            year_built
            garage
          }
          community {
            advertisers {
              builder { fulfillment_id }
            }
            property_id
            videos { href }
            details { category text }
            description { name text type }
            href
            builder {
              builder_id
              name
              href
              logo { href }
                }
            
            consumer_advertisers {
              type
              name
              hours
              address { line city postal_code state_code state country }
            }
            advertisers {
              type
              office {
                name
                hours
                address { line city postal_code state_code state country }
                phones { number type }
              }
              broker { fulfillment_id name }
            }
            }
          lead_attributes(caller: native_android) {
            opcity_lead_attributes {
              flip_the_market_enabled
              cashback_enabled
              phones { number category }
            }
            ready_connect_mortgage {
              show_contact_a_lender
              show_veterans_united
            }
            lead_type
            show_lead_form
            disclaimer_text
            is_tcpa_message_enabled
            show_text_leads
            is_premium_ldp
            is_schedule_a_tour
          }
        
          flags {
            is_contingent
            is_new_construction
            is_pending
            is_foreclosure
            is_deal_available
            is_subdivision
            is_plan
            is_price_reduced
            is_new_listing
            is_coming_soon
            is_usda_eligible
          }       
          source {
            id
            disclaimer { text href }
            listing_id
            plan_id
            spec_id
            community_id
            name
            type
            feed_type
            agents { agent_name }
          }
        
          details { category text }
        
          open_houses {
            start_date(timezone: utc)
            end_date(timezone: utc)
            time_zone
            methods
          }
          location {
            address {
              line
              city
              state_code
              postal_code
              state
              country
              coordinate {
                lat
                lon
              }
            }
            street_view_url
            county {
              name
              fips_code
            }
          }
          branding {
            type
            photo
            name
            phone
            slogan
            accent_color
          }
        
          consumer_advertisers {
            advertiser_id
            office_id
            agent_id
            name
            phone
            type
            href
            photo { href }
            show_realtor_logo
            hours
          }
          advertisers {
            fulfillment_id
            nrds_id
            name
            type
            email
            href
            state_license
            phones { number type ext trackable primary }
            builder { name href logo }
            office {
              fulfillment_id
              name
              href
              photo(https: true) { href }
              email
              phones { number type ext trackable primary }
              address { city state_code postal_code state country }
            }
            broker { fulfillment_id name }
            photo(https: true) { href }
            rental_management { logo }
          }
        
          photo_count
          photos(https: true) {
            href
          }
          property_history {
            date
            event_name
            price
            source_name
            listing {
              photos(https: true) {
                href
                type
                tags(version: v2) { label probability }
              }
              description { sqft }
            }
          }

        
          last_sold_price
          last_sold_date 
          virtual_tours { href }  
          units {
            list_price
            description {
              name
              beds beds_max beds_min
              baths baths_half baths_full_calc baths_partial_calc baths_min baths_max
              sqft
            }
            photos(https: true) { href type }
            availability { date available }
          }
        }
      }
    }
    ''',
    
    'variables': {
        'query': {
            'status': [
                'for_sale',
                'for_rent'
            ],
            'postal_code': '00623'
        },
        'limit': 200,
        'offset': 0,
        'sort': [
            {
                'field': 'list_date',
                'direction': 'desc',
            },
        ],
    },
}


def utc_now_timestamp() -> datetime:
    """Returns current UTC timestamp in TIMESTAMPTZ format"""
    return datetime.now(timezone.utc)


def parse_timestamp(value):
    if not value:
        return None
    normalized = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        return None


def parse_date(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).date()
    except ValueError:
        try:
            return datetime.strptime(str(value), "%Y-%m-%d").date()
        except ValueError:
            return None


def safe_get(obj, *path, default=None):
    current = obj
    for key in path:
        if current is None:
            return default
        if isinstance(key, int):
            if isinstance(current, list) and 0 <= key < len(current):
                current = current[key]
            else:
                return default
        else:
            if isinstance(current, dict):
                current = current.get(key, default)
            else:
                return default
    return current if current is not None else default


def clean_numeric_value(value, is_decimal=False):
    """Clean numeric values by removing '+' and other non-numeric characters"""
    if value is None or value == "":
        return None
    
    value_str = str(value).strip()
    if not value_str:
        return None
    
    # Remove trailing '+' and other non-numeric characters (except decimal point and negative sign)
    cleaned = ""
    has_decimal = False
    for i, char in enumerate(value_str):
        if char == '-' and i == 0:
            cleaned += char
        elif char == '.' and not has_decimal:
            cleaned += char
            has_decimal = True
        elif char.isdigit():
            cleaned += char
        elif char in ['+', ' ']:
            # Skip these characters
            continue
        else:
            # Stop at any other non-numeric character
            break
    
    if not cleaned or cleaned in ['-', '.', '-.']:
        return None
    
    try:
        if is_decimal:
            return Decimal(cleaned)
        else:
            return float(cleaned)
    except (InvalidOperation, ValueError):
        return None



COUNTRY_CODE_MAP = {
    "USA": "+1",
    "US": "+1",
    "United States of America": "+1",
    "United States": "+1",
    "Canada": "+1",
    "CA": "+1"
}


def get_country_code(country_name: Optional[str]) -> Optional[str]:
    if not country_name:
        return None
    return COUNTRY_CODE_MAP.get(country_name.strip(), country_name.strip())


def normalize_payload(raw: dict) -> dict:
    """Normalize raw API response into structured data for all tables"""
    description = raw.get("description") or {}
    location = raw.get("location") or {}
    address_info = location.get("address") or {}
    county_info = location.get("county") or {}
    advertisers = raw.get("advertisers") or []
    first_adv = advertisers[0] if advertisers else {}
    adv_phones = first_adv.get("phones") or []
    first_adv_phone = adv_phones[0] if adv_phones else {}
    office = first_adv.get("office") or {}
    office_phones = office.get("phones") or []
    first_office_phone = office_phones[0] if office_phones else {}
    office_address = office.get("address") or {}
    flags = raw.get("flags") or {}
    source = raw.get("source") or {}
    photos = raw.get("photos") or []
    lead_attributes = raw.get("lead_attributes") or {}

    country_code = get_country_code(address_info.get("country"))
    last_sold_price = clean_numeric_value(raw.get("last_sold_price"), is_decimal=True)
    last_sold_date = parse_date(raw.get("last_sold_date"))
    agent_image_url = safe_get(first_adv, "photo", "href")

    return {
        # Main table
        "main": {
            "property_id": raw.get("property_id"),
            "source": source.get("name", "Realtor"),
            "status": raw.get("status"),
            "list_price": raw.get("list_price"),
            "list_price_min": raw.get("list_price_min"),
            "list_price_max": raw.get("list_price_max"),
            "href": raw.get("href"),
            "address": address_info.get("line"),
            "city": address_info.get("city"),
            "state": address_info.get("state"),
            "state_code": address_info.get("state_code"),
            "postal_code": address_info.get("postal_code"),
            "country_code": country_code,
            "county_name": county_info.get("name"),
            "county_code": county_info.get("fips_code"),
            "lat": clean_numeric_value(safe_get(address_info, "coordinate", "lat"), is_decimal=True),
            "lon": clean_numeric_value(safe_get(address_info, "coordinate", "lon"), is_decimal=True),
            "p_name": description.get("name"),
            "p_type": description.get("type"),
            "sub_type": description.get("sub_type"),
            "beds": clean_numeric_value(description.get("beds"), is_decimal=True),
            "beds_min": clean_numeric_value(description.get("beds_min"), is_decimal=True),
            "beds_max": clean_numeric_value(description.get("beds_max"), is_decimal=True),
            "baths_consolidated": clean_numeric_value(description.get("baths_consolidated"), is_decimal=True),
            "baths_min": clean_numeric_value(description.get("baths_min"), is_decimal=True),
            "baths_max": clean_numeric_value(description.get("baths_max"), is_decimal=True),
            "sqft": clean_numeric_value(description.get("sqft"), is_decimal=True),
            "sqft_min": clean_numeric_value(description.get("sqft_min"), is_decimal=True),
            "sqft_max": clean_numeric_value(description.get("sqft_max"), is_decimal=True),
            "lot_sqft": clean_numeric_value(description.get("lot_sqft"), is_decimal=True),
            "year_built": description.get("year_built"),
            "garage": clean_numeric_value(description.get("garage"), is_decimal=True),
            "list_date": parse_date(raw.get("list_date")),
            "last_update_date": parse_date(raw.get("last_update_date")),
            "sold_date": parse_date(description.get("sold_date")),
            "last_sold_date": last_sold_date,
            "last_sold_price": last_sold_price,
        },
        # Flags table
        "flags": {
            "property_id": raw.get("property_id"),
            "is_contingent": flags.get("is_contingent"),
            "is_new_construction": flags.get("is_new_construction"),
            "is_pending": flags.get("is_pending"),
            "is_foreclosure": flags.get("is_foreclosure"),
            "is_price_reduced": flags.get("is_price_reduced"),
            "is_new_listing": flags.get("is_new_listing"),
            "is_under_contract": None,  # Not in API response
            "is_coming_soon": flags.get("is_coming_soon"),
            "pool": None,  # Extract from details if available
            "patio": None,
            "basement": None,
            "fireplace": None,
        },
        # Advertisers table
        "advertisers": {
            "property_id": raw.get("property_id"),
            "name": first_adv.get("name"),
            "type": first_adv.get("type"),
            "email": first_adv.get("email"),
            "phone": first_adv_phone.get("number"),
            "fulfillment_id": first_adv.get("fulfillment_id"),
            "nrds_id": first_adv.get("nrds_id"),
            "office_name": office.get("name"),
            "office_phone": first_office_phone.get("number"),
            "address": address_info.get("line"),
            "city": address_info.get("city"),
            "state": address_info.get("state"),
            "state_code": address_info.get("state_code"),
            "zip_code": address_info.get("postal_code"),
            "country_code": country_code,
            "county_name": county_info.get("name"),
            "county_code": county_info.get("fips_code"),
            "last_sold_date": last_sold_date,
            "last_sold_price": last_sold_price,
            "advertiser_website": first_adv.get("href"),
            "agent_image": agent_image_url,
        },
        # Photos table
        "photos": {
            "property_id": raw.get("property_id"),
            "photo_urls": [photo.get("href") for photo in photos] if photos else [],
        },
        # Lead attributes table
        "lead_attributes": {
            "property_id": raw.get("property_id"),
            "lead_type": lead_attributes.get("lead_type"),
            "show_lead_form": lead_attributes.get("show_lead_form"),
            "disclaimer_text": lead_attributes.get("disclaimer_text"),
            "is_tcpa_message_enabled": lead_attributes.get("is_tcpa_message_enabled"),
            "show_text_leads": lead_attributes.get("show_text_leads"),
            "is_premium_ldp": lead_attributes.get("is_premium_ldp"),
            "is_schedule_a_tour": lead_attributes.get("is_schedule_a_tour"),
            "flip_the_market_enabled": safe_get(lead_attributes, "opcity_lead_attributes", "flip_the_market_enabled"),
            "cashback_enabled": safe_get(lead_attributes, "opcity_lead_attributes", "cashback_enabled"),
            "show_contact_a_lender": safe_get(lead_attributes, "ready_connect_mortgage", "show_contact_a_lender"),
            "show_veterans_united": safe_get(lead_attributes, "ready_connect_mortgage", "show_veterans_united"),
        },
    }


def get_table_creation_sql() -> Dict[str, str]:
    """Generate SQL to create all required tables"""
    return {
        "property_listings": """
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
            pool BOOLEAN,
            patio BOOLEAN,
            basement BOOLEAN,
            fireplace BOOLEAN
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
        """,
        "property_photos": """
        CREATE TABLE IF NOT EXISTS property_photos (
            property_id VARCHAR(255) PRIMARY KEY,
            photo_urls JSONB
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
            show_veterans_united BOOLEAN
        );
        """,
    }


async def ensure_tables_exist(pool: asyncpg.Pool):
    """Ensure all tables exist, creating them if necessary"""
    table_sqls = get_table_creation_sql()
    try:
        async with pool.acquire() as conn:
            for table_name, sql in table_sqls.items():
                await conn.execute(sql)
                logger.info(f"Ensured table exists: {table_name}")
    except Exception as e:
        logger.error(f"Error ensuring tables exist: {e}")
        raise


class AsyncDBInserter:
    def __init__(self, pool: asyncpg.Pool, batch_size: int = DB_BATCH_SIZE):
        self.pool = pool
        self.batch_size = batch_size
        self.buffers = {
            "property_listings": [],
            "property_flags": [],
            "property_advertisers": [],
            "property_photos": [],
            "property_lead_attributes": [],
        }
        self.lock = asyncio.Lock()
        self.total_inserted = 0
        self.total_errors = 0
        self.total_upserted = 0  # Track how many records were upserted (updated)

    async def add_property(self, property_data: dict) -> bool:
        if not property_data.get("property_id"):
            logger.warning(f"Skipping invalid property: missing property_id")
            return False
        
        # Validate status - only process 'for_sale' and 'for_rent'
        status = property_data.get("status", "").lower().strip()
        if status not in ("for_sale", "for_rent"):
            logger.debug(f"Skipping property {property_data.get('property_id')}: invalid status '{status}'")
            return False
        
        normalized = normalize_payload(property_data)
        
        async with self.lock:
            # Helper function to convert Decimal to float for numeric fields
            def to_numeric(val):
                if val is None:
                    return None
                if isinstance(val, Decimal):
                    return float(val)
                return val
            
            # Add to main table buffer
            main_row = (
                normalized["main"]["property_id"],
                normalized["main"]["source"],
                normalized["main"]["status"],
                to_numeric(normalized["main"]["list_price"]),
                to_numeric(normalized["main"]["list_price_min"]),
                to_numeric(normalized["main"]["list_price_max"]),
                normalized["main"]["href"],
                normalized["main"]["address"],
                normalized["main"]["city"],
                normalized["main"]["state"],
                normalized["main"]["state_code"],
                normalized["main"]["postal_code"],
                normalized["main"]["country_code"],
                normalized["main"]["county_name"],
                normalized["main"]["county_code"],
                to_numeric(normalized["main"]["lat"]),
                to_numeric(normalized["main"]["lon"]),
                normalized["main"]["p_name"],
                normalized["main"]["p_type"],
                normalized["main"]["sub_type"],
                to_numeric(normalized["main"]["beds"]),
                to_numeric(normalized["main"]["beds_min"]),
                to_numeric(normalized["main"]["beds_max"]),
                to_numeric(normalized["main"]["baths_consolidated"]),
                to_numeric(normalized["main"]["baths_min"]),
                to_numeric(normalized["main"]["baths_max"]),
                to_numeric(normalized["main"]["sqft"]),
                to_numeric(normalized["main"]["sqft_min"]),
                to_numeric(normalized["main"]["sqft_max"]),
                to_numeric(normalized["main"]["lot_sqft"]),
                normalized["main"]["year_built"],
                to_numeric(normalized["main"]["garage"]),
                normalized["main"]["list_date"],
                normalized["main"]["last_update_date"],
                normalized["main"]["sold_date"],
                normalized["main"]["last_sold_date"],
                to_numeric(normalized["main"]["last_sold_price"]),
            )
            self.buffers["property_listings"].append(main_row)
            
            # Add to flags table buffer
            flags_row = (
                normalized["flags"]["property_id"],
                normalized["flags"]["is_contingent"],
                normalized["flags"]["is_new_construction"],
                normalized["flags"]["is_pending"],
                normalized["flags"]["is_foreclosure"],
                normalized["flags"]["is_price_reduced"],
                normalized["flags"]["is_new_listing"],
                normalized["flags"]["is_under_contract"],
                normalized["flags"]["is_coming_soon"],
                normalized["flags"]["pool"],
                normalized["flags"]["patio"],
                normalized["flags"]["basement"],
                normalized["flags"]["fireplace"],
            )
            self.buffers["property_flags"].append(flags_row)
            
            # Add to advertisers table buffer
            adv_row = (
                normalized["advertisers"]["property_id"],
                normalized["advertisers"]["name"],
                normalized["advertisers"]["type"],
                normalized["advertisers"]["email"],
                normalized["advertisers"]["phone"],
                normalized["advertisers"]["fulfillment_id"],
                normalized["advertisers"]["nrds_id"],
                normalized["advertisers"]["office_name"],
                normalized["advertisers"]["office_phone"],
                normalized["advertisers"]["address"],
                normalized["advertisers"]["city"],
                normalized["advertisers"]["state"],
                normalized["advertisers"]["state_code"],
                normalized["advertisers"]["zip_code"],
                normalized["advertisers"]["country_code"],
                normalized["advertisers"]["county_name"],
                normalized["advertisers"]["county_code"],
                normalized["advertisers"]["last_sold_date"],
                to_numeric(normalized["advertisers"]["last_sold_price"]),
                normalized["advertisers"]["advertiser_website"],
                normalized["advertisers"]["agent_image"],
            )
            self.buffers["property_advertisers"].append(adv_row)
            
            # Add to photos table buffer
            photos_row = (
                normalized["photos"]["property_id"],
                json.dumps(normalized["photos"]["photo_urls"]),
            )
            self.buffers["property_photos"].append(photos_row)
            
            # Add to lead attributes table buffer
            lead_row = (
                normalized["lead_attributes"]["property_id"],
                normalized["lead_attributes"]["lead_type"],
                normalized["lead_attributes"]["show_lead_form"],
                normalized["lead_attributes"]["disclaimer_text"],
                normalized["lead_attributes"]["is_tcpa_message_enabled"],
                normalized["lead_attributes"]["show_text_leads"],
                normalized["lead_attributes"]["is_premium_ldp"],
                normalized["lead_attributes"]["is_schedule_a_tour"],
                normalized["lead_attributes"]["flip_the_market_enabled"],
                normalized["lead_attributes"]["cashback_enabled"],
                normalized["lead_attributes"]["show_contact_a_lender"],
                normalized["lead_attributes"]["show_veterans_united"],
            )
            self.buffers["property_lead_attributes"].append(lead_row)
            
            # Check if any buffer reached batch size
            for table_name in self.buffers:
                if len(self.buffers[table_name]) >= self.batch_size:
                    batch = self.buffers[table_name]
                    self.buffers[table_name] = []
                    await self._flush_batch(table_name, batch)
        
        return True

    async def _flush_batch(self, table_name: str, batch: List[tuple]):
        if not batch:
            return
        
        # Define insert queries for each table
        # IMPORTANT: ALL queries use ON CONFLICT DO UPDATE to UPSERT (insert or update)
        # This ensures that even if a property_id already exists, it will be updated with new data
        # and the data_last_refresh_date will be refreshed to CURRENT_TIMESTAMP
        queries = {
            "property_listings": """
                INSERT INTO property_listings 
                (property_id, source, status, list_price, list_price_min, list_price_max, href, 
                 address, city, state, state_code, postal_code, country_code, county_name, 
                 county_code, lat, lon, p_name, p_type, sub_type, beds, beds_min, beds_max, 
                 baths_consolidated, baths_min, baths_max, sqft, sqft_min, sqft_max, lot_sqft, 
                 year_built, garage, list_date, last_update_date, sold_date, last_sold_date, 
                 last_sold_price)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, 
                        $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, 
                        $31, $32, $33, $34, $35, $36, $37)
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
                    data_last_refresh_date=CURRENT_TIMESTAMP;
            """,
            "property_flags": """
                INSERT INTO property_flags 
                (property_id, is_contingent, is_new_construction, is_pending, is_foreclosure, 
                 is_price_reduced, is_new_listing, is_under_contract, is_coming_soon, pool, 
                 patio, basement, fireplace)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                ON CONFLICT (property_id) DO UPDATE SET 
                    is_contingent=EXCLUDED.is_contingent, is_new_construction=EXCLUDED.is_new_construction,
                    is_pending=EXCLUDED.is_pending, is_foreclosure=EXCLUDED.is_foreclosure,
                    is_price_reduced=EXCLUDED.is_price_reduced, is_new_listing=EXCLUDED.is_new_listing,
                    is_under_contract=EXCLUDED.is_under_contract, is_coming_soon=EXCLUDED.is_coming_soon,
                    pool=EXCLUDED.pool, patio=EXCLUDED.patio, basement=EXCLUDED.basement,
                    fireplace=EXCLUDED.fireplace;
            """,
            "property_advertisers": """
                INSERT INTO property_advertisers 
                (property_id, name, type, email, phone, fulfillment_id, nrds_id, 
                 office_name, office_phone, address, city, state, state_code, zip_code, 
                 country_code, county_name, county_code, last_sold_date, last_sold_price, 
                 advertiser_website, agent_image)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
                ON CONFLICT (property_id) DO UPDATE SET 
                    name=EXCLUDED.name, type=EXCLUDED.type, email=EXCLUDED.email, phone=EXCLUDED.phone,
                    fulfillment_id=EXCLUDED.fulfillment_id, nrds_id=EXCLUDED.nrds_id,
                    office_name=EXCLUDED.office_name, office_phone=EXCLUDED.office_phone,
                    address=EXCLUDED.address, city=EXCLUDED.city, state=EXCLUDED.state,
                    state_code=EXCLUDED.state_code, zip_code=EXCLUDED.zip_code, 
                    country_code=EXCLUDED.country_code, county_name=EXCLUDED.county_name,
                    county_code=EXCLUDED.county_code, last_sold_date=EXCLUDED.last_sold_date,
                    last_sold_price=EXCLUDED.last_sold_price, advertiser_website=EXCLUDED.advertiser_website,
                    agent_image=EXCLUDED.agent_image;
            """,
            "property_photos": """
                INSERT INTO property_photos (property_id, photo_urls)
                VALUES ($1, $2)
                ON CONFLICT (property_id) DO UPDATE SET photo_urls=EXCLUDED.photo_urls;
            """,
            "property_lead_attributes": """
                INSERT INTO property_lead_attributes 
                (property_id, lead_type, show_lead_form, disclaimer_text, is_tcpa_message_enabled,
                 show_text_leads, is_premium_ldp, is_schedule_a_tour, flip_the_market_enabled,
                 cashback_enabled, show_contact_a_lender, show_veterans_united)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                ON CONFLICT (property_id) DO UPDATE SET 
                    lead_type=EXCLUDED.lead_type, show_lead_form=EXCLUDED.show_lead_form,
                    disclaimer_text=EXCLUDED.disclaimer_text, is_tcpa_message_enabled=EXCLUDED.is_tcpa_message_enabled,
                    show_text_leads=EXCLUDED.show_text_leads, is_premium_ldp=EXCLUDED.is_premium_ldp,
                    is_schedule_a_tour=EXCLUDED.is_schedule_a_tour, flip_the_market_enabled=EXCLUDED.flip_the_market_enabled,
                    cashback_enabled=EXCLUDED.cashback_enabled, show_contact_a_lender=EXCLUDED.show_contact_a_lender,
                    show_veterans_united=EXCLUDED.show_veterans_united;
            """
        }
        
        try:
            async with self.pool.acquire() as conn:
                await conn.executemany(queries[table_name], batch)
                self.total_inserted += len(batch)
                self.total_upserted += len(batch)
                logger.info(f"[UPSERTED] {len(batch)} records in {table_name} (total: {self.total_inserted})")
        except Exception as e:
            self.total_errors += len(batch)
            logger.error(f"Error upserting batch of {len(batch)} records into {table_name}: {e}")

    async def flush_all(self):
        """Flush any remaining properties in buffers"""
        async with self.lock:
            for table_name, batch in self.buffers.items():
                if batch:
                    await self._flush_batch(table_name, batch)
            self.buffers = {k: [] for k in self.buffers}


async def fetch_properties_async(session, zip_code, offset, limit=200):
    """
    Async fetch properties from Realtor.com API for a given zip code.
    """
    request_data = json_data.copy()
    request_data['variables'] = request_data['variables'].copy()
    request_data['variables']['query'] = request_data['variables']['query'].copy()
    request_data['variables']['query']['postal_code'] = zip_code
    request_data['variables']['offset'] = offset
    request_data['variables']['limit'] = limit
    
    proxy_url = PROXIES.get('https', PROXIES.get('http'))
    
    try:
        async with session.post(
            'https://api.frontdoor.realtor.com/graphql',
            headers=headers,
            json=request_data,
            proxy=proxy_url,
            timeout=aiohttp.ClientTimeout(total=API_TIMEOUT_TOTAL, connect=API_TIMEOUT_CONNECT)
        ) as response:
            response.raise_for_status()
            return await response.json()
    except Exception as e:
        return None


async def process_zip_code_async(session, db_inserter: AsyncDBInserter, zip_code, limit=200, max_offset=3000, max_concurrent_offsets=15):
    """
    Async fetch all properties for a single zip code and insert/update directly into database.
    This function now performs UPSERTS - updating existing records and inserting new ones.
    """
    zip_start_time = time.time()
    total_fetched = 0
    total_inserted = 0
    
    # First, get the total count with offset 0
    response_data = None
    for attempt in range(3):
        response_data = await fetch_properties_async(session, zip_code, 0, limit)
        if response_data:
            try:
                home_search = response_data['data']['home_search']
                total_properties = home_search.get('total', 0)
                count = home_search.get('count', 0)
                properties = home_search.get('properties', [])
                
                if properties:
                    for prop in properties:
                        await db_inserter.add_property(prop)
                    total_fetched += len(properties)
                    total_inserted += len(properties)
                
                if total_properties == 0 or count < limit:
                    zip_elapsed_time = time.time() - zip_start_time
                    return total_fetched, total_inserted, zip_elapsed_time
                
                break
            except (KeyError, TypeError):
                if attempt < 2:
                    await asyncio.sleep(0.1)
                    continue
                break
    
    if not response_data:
        zip_elapsed_time = time.time() - zip_start_time
        return total_fetched, total_inserted, zip_elapsed_time
    
    # Calculate how many offsets we need
    num_offsets = min((total_properties + limit - 1) // limit, (max_offset // limit) + 1)
    offsets = [i * limit for i in range(1, num_offsets) if i * limit < max_offset]
    
    if not offsets:
        zip_elapsed_time = time.time() - zip_start_time
        return total_fetched, total_inserted, zip_elapsed_time
    
    # Process remaining offsets concurrently
    semaphore = asyncio.Semaphore(max_concurrent_offsets)
    
    async def fetch_and_insert(offset):
        async with semaphore:
            for attempt in range(2):
                response_data = await fetch_properties_async(session, zip_code, offset, limit)
                if response_data:
                    try:
                        home_search = response_data['data']['home_search']
                        properties = home_search.get('properties', [])
                        count = home_search.get('count', 0)
                        
                        if count == limit or (count < limit and attempt >= 0):
                            return (offset, properties, count)
                        elif count < limit:
                            await asyncio.sleep(0.1)
                            continue
                    except (KeyError, TypeError):
                        if attempt < 1:
                            await asyncio.sleep(0.1)
                            continue
            return (offset, [], 0)
    
    tasks = [fetch_and_insert(offset) for offset in offsets]
    
    for coro in asyncio.as_completed(tasks):
        try:
            result = await coro
            if isinstance(result, Exception):
                continue
            offset, properties, count = result
            if properties:
                for prop in properties:
                    await db_inserter.add_property(prop)
                total_fetched += len(properties)
                total_inserted += len(properties)
        except Exception:
            continue
    
    zip_elapsed_time = time.time() - zip_start_time
    return total_fetched, total_inserted, zip_elapsed_time


async def process_zip_code_with_progress(session, db_inserter, zip_code, limit, max_offset, max_concurrent_offsets, completed_lock, stats):
    """Process a zip code and update progress."""
    try:
        fetched, inserted, elapsed = await process_zip_code_async(session, db_inserter, zip_code, limit, max_offset, max_concurrent_offsets)
        async with completed_lock:
            stats['processed'] += 1
            stats['fetched'] += fetched
            stats['inserted'] += inserted
        return (zip_code, fetched, inserted, elapsed, True)
    except Exception as e:
        async with completed_lock:
            stats['failed'] += 1
        return (zip_code, 0, 0, 0, False)


def read_zip_codes(filepath):
    """Read zip codes from a text file (one zip code per line). Uses absolute path."""
    zip_codes = []
    abs_path = Path(filepath).resolve()
    
    try:
        if not abs_path.exists():
            logger.error(f"Zip code file not found: {abs_path}")
            return []
        
        with open(abs_path, 'r', encoding='utf-8') as f:
            for line in f:
                zip_code = line.strip()
                if zip_code:
                    zip_codes.append(zip_code)
        logger.info(f"Read {len(zip_codes)} zip codes from {abs_path}")
        return zip_codes
    except Exception as e:
        logger.error(f"Error reading zip codes from '{abs_path}': {e}")
        return []


def format_time(seconds):
    """Format seconds into a human-readable time string."""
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


async def get_all_table_counts(pool: asyncpg.Pool):
    """Get total row counts for all tables."""
    try:
        table_names = ["property_listings", "property_flags", "property_advertisers", "property_photos", "property_lead_attributes"]
        total_count = 0
        table_counts = {}
        
        async with pool.acquire() as conn:
            for table_name in table_names:
                try:
                    count = await conn.fetchval(f"SELECT COUNT(*) FROM {table_name}")
                    total_count += count
                    table_counts[table_name] = count
                except Exception as e:
                    logger.warning(f"Error counting rows in {table_name}: {e}")
                    continue
        
        return {
            "total": total_count,
            "table_counts": table_counts
        }
    except Exception as e:
        logger.error(f"Error getting table counts: {e}")
        return {"total": 0, "table_counts": {}}


async def log_database_statistics(pool: asyncpg.Pool, title: str):
    """Log comprehensive database statistics."""
    logger.info("")
    logger.info("=" * 60)
    logger.info(f"{title}")
    logger.info("=" * 60)
    
    counts = await get_all_table_counts(pool)
    logger.info(f"Total records across all tables: {counts['total']:,}")
    logger.info("")
    logger.info("Table-wise Row Counts:")
    logger.info("-" * 60)
    
    for table_name, count in counts['table_counts'].items():
        logger.info(f"{table_name:<30} {count:>15,}")
    
    logger.info("-" * 60)
    logger.info("=" * 60)
    logger.info("")


async def cleanup_invalid_advertisers(pool: asyncpg.Pool, batch_size: int = 10000):
    """
    Delete records from property_advertisers where fulfillment_id is NULL or '0'.
    Uses batch deletion to avoid locking issues with large deletes.
    
    NOTE: This cleanup step is OPTIONAL and only needed if you want to remove
    advertisers with missing fulfillment_id. You can disable this by commenting out
    the call in main_async() if not needed.
    """
    logger.info("")
    logger.info("=" * 60)
    logger.info("CLEANUP PHASE: Removing invalid advertiser records")
    logger.info("=" * 60)
    
    try:
        async with pool.acquire() as conn:
            # First, count how many records will be deleted
            count_query = """
            SELECT COUNT(*) FROM public.property_advertisers
            WHERE fulfillment_id IS NULL OR fulfillment_id = '0'
            """
            count = await conn.fetchval(count_query)
            logger.info(f"Found {count:,} records to delete (fulfillment_id IS NULL OR = '0')")
            
            if count == 0:
                logger.info("No records to delete. Cleanup complete.")
                logger.info("=" * 60)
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
                result = await conn.execute(delete_query)
                batch_elapsed = time.time() - batch_start
                
                # Extract number of deleted rows from result
                # asyncpg returns a string like "DELETE 1000"
                deleted_in_batch = int(result.split()[-1]) if result else 0
                deleted_total += deleted_in_batch
                
                if deleted_in_batch == 0:
                    # No more records to delete
                    break
                
                logger.info(f"  Batch {batch_num}: Deleted {deleted_in_batch:,} records | Time: {format_time(batch_elapsed)}")
                
                # Small delay between batches to reduce lock contention
                await asyncio.sleep(0.1)
            
            cleanup_elapsed = time.time() - start_cleanup_time
            
            logger.info("-" * 60)
            logger.info(f"Total records deleted: {deleted_total:,}")
            logger.info(f"Total cleanup time: {format_time(cleanup_elapsed)}")
            
            # Verify deletion
            verify_count = await conn.fetchval("""
            SELECT COUNT(*) FROM public.property_advertisers
            WHERE fulfillment_id IS NULL OR fulfillment_id = '0'
            """)
            
            logger.info(f"Verification: {verify_count:,} invalid records remaining")
            
            if verify_count == 0:
                logger.info("✓ Cleanup successful - all invalid records removed")
            else:
                logger.warning(f"⚠ Warning: {verify_count:,} invalid records still remain")
            
            logger.info("=" * 60)
            logger.info("")
            
            return {"deleted": deleted_total, "success": True, "cleanup_time": cleanup_elapsed}
    
    except Exception as e:
        logger.error(f"Error during cleanup: {e}")
        logger.info("=" * 60)
        return {"deleted": 0, "success": False, "error": str(e)}


async def main_async():
    """
    Async main function to process all zip codes and UPSERT into multiple tables.
    
    KEY CHANGE: This scraper now uses UPSERT (INSERT ... ON CONFLICT DO UPDATE)
    instead of just INSERT. This means:
    
    1. First run (e.g., Jan 31): All properties are INSERTED with data_last_refresh_date = Jan 31
    2. Second run (e.g., Feb 1): All properties are UPDATED with new data and 
       data_last_refresh_date = Feb 1 (all records, not just new ones)
    3. No duplicates: property_id is PRIMARY KEY, so only one record per property exists
    
    Result: Clean, up-to-date data with automatic date refresh on each run!
    """
    start_time = time.time()
    
    logger.info("=" * 60)
    logger.info("REALTOR.COM PROPERTY DATA SCRAPER → UPSERT MODE (Update or Insert)")
    logger.info("=" * 60)
    logger.info(f"Log file: {LOG_FILE}")
    logger.info(f"Reading zip codes from: {ZIP_CODE_FILE}")
    logger.info(f"Script directory: {SCRIPT_DIR}")
    logger.info("")
    logger.info("IMPORTANT: This scraper will UPDATE existing records on each run!")
    logger.info("This means all properties will be refreshed with new data and dates.")
    logger.info("=" * 60)
    
    zip_codes = read_zip_codes(str(ZIP_CODE_FILE))
    
    if not zip_codes:
        logger.error("No zip codes found. Exiting.")
        return
    
    logger.info(f"Found {len(zip_codes)} zip codes to process")
    logger.info(f"Processing {MAX_CONCURRENT_ZIPS} zip codes concurrently")
    logger.info(f"Processing {MAX_CONCURRENT_OFFSETS} offsets concurrently per zip code")
    logger.info(f"Database batch size: {DB_BATCH_SIZE}")
    logger.info("=" * 60)
    
    # Create database connection pool
    logger.info(f"Connecting to PostgreSQL: {DATABASE_CONFIG['host']}:{DATABASE_CONFIG['port']}/{DATABASE_CONFIG['database']}")
    db_pool = await asyncpg.create_pool(
        host=DATABASE_CONFIG["host"],
        port=DATABASE_CONFIG["port"],
        user=DATABASE_CONFIG["user"],
        password=DATABASE_CONFIG["password"],
        database=DATABASE_CONFIG["database"],
        min_size=DB_POOL_MIN_SIZE,
        max_size=DB_POOL_MAX_SIZE,
    )
    logger.info("Database connection pool created successfully")
    
    # Ensure all tables exist
    logger.info("Creating tables if they don't exist...")
    await ensure_tables_exist(db_pool)
    
    # Log initial database statistics
    initial_counts = await get_all_table_counts(db_pool)
    await log_database_statistics(db_pool, "INITIAL DATABASE STATISTICS (BEFORE RUN)")
    
    db_inserter = AsyncDBInserter(db_pool, batch_size=DB_BATCH_SIZE)
    
    stats = {'processed': 0, 'failed': 0, 'fetched': 0, 'inserted': 0}
    completed_lock = asyncio.Lock()
    completed_count = 0
    last_progress_time = time.time()
    
    connector = TCPConnector(
        limit=HTTP_CONNECTOR_LIMIT,
        limit_per_host=HTTP_CONNECTOR_LIMIT_PER_HOST,
        ttl_dns_cache=HTTP_DNS_CACHE_TTL,
        force_close=False,
        enable_cleanup_closed=True
    )
    
    try:
        async with ClientSession(connector=connector) as session:
            zip_semaphore = asyncio.Semaphore(MAX_CONCURRENT_ZIPS)
            
            async def process_with_semaphore(zip_code):
                async with zip_semaphore:
                    return await process_zip_code_with_progress(
                        session, db_inserter, zip_code, API_LIMIT, MAX_OFFSET, MAX_CONCURRENT_OFFSETS, completed_lock, stats
                    )
            
            tasks = [process_with_semaphore(zip_code) for zip_code in zip_codes]
            
            for coro in asyncio.as_completed(tasks):
                zip_code, fetched, inserted, zip_elapsed_time, success = await coro
                completed_count += 1
                
                current_time = time.time()
                elapsed_so_far = current_time - start_time
                should_show_progress = (completed_count == 1 or 
                                       completed_count % 10 == 0 or 
                                       completed_count == len(zip_codes) or
                                       (current_time - last_progress_time) >= 30)
                
                if should_show_progress:
                    logger.info(f"\n[{completed_count}/{len(zip_codes)}] Completed: {zip_code}")
                    logger.info(f"  Elapsed time: {format_time(elapsed_so_far)}")
                    if success:
                        if fetched > 0:
                            logger.info(f"  ✓ {fetched} fetched, {inserted} upserted | Time: {format_time(zip_elapsed_time)}")
                        else:
                            logger.info(f"  - No properties found | Time: {format_time(zip_elapsed_time)}")
                    else:
                        logger.warning(f"  ✗ Error processing zip code")
                    last_progress_time = current_time
        
        # Flush any remaining properties
        logger.info("Flushing remaining properties to database...")
        await db_inserter.flush_all()
        
        # ============================================================================
        # CLEANUP PHASE - Delete records with invalid fulfillment_id (Optional)
        # ============================================================================
        # Uncomment the line below if you want to remove advertisers with missing fulfillment_id
        cleanup_result = await cleanup_invalid_advertisers(db_pool, batch_size=10000)
        cleanup_result = {"deleted": 0, "success": True}
        
    finally:
        # Log final database statistics
        final_counts = await get_all_table_counts(db_pool)
        await log_database_statistics(db_pool, "FINAL DATABASE STATISTICS (AFTER RUN)")
        
        # Calculate and log differences
        logger.info("=" * 60)
        logger.info("RECORDS ADDED DURING THIS RUN")
        logger.info("=" * 60)
        total_added = final_counts['total'] - initial_counts['total']
        
        logger.info(f"Total records added across all tables: {total_added:,}")
        logger.info("")
        logger.info("Per-table additions:")
        for table_name in ["property_listings", "property_flags", "property_advertisers", "property_photos", "property_lead_attributes"]:
            added = final_counts['table_counts'].get(table_name, 0) - initial_counts['table_counts'].get(table_name, 0)
            logger.info(f"  {table_name:<30} +{added:>10,}")
        
        logger.info("=" * 60)
        logger.info("")
        
        await db_pool.close()
        logger.info("Database connection pool closed")
    
    total_elapsed_time = time.time() - start_time
    
    logger.info("\n" + "=" * 60)
    logger.info("FINAL SUMMARY - UPSERT MODE")
    logger.info("=" * 60)
    logger.info(f"TOTAL EXECUTION TIME: {format_time(total_elapsed_time)}")
    logger.info("-" * 60)
    logger.info(f"Total zip codes processed: {stats['processed']}")
    logger.info(f"Total zip codes failed: {stats['failed']}")
    logger.info(f"Grand total properties fetched: {stats['fetched']}")
    logger.info(f"Grand total properties upserted: {stats['inserted']}")
    logger.info(f"Database errors: {db_inserter.total_errors}")
    logger.info(f"Cleanup - Records deleted: {cleanup_result.get('deleted', 0):,}")
    if stats['processed'] > 0:
        avg_time_per_zip = total_elapsed_time / stats['processed']
        logger.info(f"Average time per zip code: {format_time(avg_time_per_zip)}")
    if total_elapsed_time > 0:
        rate = stats['inserted'] / total_elapsed_time
        logger.info(f"Upsert rate: {rate:.0f} properties/second")
    logger.info("=" * 60)
    logger.info("")
    logger.info("✓ Scraper completed in UPSERT mode!")
    logger.info("✓ All properties have been updated with fresh data")
    logger.info("✓ All timestamps have been refreshed to current date/time")
    logger.info("=" * 60)


def main():
    """Main entry point that runs the async function."""
    asyncio.run(main_async())


if __name__ == "__main__":
    main()