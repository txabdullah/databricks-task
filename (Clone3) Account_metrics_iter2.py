# Databricks notebook source
# MAGIC %pip install pymongo
# MAGIC %pip install -r /Workspace/Repos/devops@aviso.com/aviso-sdk/requirements.txt
# MAGIC %pip install redis

# COMMAND ----------

from pyspark.sql import SparkSession, functions as F, types as T
from datetime import datetime, timedelta
import json
import requests
from pymongo import MongoClient, UpdateOne
import pandas as pd
import os
import sys
import time
import numpy as np
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
from functools import lru_cache, wraps
from bisect import bisect_right

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

logger.info("Imports done..!")

# COMMAND ----------

from pymongo import MongoClient# ============== CONFIGURATION ==============

tenant_name = 'wiz_qa.io'

RELATIONSHIP_MONGO_DATABASE_URL = 'mongodb://relationship-qa:YSeH0H0K5pgO@db-etl-qa.avisoaws.com:27017,db-etl-qa-secondary.avisoaws.com:27017/relationship-qa'
FM_DATABASE_URL = 'mongodb://wiz_qa_cache_preprod:TS7LSY5CHFL7TONCPFRIDXPSA3FKOWIGIQ4YFHX3T27WQP2U72AKRS5OXSPGDYWW@mongo-fmapp-qa-shard0-0.aviso.com:27016,mongo-fmapp-qa-shard0-1.aviso.com:27016,mongo-fmapp-qa-shard0-2.aviso.com:27016,mongo-fmapp-qa-shard1-0.aviso.com:27016,mongo-fmapp-qa-shard1-1.aviso.com:27016,mongo-fmapp-qa-shard1-2.aviso.com:27016/admin'

REL_DATABASE_NAME = "wiz_qa-io_db_relationship-qa"
FM_DATABASE_NAME = "wiz_qa_cache_preprod" 

INTERACTIONS_COLLECTION = "interactions"
ACCOUNT_DETAILS_COLLECTION = "account_details"
OUTPUT_COLLECTION = "temp_account_activity_metrics"

DRILLDOWN_COLL = "drilldowns"

# Connect to Relationship DB
mongo_client = MongoClient(RELATIONSHIP_MONGO_DATABASE_URL)
db = mongo_client[REL_DATABASE_NAME]
logger.info("Connected to Mongo DB: %s", REL_DATABASE_NAME)

# Connect to FM DB for deals
fm_mongo_client = MongoClient(FM_DATABASE_URL, ssl=True)
fm_db = fm_mongo_client[FM_DATABASE_NAME]
logger.info("Connected to FM DB: %s", FM_DATABASE_NAME)

# COMMAND ----------

# ============== SDK CONNECTION ==============
sys.path.append(os.path.abspath('/Workspace/Repos/devops@aviso.com/aviso-sdk'))
from avisosdk import connect_sdk

fm = connect_sdk("https://qa-ui-alpha3.aviso.com")
fm.signin(username='test@administrative.domain', key='/keys/test/id_rsa')
fm.switch_to(tenant_name)

rels = connect_sdk('https://relationship-qa.aviso.com')
rels.login_internal(username='test', password='test')
rels.switch_to(tenant_name)

etl = connect_sdk('https://etl-qa.aviso.com')
etl.login_internal(username='test', password='test')
etl.switch_to(tenant_name)

# COMMAND ----------

# ============== GRADING CONSTANTS & FUNCTIONS ==============
ONE_DAY = 24 * 60 * 60 * 1000
ONE_WEEK = 7 * ONE_DAY
GRAPH_LENGTH = 5
BEGIN_OF_TIME = 1641196800000  # 2022-01-03
NUM_SCORE_PERIODS = 335
DATES = np.linspace(BEGIN_OF_TIME,
                    ONE_WEEK * NUM_SCORE_PERIODS + BEGIN_OF_TIME,
                    num=NUM_SCORE_PERIODS + 1)

# ============== CACHED CONFIGS ==============
_tenant_config_cache = {}
_grade_config_cache = None
_exec_roles_cache = None
_deal_config_cache = None
_next_best_contact_roles_cache = None
_close_periods_cache = {}
_micro_app_hierarchy_cache = None

# COMMAND ----------

def get_score_date(epoch_ts):
    """Get score date for grading"""
    try:
        current_date = int(epoch_ts / ONE_WEEK) * ONE_WEEK
        dates = [current_date - i * ONE_WEEK for i in range(10)]
        return min(x for x in dates if x > epoch_ts)
    except ValueError:
        return dates[-1] if dates else epoch_ts


def get_default_grade_config():
    """Default grading configuration"""
    return {
        'opp': {'percentile': [0, 3, 7, 13, 20, 30, 40, 50, 60, 70, 80, 88, 96],
                'grade': ['D-', 'D-', 'D', 'D+', 'C-', 'C', 'C+', 'B-', 'B', 'B+', 'A-', 'A', 'A+'],
                'hml': ['L', 'L', 'L', 'L', 'M', 'M', 'M', 'M', 'M', 'M', 'H', 'H', 'H'],
                'threshold': [0.00, 0.70, 1.30, 7.30, 16.40, 68.40, 597.70, 1903.20, 5002.80, 10429.20,
                              76266.60, 638578.90, 638578.90]},
        'buyer': {'percentile': [0, 3, 7, 13, 20, 30, 40, 50, 60, 70, 80, 88, 96],
                  'grade': ['D-', 'D-', 'D', 'D+', 'C-', 'C', 'C+', 'B-', 'B', 'B+', 'A-', 'A', 'A+'],
                  'hml': ['L', 'L', 'L', 'L', 'M', 'M', 'M', 'M', 'M', 'M', 'H', 'H', 'H'],
                  'threshold': [0.00, 0.00, 0.00, 0.00, 0.90, 0.90, 1.30, 1.80, 3.40, 7.10, 102.50, 1023.70, 11688.80]},
        'seller': {'percentile': [0, 3, 7, 13, 20, 30, 40, 50, 60, 70, 80, 88, 96],
                   'grade': ['D-', 'D-', 'D', 'D+', 'C-', 'C', 'C+', 'B-', 'B', 'B+', 'A-', 'A', 'A+'],
                   'hml': ['L', 'L', 'L', 'L', 'M', 'M', 'M', 'M', 'M', 'M', 'H', 'H', 'H'],
                   'threshold': [0.00, 0.00, 0.50, 3.20, 8.00, 18.80, 75.70, 353.80, 750.90, 1688.10,
                                 3660.20, 11486.20, 189865.00]},
        'relationship': {'percentile': [0, 3, 7, 13, 20, 30, 40, 50, 60, 70, 80, 88, 96],
                         'grade': ['D-', 'D-', 'D', 'D+', 'C-', 'C', 'C+', 'B-', 'B', 'B+', 'A-', 'A', 'A+'],
                         'hml': ['L', 'L', 'L', 'L', 'M', 'M', 'M', 'M', 'M', 'M', 'H', 'H', 'H'],
                         'threshold': [0.00, 0.00, 0.00, 0.00, 0.90, 0.90, 1.30, 1.80, 3.40, 7.10, 102.50,
                                       1023.70, 11688.80]}
    }



# COMMAND ----------

def epoch_to_xldate(epoch_time):
    epoch_sec = epoch_time / 1000.0
    dt = datetime.utcfromtimestamp(epoch_sec)
    excel_base = datetime(1899, 12, 30)
    excel_timestamp = (dt - excel_base).total_seconds() / 86400.0
    return excel_timestamp

# COMMAND ----------

@lru_cache(maxsize=1)
def get_tenant_grade_config():
    """Cached tenant grade config"""
    global _grade_config_cache
    if _grade_config_cache is not None:
        return _grade_config_cache

    try:
        conf = rels.tenant('get_config', category='score', config_name='grade') or {}
        if not conf:
            conf = get_default_grade_config()
        _grade_config_cache = conf
        return conf
    except Exception as e:
        logger.warning(f"Could not fetch grade config: {e}")
        return get_default_grade_config()


def find_grade(cls, score, cls_config=None):
    """Find grade for a score"""
    cfg_root = cls_config or get_tenant_grade_config()
    cfg = cfg_root.get(cls) if isinstance(cfg_root, dict) and cls in cfg_root else None

    if not cfg:
        cfg = get_default_grade_config().get(cls, {})

    if score == 0.0:
        return {'abs_score': float(score), 'hml': 'L', 'grade': 'D-'}

    idx = bisect_right(cfg['threshold'], score)
    if idx == 0:
        return {'abs_score': float(score), 'hml': cfg['hml'][0], 'grade': cfg['grade'][0]}

    return {'abs_score': float(score), 'hml': cfg['hml'][idx - 1], 'grade': cfg['grade'][idx - 1]}


def grade_opp_score(score):
    return find_grade('opp', score)



# COMMAND ----------

@lru_cache(maxsize=1)
def get_deal_config():
    """Cached deal configuration"""
    global _deal_config_cache
    if _deal_config_cache is not None:
        return _deal_config_cache

    try:
        deal_config = fm.api('/deal_svc/config', None) or {}
        field_map = deal_config.get('field_map', {}) or {}
        
        # Extract and cache field mappings with defaults
        config = {
            # extract field mapping based on actual API keys
            'accountid_field': field_map.get('Account ID', 'Account ID'),
            'amount_field': field_map.get('amount', 'as_of_Amount_USD'),
            'close_date_field': field_map.get('close_date', 'as_of_CloseDate_adj'),
            'opportunity_id_field': field_map.get('Opportunity Number', 'opp_id'),
            'period_field': field_map.get('period', 'period')
        }
        
        _deal_config_cache = config
        logger.info(f"Deal config cached: {config}")
        return config
    except Exception as e:
        logger.warning(f"Could not fetch deal config: {e}")
        # Return defaults
        return {
            'accountid_field': 'AccountID',
            'amount_field': 'as_of_Amount_USD',
            'close_date_field': 'as_of_CloseDate_adj',
            'period_field': 'period',
            'opportunity_id_field': 'opp_id'
        }

# COMMAND ----------

# ============== TIMING DECORATOR ==============
def timing_decorator(func_name):
    """Decorator to measure function execution time"""

    def decorator(func):
        def wrapper(*args, **kwargs):
            start = time.time()
            result = func(*args, **kwargs)
            elapsed = time.time() - start
            logger.info(f"[TIMING] {func_name}: {elapsed:.2f}s")
            return result

        return wrapper

    return decorator


# COMMAND ----------

default_seniority_groups = {
    "bucket_order": ["Executive", "Mid Senior", "Manager", "Associate", "Executive Assistant"],
    "seniority_groups_relationship": {
        "Executive": ["Owner", "CEO", "CFO", "CRO", "COO", "President", "Propeirator", "founder",
                      "Chief Executive Officer", 'Executive', 'Executive Assistant']
    },
    "seniority_groups": {
        "Executive": ["Chief", "chairperson", "CISO", "President", "Founder", "chairman", "chairwoman",
                      "managing director", "general manager", "owner", "executive director", "executive vp",
                      "executive vice president", "executive dir", "head"],
        "Mid Senior": ["Vice President", "VP", "SVP", "Director", "AVP", "Principal", "controller", "Dir",
                       "assistant general manager"],
        "Manager": ["Manager", "Lead", "PM", "Project Management", "Project Manager", "product owner",
                    "business partner", "people partner", "training partner", "acquisition partner",
                    "recruitment partner", "talent partner", "Mgr", "deputy general manager"],
        "Associate": ["Associate", "Analyst", "Trainee"],
        "Executive Assistant": ["Executive Assistant"]
    }
}


# COMMAND ----------

# ============== HELPER FUNCTIONS ==============

def epoch_now_ms():
    """Get current epoch in milliseconds"""
    try:
        return rels.epoch().as_epoch()
    except Exception:
        return int(time.time() * 1000)


@lru_cache(maxsize=1)
def get_tenant_interaction_config():
    """Cached tenant interaction config"""
    if 'max_interactions' in _tenant_config_cache:
        return _tenant_config_cache['max_interactions']

    try:
        tdetails_cfg = rels.tenant('get_config', category='activity_filters', config_name='config') or {}
        interaction_config = tdetails_cfg.get('interactions', {})
        max_interactions = interaction_config.get('max_limit', 2500)
        _tenant_config_cache['max_interactions'] = max_interactions
        return max_interactions
    except Exception as e:
        logger.warning(f"Could not fetch tenant config: {e}")
        return 2500


@lru_cache(maxsize=1)
def get_exec_roles():
    """Cached executive roles"""
    global _exec_roles_cache
    if _exec_roles_cache is not None:
        return _exec_roles_cache

    try:
        tnt_contact_seniority_config = rels.tenant('get_config', category='contact', config_name='seniority') or {}
        tnt_contact_seniority_groups = tnt_contact_seniority_config.get('groups', {})

        if tnt_contact_seniority_groups:
            exec_roles = tnt_contact_seniority_groups.get('seniority_groups_relationship', {}).get('Executive', [])
            if exec_roles:
                _exec_roles_cache = exec_roles
                return exec_roles

        default_exec_roles = default_seniority_groups.get('seniority_groups_relationship', {}).get('Executive', [])
        _exec_roles_cache = default_exec_roles
        return default_exec_roles
    except Exception as e:
        logger.warning(f"Could not fetch exec roles: {e}")
        return default_seniority_groups.get('seniority_groups_relationship', {}).get('Executive', [])

@lru_cache(maxsize=1)
def get_next_best_contacts_roles():
    """Cached executive roles"""
    global _next_best_contact_roles_cache
    if _next_best_contact_roles_cache is not None:
        return _next_best_contact_roles_cache

    try:
        tnt_contact_seniority_config = rels.tenant('get_config', category='contact', config_name='seniority') or {}
        tnt_contact_seniority_groups = tnt_contact_seniority_config.get('groups', {})

        if tnt_contact_seniority_groups:
            exec_roles = tnt_contact_seniority_groups.get('seniority_groups_relationship', {}).get('Executive', [])
            mid_senior = tnt_contact_seniority_groups.get('seniority_groups_relationship', {}).get('Mid Senior', [])
            next_best_contact_roles = exec_roles + mid_senior
            if next_best_contact_roles:
                _next_best_contact_roles_cache = next_best_contact_roles
                return next_best_contact_roles

        default_exec_roles = default_seniority_groups.get('seniority_groups_relationship', {}).get('Executive', [])
        default_mid_senior = default_seniority_groups.get('seniority_groups_relationship', {}).get('Mid Senior', [])
        default_next_best_contact_roles = default_exec_roles + default_mid_senior
        _next_best_contact_roles_cache = default_next_best_contact_roles
        return default_next_best_contact_roles
    except Exception as e:
        logger.warning(f"Could not fetch exec roles: {e}")
        default_exec_roles = default_seniority_groups.get('seniority_groups_relationship', {}).get('Executive', [])
        default_mid_senior = default_seniority_groups.get('seniority_groups_relationship', {}).get('Mid Senior', [])
        default_next_best_contact_roles = default_exec_roles + default_mid_senior
        return default_next_best_contact_roles

def normalize_account_ids(account_ids_raw):
    """Flatten and deduplicate account IDs"""
    flat_account_ids = set()
    for acc in account_ids_raw:
        if isinstance(acc, list):
            flat_account_ids.update([str(a) for a in acc if a])
        elif acc:
            flat_account_ids.add(str(acc))
    return list(flat_account_ids)


def build_accountid_query(account_id):
    """Build query that handles both string and array accountid"""
    return {
        '$or': [
            {'accountid': account_id},
            {'accountid': [account_id]},
            {'accountid': {'$in': [account_id]}}
        ]
    }


@lru_cache(maxsize=1)
def get_close_periods(period):
    global _close_periods_cache
    if period in _close_periods_cache.keys():
        return _close_periods_cache[period]
    close_periods_response = fm.api('/deal_svc/fetch_close_periods?period=' + period, None)
    
    # Response format: [u'2026Q4', [u'2026Q4']]
    # We need the second element (the list)
    close_periods = []
    if close_periods_response and isinstance(close_periods_response, list):
        if len(close_periods_response) > 1 and isinstance(close_periods_response[1], list):
            close_periods = close_periods_response[1]
        else:
            # Fallback: if format is unexpected, try first element
            close_periods = close_periods_response if isinstance(close_periods_response[0], str) else []
    
    if not close_periods:
        logger.warning(f"No close periods found for period {period}, using period itself")
        close_periods = [period]  # Fallback to the period itself
    _close_periods_cache[period] = close_periods
    return close_periods


# COMMAND ----------

# ============== OPTIMIZED BATCH FETCHING ==============

@timing_decorator("batch_fetch_buyers")
def batch_fetch_buyers(account_ids):
    """Fetch buyers for multiple accounts in one query"""
    try:
        criteria = {
            '$or': [
                {'accountid': {'$in': account_ids}},
                {'accountid': {'$elemMatch': {'$in': account_ids}}}
            ]
        }

        buyers_by_account = defaultdict(dict)
        for buyer_rec in db['buyers'].find(criteria, {'_id': 0}):
            acc_id = buyer_rec.get('accountid')
            if isinstance(acc_id, list):
                for aid in acc_id:
                    if aid in account_ids:
                        buyers_by_account[aid][buyer_rec['email']] = {
                            'email': buyer_rec['email'],
                            'crm_id': buyer_rec.get('crm_id'),
                            'seniority': buyer_rec.get('seniority', ''),
                            'name': buyer_rec.get('name', '')
                        }
            elif acc_id in account_ids:
                buyers_by_account[acc_id][buyer_rec['email']] = {
                    'email': buyer_rec['email'],
                    'crm_id': buyer_rec.get('crm_id'),
                    'seniority': buyer_rec.get('seniority', ''),
                    'name': buyer_rec.get('name', '')
                }

        return buyers_by_account
    except Exception as e:
        logger.error(f"Error batch fetching buyers: {e}")
        return {}


@timing_decorator("batch_fetch_account_relationships")
def batch_fetch_account_relationships(account_ids_with_buyers):
    """
    Fetch relationships for accounts - RAW scores only, no epoch-specific extraction
    
    Args:
        account_ids_with_buyers: Dict of {account_id: {buyer_email: buyer_info, ...}, ...}
    
    Returns:
        Dict of {account_id: [relationships with RAW score dicts], ...}
    """
    try:
        all_buyer_emails = set()
        account_to_buyers = {}
        
        for account_id, buyers_map in account_ids_with_buyers.items():
            if not isinstance(buyers_map, dict):
                logger.error(f"[RELATIONSHIP DEBUG] buyers_map for {account_id} is not a dict: {type(buyers_map)}")
                continue
            buyer_emails = list(buyers_map.keys())
            all_buyer_emails.update(buyer_emails)
            account_to_buyers[account_id] = buyer_emails

        if not all_buyer_emails:
            logger.warning("[RELATIONSHIP DEBUG] No buyer emails found")
            return {}

        #logger.info(f"[RELATIONSHIP DEBUG] Searching relationships for {len(all_buyer_emails)} buyers")

        # Fetch relationships by buyer
        criteria = {'buyer': {'$in': list(all_buyer_emails)}}
        
        relationships_by_account = defaultdict(list)
        total_rels_found = 0
        
        for rel in db['relationships'].find(criteria, {'_id': 0}):
            total_rels_found += 1
            try:
                buyer_email = rel.get('buyer')
                
                # Store RAW relationship with full score dict
                # Score extraction will happen per-period in compute_metrics_for_period
                
                # Assign to accounts based on buyer
                for account_id, buyers in account_to_buyers.items():
                    if buyer_email in buyers:
                        relationships_by_account[account_id].append(rel)
            
            except Exception as e:
                logger.error(f"Error processing relationship for buyer {rel.get('buyer', 'unknown')}: {e}")
                continue

        #logger.info(f"[RELATIONSHIP DEBUG] Total relationships found in DB: {total_rels_found}")
        #for acc_id, rels in relationships_by_account.items():
            #logger.info(f"[RELATIONSHIP DEBUG] Account {acc_id}: {len(rels)} relationships")

        return dict(relationships_by_account)
    
    except Exception as e:
        logger.error(f"Error batch fetching relationships: {e}", exc_info=True)
        return {}


@timing_decorator("fetch_interactions")
def fetch_account_interactions_optimized(account_id, begin_ts, end_ts, max_interactions=2500):
    """Fetch interactions with proper accountid array handling"""
    try:
        interactions_criteria = {
            'external': True,
            'timestamp': {'$gte': begin_ts, '$lte': end_ts},
            **build_accountid_query(account_id)
        }

        interactions = list(
            db[INTERACTIONS_COLLECTION]
            .find(interactions_criteria, {'_id': 0})
            .sort('timestamp', -1)
            .limit(max_interactions)
        )

        return interactions
    except Exception as e:
        logger.error(f"Error fetching interactions for {account_id}: {e}")
        return []

@timing_decorator("batch_fetch_deal_metrics")
def batch_fetch_deal_metrics(account_ids, period, debug=False):
    """
    Fetch deal metrics using close_period logic matching reference code.
    Uses period string instead of timestamps.
    """
    try:
        # Get close periods for this period
        close_periods = get_close_periods(period)

        # Determine collection
        deal_app_config = fm.tenant('get_config', category='micro_app', config_name='deals')
        update_new_collection = False
        if isinstance(deal_app_config, dict):
            update_new_collection = deal_app_config.get('update_new_collection', False)
        
        deals_coll = 'deals_new' if update_new_collection else 'deals'
        
        # Use cached field config
        deal_config = get_deal_config()
        accountid_field = deal_config['accountid_field']
        amount_field = deal_config['amount_field']

        # Initialize metrics storage
        deal_metrics_by_account = defaultdict(lambda: {
            'open_opp_count': 0,
            'open_opp_amount': 0.0,
            'won_opp_count': 0,
            'won_opp_amount': 0.0,
            'lost_opp_count': 0,
            'lost_opp_amount': 0.0
        })

        if debug:
            logger.info(f"[DEAL DEBUG] Period: {period}")
            logger.info(f"[DEAL DEBUG] API Response: {close_periods_response}")
            logger.info(f"[DEAL DEBUG] Close Periods: {close_periods}")
            logger.info(f"[DEAL DEBUG] Using collection: {deals_coll}")

        # Criteria matching reference code
        criteria = {
            accountid_field: {'$in': account_ids},
            'period': period,
            'close_period': {'$in': close_periods},
            'is_deleted': False,
            'terminal_fate': {'$in': ['N/A', 'n/a', 'W', 'L', 'w', 'l']}
        }

        # Fetch deals
        deal_count = 0
        for deal in fm_db[deals_coll].find(criteria):
            deal_count += 1
            account_id = deal.get(accountid_field)
            if not account_id or account_id not in account_ids:
                continue

            fate = deal.get('terminal_fate', 'N/A')
            fate_upper = fate.upper() if fate else 'N/A'

            # Extract amount
            amount_value = deal.get(amount_field, 0)
            if isinstance(amount_value, dict):
                amount = 0.0
                for key, val in amount_value.items():
                    if key.endswith('#!'):
                        try:
                            amount = float(val or 0)
                            break
                        except (ValueError, TypeError):
                            amount = 0.0
                if amount == 0.0:
                    for val in amount_value.values():
                        try:
                            amount = float(val or 0)
                            if amount != 0.0:
                                break
                        except (ValueError, TypeError):
                            continue
            else:
                try:
                    amount = float(amount_value or 0)
                except (ValueError, TypeError):
                    amount = 0.0

            if debug:
                logger.info(f"[DEAL] Account: {account_id}, Fate: {fate_upper}, Amount: ${amount:,.2f}")

            # Categorize
            if fate_upper == 'N/A':
                deal_metrics_by_account[account_id]['open_opp_count'] += 1
                deal_metrics_by_account[account_id]['open_opp_amount'] += amount
            elif fate_upper == 'W':
                deal_metrics_by_account[account_id]['won_opp_count'] += 1
                deal_metrics_by_account[account_id]['won_opp_amount'] += amount
            elif fate_upper == 'L':
                deal_metrics_by_account[account_id]['lost_opp_count'] += 1
                deal_metrics_by_account[account_id]['lost_opp_amount'] += amount

        logger.info(f"Fetched {deal_count} deals for {len(deal_metrics_by_account)} accounts (period: {period}, collection: {deals_coll})")

        return dict(deal_metrics_by_account)

    except Exception as e:
        logger.error(f"Error batch fetching deal metrics for period {period}: {e}", exc_info=True)
        return {}
    

@timing_decorator("batch_fetch_activity_timeline")
def batch_fetch_activity_timeline_for_accounts(account_ids, begin_ts, end_ts, timeline_size=20):
    """
    Fetch unified activity timeline (emails + meetings in one list).
    Format matches interaction record structure + includes opportunities.
    """
    try:
        pipeline = [
            {
                '$match': {
                    '$or': [
                        {'accountid': {'$in': account_ids}},
                        {'accountid': {'$elemMatch': {'$in': account_ids}}}
                    ],
                    'timestamp': {'$gte': begin_ts, '$lte': end_ts},
                    'external': True,
                    'type': {'$in': ['email', 'calendar']}
                }
            },
            {
                '$sort': {'timestamp': -1}
            },
            {
                '$project': {
                    '_id': 0,
                    'accountid': 1,
                    'subject': 1,
                    'eid': 1,
                    'from': 1,
                    'to': 1,
                    'timestamp': 1,
                    'type': 1,
                    'ics_end': 1,
                    'buyers': 1,
                    'dynamic_fields': 1,
                    'direction': 1,
                    'ds_insights': 1,
                    'opps': 1  # Include opps field
                }
            }
        ]
        
        logger.info(f"[ACTIVITY TIMELINE] Fetching for {len(account_ids)} accounts")
        
        all_interactions = list(db[INTERACTIONS_COLLECTION].aggregate(pipeline, allowDiskUse=True))
        logger.info(f"[ACTIVITY TIMELINE] Found {len(all_interactions)} total interactions")
        
        # Collect all unique opp IDs from interactions
        all_opp_ids = set()
        for interaction in all_interactions:
            opps = interaction.get('opps', [])
            if isinstance(opps, list):
                all_opp_ids.update([opp for opp in opps if opp])
        
        # Batch fetch opportunity names
        opportunities_cache = {}
        if all_opp_ids:
            opportunities_cache = batch_fetch_opportunity_names(list(all_opp_ids))
            logger.info(f"[ACTIVITY TIMELINE] Fetched {len(opportunities_cache)} opportunity names")
        
        # Group by account
        timeline_by_account = defaultdict(list)
        
        for interaction in all_interactions:
            acc_id = interaction.get('accountid')
            
            # Handle array accountid
            target_accounts = []
            if isinstance(acc_id, list):
                target_accounts = [aid for aid in acc_id if aid in account_ids]
            elif acc_id in account_ids:
                target_accounts = [acc_id]
            
            # Add to all matching accounts
            for aid in target_accounts:
                if len(timeline_by_account[aid]) < timeline_size:
                    timeline_by_account[aid].append(interaction)
        
        # Batch fetch all needed individuals
        all_emails_needed = set()
        for interactions_list in timeline_by_account.values():
            for interaction in interactions_list:
                all_emails_needed.add(interaction.get('from', ''))
                all_emails_needed.update(interaction.get('to', []))
        
        all_emails_needed.discard('')
        individuals_cache = batch_fetch_individuals(list(all_emails_needed))
        exec_roles = get_exec_roles()
        
        # Process each account's timeline
        result = {}
        for account_id, interactions_list in timeline_by_account.items():
            processed_timeline, all_opportunities = process_unified_timeline(
                interactions_list, individuals_cache, exec_roles, opportunities_cache
            )
            
            result[account_id] = {
                'timeline': processed_timeline,
                'count': len(processed_timeline),
                'opportunities': all_opportunities  # List of all unique opportunities
            }
            
            logger.info(f"[ACTIVITY TIMELINE] Account {account_id}: {len(processed_timeline)} activities, {len(all_opportunities)} opportunities")
        
        return dict(result)
        
    except Exception as e:
        logger.error(f"Error batch fetching activity timeline: {e}", exc_info=True)
        return {}


def batch_fetch_opportunity_names(opp_ids):
    """
    Batch fetch opportunity names from opportunities collection.
    Returns dict: {opp_id: opp_name}
    """
    try:
        if not opp_ids:
            return {}
        
        # Query opportunities collection
        criteria = {'crm_id': {'$in': opp_ids}}
        projection = {'_id': 0, 'crm_id': 1, 'opportunity': 1}
        
        opportunities_map = {}
        for opp in db['opportunities'].find(criteria, projection):
            opp_id = opp.get('crm_id')
            opp_name = opp.get('opportunity', '')
            if opp_id:
                opportunities_map[opp_id] = opp_name
        
        logger.info(f"[OPP FETCH] Found {len(opportunities_map)} out of {len(opp_ids)} opportunities")
        
        return opportunities_map
    
    except Exception as e:
        logger.error(f"Error batch fetching opportunity names: {e}", exc_info=True)
        return {}


# COMMAND ----------

def process_unified_timeline(interactions, individuals_cache, exec_roles, opportunities_cache):
    """
    Process interactions into unified timeline format matching reference structure.
    Single list with both emails and meetings + opportunity tracking.
    Returns: (timeline_data, all_opportunities_list)
    """
    timeline_data = []
    all_opportunities_dict = {}  # {opp_id: opp_name}

    def get_individual(email, buyers_list=None):
        if not email:
            return {
                'email': '',
                'name': '',
                'is_executive': False,
                'is_champion': False,
                'is_economicbuyer': False
            }

        individual = individuals_cache.get(email, {
            'email': email,
            'name': '',
            'seniority': '',
            'is_champion': False,
            'is_economic_buyer': False
        })

        is_exec = False
        if buyers_list and email in buyers_list:
            seniority = individual.get('seniority', '')
            if seniority in exec_roles or 'executive' in seniority.lower():
                is_exec = True

        return {
            'email': individual.get('email', email),
            'name': individual.get('name', ''),
            'is_executive': is_exec,
            'is_champion': bool(individual.get('is_champion', False)),
            'is_economicbuyer': bool(individual.get('is_economic_buyer', False))
        }

    for interaction in interactions:
        buyers_in_interaction = interaction.get('buyers', [])
        interaction_type = interaction.get('type', 'email')
        
        # Extract common fields
        timestamp = interaction.get('timestamp', 0)
        topic = interaction.get('subject', '')
        thread_id = interaction.get('dynamic_fields', {}).get('threadId', '')
        unique_id = interaction.get('eid', '')
        
        # Extract opportunities from interaction
        opps_list = interaction.get('opps', [])
        if not isinstance(opps_list, list):
            opps_list = []
        
        # Build opportunities list for this interaction
        interaction_opportunities = []
        for opp_id in opps_list:
            if opp_id:
                opp_name = opportunities_cache.get(opp_id, '')
                interaction_opportunities.append({
                    'opp_id': opp_id,
                    'opp_name': opp_name
                })
                # Track all opportunities for account
                if opp_id not in all_opportunities_dict:
                    all_opportunities_dict[opp_id] = opp_name
        
        # Extract participants based on type
        if interaction_type == 'email':
            organizer_email = interaction.get('from', '')
            participant_emails = interaction.get('to', [])
            short_desc = interaction.get('ds_insights', {}).get('email_metrics', {}).get(
                'email_first_125_characters', ''
            )
        else:  # calendar/meeting
            # Parse organizer from dynamic_fields
            organizer_data = interaction.get('dynamic_fields', {}).get('organizer', '')
            if organizer_data:
                try:
                    import json
                    organizer_dict = json.loads(organizer_data) if isinstance(organizer_data, str) else organizer_data
                    organizer_email = organizer_dict.get('email', '') if isinstance(organizer_dict, dict) else ''
                except:
                    organizer_email = ''
            else:
                organizer_email = ''
            
            # Get attendees
            participant_emails = []
            to_list = interaction.get('to', [])
            if isinstance(to_list, list):
                participant_emails = [e for e in to_list if e and e != organizer_email]
            
            # Calculate duration
            start_ts = timestamp
            end_ts = interaction.get('ics_end', start_ts)
            duration_mins = int((end_ts - start_ts) / 60000) if end_ts > start_ts else 0
            short_desc = f"Meeting duration: {duration_mins} minutes" if duration_mins > 0 else ''

        # Build participants list
        participants = [
            get_individual(email, buyers_in_interaction)
            for email in participant_emails if email
        ]
        
        organizer = get_individual(organizer_email, buyers_in_interaction)
        
        # Determine flags
        all_people = [organizer_email] + participant_emails
        has_executive = any(
            get_individual(email, buyers_in_interaction)['is_executive']
            for email in all_people if email
        )
        has_champion = any(
            get_individual(email, buyers_in_interaction)['is_champion']
            for email in all_people if email
        )
        has_economicbuyer = any(
            get_individual(email, buyers_in_interaction)['is_economicbuyer']
            for email in all_people if email
        )

        # Build timeline entry with opportunities
        timeline_entry = {
            'timestamp': timestamp,
            'topic': topic,
            'thread_id': thread_id,
            'participants': participants,
            'short_description': short_desc,
            'organizer': organizer,
            'type': interaction_type,
            'unique_id': unique_id,
            'has_executive': has_executive,
            'has_champion': has_champion,
            'has_economicbuyer': has_economicbuyer,
            'opportunities': interaction_opportunities  # List of {opp_id, opp_name}
        }

        timeline_data.append(timeline_entry)

    # Sort by timestamp descending
    timeline_data.sort(key=lambda x: x['timestamp'], reverse=True)
    
    # Convert all_opportunities_dict to list format
    all_opportunities_list = [
        {'opp_id': opp_id, 'opp_name': opp_name}
        for opp_id, opp_name in all_opportunities_dict.items()
    ]
    
    return timeline_data, all_opportunities_list

# COMMAND ----------

def get_rolling_period_timestamps(period_type):
    """Calculate begin and end timestamps for rolling periods"""
    current_time = datetime.utcnow()
    end_ts = int(current_time.timestamp() * 1000)

    days_map = {
        'last_14_days': 14,
        'last_30_days': 30,
        'last_60_days': 60
    }

    days = days_map.get(period_type, 30)
    begin_time = current_time - timedelta(days=days)
    begin_ts = int(begin_time.timestamp() * 1000)

    return begin_ts, end_ts



# COMMAND ----------

def batch_fetch_individuals(emails):
    """Batch fetch all individuals at once - enhanced with seniority, champion, economic buyer."""
    if not emails:
        return {}

    # Normalize emails and also support original casing
    criteria = {'email': {'$in': [e.lower() for e in emails] + list(emails)}}

    individuals = {}

    # Fetch from buyers (has seniority + champion + economic buyer)
    for doc in db['buyers'].find(
            criteria,
            {
                '_id': 0,
                'email': 1,
                'name': 1,
                'seniority': 1,
                'is_champion': 1,
                'is_economic_buyer': 1
            }
        ):
        individuals[doc['email']] = {
            'email': doc['email'],
            'name': doc.get('name', ''),
            'seniority': doc.get('seniority', ''),
            'is_champion': doc.get('is_champion', False),
            'is_economic_buyer': doc.get('is_economic_buyer', False)
        }

    # Find missing emails not in buyers
    missing = set(emails) - set(individuals.keys())

    if missing:
        criteria_missing = {'email': {'$in': list(missing)}}

        for doc in db['sellers'].find(
                criteria_missing,
                {'_id': 0, 'email': 1, 'name': 1}
            ):
            individuals[doc['email']] = {
                'email': doc['email'],
                'name': doc.get('name', ''),
                'seniority': '',
                'is_champion': False,
                'is_economic_buyer': False
            }

    return individuals


def process_timeline_data_optimized(interactions, interaction_type, individuals_cache, exec_roles):
    """
    Optimized processing with pre-cached individuals.
    Includes executive, champion, and economic buyer detection.
    Matches the exact structure from ActivityTimeline API view.
    """
    timeline_data = []

    def get_individual(email, buyers_list=None):
        """Get individual from cache, matching reference code structure"""
        if not email:
            return {
                'email': '',
                'name': '',
                'is_executive': False,
                'is_champion': False,
                'is_economicbuyer': False
            }

        # Pull from cache or fallback defaults
        individual = individuals_cache.get(email, {
            'email': email,
            'name': '',
            'seniority': '',
            'is_champion': False,
            'is_economic_buyer': False
        })

        # Executive detection
        is_exec = False
        if buyers_list and email in buyers_list:
            seniority = individual.get('seniority', '')
            if seniority in exec_roles or 'executive' in seniority.lower():
                is_exec = True

        # Champion detection
        is_champion = bool(individual.get('is_champion', False))

        # Economic buyer detection
        is_economicbuyer = bool(individual.get('is_economic_buyer', False))

        return {
            'email': individual.get('email', email),
            'name': individual.get('name', ''),
            'is_executive': is_exec,
            'is_champion': is_champion,
            'is_economicbuyer': is_economicbuyer
        }

    # Process interactions
    for interaction in interactions:
        buyers_in_interaction = interaction.get('buyers', [])

        if interaction_type == 'email':
            organizer_email = interaction.get('from', '')
            participant_emails = interaction.get('to', [])
            topic = interaction.get('subject', '')
            short_desc = interaction.get('ds_insights', {}).get(
                'email_metrics', {}
            ).get('email_first_125_characters', '')

        else:  # meeting
            organizer_email = interaction.get('organizer', '')
            if isinstance(organizer_email, dict):
                organizer_email = organizer_email.get('email', '')

            attendees = interaction.get('attendees', [])
            participant_emails = []
            if isinstance(attendees, list):
                for att in attendees:
                    if isinstance(att, dict):
                        participant_emails.append(att.get('email', ''))
                    else:
                        participant_emails.append(att)

            topic = interaction.get('subject', '')

            # Duration calculation
            start_ts = interaction.get('timestamp', 0)
            end_ts = interaction.get('ics_end', start_ts)
            duration_mins = int((end_ts - start_ts) / 60000) if end_ts > start_ts else 0
            short_desc = (
                f"Meeting duration: {duration_mins} minutes"
                if duration_mins > 0
                else ''
            )

        # Determine flags at interaction level
        people = [organizer_email] + participant_emails

        has_executive = False
        has_champion = False
        has_economicbuyer = False

        for email in people:
            indiv = get_individual(email, buyers_in_interaction)
            if indiv['is_executive']:
                has_executive = True
            if indiv['is_champion']:
                has_champion = True
            if indiv['is_economicbuyer']:
                has_economicbuyer = True

        # Build timeline entry
        timeline_entry = {
            'timestamp': interaction.get('timestamp', 0),
            'organizer': get_individual(organizer_email, buyers_in_interaction),
            'participants': [
                get_individual(email, buyers_in_interaction)
                for email in participant_emails if email
            ],
            'type': interaction_type,
            'topic': topic,
            'short_description': short_desc,
            'unique_id': interaction.get('eid', ''),
            'thread_id': interaction.get('dynamic_fields', {}).get('threadId', ''),
            'has_executive': has_executive,
            'has_champion': has_champion,
            'has_economicbuyer': has_economicbuyer
        }

        timeline_data.append(timeline_entry)

    # Sort by timestamp descending
    timeline_data.sort(key=lambda x: x['timestamp'], reverse=True)
    return timeline_data


# COMMAND ----------

def calculate_activity_timeline_graph_data(account_id, begin_ts, end_ts):
    """
    Calculate weekly aggregated activity timeline for graph visualization.
    """
    try:
        ONE_WEEK_MS = 7 * 24 * 60 * 60 * 1000

        # Get all interactions for the period
        criteria = dict(
            build_accountid_query(account_id),
            timestamp={'$gte': begin_ts, '$lte': end_ts},
            external=True,
            type={'$in': ['email', 'calendar']}
        )

        projection = {
            '_id': 0,
            'timestamp': 1,
            'type': 1,
            'subject': 1,
            'from': 1,
            'to': 1,
            'buyers': 1
        }

        interactions = list(db[INTERACTIONS_COLLECTION].find(criteria, projection))

        if not interactions:
            return []

        # Executive roles + buyers cache (unchanged)
        exec_roles = get_exec_roles()
        buyer_emails = set()
        for interaction in interactions:
            buyer_emails.update(interaction.get('buyers', []))

        buyers_cache = {}
        if buyer_emails:
            buyer_criteria = {'email': {'$in': list(buyer_emails)}}
            for buyer in db['buyers'].find(buyer_criteria, {'_id': 0, 'email': 1, 'name': 1, 'seniority': 1}):
                buyers_cache[buyer['email']] = buyer

        # Group by week
        weekly_data = defaultdict(lambda: {'emails': [], 'meetings': [], 'has_executive': False})

        for interaction in interactions:
            ts = interaction.get('timestamp', 0)
            week_start = int(ts / ONE_WEEK_MS) * ONE_WEEK_MS

            interaction_type = interaction.get('type', 'email')

            # ✅ Unified field handling for both types
            from_email = interaction.get('from', '')
            to_list = interaction.get('to', [])
            if not isinstance(to_list, list):
                to_list = [to_list] if to_list else []

            buyers_in_interaction = interaction.get('buyers', [])
            has_exec = False
            for buyer_email in buyers_in_interaction:
                buyer_info = buyers_cache.get(buyer_email, {})
                seniority = buyer_info.get('seniority', '')
                if seniority in exec_roles or 'executive' in seniority.lower():
                    has_exec = True
                    break

            item = {
                'from': from_email,
                'participant_names': list(set([from_email] + to_list)),
                'subject': interaction.get('subject', '')
            }

            if interaction_type == 'email':
                weekly_data[week_start]['emails'].append(item)
            else:
                weekly_data[week_start]['meetings'].append(item)

            if has_exec:
                weekly_data[week_start]['has_executive'] = True

        # Calculate max counts for normalization
        max_count = 0
        for data in weekly_data.values():
            max_count = max(max_count, len(data['emails']), len(data['meetings']))

        # Format for UI
        activity_timeline = []
        for week_start in sorted(weekly_data.keys()):
            data = weekly_data[week_start]
            week_dt = datetime.utcfromtimestamp(week_start / 1000.0)
            date_str = week_dt.strftime('%Y-%m-%d')
            header_str = week_dt.strftime('%dth %B %Y')

            # Emails bubble
            if data['emails']:
                email_count = len(data['emails'])
                activity_timeline.append({
                    'type': 'Emails',
                    'activityValue': int((email_count / max_count) * 100) if max_count > 0 else 0,
                    'engaged': data['has_executive'],
                    'date': date_str,
                    'tooltip': {
                        'header': header_str,
                        'title': 'Emails',
                        'count': email_count,
                        'items': data['emails'][:5]
                    }
                })

            # Meetings bubble
            if data['meetings']:
                meeting_count = len(data['meetings'])
                activity_timeline.append({
                    'type': 'Meetings',
                    'activityValue': int((meeting_count / max_count) * 100) if max_count > 0 else 0,
                    'engaged': data['has_executive'],
                    'date': date_str,
                    'tooltip': {
                        'header': header_str,
                        'title': 'Meetings',
                        'count': meeting_count,
                        'items': data['meetings'][:5]
                    }
                })

        return activity_timeline

    except Exception as e:
        logger.error("Error calculating activity timeline graph: {}".format(e), exc_info=True)
        return []


# COMMAND ----------

    
def get_period_as_of(period):
    try:
        res = fm.api('/deal_svc/fetch_close_periods?period='+period+'&action=get_period_as_of',None) or None
        _period_as_of_cache = res['data']
        return _period_as_of_cache
    except Exception as e:
        logger.warning(f"Could not fetch period as of: {e}")
        return ""
    
def get_period_end_date(period):
    try:
        res = fm.api('/deal_svc/fetch_close_periods?period='+period+'&action=get_period_begin_end',None)
        _, period_end_date = res["data"]
        return period_end_date
    except Exception as e:
        logger.warning(f"Could not fetch period end date: {e}")
        return ""


def get_micro_app_hierarchy_config():
    try:
        micro_app_hierarchy_config = fm.tenant('get_config', category='micro_app', config_name='hierarchy') or {}
        _micro_app_hierarchy_cache = micro_app_hierarchy_config
        return micro_app_hierarchy_config
    except Exception as e:
        logger.warning(f"Could not fetch micro app hierarchy config: {e}")
        return {}

def versioned_func_switch(fn):
    @wraps(fn)
    def switched_fn(*args, **kwargs):
        hierarchy_config = get_micro_app_hierarchy_config()
        if hierarchy_config.get('versioned',False):
            return eval(fn.__name__ + '_versioned')(*args, **kwargs)
        return fn(*args, **kwargs)
    return switched_fn

@versioned_func_switch
def fetch_node_to_parent_mapping_and_labels(as_of,
                                            include_hidden=False,
                                            drilldown=True,
                                            period=None
                                            ):
    coll = HIER_COLL if not drilldown else DRILLDOWN_COLL
    hier_collection = fm_db[coll]

    as_of = 0

    criteria = {'$and': [
        {'$or': [{'from': None},
                 {'from': {'$lte': as_of}}]},
        {'$or': [{'to': None},
                 {'to': {'$gte': as_of}}]}
    ]}
    if not include_hidden:
        hide_criteria = {'$or': [
                {"$and": [
                    {"$or": [{'hidden_from': {"$exists": False}}, {'hidden_from': None}]},
                    {"$or": [{'hidden_to': {"$exists": False}}, {'hidden_to': None}]}
                ]},  # Checking for the node which is not marked as hidden earlier
                {"$and": [{'hidden_from': 0}, {"hidden_to": 0}]}, # Already Node has been unblocked from hidden state
                {'hidden_to': 0}]  # Already Node has been unblocked from hidden state
            }
        criteria = {'$and': [criteria, hide_criteria]}

    hier_records = hier_collection.find(criteria, {'node': 1, 'parent': 1, 'label': 1, '_id': 0, 'is_team':1})

    node_to_parent, labels = {}, {}
    if action:
        for hier_record in hier_records:
            node_to_parent[hier_record['node']] = {"parent": hier_record['parent'], "is_team": hier_record.get("is_team", False)}
            labels[hier_record['node']] = hier_record['label']
    else:
        for hier_record in hier_records:
            node_to_parent[hier_record['node']] = hier_record['parent']
            labels[hier_record['node']] = hier_record['label']

    return node_to_parent, labels

def fetch_boundry(as_of,
                  drilldown=False
                ):
    coll = DRILLDOWN_COLL if drilldown else HIER_COLL
    hier_collection = fm_db[coll]

    match_criteria_for_prev_from_fld = {'from': {'$lte': as_of}}
    sort_criteria_for_prev_from_fld = {'from': -1}

    limit = 1

    pipeline_for_prev_from_fld = [{'$match': match_criteria_for_prev_from_fld},
                                  {'$sort': sort_criteria_for_prev_from_fld},
                                  {'$limit': limit}]

    try:
        results_for_prev_from_fld = hier_collection.aggregate(pipeline_for_prev_from_fld,
                                                         allowDiskUse=True)

        closest_prev_from_timestamp = None
        closest_prev_to_timestamp = None

        prev_timestamp = None
        for prev_details in results_for_prev_from_fld:
            prev_timestamp = prev_details
            break

        if prev_timestamp:
            closest_prev_from_timestamp = prev_timestamp['from']
            closest_prev_to_timestamp = prev_timestamp['to']

        return closest_prev_from_timestamp, closest_prev_to_timestamp

    except Exception as e:
        logger.error("Failed to fetch the boundry for given as_of: %s" %(e))

    return as_of, None


def fetch_node_to_parent_mapping_and_labels_versioned(as_of,
                                                      include_hidden=False,
                                                      drilldown=True,
                                                      period=None
                                                      ):
    coll = HIER_COLL if not drilldown else DRILLDOWN_COLL
    hier_collection = fm_db[coll]
    if period:
        as_of = get_period_as_of(period)
        from_date, _ = fetch_boundry(as_of, drilldown=drilldown)
        to_date = get_period_end_date(period)
    else:
        from_date = to_date = as_of

    criteria = {'$and': [
                    {"$or": [
                        {"$and": [
                            {'from': {'$lte': from_date}},
                            {'$or': [
                                {'to': None},
                                {'to': {'$gte': to_date}}
                                ]
                            }]
                        },
                        {"$and": [
                            {'from': {'$gt': from_date}},
                            {'to': {'$lte': to_date}}
                            ]
                        }
                    ]}
                ]}
    if not include_hidden:
        hide_criteria = {'$nor':[{'how': {'$regex':'_hide'}},
                                {'how': {'$regex':'^hide','$options':'m'}}]}
        criteria = {'$and': [criteria, hide_criteria]}

    hier_records = hier_collection.find(criteria, {'node': 1, 'parent': 1, 'label': 1, '_id': 0, 'is_team':1})

    node_to_parent, labels = {}, {}
    for hier_record in hier_records:
        node_to_parent[hier_record['node']] = hier_record['parent']
        labels[hier_record['node']] = hier_record['label']
    return node_to_parent, labels

# COMMAND ----------

@timing_decorator("process_rolling_periods")
def process_rolling_periods_for_all_accounts(batch_size=100, max_workers=4):
    """OPTIMIZED: Only process accounts with interactions in last 60 days - FIXED TIMELINE WITH GRAPH DATA"""
    max_interactions = get_tenant_interaction_config()
    
    # **CALCULATE ALL TIMESTAMPS ONCE AT THE START**
    current_epoch = epoch_now_ms()
    
    period_timestamps = {
        'last_14_days': (current_epoch - (14 * ONE_DAY), current_epoch),
        'last_30_days': (current_epoch - (30 * ONE_DAY), current_epoch),
        'last_60_days': (current_epoch - (60 * ONE_DAY), current_epoch)
    }
    
    roll_begin_60, roll_end_60 = period_timestamps['last_60_days']
    roll_begin_30, roll_end_30 = period_timestamps['last_30_days']

    pipeline = [
        {
            '$match': {
                'external': True,
                'timestamp': {'$gte': roll_begin_60, '$lte': roll_end_60}
            }
        },
        {
            '$project': {'accountid': 1}
        },
        {
            '$unwind': {
                'path': '$accountid',
                'preserveNullAndEmptyArrays': False
            }
        },
        {
            '$group': {'_id': '$accountid'}
        }
    ]

    account_ids = [str(doc['_id']) for doc in db[INTERACTIONS_COLLECTION].aggregate(pipeline) if doc['_id']]
    logger.info(f"Rolling periods: Processing {len(account_ids)} accounts")
    logger.info(f"[TIMESTAMPS] Current: {current_epoch}, Last 30 days: {roll_begin_30} to {roll_end_30}")

    account_batches = [account_ids[i:i + batch_size] for i in range(0, len(account_ids), batch_size)]

    def process_batch(batch):
        all_bulk_ops = []
        buyers_by_account = batch_fetch_buyers(batch)

        # **FETCH UNIFIED TIMELINE ONCE FOR LAST_30_DAYS**
        timeline_by_account = batch_fetch_activity_timeline_for_accounts(
            batch, roll_begin_30, roll_end_30, timeline_size=20
        )
        
        logger.info(f"[TIMELINE BATCH] Fetched timeline for {len(timeline_by_account)} accounts")

        for account_id in batch:
            try:
                buyers_map = buyers_by_account.get(account_id, {})
                interactions_60 = fetch_account_interactions_optimized(
                    account_id, roll_begin_60, roll_end_60, max_interactions
                )

                if not interactions_60:
                    continue

                # Fetch relationships once
                buyer_emails = list(buyers_map.keys())
                relationships_list = []
                
                if buyer_emails:
                    score_epoch = get_score_date(current_epoch)
                    score_epochs = [score_epoch - i * ONE_WEEK for i in range(GRAPH_LENGTH)]
                    criteria = {'buyer': {'$in': buyer_emails}}
                    
                    for rel in db['relationships'].find(criteria, {'_id': 0}):
                        score_dict = rel.get('score', {})
                        if not isinstance(score_dict, dict):
                            score_dict = {}
                        
                        score_hist = []
                        for epoch_ts in score_epochs:
                            score_hist.append(score_dict.get(str(int(epoch_ts)), 0))
                        
                        rel['score_hist'] = score_hist
                        rel['current_score'] = score_dict.get(str(int(score_epoch)), 0)
                        relationships_list.append(rel)

                for period_name in ['last_14_days', 'last_30_days', 'last_60_days']:
                    roll_begin, roll_end = period_timestamps[period_name]

                    period_interactions = [
                        rec for rec in interactions_60
                        if roll_begin <= rec.get("timestamp", 0) <= roll_end
                    ]

                    rolling_metrics = compute_metrics_for_period(
                        account_id, period_interactions, buyers_map, roll_begin, roll_end, 
                        period_name, relationships_list, deal_metrics=None
                    )

                    rolling_doc = {
                        'AccountID': account_id,
                        'period': period_name,
                        'period_begin': roll_begin,
                        'period_end': roll_end,
                        'last_modified': current_epoch,
                        **rolling_metrics
                    }
                    
                    # **ADD UNIFIED TIMELINE FOR LAST_30_DAYS**
                    if period_name == 'last_30_days':
                        timeline_data = timeline_by_account.get(account_id, {
                            'timeline': [],
                            'count': 0
                        })
                        
                        # Calculate graph data
                        graph_data = calculate_activity_timeline_graph_data(
                            account_id, roll_begin, roll_end
                        )
                        
                        rolling_doc['activityTimeline'] = timeline_data.get('timeline', [])
                        rolling_doc['activityTimelineCount'] = timeline_data.get('count', 0)
                        rolling_doc['activityGraph'] = graph_data

                    all_bulk_ops.append(
                        UpdateOne(
                            {'AccountID': account_id, 'period': period_name},
                            {'$set': rolling_doc},
                            upsert=True
                        )
                    )
            except Exception as e:
                logger.error(f"Error processing account {account_id}: {e}", exc_info=True)

        if all_bulk_ops:
            db[OUTPUT_COLLECTION].bulk_write(all_bulk_ops, ordered=False)
        return len(all_bulk_ops)
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(process_batch, batch) for batch in account_batches]
        total_processed = 0

        for future in as_completed(futures):
            try:
                processed_count = future.result()
                total_processed += processed_count
            except Exception as e:
                logger.error(f"Batch error: {e}")

    logger.info(f"Rolling periods: Completed {total_processed} records")

# COMMAND ----------

def process_next_best_contacts(account_id, buyers_map, interactions_map, domains_map, buyers_maps_with_domain):
    next_best_roles = get_next_best_contacts_roles()
    next_best_emails = []
    buyers_in_interaction = set()
    interactions = interactions_map.get(account_id, [])
    for in_rec in interactions:
        buyers_in_interaction.update(in_rec.get('buyers', []))
    for buyer in buyers_map.values():
        if buyer.get('seniority', '') in next_best_roles:
            if buyer.get('email') not in buyers_in_interaction:
                next_best_emails.append({"email": buyer['email'], "name": buyer['name']})
    if not next_best_emails:
        # fallback logic
        domain = domains_map.get(account_id, "")
        if domain:
            fallback_buyers = buyers_maps_with_domain.get(domain, [])
            for buyer in fallback_buyers:
                if buyer.get('seniority', '') in next_best_roles:
                    if buyer.get('email') not in buyers_in_interaction:
                        next_best_emails.append({"email": buyer['email'], "name": buyer['name']})
    return UpdateOne(
                    {'AccountID': account_id},
                    {'$set': {"recommended_best_contacts": next_best_emails[:10]}},
                    upsert=True
                )

# COMMAND ----------

def get_grade_and_grade_hist(account_id, period_end, relationships_list, period_name):
    rel_score = 0.0
    grade_hist = [0.0] * GRAPH_LENGTH

    # Calculate score_epoch based on THIS PERIOD'S end time, not current time
    period_score_epoch = get_score_date(period_end)
    period_score_epochs = [
        period_score_epoch - i * ONE_WEEK for i in range(GRAPH_LENGTH)
    ]

    # logger.info(f"[GRADE DEBUG] Period {period_name}: period_end={period_end}, score_epoch={period_score_epoch}")

    if relationships_list and len(relationships_list) > 0:
        # logger.info(f"[GRADE DEBUG] Account {account_id} Period {period_name}: Processing {len(relationships_list)} relationships")

        for rel in relationships_list:
            # Extract score for THIS period's epoch
            score_dict = rel.get("score", {})
            if not isinstance(score_dict, dict):
                score_dict = {}

            # Get score keys
            score_keys = list(score_dict.keys()) if score_dict else []
            lookup_key = str(int(period_score_epoch))

            # Try exact match first
            current_score = float(score_dict.get(lookup_key, 0.0))

            # If not found, find CLOSEST key to period_score_epoch
            if current_score == 0.0 and score_keys:
                try:
                    target_epoch = int(lookup_key)
                    closest_key = min(
                        score_keys, key=lambda x: abs(int(x) - target_epoch)
                    )
                    current_score = float(score_dict.get(closest_key, 0.0))
                except:
                    pass

            if current_score is None:
                current_score = 0.0

            try:
                rel_score += float(current_score)
            except (ValueError, TypeError):
                pass

            # Extract historical scores for THIS period
            for i, epoch_ts in enumerate(period_score_epochs):
                try:
                    hist_lookup_key = str(int(epoch_ts))
                    hist_score = float(score_dict.get(hist_lookup_key, 0.0))

                    # If not found, find closest
                    if hist_score == 0.0 and score_keys:
                        try:
                            hist_target = int(hist_lookup_key)
                            hist_closest_key = min(
                                score_keys, key=lambda x: abs(int(x) - hist_target)
                            )
                            hist_score = float(
                                score_dict.get(hist_closest_key, 0.0)
                            )
                        except:
                            pass

                    if i < len(grade_hist):
                        grade_hist[i] += hist_score
                except (ValueError, TypeError):
                    pass

        # logger.info(f"[GRADE DEBUG] Account {account_id} Period {period_name}: Total rel_score = {rel_score}")
    else:
        logger.warning(
            f"[GRADE DEBUG] Account {account_id} Period {period_name}: No relationships found"
        )

    grade = grade_opp_score(rel_score)
    grade_hist = grade_hist
    return grade, grade_hist

# COMMAND ----------

@timing_decorator("compute_metrics")
def compute_metrics_for_period(
    account_id,
    interactions,
    buyers_map,
    period_begin,
    period_end,
    period_name,
    relationships_list=None,
    deal_metrics=None,
):
    """Compute metrics -grade calculations with deal metrics and activity metrics"""
    try:
        metrics = {
            "email_in_count": 0,
            "email_out_count": 0,
            "total_emails": 0,
            "email_in_percentage": 0,
            "email_out_percentage": 0,
            "scheduled_events": 0,
            "calendar_count": 0,
            "attachment_count": 0,
            "inbound_attachment_count": 0,
            "outbound_attachment_count": 0,
            "time_in_last_email_in": 0,
            "time_in_last_email_out": 0,
            "last_activity_recorded": 0,
            "inbound_time": 0,
            "outbound_time": 0,
            "meeting_time": 0,
            "total_meetings": 0,
            "next_meeting_time": 0,
            "last_meeting_time": 0,
            "fifteen_days_back_interactions": 0,
            "exec_touched": [],
            "exec_touched_count": 0,
            "in_crm_contacts": 0,
            "not_in_crm_contacts": 0,
            "total_contacts": 0,
            "in_crm_contacts_percentage": 0,
            "out_crm_contacts_percentage": 0,
            "inbound_time_percentage": 0,
            "outbound_time_percentage": 0,
            "meeting_time_percentage": 0,
            "inbound_attachment_percentage": 0,
            "outbound_attachment_percentage": 0,
            "single_threaded_interactions": 0,
            "grade": {"abs_score": 0.0, "hml": "L", "grade": "D-"},
            "grade_hist": [],
            "open_opp_count": 0,
            "open_opp_amount": 0.0,
            "won_opp_count": 0,
            "won_opp_amount": 0.0,
            "lost_opp_count": 0,
            "lost_opp_amount": 0.0,
        }

        if deal_metrics:
            metrics["open_opp_count"] = deal_metrics.get("open_opp_count", 0)
            metrics["open_opp_amount"] = deal_metrics.get("open_opp_amount", 0.0)
            metrics["won_opp_count"] = deal_metrics.get("won_opp_count", 0)
            metrics["won_opp_amount"] = deal_metrics.get("won_opp_amount", 0.0)
            metrics["lost_opp_count"] = deal_metrics.get("lost_opp_count", 0)
            metrics["lost_opp_amount"] = deal_metrics.get("lost_opp_amount", 0.0)

        if not interactions:
            return metrics

        exec_roles = get_exec_roles()
        fifteen_days_back_ts = int(
            (
                datetime.fromtimestamp(period_end / 1000.0) - timedelta(days=15)
            ).timestamp()
            * 1000
        )
        current_time = epoch_now_ms()

        unique_buyers = set()
        unique_buyers_crm = set()
        unique_buyers_no_crm = set()
        exec_buyers = set()

        for rec in interactions:
            ts = rec.get("timestamp", 0)

            if ts < period_begin or ts > period_end:
                continue

            buyers_in_interaction = rec.get("buyers", [])
            unique_buyers.update(buyers_in_interaction)

            for buyer in buyers_in_interaction:
                buyer_info = buyers_map.get(buyer, {})

                if buyer_info.get("crm_id"):
                    unique_buyers_crm.add(buyer)
                else:
                    unique_buyers_no_crm.add(buyer)

                seniority = buyer_info.get("seniority", "")
                if seniority in exec_roles or "executive" in seniority.lower():
                    exec_buyers.add(buyer)

            if ts >= fifteen_days_back_ts:
                metrics["fifteen_days_back_interactions"] += 1

            att_count = 0
            try:
                att_count = int(rec.get("dynamic_fields", {}).get("hasAttachments", 0))
            except:
                att_count = int(rec.get("num_attachments", 0) or 0)
            metrics["attachment_count"] += att_count

            if current_time > ts > metrics["last_activity_recorded"]:
                metrics["last_activity_recorded"] = ts

            if rec.get("type") == "email":
                if rec.get("direction") == "in":
                    val = (
                        rec.get("ds_insights", {})
                        .get("email_metrics", {})
                        .get("time_spent(minutes)", 0)
                        or 0
                    )
                    metrics["inbound_time"] += val
                    metrics["email_in_count"] += 1
                    metrics["inbound_attachment_count"] += att_count
                    if ts > metrics["time_in_last_email_in"]:
                        metrics["time_in_last_email_in"] = ts
                else:
                    val = (
                        rec.get("ds_insights", {})
                        .get("email_metrics", {})
                        .get("time_spent(minutes)", 0)
                        or 0
                    )
                    metrics["outbound_time"] += val
                    metrics["email_out_count"] += 1
                    metrics["outbound_attachment_count"] += att_count
                    if ts > metrics["time_in_last_email_out"]:
                        metrics["time_in_last_email_out"] = ts
            else:
                metrics["calendar_count"] += 1
                if current_time < ts:
                    metrics["scheduled_events"] += 1
                    if (
                        not metrics["next_meeting_time"]
                        or metrics["next_meeting_time"] > ts
                    ):
                        metrics["next_meeting_time"] = ts
                elif metrics["last_meeting_time"] < ts:
                    metrics["last_meeting_time"] = ts
                    ics_end = rec.get("ics_end", ts)
                    try:
                        val = int((ics_end - ts) / 60000)
                    except:
                        val = 0
                    metrics["meeting_time"] += val

        metrics["total_contacts"] = len(unique_buyers)
        metrics["in_crm_contacts"] = len(unique_buyers_crm)
        metrics["not_in_crm_contacts"] = len(unique_buyers_no_crm)
        metrics["exec_touched_count"] = len(exec_buyers)
        metrics["exec_touched"] = list(exec_buyers)

        if len(unique_buyers) <= 2:
            metrics["single_threaded_interactions"] = 1

        metrics["total_emails"] = metrics["email_in_count"] + metrics["email_out_count"]
        metrics["total_meetings"] = metrics["calendar_count"]

        if metrics["total_emails"] > 0:
            metrics["email_in_percentage"] = int(
                (metrics["email_in_count"] / metrics["total_emails"]) * 100
            )
            metrics["email_out_percentage"] = int(
                (metrics["email_out_count"] / metrics["total_emails"]) * 100
            )

        total_time = (
            metrics["inbound_time"] + metrics["outbound_time"] + metrics["meeting_time"]
        )
        if total_time > 0:
            metrics["inbound_time_percentage"] = int(
                (metrics["inbound_time"] / total_time) * 100
            )
            metrics["outbound_time_percentage"] = int(
                (metrics["outbound_time"] / total_time) * 100
            )
            metrics["meeting_time_percentage"] = int(
                (metrics["meeting_time"] / total_time) * 100
            )

        total_files = (
            metrics["outbound_attachment_count"] + metrics["inbound_attachment_count"]
        )
        if total_files > 0:
            metrics["outbound_attachment_percentage"] = int(
                (metrics["outbound_attachment_count"] / total_files) * 100
            )
            metrics["inbound_attachment_percentage"] = int(
                (metrics["inbound_attachment_count"] / total_files) * 100
            )

        total_contacts = metrics["in_crm_contacts"] + metrics["not_in_crm_contacts"]
        if total_contacts > 0:
            metrics["in_crm_contacts_percentage"] = int(
                (metrics["in_crm_contacts"] / total_contacts) * 100
            )
            metrics["out_crm_contacts_percentage"] = int(
                (metrics["not_in_crm_contacts"] / total_contacts) * 100
            )

        # **GRADE CALCULATION - PERIOD-SPECIFIC SCORES**
        grade, grade_hist = get_grade_and_grade_hist(account_id, period_end, relationships_list, period_name)
        metrics["grade"] = grade
        metrics["grade_hist"] = grade_hist

        return metrics

    except Exception as e:
        logger.error(
            f"Error in compute_metrics_for_period for account {account_id}: {e}",
            exc_info=True,
        )
        raise

# COMMAND ----------

def get_current_quarter(active_periods):
    """Determine current quarter based on current time"""
    current_time = epoch_now_ms()

    for year, yconf in active_periods.items():
        if not year.isdigit():
            continue
        if yconf['begin'] <= current_time <= yconf['end']:
            quarters = yconf.get('quarters', {})
            for q_name, q_conf in quarters.items():
                if q_conf['begin'] <= current_time <= q_conf['end']:
                    return year, q_name

    # Default to latest quarter
    current_year = str(datetime.now().year)
    return current_year, f"{current_year}Q4"


def check_period_calculated(account_id, period_name):
    """Check if metrics for a period are already calculated"""
    doc = db[OUTPUT_COLLECTION].find_one(
        {'AccountID': account_id, 'period': period_name},
        {'_id': 1}
    )
    return doc is not None


# COMMAND ----------

@timing_decorator("get_accounts_for_period")
def get_accounts_with_interactions_for_period(begin_ts, end_ts):
    """
    OPTIMIZED: Get only accounts that have interactions in the specific period.
    Properly handles accountid as array using aggregation.
    """
    pipeline = [
        {
            '$match': {
                'external': True,
                'timestamp': {'$gte': begin_ts, '$lte': end_ts}
            }
        },
        {
            '$project': {
                'accountid': 1
            }
        },
        {
            '$unwind': {
                'path': '$accountid',
                'preserveNullAndEmptyArrays': False
            }
        },
        {
            '$group': {
                '_id': '$accountid'
            }
        }
    ]

    account_ids = [str(doc['_id']) for doc in db[INTERACTIONS_COLLECTION].aggregate(pipeline) if doc['_id']]
    return account_ids

def get_account_ids_with_node_and_period(node, period):
    pipeline = [
        {
            '$match': {
                'drilldown_list.' + period: {'$in': [node]}
            }
        },
        {
            '$project': {
                'crm_id': 1
            }
        },
        {
            '$unwind': {
                'path': '$crm_id',
                'preserveNullAndEmptyArrays': False
            }
        },
        {
            '$group': {
                '_id': '$crm_id'
            }
        }
    ]

    account_ids = [str(doc['_id']) for doc in db[ACCOUNT_DETAILS_COLLECTION].aggregate(pipeline) if doc['_id']]
    return account_ids

# COMMAND ----------

@timing_decorator("fetch_all_accounts_interactions_with_only_buyers")
def fetch_all_accounts_interactions_with_only_buyers(account_ids):
    """Fetch all interactions for a list of accounts"""
    pipeline = [
        {
            '$match': {
                'accountid': {'$in': account_ids}
            }
        },
        {
            '$project': {
                '_id': 0,
                'accountid': 1,
                'buyers': 1
            }
        },
        {
            '$group': {
                '_id': '$accountid',
                'interactions': {'$push': {'buyers': '$buyers'}}
            }
        }
    ]

    cursor = db[INTERACTIONS_COLLECTION].aggregate(pipeline, allowDiskUse=True)
    return {str(doc['_id']): doc['interactions'] for doc in cursor}


def fetch_domains_for_accounts(account_ids):
    """Fetch domains for a list of accounts"""
    pipeline = [
        {
            '$match': {
                'crm_id': {'$in': account_ids}
            }
        },
        {'$project': {
                '_id': 0,
                'crm_id': 1,
                'Domain': 1
            }}
    ]

    cursor = db[ACCOUNT_DETAILS_COLLECTION].aggregate(pipeline)
    return {str(doc['crm_id']): doc.get('Domain') for doc in cursor if doc.get('Domain')}

def fetch_buyers_with_account_domains(account_domains):
    """Fetch all buyers with account domains"""
    pipeline = [
        {'$match': {
                'account': {'$in': list(account_domains)}
            }
        },
        {'$project': {
                '_id': 0,
                'account': 1,
                'name': 1,
                'email': 1,
                'seniority': 1
            }
        }]

    cursor = db["buyers"].aggregate(pipeline, allowDiskUse=True)
    buyers_map_with_domains = {}
    for buyer in cursor:
        if buyers_map_with_domains.get(buyer['account']):
            buyers_map_with_domains[buyer['account']].append(buyer)
        else:
            buyers_map_with_domains[buyer['account']] = [buyer]
    return buyers_map_with_domains


# COMMAND ----------

@timing_decorator("process_account_smart")
def process_account_smart_with_prefetched_deals(
    account_id,
    year_config,
    current_quarter,
    buyers_map,
    relationships_list,
    max_interactions=2500,
    deal_metrics_by_quarter=None,
    node=None,
):
    """Process account with pre-fetched deal metrics - NO redundant DB calls"""
    try:
        if not isinstance(relationships_list, list):
            relationships_list = []

        if deal_metrics_by_quarter is None:
            deal_metrics_by_quarter = {}

        year = year_config["year"]
        quarters = year_config["quarters"]

        q_name = current_quarter
        q_config = quarters[q_name]
        q_begin = q_config["begin"]
        q_end = q_config["end"]
        all_interactions = fetch_account_interactions_optimized(
            account_id, q_begin, q_end, max_interactions
        )

        # if not all_interactions:
        #     return []

        bulk_ops = []
        q_name = current_quarter

        quarter_deal_metrics = deal_metrics_by_quarter.get(q_name, {})

        metrics = compute_metrics_for_period(
            account_id,
            all_interactions,
            buyers_map,
            q_begin,
            q_end,
            q_name,
            relationships_list,
            quarter_deal_metrics,
        )

        doc = {
            "node": node,
            "AccountID": account_id,
            "crm_id": account_id,
            "period": q_name,
            "period_begin": q_begin,
            "period_end": q_end,
            "last_modified": epoch_now_ms(),
            **metrics,
        }

        bulk_ops.append(
            UpdateOne(
                {"AccountID": account_id, "period": q_name, "node": node},
                {"$set": doc},
                upsert=True,
            )
        )

        year_bulk_ops = []
        grade, grade_hist = get_grade_and_grade_hist(account_id, year_config['end'], relationships_list, year)
        year_metrics = {
            "grade": grade,
            "grade_hist": grade_hist
        }

        year_doc = {
            'AccountID': account_id,
            'period': year,
            'node': node,
            'crm_id': account_id,
            'period_begin': year_config['begin'],
            'period_end': year_config['end'],
            'last_modified': epoch_now_ms(),
            **year_metrics
        }

        year_bulk_ops.append(
            UpdateOne(
                {'AccountID': account_id, 'period': year, 'node': node},
                {'$set': year_doc},
                upsert=True
            )
        )

        return bulk_ops, year_bulk_ops

    except Exception as e:
        logger.error(f"Error processing account {account_id}: {e}", exc_info=True)
        return []

# COMMAND ----------

def get_account_docs(q_name):
    return db[f"{q_name}_{OUTPUT_COLLECTION}"].find({}, {"AccountID": 1, "crm_id": 1, "node": 1, "period": 1})

def compute_the_activity_matrix_for_yearly_view(year_conf, current_quarter):
    year = year_conf['year']
    quarters = list(year_conf['quarters'].keys())
    if current_quarter not in quarters:
        current_quarter = quarters[-1]
    matrix_pick_from_currect_quarter = ["time_in_last_email_in", "time_in_last_email_out", "last_meeting_time", "last_activity_recorded", "fifteen_days_back_interactions"]
    skip_matrix = ["_id", "node", "period_begin", "period_end", "period", "last_modified", "grade", "grade_hist", "AccountID"]
    docs = get_account_docs(year)
    bulk_ops = []
    for doc in docs:
        node = doc['node']
        account_id = doc['crm_id']
        aggregated_matrix = {}
        for q_name in quarters:
            activity_matrix = db[f"{q_name}_{OUTPUT_COLLECTION}"].find_one(
                {'AccountID': account_id, 'period': q_name, "node": node}
            )
            if not activity_matrix:
                continue
            for key, val in activity_matrix.items():
                if key in skip_matrix:
                    continue
                if key in matrix_pick_from_currect_quarter and q_name == current_quarter:
                    aggregated_matrix[key] = val
                else:
                    if isinstance(val, list):
                        if aggregated_matrix.get(key):
                            aggregated_matrix[key].extend(val)
                        else:
                            aggregated_matrix[key] = val
                    else:
                        if aggregated_matrix.get(key):
                            aggregated_matrix[key] += val
                        else:
                            aggregated_matrix[key] = val
        aggregated_matrix['exec_touched'] = list(set(aggregated_matrix['exec_touched']))
        aggregated_matrix['exec_touched_count'] = len(aggregated_matrix['exec_touched'])
        bulk_ops.append(
            UpdateOne(
                {'AccountID': account_id, 'period': year, 'node': node},
                {'$set': aggregated_matrix},
                upsert=True
            )
        )
    
    batches = [bulk_ops[i:i + 1000] for i in range(0, len(bulk_ops), 1000)]
    for batch in batches:
        if batch:
            db[f"{year}_{OUTPUT_COLLECTION}"].bulk_write(batch, ordered=False)
    logger.info(f"Update the yearly view for {len(bulk_ops)} matrixs")





# COMMAND ----------

def get_current_year_and_quarter():
    """Dynamically determine current year and quarter from ETL"""
    try:
        current_period = etl.current_period()
        period_mnemonic = current_period.get('mnemonic', '')
        
        # Extract year from mnemonic (e.g., "2026Q3" -> "2026")
        if 'Q' in period_mnemonic:
            year = period_mnemonic.split('Q')[0]
            quarter = period_mnemonic
        else:
            # Fallback
            year = str(datetime.now().year)
            quarter = f"{year}Q4"
        
        return year, quarter
    except Exception as e:
        logger.error(f"Error getting current period: {e}")
        # Fallback to current year
        year = str(datetime.now().year)
        return year, f"{year}Q4"



# COMMAND ----------


def process_year_bulk_optimized(year=None, quarters=None, batch_size=100, max_workers=4, node_batch_size=80):
    """OPTIMIZED: Process year/quarters with deal metrics for quarters only"""
    try:
        active_periods = fm.api('/prd_svc/active_periods', None)
        
        if year is None:
            year, current_quarter = get_current_year_and_quarter()
        else:
            _, current_quarter = get_current_year_and_quarter()
            if not current_quarter.startswith(year):
                current_quarter = list(active_periods.get(year, {}).get('quarters', {}).keys())[-1]

        if year not in active_periods:
            logger.warning(f"Year {year} not in active_periods")
            return
        create_indexes(year)
        yconf = active_periods[year]
        
        all_quarters = yconf.get('quarters', {})
        if quarters:
            filtered_quarters = {q: all_quarters[q] for q in quarters if q in all_quarters}
            if not filtered_quarters:
                logger.warning(f"None of the requested quarters {quarters} exist in year {year}")
                return
            yconf['quarters'] = filtered_quarters

        logger.info(f"Processing year {year}: {list(yconf['quarters'].keys())}")

        max_interactions = get_tenant_interaction_config()

        if quarters:
            quarter_configs = [all_quarters[q] for q in quarters if q in all_quarters]
            begin_ts = min(qc['begin'] for qc in quarter_configs)
            end_ts = max(qc['end'] for qc in quarter_configs)
        else:
            begin_ts = yconf['begin']
            end_ts = yconf['end']
        
        year_config = {
                    'year': year,
                    'begin': yconf['begin'],
                    'end': yconf['end'],
                    'quarters': yconf['quarters']
                }

        all_quarters_list = list(yconf['quarters'].keys())

        # NEW: NODE-BATCH-LEVEL THREADPOOL HERE
        def process_single_node(node_batch, q_name):
            total_processed_local = 0
            all_bulk_ops_for_node_batch = []
            yearly_bulk_ops_for_node_batch = []
            bulk_ops_for_account_details_for_node_batch = []
            for node in node_batch:
                account_ids = get_account_ids_with_node_and_period(node, q_name)                
                if not account_ids:
                    logger.warning(f"No accounts on node {node} for quarter {q_name}")
                    continue

                account_batches = [
                    account_ids[i:i + batch_size]
                    for i in range(0, len(account_ids), batch_size)
                ]

                interactions_map_with_only_buyers = fetch_all_accounts_interactions_with_only_buyers(account_ids)
                domains_map = fetch_domains_for_accounts(account_ids)
                buyers_maps_with_domain = fetch_buyers_with_account_domains(domains_map.values())

                def process_batch(batch, domains_map, buyers_maps_with_domain):
                    """OPTIMIZED: Fetch deal metrics ONCE per quarter for entire batch"""
                    all_bulk_ops = []
                    yearly_all_bulk_ops = []
                    bulk_ops_for_account_details = []

                    buyers_by_account = batch_fetch_buyers(batch)
                    relationships_by_account = batch_fetch_account_relationships(buyers_by_account)
                    deal_metrics_by_account_quarter = {}
                    quarter_deals = batch_fetch_deal_metrics(batch, q_name, debug=False)

                    for acc_id, metrics in quarter_deals.items():
                        if acc_id not in deal_metrics_by_account_quarter:
                            deal_metrics_by_account_quarter[acc_id] = {}
                        deal_metrics_by_account_quarter[acc_id][q_name] = metrics
                    
                    logger.info(
                        f"[DEAL BATCH] Fetched deals for {len(deal_metrics_by_account_quarter)} accounts across {len(all_quarters_list)} quarters"
                    )

                    for account_id in batch:
                        buyers_map = buyers_by_account.get(account_id, {})
                        relationships_list = relationships_by_account.get(account_id, [])

                        ops, year_ops = process_account_smart_with_prefetched_deals(
                            account_id, year_config, q_name, buyers_map, 
                            relationships_list, max_interactions, 
                            deal_metrics_by_account_quarter.get(account_id, {}),
                            node,
                        )
                        all_bulk_ops.extend(ops)
                        yearly_all_bulk_ops.extend(year_ops)
                        
                        bulk_ops_for_account_details.append(
                            process_next_best_contacts(
                                account_id, buyers_map, interactions_map_with_only_buyers, 
                                domains_map, buyers_maps_with_domain
                            )
                        )

                    # if all_bulk_ops:
                    #     db[OUTPUT_COLLECTION].bulk_write(all_bulk_ops, ordered=False)
                    # if bulk_ops_for_account_details:
                    #     db[ACCOUNT_DETAILS_COLLECTION].bulk_write(bulk_ops_for_account_details, ordered=False)
                    
                    return all_bulk_ops, bulk_ops_for_account_details, yearly_all_bulk_ops

                # INNER THREADPOOL
                with ThreadPoolExecutor(max_workers=max_workers) as executor:
                    futures = [executor.submit(process_batch, batch, domains_map, buyers_maps_with_domain) for batch in account_batches]
                    for future in as_completed(futures):
                        try:
                            all_bulk_ops, bulk_ops_for_account_details, yearly_all_bulk_ops = future.result()
                            yearly_bulk_ops_for_node_batch.extend(yearly_all_bulk_ops)
                            all_bulk_ops_for_node_batch.extend(all_bulk_ops)
                            bulk_ops_for_account_details_for_node_batch.extend(bulk_ops_for_account_details)
                        except Exception as e:
                            logger.error(f"Batch error: {e}")

            if all_bulk_ops_for_node_batch:
                db[f"{q_name}_{OUTPUT_COLLECTION}"].bulk_write(all_bulk_ops_for_node_batch, ordered=False)
            if yearly_bulk_ops_for_node_batch:
                db[f"{year}_{OUTPUT_COLLECTION}"].bulk_write(yearly_bulk_ops_for_node_batch, ordered=False)
            if bulk_ops_for_account_details_for_node_batch:
                db[ACCOUNT_DETAILS_COLLECTION].bulk_write(bulk_ops_for_account_details_for_node_batch, ordered=False)
            return len(all_bulk_ops_for_node_batch)

        # EXECUTE ALL NODES BATCHES IN PARALLEL
        total_processed = 0
        NODE_WORKERS = 4
        for q_name in all_quarters_list:
            curr_node_to_parent, curr_labels = fetch_node_to_parent_mapping_and_labels(rels.epoch().as_epoch(), period=q_name)
            nodes = list(curr_node_to_parent.keys())
            node_batches = [nodes[i:i + node_batch_size] for i in range(0, len(nodes), node_batch_size)]
            create_indexes(q_name)
            get_close_periods(q_name)
            with ThreadPoolExecutor(max_workers=NODE_WORKERS) as node_executor:
                node_futures = [node_executor.submit(process_single_node, node_batch, q_name) for node_batch in node_batches]

                for nf in as_completed(node_futures):
                    try:
                        total_processed += nf.result()
                    except Exception as e:
                        logger.error(f"Node error: {e}")

        compute_the_activity_matrix_for_yearly_view(year_config, current_quarter)
        logger.info(f"Year {year}: Completed {total_processed} records")
        
        set_grade_last_run_timestamp(epoch_now_ms())

    except Exception as e:
        logger.error(f"Error in process_year_bulk_optimized: {e}", exc_info=True)


# COMMAND ----------

def create_indexes(q_name):
    """Create necessary indexes"""
    try:
        # Main compound index
        logger.info("creating index on (AccountID, period)")
        db[f"{q_name}_{OUTPUT_COLLECTION}"].create_index(
            [("AccountID", 1), ("period", 1), ("node", 1)],
            unique=True,
            background=True
        )
        db[f"{q_name}_{OUTPUT_COLLECTION}"].create_index(
            [("crm_id", 1), ("period", 1), ("node", 1)],
            unique=True,
            background=True
        )
        logger.info("Index created on (AccountID, period)")

        # Index on interactions for faster queries
        db[INTERACTIONS_COLLECTION].create_index(
            [("accountid", 1), ("timestamp", -1)],
            background=True
        )
        logger.info("Index created on interactions (accountid, timestamp)")

        # Index on buyers
        db['buyers'].create_index(
            [("accountid", 1)],
            background=True
        )
        logger.info("Index created on buyers (accountid)")

    except Exception as e:
        logger.warning(f"Index creation issue: {e}")


# COMMAND ----------

def test_single_account_detailed(account_id, year=None, debug=False):
    """Test single account with detailed timing - FIXED for period-based deal metrics"""
    logger.info(f"\n{'=' * 60}")
    logger.info(f"TESTING ACCOUNT: {account_id}")
    logger.info(f"{'=' * 60}\n")

    active_periods = fm.api('/prd_svc/active_periods', None)
    
    if year is None:
        year, current_quarter = get_current_year_and_quarter()
    else:
        _, current_quarter = get_current_year_and_quarter()
        if not current_quarter.startswith(year):
            if year in active_periods and 'quarters' in active_periods[year]:
                current_quarter = list(active_periods[year]['quarters'].keys())[-1]
            else:
                current_quarter = f"{year}Q4"
    
    yconf = active_periods.get(year, {})
    if not yconf or 'quarters' not in yconf:
        raise ValueError(f"Missing configuration for year {year}")

    year_config = {
        'year': year,
        'begin': yconf['begin'],
        'end': yconf['end'],
        'quarters': yconf['quarters']
    }

    max_interactions = get_tenant_interaction_config()

    buyers_by_account = batch_fetch_buyers([account_id])
    buyers_map = buyers_by_account.get(account_id, {})
    
    account_buyers_structure = {account_id: buyers_map}
    relationships_by_account = batch_fetch_account_relationships(account_buyers_structure)
    account_relationships = relationships_by_account.get(account_id, [])
    
    # **CORRECTED: Test deal metrics for each quarter separately**
    if debug:
        logger.info("\n[DEBUG] Testing deal metrics for all quarters...")
        all_quarters = list(year_config['quarters'].keys())
        for q_name in all_quarters:
            logger.info(f"\n[DEBUG] Fetching deals for quarter: {q_name}")
            quarter_deals = batch_fetch_deal_metrics(
                [account_id], q_name, debug=True  # Pass period string, not timestamps
            )
            logger.info(f"[DEBUG] Quarter {q_name} deals: {quarter_deals.get(account_id, {})}")

    start = time.time()
    ops = process_account_smart_with_prefetched_deals(
        account_id, year_config, current_quarter, buyers_map, 
        account_relationships, max_interactions, deal_metrics_by_quarter={}, 
        force_recalc_all=True
    )
    total_time = time.time() - start

    logger.info(f"\n{'=' * 60}")
    logger.info(f"TEST COMPLETE (Year Processing): {total_time:.2f}s")
    logger.info(f"Generated {len(ops)} operations")
    logger.info(f"{'=' * 60}\n")

    if ops:
        db[OUTPUT_COLLECTION].bulk_write(ops, ordered=False)
        periods_saved = [
            d['period'] for d in db[OUTPUT_COLLECTION]
            .find({'AccountID': account_id}, {'period': 1})
            .sort('last_modified', -1)
        ]
        logger.info(f"Saved metrics for periods: {periods_saved}")
        
        sample_doc = db[OUTPUT_COLLECTION].find_one({'AccountID': account_id, 'period': current_quarter})
        if sample_doc:
            logger.info(f"[GRADE RESULT] Period {current_quarter}: {sample_doc.get('grade', {})}")

    # **ROLLING PERIODS - CALCULATE ALL TIMESTAMPS ONCE AT THE START**
    logger.info(f"\n{'=' * 60}")
    logger.info(f"TESTING ROLLING PERIODS + ACTIVITY TIMELINE")
    logger.info(f"{'=' * 60}\n")
    
    current_epoch = epoch_now_ms()
    
    period_timestamps = {
        'last_14_days': (current_epoch - (14 * ONE_DAY), current_epoch),
        'last_30_days': (current_epoch - (30 * ONE_DAY), current_epoch),
        'last_60_days': (current_epoch - (60 * ONE_DAY), current_epoch)
    }
    
    roll_begin_60, roll_end_60 = period_timestamps['last_60_days']
    roll_begin_30, roll_end_30 = period_timestamps['last_30_days']
    
    logger.info(f"[TIMESTAMPS] Current epoch: {current_epoch}")
    logger.info(f"[TIMESTAMPS] Last 30 days: {roll_begin_30} to {roll_end_30}")
    logger.info(f"[TIMESTAMPS] Last 60 days: {roll_begin_60} to {roll_end_60}")
    
    # **FETCH TIMELINE FOR LAST_30_DAYS**
    logger.info(f"\n[ACTIVITY TIMELINE] Fetching timeline for last_30_days...")
    timeline_by_account = batch_fetch_activity_timeline_for_accounts(
        [account_id], roll_begin_30, roll_end_30, timeline_size=20
    )
    timeline_data_30 = timeline_by_account.get(account_id, {
        'timeline': [],
        'count': 0,
        'opportunities': []
    })
    
    logger.info(f"[ACTIVITY TIMELINE] Found {timeline_data_30.get('count', 0)} timeline activities")
    logger.info(f"[ACTIVITY TIMELINE] Found {len(timeline_data_30.get('opportunities', []))} unique opportunities")
    
    # **CALCULATE GRAPH DATA**
    graph_data = calculate_activity_timeline_graph_data(account_id, roll_begin_30, roll_end_30)
    logger.info(f"[ACTIVITY GRAPH] Generated {len(graph_data)} bubbles for visualization")
    
    # Fetch interactions for 60 days
    interactions_60 = fetch_account_interactions_optimized(
        account_id, roll_begin_60, roll_end_60, max_interactions
    )
    
    logger.info(f"[ROLLING] Found {len(interactions_60)} interactions in last 60 days")
    
    if interactions_60:
        buyer_emails = list(buyers_map.keys())
        relationships_list = []
        
        if buyer_emails:
            score_epoch = get_score_date(current_epoch)
            score_epochs = [score_epoch - i * ONE_WEEK for i in range(GRAPH_LENGTH)]
            criteria = {'buyer': {'$in': buyer_emails}}
            
            for rel in db['relationships'].find(criteria, {'_id': 0}):
                score_dict = rel.get('score', {})
                if not isinstance(score_dict, dict):
                    score_dict = {}
                
                score_hist = []
                for epoch_ts in score_epochs:
                    score_hist.append(score_dict.get(str(int(epoch_ts)), 0))
                
                rel['score_hist'] = score_hist
                rel['current_score'] = score_dict.get(str(int(score_epoch)), 0)
                relationships_list.append(rel)
        
        rolling_ops = []
        
        for period_name in ['last_14_days', 'last_30_days', 'last_60_days']:
            roll_begin, roll_end = period_timestamps[period_name]
            
            period_interactions = [
                rec for rec in interactions_60
                if roll_begin <= rec.get("timestamp", 0) <= roll_end
            ]
            
            logger.info(f"[ROLLING] {period_name}: Found {len(period_interactions)} interactions")
            
            rolling_metrics = compute_metrics_for_period(
                account_id, period_interactions, buyers_map, roll_begin, roll_end, 
                period_name, relationships_list, deal_metrics=None
            )
            
            rolling_doc = {
                'AccountID': account_id,
                'period': period_name,
                'period_begin': roll_begin,
                'period_end': roll_end,
                'last_modified': current_epoch,
                **rolling_metrics
            }
            
            if period_name == 'last_30_days':
                rolling_doc['activityTimeline'] = timeline_data_30.get('timeline', [])
                rolling_doc['activityTimelineCount'] = timeline_data_30.get('count', 0)
                rolling_doc['opportunities'] = timeline_data_30.get('opportunities', [])
                rolling_doc['activityGraph'] = graph_data
                
                logger.info(f"[ROLLING] {period_name}: Timeline has {timeline_data_30.get('count', 0)} activities")
                logger.info(f"[ROLLING] {period_name}: {len(timeline_data_30.get('opportunities', []))} opportunities")
                
                if debug and timeline_data_30.get('timeline'):
                    logger.info("\n[DEBUG] Sample timeline entries:")
                    for i, entry in enumerate(timeline_data_30['timeline'][:3]):
                        logger.info(f"  {i+1}. {entry.get('type')} - {entry.get('topic')}")
                        logger.info(f"      Timestamp: {entry.get('timestamp')}")
                        logger.info(f"      Opportunities: {entry.get('opportunities', [])}")
            
            rolling_ops.append(
                UpdateOne(
                    {'AccountID': account_id, 'period': period_name},
                    {'$set': rolling_doc},
                    upsert=True
                )
            )
        
        if rolling_ops:
            db[OUTPUT_COLLECTION].bulk_write(rolling_ops, ordered=False)
            logger.info(f"\n[ROLLING] Saved {len(rolling_ops)} rolling period records")
    else:
        logger.warning(f"[ROLLING] No interactions found in last 60 days for account {account_id}")
    
    logger.info(f"\n{'=' * 60}")
    logger.info(f"TEST COMPLETE FOR ACCOUNT: {account_id}")
    logger.info(f"{'=' * 60}\n")
    
    return ops

# COMMAND ----------

@lru_cache(maxsize=1)
def get_grade_last_run_timestamp():
    """Get last successful grade calculation timestamp using relationship service flags"""
    try:
        # Using relationship service flags (same as reference code)
        last_run_ts = rels.tenant('get_flag', category='data_update_times', config_name='grade_account_metrics_last_run', default=0)
        return last_run_ts if last_run_ts else 0
    except Exception as e:
        logger.warning(f"Could not fetch last run timestamp: {e}")
        return 0


def set_grade_last_run_timestamp(timestamp):
    """Store last successful grade calculation timestamp using relationship service flags"""
    try:
        rels.tenant('get_flag', category='data_update_times', config_name='grade_account_metrics_last_run', value=timestamp)
        logger.info(f"Updated grade calculation last run timestamp: {timestamp}")
    except Exception as e:
        logger.error(f"Could not set last run timestamp: {e}")

# COMMAND ----------

# ============== MAIN EXECUTION ==============

if __name__ == "__main__":
    try:
        overall_start = time.time()

        logger.info("=" * 60)
        logger.info("STARTING OPTIMIZED ACCOUNT METRICS PROCESSING")
        logger.info("=" * 60)

        # Create indexes first
        # create_indexes()

        # Cache configs
        logger.info("Caching configurations...")
        get_tenant_interaction_config()
        get_exec_roles()
        get_tenant_grade_config()
        get_deal_config()
        get_next_best_contacts_roles()

        # For testing single account:
        #test_single_account_detailed("0013z00002V1naM", "2026", debug=True)

        # For bulk processing - automatically uses current year and quarter
        logger.info("\nProcessing yearly metrics (current year)...")
        process_year_bulk_optimized(batch_size=100, max_workers=4)
        
        # Or process specific year/quarters:
        # process_year_bulk_optimized(year='2025', batch_size=100, max_workers=4)
        # process_year_bulk_optimized(year='2026', quarters=['2026Q1', '2026Q2'], batch_size=100, max_workers=4)

        # logger.info("\nProcessing rolling periods...")
        # process_rolling_periods_for_all_accounts(batch_size=100, max_workers=4)

        overall_time = time.time() - overall_start
        logger.info(f"\n{'=' * 60}")
        logger.info(f"OVERALL COMPLETION TIME: {overall_time:.2f}s ({overall_time / 60:.2f} minutes)")
        logger.info(f"{'=' * 60}\n")

    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
    finally:
        mongo_client.close()
        fm_mongo_client.close()
        logger.info("MongoDB connection closed.")

# COMMAND ----------

