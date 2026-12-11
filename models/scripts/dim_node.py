#!/usr/bin/env python3
"""
Node Data Collection for Validators
Collects validator node data from ethpandaops cartographoor, dora and ethseer

This script:
1. Downloads validator ranges data from cartographoor for the network
2. Downloads validator names from the dora repository for the network
3. Queries ethseer_validator_entity table for additional validator mappings
4. Expands validator ranges into individual validator rows
5. Merges data from all sources (cartographoor > dora > ethseer)
6. Inserts combined data into dim_node table
"""

import os
import sys
import urllib.request
import urllib.error
import urllib.parse
import json
import base64
import re
from datetime import datetime

def execute_clickhouse_query(url, query):
    """Execute a query via ClickHouse HTTP interface with proper auth handling"""
    try:
        # Parse URL to extract auth and build clean URL
        parsed = urllib.parse.urlparse(url)

        # Build URL without auth credentials
        if parsed.port:
            clean_url = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}{parsed.path}"
        else:
            clean_url = f"{parsed.scheme}://{parsed.hostname}{parsed.path}"

        if parsed.query:
            clean_url += f"?{parsed.query}"

        req = urllib.request.Request(clean_url,
                                    data=query.encode('utf-8'),
                                    method='POST')

        # Add Basic Auth header if credentials exist
        if parsed.username:
            password = parsed.password or ''
            auth_str = f"{parsed.username}:{password}"
            b64_auth = base64.b64encode(auth_str.encode()).decode()
            req.add_header("Authorization", f"Basic {b64_auth}")

        response = urllib.request.urlopen(req)
        result = response.read().decode('utf-8')

        if result.strip():
            if 'SELECT' in query.upper():
                try:
                    return json.loads(result)
                except json.JSONDecodeError:
                    return {'data': []}
        return {'data': []}
    except Exception as e:
        print(f"Query failed: {e}", file=sys.stderr)
        print(f"URL: {url}", file=sys.stderr)
        print(f"Query: {query[:200]}...", file=sys.stderr)
        raise

def fetch_url(url):
    """Fetch content from a URL with proper error handling"""
    try:
        req = urllib.request.Request(url)
        response = urllib.request.urlopen(req)
        return response.read().decode('utf-8')
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print(f"URL not found (404): {url}", file=sys.stderr)
            raise
        else:
            print(f"HTTP error {e.code} fetching {url}: {e}", file=sys.stderr)
            raise
    except Exception as e:
        print(f"Failed to fetch {url}: {e}", file=sys.stderr)
        raise

def parse_validator_ranges_data(json_data, database_name):
    """Parse validator ranges JSON and expand into individual validator rows"""
    validators = {}

    data = json.loads(json_data)
    nodes = data.get('nodes', {})

    for node_name, node_info in nodes.items():
        groups = node_info.get('groups', [])
        tags = node_info.get('tags', [])
        attributes = node_info.get('attributes', {})
        source = node_info.get('source', 'unknown')
        validator_ranges = node_info.get('validatorRanges', [])

        # Expand validator ranges into individual rows
        for vrange in validator_ranges:
            start = vrange.get('start', 0)
            end = vrange.get('end', 0)

            # Create a row for each validator index in the range (end is exclusive)
            for validator_index in range(start, end):
                validators[validator_index] = {
                    'name': node_name,
                    'groups': groups,
                    'tags': tags + ['source:cartographoor'],
                    'attributes': attributes,
                    'validator_index': validator_index,
                    'source': source
                }

    return validators

DORA_NAMES_URL = "https://raw.githubusercontent.com/ethpandaops/dora/master/config/{network}.names.yml"
DORA_NAME_LINE = re.compile(r'^"?(\d+)(?:-(\d+))?"?\s*:\s*"([^"]*)"')

def parse_dora_names(content):
    """Parse dora validator names yaml (index and range entries) into individual validator rows"""
    validators = {}

    for line in content.splitlines():
        match = DORA_NAME_LINE.match(line.strip())
        if not match:
            continue

        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) else start
        source = match.group(3)

        for validator_index in range(start, end + 1):
            validators[validator_index] = {
                'name': None,
                'groups': [],
                'tags': ['source:dora'],
                'attributes': {},
                'validator_index': validator_index,
                'source': source
            }

    return validators

def fetch_ethseer_validators(ch_url, database_name, external_database, external_cluster):
    """Fetch validator data from ethseer_validator_entity table"""
    db = external_database if external_database else 'default'
    query = f"""
    SELECT
        `index` AS validator_index,
        entity AS source
    FROM cluster('{external_cluster}', {db}.ethseer_validator_entity_local)
    FINAL
    WHERE meta_network_name = '{database_name}'
    FORMAT JSONCompact
    """

    try:
        result = execute_clickhouse_query(ch_url, query)
        validators = {}

        if result and 'data' in result:
            for row in result['data']:
                validator_index = int(row[0])
                source = row[1]

                validators[validator_index] = {
                    'name': None,  # No name from ethseer
                    'groups': [],
                    'tags': ['source:ethseer'],
                    'attributes': {},
                    'validator_index': validator_index,
                    'source': source
                }

        return validators
    except Exception as e:
        print(f"Warning: Failed to fetch ethseer validators: {e}", file=sys.stderr)
        return {}

def merge_validator_data(cartographoor_validators, dora_validators, ethseer_validators):
    """Merge validator data from all sources, with cartographoor > dora > ethseer precedence"""
    # Start with all cartographoor validators (they have richer metadata)
    merged = dict(cartographoor_validators)

    dora_only_count = 0
    for validator_index, dora_data in dora_validators.items():
        if validator_index not in merged:
            merged[validator_index] = dora_data
            dora_only_count += 1

    # Add ethseer validators that are not in cartographoor or dora
    ethseer_only_count = 0
    for validator_index, ethseer_data in ethseer_validators.items():
        if validator_index not in merged:
            merged[validator_index] = ethseer_data
            ethseer_only_count += 1

    print(f"  Validators from cartographoor: {len(cartographoor_validators)}")
    print(f"  Validators from dora (gap-filled): {dora_only_count}")
    print(f"  Validators from ethseer only (gap-filled): {ethseer_only_count}")
    print(f"  Total unique validators: {len(merged)}")

    return merged

def main():
    # Get environment variables
    ch_url = os.environ['CLICKHOUSE_URL']

    # External database for per-test isolation (empty in production, uses 'default')
    external_database = os.environ.get('EXTERNAL_DATABASE', '')

    # Model info
    target_db = os.environ['SELF_DATABASE']
    target_table = os.environ['SELF_TABLE']

    # Task execution timestamp (Unix timestamp)
    task_start = os.environ.get('TASK_START', str(int(datetime.now().timestamp())))

    # Cluster configuration (optional)
    cluster = os.environ.get('CLICKHOUSE_CLUSTER', '')
    local_suffix = os.environ.get('CLICKHOUSE_LOCAL_SUFFIX', '')

    external_cluster = os.environ.get('EXTERNAL_CLUSTER', '{raw}')

    # Get network name from NETWORK env var (passed by CBT).
    # Or if not set, use the database name.
    network_name = os.environ.get('NETWORK', target_db)

    print(f"=== Node Data Collection ===")
    print(f"Target: {target_db}.{target_table}")
    print(f"Database: {target_db}")
    print(f"Network: {network_name}")
    print(f"ClickHouse URL: {ch_url}")

    try:
        # Test ClickHouse connection first
        print("Testing ClickHouse connection...")
        test_query = "SELECT 1 FORMAT JSONCompact"
        try:
            execute_clickhouse_query(ch_url, test_query)
            print("✓ ClickHouse connection successful")
        except Exception as e:
            print(f"ERROR: Cannot connect to ClickHouse at {ch_url}", file=sys.stderr)
            print(f"Connection error: {e}", file=sys.stderr)
            print("Please check the CLICKHOUSE_URL environment variable", file=sys.stderr)
            return 1
        # Step 1: Construct URL for validator ranges data
        # Use the network name for the JSON file
        validator_ranges_url = f"https://ethpandaops-platform-production-cartographoor.ams3.cdn.digitaloceanspaces.com/validator-ranges/{network_name}.json"
        print(f"Fetching validator ranges data from {validator_ranges_url}")

        # Step 2: Fetch the data
        cartographoor_validators = {}
        try:
            json_content = fetch_url(validator_ranges_url)
            # Step 3: Parse the cartographoor data
            cartographoor_validators = parse_validator_ranges_data(json_content, network_name)
            print(f"Found {len(cartographoor_validators)} validator entries from cartographoor")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                print(f"WARNING: Validator ranges data not found for network '{network_name}'", file=sys.stderr)
                print(f"The URL {validator_ranges_url} returned 404", file=sys.stderr)
                print("Continuing with ethseer data only...", file=sys.stderr)
            else:
                print(f"WARNING: Failed to fetch cartographoor data: {e}", file=sys.stderr)
                print("Continuing with ethseer data only...", file=sys.stderr)
        except Exception as e:
            print(f"WARNING: Failed to fetch/parse cartographoor data: {e}", file=sys.stderr)
            print("Continuing with ethseer data only...", file=sys.stderr)

        dora_names_url = DORA_NAMES_URL.format(network=network_name)
        print(f"\nFetching dora validator names from {dora_names_url}")
        dora_validators = {}
        try:
            dora_validators = parse_dora_names(fetch_url(dora_names_url))
            print(f"Found {len(dora_validators)} validator entries from dora")
        except Exception as e:
            print(f"WARNING: Failed to fetch dora validator names: {e}", file=sys.stderr)
            print("Continuing without dora data...", file=sys.stderr)

        # Step 4: Fetch ethseer validators
        print(f"\nFetching validators from ethseer_validator_entity table...")
        ethseer_validators = fetch_ethseer_validators(ch_url, network_name, external_database, external_cluster)
        print(f"Found {len(ethseer_validators)} validator entries from ethseer")

        # Step 5: Merge data from all sources
        print(f"\nMerging validator data from all sources...")
        merged_validators = merge_validator_data(cartographoor_validators, dora_validators, ethseer_validators)
        validators_to_insert = list(merged_validators.values())

        if not validators_to_insert:
            print("No validator data found from either source")
            return 0

        # Show summary of what we found
        node_counts = {}
        unique_groups = set()
        unique_tags = set()

        for v in validators_to_insert:
            node_name = v['name']
            if node_name:
                node_counts[node_name] = node_counts.get(node_name, 0) + 1
            unique_groups.update(v['groups'])
            unique_tags.update(v['tags'])

        print(f"\nData Summary (before insertion):")
        print(f"  Total nodes: {len(node_counts)}")
        print(f"  Total validators: {len(validators_to_insert)}")
        print(f"  Unique groups: {len(unique_groups)}")
        print(f"  Unique tags: {len(unique_tags)}")

        # Show top nodes by validator count
        if node_counts:
            top_nodes = sorted(node_counts.items(), key=lambda x: x[1], reverse=True)[:5]
            print(f"\n  Top 5 nodes by validator count:")
            for node_name, count in top_nodes:
                print(f"    - {node_name}: {count} validators")

        # Step 6: Prepare and insert data
        print(f"\nPreparing to insert data into ClickHouse...")
        values = []
        for validator in validators_to_insert:
            # Escape strings properly
            name_escaped = validator['name'].replace("'", "''") if validator['name'] else 'NULL'
            source_escaped = validator['source'].replace("'", "''")

            # Format arrays
            groups_array = "[" + ",".join(["'" + g.replace("'", "''") + "'" for g in validator['groups']]) + "]"
            tags_array = "[" + ",".join(["'" + t.replace("'", "''") + "'" for t in validator['tags']]) + "]"

            # Format map - handle various value types
            map_items = []
            for k, v in validator['attributes'].items():
                k_escaped = k.replace("'", "''")
                # Convert boolean and other types to string
                if isinstance(v, bool):
                    v_str = 'true' if v else 'false'
                elif v is None:
                    v_str = 'null'
                else:
                    v_str = str(v)
                v_escaped = v_str.replace("'", "''")
                map_items.append(f"'{k_escaped}':'{v_escaped}'")
            attributes_map = "{" + ",".join(map_items) + "}"

            # Handle NULL name for ethseer-only validators
            if validator['name'] is None:
                values.append(f"""
                    (fromUnixTimestamp({task_start}), NULL, {groups_array}, {tags_array},
                     {attributes_map}, {validator['validator_index']}, '{source_escaped}')
                """)
            else:
                values.append(f"""
                    (fromUnixTimestamp({task_start}), '{name_escaped}', {groups_array}, {tags_array},
                     {attributes_map}, {validator['validator_index']}, '{source_escaped}')
                """)

        # Batch insert (in chunks to avoid too large queries)
        chunk_size = 1000
        inserted_count = 0
        try:
            for i in range(0, len(values), chunk_size):
                chunk = values[i:i+chunk_size]
                insert_query = f"""
                INSERT INTO `{target_db}`.`{target_table}`
                (updated_date_time, name, groups, tags, attributes, validator_index, source)
                VALUES {','.join(chunk)}
                """
                execute_clickhouse_query(ch_url, insert_query)
                inserted_count += len(chunk)
                if i % 10000 == 0 and i > 0:
                    print(f"  Progress: {inserted_count}/{len(validators_to_insert)} rows inserted...")

            print(f"✓ Successfully inserted {inserted_count} validator node entries")

            # Delete old rows (rows with different updated_date_time)
            # This allows re-processing of the same data with newer timestamps
            print(f"Cleaning up old entries...")

            # Build DELETE query with ON CLUSTER if needed. The ON CLUSTER task finishes
            # without waiting for every replica, so a replica that is down can't leave it
            # stuck in the DDL queue.
            if cluster:
                delete_query = f"""
                DELETE FROM `{target_db}`.`{target_table}{local_suffix}` ON CLUSTER '{cluster}'
                WHERE updated_date_time != fromUnixTimestamp({task_start})
                SETTINGS lightweight_deletes_sync = 0
                """
            else:
                delete_query = f"""
                DELETE FROM `{target_db}`.`{target_table}`
                WHERE updated_date_time != fromUnixTimestamp({task_start})
                """

            try:
                execute_clickhouse_query(ch_url, delete_query)
                print(f"✓ Cleaned up old entries")
            except Exception as e:
                print(f"WARNING: Failed to clean up old entries: {e}", file=sys.stderr)
                # Non-fatal - we still succeeded in inserting the new data

            print("\n✅ Node data collection completed successfully")
        except Exception as e:
            print(f"ERROR: Failed to insert data into ClickHouse", file=sys.stderr)
            print(f"Error: {e}", file=sys.stderr)
            print(f"Inserted {inserted_count} out of {len(validators_to_insert)} rows before failure", file=sys.stderr)
            return 1

        return 0

    except Exception as e:
        print(f"\n❌ Error collecting node data: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc(file=sys.stderr)
        return 1

if __name__ == "__main__":
    sys.exit(main())
