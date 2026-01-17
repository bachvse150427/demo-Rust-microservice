#!/bin/bash
# Database Initialization Script
# Description: Initialize ScyllaDB for SERVICE-22-KAFKA-MESSAGING
# Created: 2024-12-19

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
SCYLLADB_HOST=${SCYLLADB_HOST:-scylladb}
SCYLLADB_PORT=${SCYLLADB_PORT:-9042}
SCYLLADB_KEYSPACE=${SCYLLADB_KEYSPACE:-kafka_db}

# Extract host from comma-separated list if needed
if [[ "$SCYLLADB_HOST" == *","* ]]; then
    SCYLLADB_HOST=$(echo "$SCYLLADB_HOST" | cut -d',' -f1 | cut -d':' -f1)
fi

# Function to log messages
log_message() {
    local level=$1
    local message=$2
    
    case $level in
        "INFO")
            echo -e "${BLUE}[INFO]${NC} $message"
            ;;
        "WARN")
            echo -e "${YELLOW}[WARN]${NC} $message"
            ;;
        "ERROR")
            echo -e "${RED}[ERROR]${NC} $message"
            ;;
        "SUCCESS")
            echo -e "${GREEN}[SUCCESS]${NC} $message"
            ;;
    esac
}

# Function to execute CQL statement
execute_cql() {
    local cql_stmt=$1
    local output=$(cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -k "$SCYLLADB_KEYSPACE" -e "$cql_stmt" 2>&1)
    local filtered=$(echo "$output" | grep -v "WARNING\|WARN")
    
    # Check for errors (ignore "already exists")
    if echo "$filtered" | grep -qiE "(Error|error|Invalid|SyntaxException)" && ! echo "$filtered" | grep -qi "already exists"; then
        return 1
    fi
    return 0
}

# Function to check if a word is a CQL reserved word and quote it if needed
quote_if_reserved() {
    local word=$1
    # List of common CQL reserved words (not exhaustive, but covers most cases)
    local reserved_words="schema table keyspace index type user role function aggregate trigger select from where order by group limit allow filtering and or not in is null primary key create alter drop insert update delete use describe with on as set unset add"
    
    # Check if word is in reserved words list (case-insensitive)
    if echo "$reserved_words" | grep -qiE "(^|[[:space:]])${word}([[:space:]]|$)"; then
        echo "\"$word\""
    else
        echo "$word"
    fi
}

# Function to quote column name in column definition if it's a reserved word
quote_column_name() {
    local col_def=$1
    local col_name=$(echo "$col_def" | awk '{print $1}')
    local col_rest=$(echo "$col_def" | awk '{for(i=2;i<=NF;i++) printf "%s ", $i; print ""}' | sed 's/[[:space:]]*$//')
    local quoted_name=$(quote_if_reserved "$col_name")
    echo "$quoted_name $col_rest"
}

# Function to create table using ALTER TABLE workaround (for cqlsh parsing issues)
# This works for all tables by creating minimal table first, then ALTER to add columns
create_table_with_alter_workaround() {
    local migration_path=$1
    
    # Extract table name
    local table_name=$(grep -i "CREATE TABLE" "$migration_path" | sed -n 's/.*CREATE TABLE.*IF NOT EXISTS[[:space:]]*\([a-z_]*\).*/\1/pi' | head -1)
    
    if [ -z "$table_name" ]; then
        log_message "ERROR" "Could not extract table name from migration file"
        return 1
    fi
    
    log_message "INFO" "Creating table $table_name using ALTER TABLE workaround"
    
    # Extract PRIMARY KEY - handle both inline (col TEXT PRIMARY KEY) and separate (PRIMARY KEY (col1, col2))
    local pk_line=$(grep -i "PRIMARY KEY" "$migration_path" | head -1)
    local primary_key=""
    local first_pk_col=""
    
    # Check if PRIMARY KEY is inline (col TEXT PRIMARY KEY) - pattern: word TEXT PRIMARY KEY
    if echo "$pk_line" | grep -qiE "[a-z_]+[[:space:]]+[A-Z]+[[:space:]]+PRIMARY[[:space:]]+KEY"; then
        # Inline PRIMARY KEY - extract first word (column name) from line
        first_pk_col=$(echo "$pk_line" | grep -oE '[a-z_]+' | head -1)
        primary_key="$first_pk_col"
    else
        # Separate PRIMARY KEY (col1, col2) - pattern: PRIMARY KEY (col1, col2)
        primary_key=$(echo "$pk_line" | sed -n 's/.*PRIMARY[[:space:]]\+KEY[[:space:]]*(\([^)]*\)).*/\1/p' | tr -d ' ')
        first_pk_col=$(echo "$primary_key" | cut -d',' -f1 | tr -d ' ')
    fi
    
    if [ -z "$primary_key" ] || [ -z "$first_pk_col" ]; then
        log_message "ERROR" "Could not extract PRIMARY KEY from migration file"
        return 1
    fi
    
    # Step 1: Create table with PRIMARY KEY columns
    # For composite PK, need to extract PK column types from migration file
    if echo "$primary_key" | grep -q ","; then
        # Composite primary key - need all PK columns with their types
        # Extract PK columns with types from migration file
        local pk_cols_with_types=""
        for pk_col in $(echo "$primary_key" | tr ',' '\n' | tr -d ' '); do
            # Find column definition in migration file - use word boundary to match exact column name
            local col_def=$(grep -E "^[[:space:]]+${pk_col}[[:space:]]+" "$migration_path" | head -1 | sed 's/^[[:space:]]*//;s/[[:space:]]*$//' | sed 's/PRIMARY KEY.*//' | sed 's/,$//')
            if [ -n "$col_def" ]; then
                # Extract type (everything after column name)
                local col_type=$(echo "$col_def" | awk '{for(i=2;i<=NF;i++) printf "%s ", $i; print ""}' | sed 's/[[:space:]]*$//')
                if [ -z "$col_type" ]; then
                    col_type="TEXT"  # Default to TEXT if type not found
                fi
                # Quote column name if it's a reserved word
                local quoted_pk_col=$(quote_if_reserved "$pk_col")
                if [ -z "$pk_cols_with_types" ]; then
                    pk_cols_with_types="$quoted_pk_col $col_type"
                else
                    pk_cols_with_types="$pk_cols_with_types, $quoted_pk_col $col_type"
                fi
            else
                # Fallback: use TEXT if not found
                local quoted_pk_col=$(quote_if_reserved "$pk_col")
                if [ -z "$pk_cols_with_types" ]; then
                    pk_cols_with_types="$quoted_pk_col TEXT"
                else
                    pk_cols_with_types="$pk_cols_with_types, $quoted_pk_col TEXT"
                fi
            fi
        done
        if ! execute_cql "CREATE TABLE IF NOT EXISTS $table_name ($pk_cols_with_types, PRIMARY KEY ($primary_key));"; then
            log_message "WARN" "Table may already exist, continuing..."
        fi
    else
        # Simple primary key - quote if reserved word
        local quoted_first_pk_col=$(quote_if_reserved "$first_pk_col")
        if ! execute_cql "CREATE TABLE IF NOT EXISTS $table_name ($quoted_first_pk_col TEXT PRIMARY KEY);"; then
            log_message "WARN" "Table may already exist, continuing..."
        fi
    fi
    
    # Step 2: Extract all columns from CREATE TABLE and add them (excluding PK columns)
    # Get all column lines between CREATE TABLE and );
    # Match both regular column names and quoted reserved words
    local columns_file=$(mktemp)
    awk '/^CREATE TABLE/,/);/' "$migration_path" | \
        grep -E "^[[:space:]]+[a-z_]+|^[[:space:]]+\"[a-z_]+\"" | \
        sed 's/^[[:space:]]*//;s/[[:space:]]*$//' | \
        sed 's/PRIMARY KEY.*//' | \
        sed 's/,$//' | \
        grep -v '^$' > "$columns_file"
    
    while IFS= read -r col_line || [ -n "$col_line" ]; do
        [ -z "$col_line" ] && continue
        local col_name=$(echo "$col_line" | awk '{print $1}')
        # Skip if this is a PK column
        if ! echo "$primary_key" | grep -qi "$col_name"; then
            # Quote column name if it's a reserved word
            local quoted_col_def=$(quote_column_name "$col_line")
            if ! execute_cql "ALTER TABLE $table_name ADD $quoted_col_def;"; then
                log_message "WARN" "Column may already exist: $col_line"
            fi
        fi
    done < "$columns_file"
    rm -f "$columns_file"
    
    # Step 3: Create indexes
    grep "^CREATE INDEX" "$migration_path" | sed '/^USE /d; /^--/d' | while IFS= read -r index_stmt; do
        [ -z "$index_stmt" ] && continue
        if ! execute_cql "$index_stmt"; then
            log_message "WARN" "Index may already exist"
        fi
    done
    
    return 0
}

# Function to check if keyspace exists
check_keyspace_exists() {
    log_message "INFO" "Checking if keyspace exists"
    
    # Check if keyspace exists
    local keyspace_exists=$(cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -e "DESCRIBE KEYSPACE $SCYLLADB_KEYSPACE;" > /dev/null 2>&1 && echo "t" || echo "f")
    
    if [ "$keyspace_exists" = "t" ]; then
        log_message "SUCCESS" "Keyspace $SCYLLADB_KEYSPACE exists"
        return 0
    else
        log_message "INFO" "Keyspace $SCYLLADB_KEYSPACE does not exist, will be created by migration"
        return 1
    fi
}

# Function to run ScyllaDB migrations
run_scylladb_migrations() {
    log_message "INFO" "Checking if ScyllaDB migrations are needed"
    
    # Check if schema_registry table exists to determine if migrations have run
    local tables_exists=$(cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -k "$SCYLLADB_KEYSPACE" -e "DESCRIBE TABLE schema_registry;" > /dev/null 2>&1 && echo "t" || echo "f")
    
    if [ "$tables_exists" = "t" ]; then
        log_message "INFO" "ScyllaDB tables already exist, skipping migrations"
        return 0
    fi
    
    log_message "INFO" "Running ScyllaDB migrations"
    
    # Get the directory where this script is located
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    MIGRATIONS_DIR="$SCRIPT_DIR/scylladb"
    
    # Migration files in order
    local migration_files=(
        "001_create_keyspace.cql"
        "002_create_schema_registry.cql"
        "003_create_topic_metadata.cql"
        "004_create_stream_processors.cql"
        "005_create_consumer_groups.cql"
        "006_create_dlq_messages.cql"
    )
    
    for migration_file in "${migration_files[@]}"; do
        local migration_path="$MIGRATIONS_DIR/$migration_file"
        if [ -f "$migration_path" ]; then
            log_message "INFO" "Running $(basename "$migration_path")"
            
            # Special handling for keyspace creation (001_create_keyspace.cql)
            if [[ "$migration_file" == "001_create_keyspace.cql" ]]; then
                # Remove USE statement and execute without -k flag
                local temp_file=$(mktemp)
                sed '/^USE /d' "$migration_path" > "$temp_file"
                local output=$(cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -f "$temp_file" 2>&1)
                local filtered_output=$(echo "$output" | grep -v "WARNING\|WARN")
                
                # Check for errors (ignore "already exists")
                if echo "$filtered_output" | grep -qiE "(Error|error|Invalid|SyntaxException)" && ! echo "$filtered_output" | grep -qi "already exists"; then
                    log_message "ERROR" "Failed to run migration: $migration_file"
                    log_message "ERROR" "Output: $filtered_output"
                    rm -f "$temp_file"
                    return 1
                fi
                rm -f "$temp_file"
            else
                # For all table migrations: Use ALTER TABLE workaround (applies to all tables)
                # This avoids cqlsh parsing issues with CREATE TABLE having many columns
                create_table_with_alter_workaround "$migration_path" || {
                    log_message "ERROR" "Failed to run migration: $migration_file"
                    return 1
                }
            fi
            
            log_message "SUCCESS" "Migration $migration_file completed"
        else
            log_message "WARN" "Migration file not found: $migration_file"
        fi
    done
    
    log_message "SUCCESS" "ScyllaDB migrations completed"
}

# Function to validate migrations
validate_migrations() {
    log_message "INFO" "Validating migrations"
    
    # Check if keyspace exists
    if ! check_keyspace_exists; then
        log_message "ERROR" "Keyspace $SCYLLADB_KEYSPACE does not exist"
        return 1
    fi
    
    # Check if all required tables exist
    local required_tables=(
        "schema_registry"
        "topic_metadata"
        "stream_processors"
        "consumer_groups"
        "dlq_messages"
    )
    
    for table in "${required_tables[@]}"; do
        local exists=$(cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -k "$SCYLLADB_KEYSPACE" -e "DESCRIBE TABLE $table;" > /dev/null 2>&1 && echo "t" || echo "f")
        
        if [ "$exists" = "t" ]; then
            log_message "SUCCESS" "Table $table exists"
        else
            log_message "ERROR" "Table $table does not exist"
            return 1
        fi
    done
    
    log_message "SUCCESS" "All required tables exist"
}

# Main function
main() {
    log_message "INFO" "Starting database initialization for SERVICE-22-KAFKA-MESSAGING"
    
    # Check if cqlsh is available
    if ! command -v cqlsh &> /dev/null; then
        log_message "ERROR" "cqlsh command not found. Please install cqlsh."
        exit 1
    fi
    
    # Wait for ScyllaDB (can be skipped with SKIP_WAIT=true)
    if [ "${SKIP_WAIT:-false}" != "true" ]; then
        log_message "INFO" "Waiting for ScyllaDB to be ready..."
        local max_attempts=30
        local attempt=0
        
        while [ $attempt -lt $max_attempts ]; do
            if cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -e "DESCRIBE KEYSPACES;" > /dev/null 2>&1; then
                log_message "SUCCESS" "ScyllaDB is ready"
                break
            fi
            
            attempt=$((attempt + 1))
            sleep 2
        done
        
        if [ $attempt -eq $max_attempts ]; then
            log_message "ERROR" "ScyllaDB is not ready after $max_attempts attempts"
            log_message "ERROR" "Please check:"
            log_message "ERROR" "  1. ScyllaDB server is running"
            log_message "ERROR" "  2. Network connectivity to $SCYLLADB_HOST:$SCYLLADB_PORT"
            exit 1
        fi
    else
        log_message "INFO" "Skipping ScyllaDB wait (SKIP_WAIT=true)"
        if ! cqlsh "$SCYLLADB_HOST" "$SCYLLADB_PORT" -e "DESCRIBE KEYSPACES;" > /dev/null 2>&1; then
            log_message "ERROR" "Cannot connect to ScyllaDB server at $SCYLLADB_HOST:$SCYLLADB_PORT"
            exit 1
        fi
        log_message "SUCCESS" "ScyllaDB connection successful"
    fi
    
    # Run migrations
    run_scylladb_migrations || exit 1
    
    # Validate migrations
    validate_migrations || exit 1
    
    log_message "SUCCESS" "ScyllaDB initialization completed successfully"
    log_message "INFO" "Service-22-Kafka-Messaging keyspace is ready for use"
}

# Run main function
main "$@"

