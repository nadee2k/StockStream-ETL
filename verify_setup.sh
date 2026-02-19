#!/bin/bash
# Setup Verification Script for StockStream-ETL with Airflow

echo "🔍 Verifying StockStream-ETL Setup..."
echo "======================================"
echo ""

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check functions
check_pass() {
    echo -e "${GREEN}✅ $1${NC}"
}

check_fail() {
    echo -e "${RED}❌ $1${NC}"
}

check_warn() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

# 1. Check Docker
echo "1. Checking Docker..."
if command -v docker &> /dev/null; then
    DOCKER_VERSION=$(docker --version)
    check_pass "Docker installed: $DOCKER_VERSION"
else
    check_fail "Docker not found. Install from https://docs.docker.com/get-docker/"
    exit 1
fi

# 2. Check Docker Compose
echo "2. Checking Docker Compose..."
if command -v docker-compose &> /dev/null || docker compose version &> /dev/null; then
    check_pass "Docker Compose installed"
else
    check_fail "Docker Compose not found"
    exit 1
fi

# 3. Check Docker daemon
echo "3. Checking Docker daemon..."
if docker info &> /dev/null; then
    check_pass "Docker daemon is running"
else
    check_fail "Docker daemon is not running. Start Docker Desktop or docker service"
    exit 1
fi

# 4. Check environment variables
echo "4. Checking environment variables..."
MISSING_VARS=()

if [ -z "$GCP_PROJECT_ID" ]; then
    MISSING_VARS+=("GCP_PROJECT_ID")
    check_fail "GCP_PROJECT_ID not set"
else
    check_pass "GCP_PROJECT_ID: $GCP_PROJECT_ID"
fi

if [ -z "$STOCK_API_KEY" ]; then
    MISSING_VARS+=("STOCK_API_KEY")
    check_fail "STOCK_API_KEY not set"
else
    check_pass "STOCK_API_KEY: ${STOCK_API_KEY:0:10}..." # Show first 10 chars only
fi

if [ -z "$BQ_DATASET" ]; then
    check_warn "BQ_DATASET not set (will use default: stock_market)"
else
    check_pass "BQ_DATASET: $BQ_DATASET"
fi

if [ -z "$BQ_TABLE" ]; then
    check_warn "BQ_TABLE not set (will use default: daily_prices)"
else
    check_pass "BQ_TABLE: $BQ_TABLE"
fi

if [ -z "$STOCK_TICKERS" ]; then
    check_warn "STOCK_TICKERS not set (will use default: AAPL)"
else
    check_pass "STOCK_TICKERS: $STOCK_TICKERS"
fi

# 5. Check project files
echo "5. Checking project files..."
if [ -f "docker-compose.yml" ]; then
    check_pass "docker-compose.yml found"
else
    check_fail "docker-compose.yml not found"
    exit 1
fi

if [ -f "dags/stock_etl_dag.py" ]; then
    check_pass "DAG file found: dags/stock_etl_dag.py"
else
    check_fail "DAG file not found: dags/stock_etl_dag.py"
    exit 1
fi

if [ -d "scripts" ]; then
    check_pass "scripts/ directory found"
else
    check_fail "scripts/ directory not found"
    exit 1
fi

# 6. Check GCP authentication (optional)
echo "6. Checking GCP authentication..."
if command -v gcloud &> /dev/null; then
    if gcloud auth application-default print-access-token &> /dev/null; then
        check_pass "GCP application-default credentials configured"
    else
        check_warn "GCP credentials not configured. Run: gcloud auth application-default login"
    fi
else
    check_warn "gcloud CLI not found (optional, but recommended)"
fi

# 7. Check port availability
echo "7. Checking port 8080..."
if lsof -Pi :8080 -sTCP:LISTEN -t >/dev/null 2>&1 ; then
    check_warn "Port 8080 is already in use. Airflow may not start on this port."
    echo "   You may need to stop the service using port 8080 or change the port in docker-compose.yml"
else
    check_pass "Port 8080 is available"
fi

# Summary
echo ""
echo "======================================"
echo "📊 Summary"
echo "======================================"

if [ ${#MISSING_VARS[@]} -eq 0 ]; then
    echo -e "${GREEN}✅ All required environment variables are set${NC}"
    echo ""
    echo "🚀 You're ready to start Airflow!"
    echo ""
    echo "Next steps:"
    echo "  1. Create BigQuery table (see AIRFLOW_SETUP_GUIDE.md Step 2.5)"
    echo "  2. Run: docker compose up -d"
    echo "  3. Access Airflow UI: http://localhost:8080"
    echo "  4. Login: airflow / airflow"
    echo "  5. Enable and trigger the DAG"
else
    echo -e "${RED}❌ Missing required environment variables:${NC}"
    for var in "${MISSING_VARS[@]}"; do
        echo "     - $var"
    done
    echo ""
    echo "Set them with:"
    echo "  export GCP_PROJECT_ID=\"your-project-id\""
    echo "  export STOCK_API_KEY=\"your-api-key\""
    echo ""
    echo "Or create a .env file and source it:"
    echo "  export \$(cat .env | xargs)"
fi

echo ""
