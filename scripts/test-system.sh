#!/bin/bash

echo "🧪 Testing moneysense-data system..."
echo ""

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Track errors
ERRORS=0

# Check if services are running
check_service() {
    local service=$1
    local url=$2
    if curl -fsS "$url" > /dev/null 2>&1; then
        echo -e "${GREEN}✓${NC} $service is running"
        return 0
    else
        echo -e "${RED}✗${NC} $service is not accessible at $url"
        ERRORS=$((ERRORS + 1))
        return 1
    fi
}

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo -e "${RED}✗${NC} Docker is not running or not accessible"
    echo -e "${YELLOW}⚠${NC} Please start Docker and try again"
    exit 1
fi

# Check Redpanda
echo "1. Checking infrastructure services..."
check_service "Redpanda" "http://localhost:9644/v1/status/ready"
check_service "ClickHouse" "http://localhost:8123/ping"
check_service "MinIO" "http://localhost:9002/minio/health/ready"
echo ""

if [ $ERRORS -gt 0 ]; then
    echo -e "${YELLOW}⚠${NC} Some services are not accessible. Make sure they are running:"
    echo -e "${BLUE}   docker compose up -d${NC}"
    echo ""
fi

# Check if containers are running
echo "2. Checking Docker containers..."
containers=("moneysense-redpanda" "moneysense-clickhouse" "moneysense-minio")
for container in "${containers[@]}"; do
    if docker ps --format '{{.Names}}' | grep -q "^${container}$"; then
        status=$(docker inspect --format='{{.State.Status}}' "$container" 2>/dev/null || echo "unknown")
        if [ "$status" = "running" ]; then
            echo -e "${GREEN}✓${NC} Container $container is running"
        else
            echo -e "${YELLOW}⚠${NC} Container $container status: $status"
            ERRORS=$((ERRORS + 1))
        fi
    else
        echo -e "${RED}✗${NC} Container $container is not running"
        ERRORS=$((ERRORS + 1))
    fi
done
echo ""

# Check ClickHouse table
echo "3. Checking ClickHouse table..."
if docker exec moneysense-clickhouse clickhouse-client --query "EXISTS TABLE polymarket.events_raw" 2>/dev/null | grep -q "1"; then
    echo -e "${GREEN}✓${NC} Table events_raw exists"
    
    # Count rows
    count=$(docker exec moneysense-clickhouse clickhouse-client --query "SELECT count() FROM polymarket.events_raw" 2>/dev/null || echo "0")
    echo "   Events in ClickHouse: $count"
else
    echo -e "${YELLOW}⚠${NC} Table events_raw does not exist (may need initialization)"
fi
echo ""

# Check MinIO bucket
echo "4. Checking MinIO bucket..."
if docker exec moneysense-minio-init mc ls local/lakehouse > /dev/null 2>&1 || \
   docker exec moneysense-minio mc ls local/lakehouse > /dev/null 2>&1; then
    echo -e "${GREEN}✓${NC} Bucket 'lakehouse' exists"
    
    # Count files
    file_count=$(docker exec moneysense-minio mc ls --recursive local/lakehouse 2>/dev/null | wc -l || echo "0")
    echo "   Parquet files in MinIO: $file_count"
else
    echo -e "${YELLOW}⚠${NC} Bucket 'lakehouse' may not exist"
fi
echo ""

# Check Kafka topic (if rpk is available)
echo "5. Checking Kafka topic..."
if command -v rpk &> /dev/null; then
    if rpk topic list --brokers localhost:9092 2>/dev/null | grep -q "moneysense.events.raw"; then
        echo -e "${GREEN}✓${NC} Topic 'moneysense.events.raw' exists"
    else
        echo -e "${YELLOW}⚠${NC} Topic 'moneysense.events.raw' may not exist (will be created automatically)"
    fi
else
    echo -e "${YELLOW}⚠${NC} rpk not installed, skipping topic check"
fi
echo ""

# Check app containers (if running)
echo "6. Checking application containers..."
app_containers=("moneysense-scraper" "moneysense-consumer" "moneysense-archivist")
for container in "${app_containers[@]}"; do
    if docker ps --format '{{.Names}}' | grep -q "^${container}$"; then
        status=$(docker inspect --format='{{.State.Status}}' "$container" 2>/dev/null || echo "unknown")
        if [ "$status" = "running" ]; then
            echo -e "${GREEN}✓${NC} Container $container is running"
        else
            echo -e "${YELLOW}⚠${NC} Container $container status: $status"
        fi
    else
        echo -e "${YELLOW}⚠${NC} Container $container is not running (start with: docker compose --profile apps up -d)"
    fi
done
echo ""

if [ $ERRORS -eq 0 ]; then
    echo -e "${GREEN}✅ System check complete! All services are running.${NC}"
else
    echo -e "${YELLOW}⚠${NC} System check complete with $ERRORS issue(s)."
    echo ""
    echo -e "${BLUE}To start services:${NC}"
    echo "  docker compose up -d"
    echo ""
    echo -e "${BLUE}To start all services including apps:${NC}"
    echo "  docker compose --profile apps up -d"
fi
echo ""
echo -e "${BLUE}To view logs:${NC}"
echo "  docker compose logs -f consumer"
echo "  docker compose logs -f archivist"
echo "  docker compose logs -f scraper"
echo ""
echo -e "${BLUE}To check container status:${NC}"
echo "  docker compose ps"
