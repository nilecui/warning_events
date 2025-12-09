#!/bin/bash
# API测试脚本

API_BASE="http://localhost:8000"

echo "=========================================="
echo "预警事件API测试脚本"
echo "=========================================="
echo ""

# 颜色输出
GREEN='\033[0;32m'
RED='\033[0;31m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# 测试函数
test_api() {
    local name=$1
    local method=$2
    local endpoint=$3
    local data=$4

    echo -e "${BLUE}测试: ${name}${NC}"
    echo "URL: ${method} ${API_BASE}${endpoint}"

    if [ "$method" = "GET" ]; then
        response=$(curl -s -w "\n%{http_code}" "${API_BASE}${endpoint}")
    else
        if [ -z "$data" ]; then
            response=$(curl -s -w "\n%{http_code}" -X ${method} "${API_BASE}${endpoint}")
        else
            response=$(curl -s -w "\n%{http_code}" -X ${method} -H "Content-Type: application/json" -d "${data}" "${API_BASE}${endpoint}")
        fi
    fi

    http_code=$(echo "$response" | tail -n1)
    body=$(echo "$response" | sed '$d')

    if [ "$http_code" = "200" ]; then
        echo -e "${GREEN}✓ 成功 (HTTP ${http_code})${NC}"
        echo "$body" | python3 -m json.tool 2>/dev/null || echo "$body"
    else
        echo -e "${RED}✗ 失败 (HTTP ${http_code})${NC}"
        echo "$body"
    fi
    echo ""
}

# 1. 健康检查
echo "=========================================="
echo "1. 健康检查"
echo "=========================================="
test_api "健康检查" "GET" "/health"

# 2. 插入模拟数据到ES
echo "=========================================="
echo "2. 插入模拟数据到ES (5条)"
echo "=========================================="
test_api "插入模拟数据" "POST" "/api/test/es/mock?count=5"

# 3. 查询今日预警事件
echo "=========================================="
echo "3. 查询今日预警事件"
echo "=========================================="
test_api "查询今日事件" "GET" "/api/events/today?page=1&size=5"

# 4. 推送测试数据到Kafka
echo "=========================================="
echo "4. 推送测试数据到Kafka"
echo "=========================================="
test_api "推送Kafka消息" "POST" "/api/test/kafka"

# 5. 批量推送到Kafka
echo "=========================================="
echo "5. 批量推送到Kafka (3条)"
echo "=========================================="
test_api "批量推送Kafka" "POST" "/api/test/kafka/batch?count=3"

# 6. 获取统计信息
echo "=========================================="
echo "6. 获取统计信息"
echo "=========================================="
test_api "获取统计" "GET" "/api/events/stats"

# 7. 搜索预警事件
echo "=========================================="
echo "7. 搜索预警事件 (涉华事件)"
echo "=========================================="
test_api "搜索涉华事件" "GET" "/api/events/search?is_related_china=1&page=1&size=3"

echo "=========================================="
echo "测试完成！"
echo "=========================================="
echo ""
echo "查看完整API文档: ${API_BASE}/docs"
