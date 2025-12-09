"""
预警事件查询API - FastAPI应用
"""
from fastapi import FastAPI, HTTPException, Query, Body
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html, get_redoc_html
from fastapi.staticfiles import StaticFiles
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field, BaseModel
from typing import Optional, List, Dict, Any
from datetime import date, datetime
import logging
import uuid
from dotenv import load_dotenv

from models import EventQueryParams, EventQueryResponse, WarningEvent, KafkaNewsInput, Coordinates
from es_service import init_es_service
from kafka_service import init_kafka_producer

# 加载环境变量
load_dotenv()

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class Settings(BaseSettings):
    """应用配置"""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # 忽略未定义的额外字段
        case_sensitive=False
    )

    # 服务配置
    api_host: str = Field(default="0.0.0.0", alias="API_HOST")
    api_port: int = Field(default=8000, alias="API_PORT")
    debug: bool = Field(default=False, alias="DEBUG")

    # ES配置
    enable_es_output: bool = Field(default=True, alias="ENABLE_ES_OUTPUT")
    es_hosts: str = Field(
        default="http://192.168.12.220:19200,http://192.168.12.221:19200,http://192.168.12.222:19200",
        alias="ES_HOSTS"
    )
    es_index: str = Field(default="warning_events_test", alias="ES_INDEX")

    # Kafka配置
    kafka_clusters: str = Field(
        default="192.168.12.221:19092,192.168.12.222:19092,192.168.12.223:19092",
        alias="KAFKA_CLUSTERS"
    )
    kafka_consumer_topic: str = Field(
        default="news_comsumer_warning",
        alias="KAFKA_CONSUMER_TOPIC"
    )

    # Swagger配置
    swagger_title: str = Field(default="预警事件查询API", alias="SWAGGER_TITLE")
    swagger_description: str = Field(
        default="提供预警事件查询服务，支持按日期、类型、地点等条件查询",
        alias="SWAGGER_DESCRIPTION"
    )
    enable_docs: bool = Field(default=True, alias="ENABLE_DOCS")
    enable_redoc: bool = Field(default=True, alias="ENABLE_REDOC")

    # CORS配置
    cors_origins: str = Field(default="*", alias="CORS_ORIGINS")


# 实例化配置
settings = Settings()

# 创建FastAPI应用
app = FastAPI(
    title=settings.swagger_title,
    description=settings.swagger_description,
    version="1.0.0",
    docs_url="/docs" if settings.enable_docs else None,
    redoc_url="/redoc" if settings.enable_redoc else None,
)

# 配置CORS
origins = settings.cors_origins.split(",") if settings.cors_origins != "*" else ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 初始化ES服务
es_service = None
if settings.enable_es_output:
    try:
        es_hosts = [host.strip() for host in settings.es_hosts.split(',')]
        es_service = init_es_service(
            es_hosts=es_hosts,
            es_index=settings.es_index
        )
        logger.info("✅ ES服务初始化成功")
    except Exception as e:
        logger.error(f"❌ ES服务初始化失败: {e}")
        es_service = None

# 初始化Kafka生产者
kafka_producer = None
try:
    kafka_clusters = [cluster.strip() for cluster in settings.kafka_clusters.split(',')]
    kafka_producer = init_kafka_producer(
        bootstrap_servers=kafka_clusters,
        topic=settings.kafka_consumer_topic
    )
    logger.info("✅ Kafka生产者初始化成功")
except Exception as e:
    logger.error(f"❌ Kafka生产者初始化失败: {e}")
    kafka_producer = None


@app.get("/", tags=["健康检查"])
async def root():
    """根路径 - 健康检查"""
    return {
        "service": "预警事件查询API",
        "status": "running",
        "version": "1.0.0",
        "es_status": "connected" if es_service and es_service.ping() else "disconnected"
    }


@app.get("/health", tags=["健康检查"])
async def health_check():
    """健康检查"""
    es_healthy = es_service and es_service.ping()

    return {
        "status": "healthy" if es_healthy else "unhealthy",
        "services": {
            "elasticsearch": "connected" if es_healthy else "disconnected"
        }
    }


@app.get("/api/events/today", response_model=EventQueryResponse, tags=["预警事件查询"])
async def get_today_events(
    page: int = Query(1, ge=1, description="页码"),
    size: int = Query(10, ge=1, le=100, description="每页数量")
):
    """
    获取今日预警事件

    返回当天的所有预警事件，支持分页查询
    """
    if not es_service:
        raise HTTPException(status_code=503, detail="Elasticsearch服务未启用或连接失败")

    try:
        result = es_service.get_today_events(page=page, size=size)
        return EventQueryResponse(**result)
    except Exception as e:
        logger.error(f"查询今日事件失败: {e}")
        raise HTTPException(status_code=500, detail=f"查询失败: {str(e)}")


@app.get("/api/events/search", response_model=EventQueryResponse, tags=["预警事件查询"])
async def search_events(
    date: Optional[str] = Query(None, description="日期 (YYYY-MM-DD)"),
    event_type: Optional[str] = Query(None, description="事件类型 (1-7)"),
    location: Optional[str] = Query(None, description="地点"),
    is_related_china: Optional[int] = Query(None, description="是否与中国相关 (0/1)"),
    page: int = Query(1, ge=1, description="页码"),
    size: int = Query(10, ge=1, le=100, description="每页数量")
):
    """
    搜索预警事件

    支持按以下条件查询:
    - date: 事件日期
    - event_type: 事件类型 (1:军事, 2:政治, 3:外交, 4:安全, 5:金融, 6:科技, 7:生物)
    - location: 地点
    - is_related_china: 是否与中国相关 (0:否, 1:是)
    """
    if not es_service:
        raise HTTPException(status_code=503, detail="Elasticsearch服务未启用或连接失败")

    try:
        result = es_service.search_events(
            date_str=date,
            event_type=event_type,
            location=location,
            is_related_china=is_related_china,
            page=page,
            size=size
        )
        return EventQueryResponse(**result)
    except Exception as e:
        logger.error(f"搜索事件失败: {e}")
        raise HTTPException(status_code=500, detail=f"搜索失败: {str(e)}")


@app.get("/api/events/stats", tags=["统计信息"])
async def get_event_stats():
    """
    获取事件统计信息

    返回今日事件数量、总事件数量等统计信息
    """
    if not es_service:
        raise HTTPException(status_code=503, detail="Elasticsearch服务未启用或连接失败")

    try:
        # 获取今日事件
        today_result = es_service.get_today_events(page=1, size=1)

        # 获取总事件数
        all_result = es_service.search_events(page=1, size=1)

        return {
            "today_count": today_result["total"],
            "total_count": all_result["total"],
            "date": date.today().isoformat()
        }
    except Exception as e:
        logger.error(f"获取统计信息失败: {e}")
        raise HTTPException(status_code=500, detail=f"获取统计失败: {str(e)}")


# ==================== 测试接口 ====================

@app.post("/api/test/kafka", tags=["测试接口"])
async def test_kafka_producer(news: Dict[str, Any] = Body(None)):
    """
    测试Kafka生产者 - 推送测试数据到Kafka

    如果不提供数据，将使用默认测试数据
    """
    if not kafka_producer:
        raise HTTPException(status_code=503, detail="Kafka生产者未启用或连接失败")

    try:
        # 如果没有提供数据，使用默认测试数据
        if not news:
            news = {
                "content": "苹果公司今日宣布，将于2026年1月15日在北京国家会议中心举行新品发布会，届时将发布全新的iPhone 16系列产品。此次发布会预计将吸引全球数千名媒体和科技爱好者参加。",
                "entity_extra_info": [],
                "entity_match": [],
                "language": "zh",
                "paragraph_id": str(uuid.uuid4()),
                "project_name": "test",
                "pub_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "title": "苹果将于2026年1月在北京举行新品发布会",
                "title_id": str(uuid.uuid4()),
                "version": "1.0.0"
            }

        # 发送到Kafka
        success = kafka_producer.send(news)

        if success:
            logger.info(f"测试消息已发送到Kafka: title={news.get('title')}")
            return {
                "status": "success",
                "message": "消息已成功发送到Kafka",
                "topic": settings.kafka_consumer_topic,
                "data": news
            }
        else:
            raise HTTPException(status_code=500, detail="发送到Kafka失败")

    except Exception as e:
        logger.error(f"Kafka测试失败: {e}")
        raise HTTPException(status_code=500, detail=f"Kafka测试失败: {str(e)}")


@app.post("/api/test/kafka/batch", tags=["测试接口"])
async def test_kafka_batch(count: int = Query(5, ge=1, le=100, description="生成测试数据数量")):
    """
    批量推送测试数据到Kafka

    自动生成指定数量的测试新闻数据并发送到Kafka
    """
    if not kafka_producer:
        raise HTTPException(status_code=503, detail="Kafka生产者未启用或连接失败")

    try:
        test_templates = [
            {
                "title": "中国成功发射神舟十九号载人飞船",
                "content": "中国载人航天工程办公室宣布，神舟十九号载人飞船于2026年3月10日成功发射升空，搭载三名航天员前往中国空间站执行为期6个月的科研任务。"
            },
            {
                "title": "美国科技股大幅下跌",
                "content": "受市场担忧影响，美国科技股今日出现大幅下跌，苹果、微软、谷歌等科技巨头股价跌幅均超过5%，引发全球市场震荡。"
            },
            {
                "title": "日本将在2026年举办世界机器人大会",
                "content": "日本政府宣布，将于2026年5月在东京举办第十届世界机器人大会，预计将有来自50多个国家和地区的代表参加，展示最新的机器人技术成果。"
            },
            {
                "title": "欧盟通过新的人工智能监管法案",
                "content": "欧盟议会今日通过了新的人工智能监管法案，该法案将对高风险AI系统实施严格监管，预计将于2026年正式生效。"
            },
            {
                "title": "印度宣布2026年登月计划",
                "content": "印度空间研究组织宣布，计划在2026年6月执行首次载人登月任务，这将使印度成为第四个实现载人登月的国家。"
            }
        ]

        sent_messages = []
        for i in range(count):
            template = test_templates[i % len(test_templates)]
            news = {
                "content": template["content"],
                "entity_extra_info": [],
                "entity_match": [],
                "language": "zh",
                "paragraph_id": str(uuid.uuid4()),
                "project_name": "test",
                "pub_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "title": f"{template['title']} (测试 {i+1})",
                "title_id": str(uuid.uuid4()),
                "version": "1.0.0"
            }

            if kafka_producer.send(news):
                sent_messages.append(news["title"])

        kafka_producer.flush()

        return {
            "status": "success",
            "message": f"成功发送 {len(sent_messages)} 条消息到Kafka",
            "topic": settings.kafka_consumer_topic,
            "sent_count": len(sent_messages),
            "titles": sent_messages
        }

    except Exception as e:
        logger.error(f"批量Kafka测试失败: {e}")
        raise HTTPException(status_code=500, detail=f"批量Kafka测试失败: {str(e)}")


@app.post("/api/test/es/mock", tags=["测试接口"])
async def mock_es_data(count: int = Query(5, ge=1, le=100, description="生成模拟数据数量")):
    """
    模拟数据插入ES

    生成指定数量的模拟预警事件数据并直接插入到Elasticsearch
    """
    if not es_service:
        raise HTTPException(status_code=503, detail="Elasticsearch服务未启用或连接失败")

    try:
        mock_events = []

        # 模拟数据模板
        templates = [
            {
                "type": "1",
                "description": "解放军将于2026年3月在南海举行大规模军事演习",
                "location": "南海",
                "coordinates": {"lo": 112.0, "la": 15.0},
                "labels": ["军事"],
                "emotion": "中立"
            },
            {
                "type": "6",
                "description": "华为将于2026年2月发布新一代5G芯片",
                "location": "深圳",
                "coordinates": {"lo": 114.0579, "la": 22.5431},
                "labels": ["科技"],
                "emotion": "正向"
            },
            {
                "type": "3",
                "description": "中美两国将于2026年4月在北京举行高层对话",
                "location": "北京",
                "coordinates": {"lo": 116.4074, "la": 39.9042},
                "labels": ["外交", "政治"],
                "emotion": "正向"
            },
            {
                "type": "5",
                "description": "亚洲开发银行预测2026年亚洲经济增长将达5.5%",
                "location": "香港",
                "coordinates": {"lo": 114.1694, "la": 22.3193},
                "labels": ["金融"],
                "emotion": "正向"
            },
            {
                "type": "4",
                "description": "联合国将于2026年召开全球气候安全峰会",
                "location": "纽约",
                "coordinates": {"lo": -74.0060, "la": 40.7128},
                "labels": ["安全"],
                "emotion": "中立"
            }
        ]

        for i in range(count):
            template = templates[i % len(templates)]
            event_id = f"mock_{uuid.uuid4().hex[:16]}_{i:02d}"

            # 创建预警事件
            event = WarningEvent(
                event_id=event_id,
                type=template["type"],
                event_description=template["description"],
                event_time=(datetime.now().replace(year=2026, month=((i % 12) + 1))).strftime("%Y-%m-%d"),
                pub_time=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                news_id=[f"mock_news_{uuid.uuid4().hex[:16]}"],
                title=f"测试预警事件 {i+1}",
                is_related_china=1 if "中国" in template["description"] or "中美" in template["description"] else 0,
                location=template["location"],
                coordinates=Coordinates(**template["coordinates"]) if template.get("coordinates") else None,
                is_warning=True,  # 设置为预警事件
                labels=template["labels"],
                emotion=template["emotion"],
                hot_words=["测试", "模拟", "2026"]
            )

            # 插入到ES
            if es_service.index_event(event):
                mock_events.append({
                    "event_id": event.event_id,
                    "title": event.title,
                    "description": event.event_description
                })

        return {
            "status": "success",
            "message": f"成功插入 {len(mock_events)} 条模拟数据到ES",
            "index": settings.es_index,
            "inserted_count": len(mock_events),
            "events": mock_events
        }

    except Exception as e:
        logger.error(f"ES模拟数据插入失败: {e}")
        raise HTTPException(status_code=500, detail=f"ES模拟数据插入失败: {str(e)}")


if __name__ == "__main__":
    import uvicorn

    logger.info(f"启动预警事件查询API: {settings.api_host}:{settings.api_port}")
    uvicorn.run(
        "main:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=settings.debug
    )
