#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
事件摘要API - DSPy版本
基于DSPy框架提供新闻事件摘要生成服务，支持批量处理和并发优化
"""

import asyncio
import os
from pathlib import Path
from typing import Optional, List, Dict, Any
from datetime import datetime
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.openapi.docs import get_swagger_ui_html, get_redoc_html
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings
import uvicorn
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import time
import json
import warnings

# 抑制DSPy的JSON适配器警告
warnings.filterwarnings("ignore", message=".*Failed to use structured output format.*")
logging.getLogger("dspy.adapters.json_adapter").setLevel(logging.ERROR)

# 加载环境变量
load_dotenv()

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)


class Settings(BaseSettings):
    """应用配置类，从环境变量读取配置"""
    
    # 服务配置
    api_host: str = Field(default="0.0.0.0", alias="API_HOST")
    api_port: int = Field(default=8000, alias="API_PORT")
    api_version: str = Field(default="1.0", alias="API_VERSION")
    debug: bool = Field(default=False, alias="DEBUG")
    log_level: str = Field(default="info", alias="LOG_LEVEL")
    
    # DSPy配置
    dspy_model: str = Field(default="openai/qwen3-4b-instruct", alias="DSPY_MODEL")
    dspy_api_key: str = Field(default="empty", alias="DSPY_API_KEY")
    dspy_api_base: str = Field(default="http://192.168.12.225:8583/v1", alias="DSPY_API_BASE")
    
    # Redis配置
    redis_host: str = Field(default="192.168.12.223", alias="REDIS_HOST")
    redis_port: int = Field(default=6379, alias="REDIS_PORT")
    redis_password: str = Field(default="ef89Gc0081", alias="REDIS_PASSWORD")
    redis_db: int = Field(default=1, alias="REDIS_DB")
    redis_hot_words_db: int = Field(default=7, alias="REDIS_HOT_WORDS_DB")
    
    # Kafka配置
    kafka_clusters: str = Field(default="192.168.12.221:19092,192.168.12.222:19092,192.168.12.223:19092", alias="KAFKA_CLUSTERS")
    kafka_topic: str = Field(default="", alias="KAFKA_TOPIC")
    kafka_group: str = Field(default="060_warning_event", alias="KAFKA_GROUP")

    # Kafka消费者配置
    kafka_consumer_enabled: bool = Field(default=True, alias="KAFKA_CONSUMER_ENABLED")
    kafka_consumer_topic: str = Field(default="news_comsumer_warning", alias="KAFKA_CONSUMER_TOPIC")
    kafka_consumer_group: str = Field(default="event_consumer_group", alias="KAFKA_CONSUMER_GROUP")
    kafka_consumer_interval: int = Field(default=10, alias="KAFKA_CONSUMER_INTERVAL")

    # 地点提取配置
    location_extraction_method: str = Field(default="dspy", alias="LOCATION_EXTRACTION_METHOD")

    # Elasticsearch配置
    enable_es_output: bool = Field(default=False, alias="ENABLE_ES_OUTPUT")
    es_hosts: str = Field(default="http://192.168.12.220:19200,http://192.168.12.221:19200,http://192.168.12.222:19200", alias="ES_HOSTS")
    es_index: str = Field(default="warning_events_test", alias="ES_INDEX")

    # 时间标准化配置
    time_standardization_url: str = Field(default="http://192.168.12.225:8511", alias="TIME_STANDARDIZATION_URL")
    
    # 兼容原有LLM配置（可选）
    llm_base_url: Optional[str] = Field(default=None, alias="LLM_BASE_URL")
    llm_api_key: Optional[str] = Field(default=None, alias="LLM_API_KEY")
    llm_model_id: Optional[str] = Field(default=None, alias="LLM_MODEL_ID")
    llm_temperature: Optional[float] = Field(default=None, alias="LLM_TEMPERATURE")
    
    # 并发配置
    max_workers: int = Field(default=10, alias="MAX_WORKERS")
    max_batch_size: int = Field(default=50, alias="MAX_BATCH_SIZE")
    request_timeout: int = Field(default=120, alias="REQUEST_TIMEOUT")
    
    # Swagger UI配置
    swagger_title: str = Field(default="事件摘要API - DSPy版本", alias="SWAGGER_TITLE")
    swagger_description: str = Field(default="基于DSPy框架提供新闻事件摘要生成服务，支持批量处理和并发优化", alias="SWAGGER_DESCRIPTION")
    enable_docs: bool = Field(default=True, alias="ENABLE_DOCS")
    enable_redoc: bool = Field(default=True, alias="ENABLE_REDOC")
    swagger_ui_version: str = Field(default="5.9.0", alias="SWAGGER_UI_VERSION")
    redoc_version: str = Field(default="2.1.3", alias="REDOC_VERSION")
    
    # 安全配置
    cors_origins: str = Field(default="*", alias="CORS_ORIGINS")
    api_key: Optional[str] = Field(default=None, alias="API_KEY")
    
    # Docker配置
    tz: str = Field(default="Asia/Shanghai", alias="TZ")
    
    # 其他配置
    project_name: str = Field(default="event-summary-api-dspy", alias="PROJECT_NAME")
    environment: str = Field(default="production", alias="ENVIRONMENT")
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False
        extra = "ignore"  # 忽略额外的字段


# 实例化配置
settings = Settings()

# 初始化Redis服务
try:
    from redis_service import init_redis_service
    redis_service = init_redis_service(
        host=settings.redis_host,
        port=settings.redis_port,
        password=settings.redis_password,
        db=settings.redis_hot_words_db
    )
    logger.info("✅ Redis服务初始化成功")
except Exception as e:
    logger.error(f"❌ Redis服务初始化失败: {e}")
    redis_service = None

# 初始化Kafka服务
kafka_service = None
if settings.kafka_topic:  # 只有当配置了topic时才初始化
    try:
        from kafka_service import init_kafka_service
        kafka_clusters = [cluster.strip() for cluster in settings.kafka_clusters.split(',')]
        kafka_service = init_kafka_service(
            kafka_clusters=kafka_clusters,
            kafka_topic=settings.kafka_topic,
            kafka_group=settings.kafka_group
        )
        logger.info("✅ Kafka服务初始化成功")
    except Exception as e:
        logger.error(f"❌ Kafka服务初始化失败: {e}")
        kafka_service = None
else:
    logger.info("⚠️ Kafka主题未配置，跳过Kafka服务初始化")

# 初始化时间标准化服务
try:
    from time_standardization_service import init_time_service
    time_service = init_time_service(api_base_url=settings.time_standardization_url)
    logger.info("✅ 时间标准化服务初始化成功")
except Exception as e:
    logger.error(f"❌ 时间标准化服务初始化失败: {e}")
    time_service = None

# 初始化地点提取服务（API和Kafka消费者都需要）
location_service = None
try:
    from location_service import init_location_service_dspy
    location_service = init_location_service_dspy()
    logger.info("✅ 地点提取服务初始化成功")
except Exception as e:
    logger.error(f"❌ 地点提取服务初始化失败: {e}")
    location_service = None

# 初始化坐标查询服务（API和Kafka消费者都需要）
geocoding_service = None
try:
    from geocoding_service import init_geocoding_service
    geocoding_service = init_geocoding_service(redis_service=redis_service)
    logger.info("✅ 坐标查询服务初始化成功（使用Redis）")
except Exception as e:
    logger.error(f"❌ 坐标查询服务初始化失败: {e}")
    geocoding_service = None

# 初始化ES输出服务
es_service = None
if settings.enable_es_output:
    try:
        from es_service import init_es_service
        es_hosts = [host.strip() for host in settings.es_hosts.split(',')]
        es_service = init_es_service(
            es_hosts=es_hosts,
            es_index=settings.es_index
        )
        logger.info("✅ ES输出服务初始化成功")
    except Exception as e:
        logger.error(f"❌ ES输出服务初始化失败: {e}")

# 初始化Kafka消费者服务
kafka_consumer_service = None
if settings.kafka_consumer_enabled and location_service and geocoding_service:
    try:
        from kafka_consumer_service import init_kafka_consumer_service
        kafka_clusters = [cluster.strip() for cluster in settings.kafka_clusters.split(',')]
        kafka_consumer_service = init_kafka_consumer_service(
            kafka_clusters=kafka_clusters,
            consumer_topic=settings.kafka_consumer_topic,
            consumer_group=settings.kafka_consumer_group,
            interval_seconds=settings.kafka_consumer_interval,
            location_service=location_service,
            geocoding_service=geocoding_service,
            es_service=es_service
        )
        logger.info("✅ Kafka消费者服务初始化成功")
    except Exception as e:
        logger.error(f"❌ Kafka消费者服务初始化失败: {e}")
else:
    if settings.kafka_consumer_enabled:
        logger.warning("⚠️ Kafka消费者服务未启动（缺少依赖服务）")

# 创建FastAPI应用，配置离线Swagger
app = FastAPI(
    title=settings.swagger_title,
    description=settings.swagger_description,
    version=settings.api_version,
    docs_url=None,  # 禁用默认的docs，使用自定义的
    redoc_url=None  # 禁用默认的redoc，使用自定义的
)

# 配置CORS
if settings.cors_origins:
    origins = [origin.strip() for origin in settings.cors_origins.split(",")]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )


# FastAPI生命周期事件
@app.on_event("startup")
async def startup_event():
    """应用启动事件"""
    logger.info("🚀 应用启动中...")

    # 启动Kafka消费者调度器
    if kafka_consumer_service:
        try:
            kafka_consumer_service.start_scheduled_consumer()
            logger.info("✅ Kafka消费者调度已启动")
        except Exception as e:
            logger.error(f"❌ Kafka消费者启动失败: {e}")


@app.on_event("shutdown")
async def shutdown_event():
    """应用关闭事件"""
    logger.info("🛑 应用关闭中...")

    # 停止Kafka消费者
    if kafka_consumer_service:
        try:
            kafka_consumer_service.stop()
            logger.info("✅ Kafka消费者已停止")
        except Exception as e:
            logger.error(f"❌ Kafka消费者停止失败: {e}")

    # 关闭其他服务
    if es_service:
        try:
            es_service.close()
            logger.info("✅ ES服务已关闭")
        except Exception as e:
            logger.error(f"❌ ES服务关闭失败: {e}")

    if geocoding_service:
        try:
            geocoding_service.close()
            logger.info("✅ 坐标查询服务已关闭")
        except Exception as e:
            logger.error(f"❌ 坐标查询服务关闭失败: {e}")


# 检查静态文件目录是否存在
STATIC_DIR = Path(__file__).parent / "static"
USE_LOCAL_STATIC = STATIC_DIR.exists() and (STATIC_DIR / "swagger-ui").exists()

if USE_LOCAL_STATIC:
    # 挂载静态文件目录
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
    logger.info("✅ 使用本地静态资源（离线模式）")
else:
    logger.warning("⚠️ 静态资源目录不存在，使用CDN模式。运行 'python download_swagger_static.py' 下载静态资源以启用离线模式。")


@app.get("/docs", include_in_schema=False)
async def custom_swagger_ui_html():
    """自定义Swagger UI，优先使用离线资源"""
    if not settings.enable_docs:
        raise HTTPException(status_code=404, detail="API文档已禁用")
    
    if USE_LOCAL_STATIC:
        # 使用本地静态资源
        return get_swagger_ui_html(
            openapi_url=app.openapi_url,
            title=app.title + " - Swagger UI",
            swagger_js_url="/static/swagger-ui/swagger-ui-bundle.js",
            swagger_css_url="/static/swagger-ui/swagger-ui.css",
        )
    else:
        # 使用CDN资源
        return get_swagger_ui_html(
            openapi_url=app.openapi_url,
            title=app.title + " - Swagger UI",
            swagger_js_url=f"https://unpkg.com/swagger-ui-dist@{settings.swagger_ui_version}/swagger-ui-bundle.js",
            swagger_css_url=f"https://unpkg.com/swagger-ui-dist@{settings.swagger_ui_version}/swagger-ui.css",
        )


@app.get("/redoc", include_in_schema=False)
async def redoc_html():
    """自定义ReDoc，优先使用离线资源"""
    if not settings.enable_redoc:
        raise HTTPException(status_code=404, detail="ReDoc文档已禁用")
    
    if USE_LOCAL_STATIC:
        # 使用本地静态资源
        return get_redoc_html(
            openapi_url=app.openapi_url,
            title=app.title + " - ReDoc",
            redoc_js_url="/static/redoc/redoc.standalone.js",
        )
    else:
        # 使用CDN资源
        return get_redoc_html(
            openapi_url=app.openapi_url,
            title=app.title + " - ReDoc",
            redoc_js_url=f"https://unpkg.com/redoc@{settings.redoc_version}/bundles/redoc.standalone.js",
        )


# 数据模型
class EventSummaryRequest(BaseModel):
    """事件摘要请求模型"""
    id: str = Field(..., description="文档ID", example="001")
    title: str = Field(..., description="新闻标题", example="iPhone新片发布")
    content: str = Field(..., description="新闻内容", example="苹果公司昨日宣布iPhone15销量突破1000万台...")
    pub_time: str = Field(..., description="发布时间", example="2025-01-15")


class KeywordItem(BaseModel):
    """关键词项模型"""
    words: str = Field(..., description="关键词", example="特朗普")
    count: int = Field(..., description="出现次数", example=10)


class KeywordRequest(BaseModel):
    """关键词请求模型"""
    topic_id: int = Field(..., description="主题ID", example=1)
    keywords: List[KeywordItem] = Field(..., description="关键词列表")


class KeywordResponse(BaseModel):
    """关键词响应模型"""
    code: int = Field(..., description="响应码", example=200)
    message: str = Field(..., description="响应消息", example="ok")
    topic_id: int = Field(..., description="主题ID", example=1)
    data: List[KeywordItem] = Field(..., description="关键词数据列表")


class EventSummaryItem(BaseModel):
    """单个事件摘要项"""
    event_id: str = Field(..., description="事件ID", example="001_01")
    event_time: str = Field(..., description="事件时间", example="2025-09-25")
    event_description: str = Field(..., description="事件描述", example="苹果宣布iPhone15销量突破1000万台")
    is_warning: bool = Field(default=False, description="是否为未来事件警告", example=False)
    is_related_china: bool = Field(default=False, description="该事件是否涉华", example=False)
    location: Optional[str] = Field(default=None, description="提取的地点名称", example="日本")
    coordinates: Optional[Dict[str, float]] = Field(default=None, description="地点坐标（经纬度）", example={"lo": 139.6917, "la": 35.6895})


class EventSummaryResponse(BaseModel):
    """事件摘要响应模型"""
    code: int = Field(..., description="状态码", example=200)
    message: str = Field(..., description="状态消息", example="ok")
    data: Dict[str, Any] = Field(..., description="事件摘要数据，包含event_summary、labels、emotion、is_related_china、hot_words等字段")


class BatchEventSummaryItem(BaseModel):
    """批量处理中的单个新闻项"""
    id: str = Field(..., description="文档ID")
    event_summary: List[EventSummaryItem] = Field(..., description="事件摘要列表")
    labels: List[str] = Field(..., description="标签列表", example=["科技"])
    emotion: str = Field(..., description="情感倾向", example="正向")
    is_related_china: bool = Field(..., description="是否涉华", example=True)


class BatchEventSummaryResponse(BaseModel):
    """批量事件摘要响应模型"""
    code: int = Field(..., description="状态码", example=200)
    message: str = Field(..., description="状态消息", example="ok")
    data: List[Dict[str, Any]] = Field(..., description="批量事件摘要数据")


class BatchEventSummaryRequest(BaseModel):
    """批量事件摘要请求模型"""
    items: List[EventSummaryRequest] = Field(..., description="待处理的新闻列表")


class TranslateRequest(BaseModel):
    """翻译请求模型"""
    content: str = Field(..., description="待翻译的内容", example="Apple announced iPhone15 sales exceeded 10 million units.")


class TranslateResponse(BaseModel):
    """翻译响应模型"""
    code: int = Field(..., description="状态码", example=200)
    message: str = Field(..., description="状态消息", example="ok")
    data: Dict[str, str] = Field(..., description="翻译结果", example={"original": "Apple announced...", "translated": "苹果公司宣布..."})


class EventSummaryProcessor:
    """基于DSPy的事件摘要处理器"""
    
    def __init__(self):
        # 延迟导入DSPy模块，避免启动时的依赖问题
        try:
            from event_summary_dspy import EventSummaryModule
            self.dspy_module = EventSummaryModule()
            logger.info("DSPy模块导入成功")
        except Exception as e:
            logger.error(f"DSPy模块导入失败: {e}")
            self.dspy_module = None
        
        self.executor = ThreadPoolExecutor(max_workers=settings.max_workers)
        logger.info(f"DSPy事件摘要处理器初始化完成，最大并发数: {settings.max_workers}")
    
    def _process_single_news_sync(self, request: EventSummaryRequest) -> Dict[str, Any]:
        """同步处理单条新闻（用于线程池）"""
        start_time = time.time()
        logger.info(f"开始处理新闻 {request.id}: {request.title[:50]}...")
        
        try:
            # 检查DSPy模块是否可用
            if self.dspy_module is None:
                raise Exception("DSPy模块未正确初始化")
            
            # 使用DSPy模块处理
            result = self.dspy_module(
                news_id=request.id,
                news_title=request.title,
                news_pub_time=request.pub_time,
                news_content=request.content
            )


            logger.info(f"大模型返回结果================>: {result}")
            
            processing_time = time.time() - start_time
            logger.info(f"完成处理新闻 {request.id}, 耗时: {processing_time:.2f}秒, 提取事件数: {len(result.event_summary)}")
            
            # 时间标准化处理
            if time_service:
                try:
                    # 将事件转换为字典格式进行时间标准化
                    events_dict = [
                        {
                            "event_id": event.event_id,
                            "event_time": event.event_time,
                            "event_description": event.event_description,
                            "is_warning": event.is_warning,
                            "is_related_china": event.is_related_china
                        }
                        for event in result.event_summary
                    ]
                    
                    # 批量标准化时间
                    standardized_events = time_service.standardize_event_times(events_dict, request.pub_time)
                    
                    # 更新事件时间
                    for i, event in enumerate(result.event_summary):
                        if i < len(standardized_events):
                            standardized_time = standardized_events[i].get("event_time")
                            if standardized_time and standardized_time != event.event_time:
                                logger.info(f"事件时间标准化: {event.event_id} {event.event_time} -> {standardized_time}")
                                event.event_time = standardized_time
                    
                except Exception as time_error:
                    logger.error(f"时间标准化处理异常: {time_error}")
            
            # 存储热词到Redis
            if redis_service and result.hot_words:
                try:
                    # redis_result = redis_service.store_hot_words(result.hot_words)
                    # if redis_result.get("success"):
                    #     logger.info(f"热词存储成功: {redis_result.get('message')}")
                    # else:
                    #     logger.warning(f"热词存储失败: {redis_result.get('message')}")
                    pass
                except Exception as redis_error:
                    logger.error(f"Redis热词存储异常: {redis_error}")
            
            # 处理Kafka预警推送
            if kafka_service:
                try:
                    # 处理每个事件的预警
                    for event in result.event_summary:
                        # 预警条件：事件是未来事件 OR 事件涉华
                        if event.is_warning or event.is_related_china:
                            # 发送预警消息
                            success = kafka_service.process_event_warning(
                                event_data={
                                    "event_id": event.event_id,
                                    "event_time": event.event_time,
                                    "event_description": event.event_description,
                                    "is_warning": event.is_warning,
                                    "is_related_china": event.is_related_china
                                },
                                news_id=request.id,
                                news_title=request.title,
                                news_pub_time=request.pub_time,
                                news_content=request.content,
                                is_news_related_china=event.is_related_china
                            )
                            
                            if success:
                                logger.info(f"Kafka预警推送成功: {event.event_id} (未来事件:{event.is_warning}, 事件涉华:{event.is_related_china})")
                            else:
                                logger.warning(f"Kafka预警推送失败: {event.event_id}")
                except Exception as kafka_error:
                    logger.error(f"Kafka预警推送异常: {kafka_error}")
            
            # 转换数据格式，并添加地点和坐标信息
            enriched_events = []
            for event in result.event_summary:
                event_dict = {
                    "event_id": event.event_id,
                    "event_time": event.event_time,
                    "event_description": event.event_description,
                    "is_warning": event.is_warning,
                    # "is_related_china": event.is_related_china
                }

                # 尝试提取地点和坐标
                if location_service and geocoding_service and event.event_description:
                    logger.debug(f"尝试提取地点信息: event_id={event.event_id}, description={event.event_description[:50]}...")
                    try:
                        # 提取地点
                        location = location_service.forward(event.event_description)

                        if location and location.strip():
                            event_dict["location"] = location

                            # 查询坐标
                            coordinates = geocoding_service.get_coordinates(location)
                            if coordinates:
                                event_dict["coordinates"] = coordinates
                                logger.debug(f"为事件 {event.event_id} 添加地点信息: {location}, 坐标: {coordinates}")
                    except Exception as loc_error:
                        logger.warning(f"提取地点失败: event_id={event.event_id}, error={loc_error}")

                enriched_events.append(event_dict)

            return {
                "id": result.id,
                "event_summary": enriched_events,
                "labels": result.labels,
                "emotion": result.emotion,
                "is_related_china": result.is_related_china,
                "hot_words": result.hot_words
            }
        except Exception as e:
            processing_time = time.time() - start_time
            logger.error(f"处理新闻 {request.id} 失败，耗时: {processing_time:.2f}秒, 错误: {e}")
            return {
                "id": request.id,
                "event_summary": [],
                "labels": [],
                "emotion": "中立",
                "is_related_china": False,
                "hot_words": []
            }
    
    async def process_single_news(self, request: EventSummaryRequest) -> Dict[str, Any]:
        """异步处理单条新闻"""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(self.executor, self._process_single_news_sync, request)
    
    async def process_batch_news(self, requests: List[EventSummaryRequest]) -> List[Dict[str, Any]]:
        """批量处理新闻，支持真正的并发"""
        batch_start_time = time.time()
        logger.info(f"开始批量处理 {len(requests)} 条新闻")
        
        # 创建并发任务
        tasks = [self.process_single_news(request) for request in requests]
        logger.info(f"创建了 {len(tasks)} 个并发任务")
        
        # 并发执行
        logger.info("开始并发执行DSPy请求...")
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # 处理异常结果
        processed_results = []
        success_count = 0
        error_count = 0
        
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(f"处理新闻 {requests[i].id} 时发生异常: {result}")
                processed_results.append({
                    "id": requests[i].id,
                    "event_summary": [],
                    "labels": [],
                    "emotion": "中立",
                    "is_related_china": False,
                    "hot_words": []
                })
                error_count += 1
            else:
                processed_results.append(result)
                success_count += 1
        
        batch_time = time.time() - batch_start_time
        logger.info(f"批量处理完成 - 总数: {len(requests)}, 成功: {success_count}, 失败: {error_count}, 总耗时: {batch_time:.2f}秒")
        
        return processed_results


# 创建处理器实例
processor = EventSummaryProcessor()


@app.get("/", summary="根路径", tags=["基础"])
async def root():
    """API根路径，返回欢迎信息"""
    return {
        "message": "欢迎使用事件摘要API - DSPy版本",
        "docs": "/docs" if settings.enable_docs else None,
        "redoc": "/redoc" if settings.enable_redoc else None,
        "version": settings.api_version,
        "environment": settings.environment,
        "framework": "DSPy"
    }


@app.get("/config", summary="获取配置信息", tags=["基础"])
async def get_config():
    """获取当前配置信息（不包含敏感信息）"""
    return {
        "api_version": settings.api_version,
        "environment": settings.environment,
        "framework": "DSPy",
        "dspy_model": settings.dspy_model,
        "dspy_api_base": settings.dspy_api_base,
        "max_workers": settings.max_workers,
        "max_batch_size": settings.max_batch_size,
        "swagger_ui_version": settings.swagger_ui_version,
        "redoc_version": settings.redoc_version,
        "use_local_static": USE_LOCAL_STATIC
    }


@app.get("/health", summary="健康检查", tags=["基础"])
async def health():
    """健康检查端点"""
    return {"status": "healthy", "framework": "DSPy"}


@app.post(
    "/event-summary",
    response_model=EventSummaryResponse,
    summary="生成事件摘要",
    tags=["事件摘要"],
    description="对单条新闻生成事件摘要，提取事件时间和描述"
)
async def generate_event_summary(request: EventSummaryRequest):
    """
    生成事件摘要接口
    
    Args:
        request: 事件摘要请求，包含新闻ID、标题、内容和发布时间
        
    Returns:
        事件摘要结果
    """
    start_time = time.time()
    logger.info(f"收到单条新闻事件摘要请求 - ID: {request.id}, 标题: {request.title[:50]}...")
    
    try:
        result = await processor.process_single_news(request)
        
        total_time = time.time() - start_time
        logger.info(f"单条新闻事件摘要请求完成 - ID: {request.id}, 总耗时: {total_time:.2f}秒")
        
        return EventSummaryResponse(
            code=200,
            message="ok",
            data=result
        )
    except Exception as e:
        total_time = time.time() - start_time
        logger.error(f"生成事件摘要失败 - ID: {request.id}, 耗时: {total_time:.2f}秒, 错误: {e}")
        return EventSummaryResponse(
            code=500,
            message="failed",
            data={
                "id": request.id,
                "event_summary": [],
                "labels": [],
                "emotion": "中立",
                "is_related_china": False
            }
        )


@app.post(
    "/batch-event-summary",
    response_model=BatchEventSummaryResponse,
    summary="批量生成事件摘要",
    tags=["事件摘要"],
    description="批量生成多个新闻的事件摘要，支持并发处理"
)
async def batch_generate_event_summary(request: BatchEventSummaryRequest):
    """
    批量生成事件摘要接口
    
    Args:
        request: 批量事件摘要请求，包含多个新闻项
        
    Returns:
        批量事件摘要结果
    """
    start_time = time.time()
    logger.info(f"收到批量新闻事件摘要请求 - 数量: {len(request.items)}")
    
    try:
        if not request.items:
            raise HTTPException(status_code=400, detail="新闻列表不能为空")
        
        # 验证批量大小
        if len(request.items) > settings.max_batch_size:
            raise HTTPException(
                status_code=400,
                detail=f"批量请求数量超过限制（最大{settings.max_batch_size}项）"
            )
        
        # 记录请求详情
        for i, item in enumerate(request.items):
            logger.info(f"批量请求项 {i+1}/{len(request.items)} - ID: {item.id}, 标题: {item.title[:50]}...")
        
        results = await processor.process_batch_news(request.items)
        
        # 处理批量Kafka预警推送
        if kafka_service:
            try:
                stats = kafka_service.process_batch_warnings(results, request.items)
                logger.info(f"批量Kafka预警处理完成: {stats}")
            except Exception as kafka_error:
                logger.error(f"批量Kafka预警推送异常: {kafka_error}")
        
        total_time = time.time() - start_time
        logger.info(f"批量新闻事件摘要请求完成 - 数量: {len(request.items)}, 总耗时: {total_time:.2f}秒")
        
        return BatchEventSummaryResponse(
            code=200,
            message="ok",
            data=results
        )
    except HTTPException:
        raise
    except Exception as e:
        total_time = time.time() - start_time
        logger.error(f"批量生成事件摘要失败 - 数量: {len(request.items)}, 耗时: {total_time:.2f}秒, 错误: {e}")
        return BatchEventSummaryResponse(
            code=500,
            message="failed",
            data=[]
        )


# Redis热词统计API端点
@app.get(
    "/hot-words/stats/{word}",
    summary="获取热词统计",
    tags=["热词统计"],
    description="获取指定热词在Redis中的统计信息"
)
async def get_hot_word_stats(word: str):
    """
    获取热词统计信息
    
    Args:
        word: 热词
        
    Returns:
        热词统计信息
    """
    if not redis_service:
        raise HTTPException(status_code=503, detail="Redis服务不可用")
    
    try:
        stats = redis_service.get_hot_word_stats(word)
        return {
            "code": 200,
            "message": "ok",
            "data": stats
        }
    except Exception as e:
        logger.error(f"获取热词统计失败: {e}")
        raise HTTPException(status_code=500, detail=f"获取热词统计失败: {str(e)}")


@app.get(
    "/hot-words/top",
    summary="获取热门热词排行榜",
    tags=["热词统计"],
    description="获取Redis中热门热词排行榜"
)
async def get_top_hot_words(limit: int = 10):
    """
    获取热门热词排行榜
    
    Args:
        limit: 返回数量限制，默认10个
        
    Returns:
        热门热词列表
    """
    if not redis_service:
        raise HTTPException(status_code=503, detail="Redis服务不可用")
    
    try:
        top_words = redis_service.get_top_hot_words(limit)
        return {
            "code": 200,
            "message": "ok",
            "data": {
                "hot_words": top_words,
                "total": len(top_words)
            }
        }
    except Exception as e:
        logger.error(f"获取热门热词失败: {e}")
        raise HTTPException(status_code=500, detail=f"获取热门热词失败: {str(e)}")


@app.delete(
    "/hot-words/{word}",
    summary="删除指定热词",
    tags=["热词统计"],
    description="从Redis中删除指定的热词及其统计数据"
)
async def delete_hot_word(word: str):
    """
    删除指定的热词
    
    Args:
        word: 要删除的热词
        
    Returns:
        删除结果
    """
    if not redis_service:
        raise HTTPException(status_code=503, detail="Redis服务不可用")
    
    try:
        result = redis_service.delete_hot_word(word)
        return {
            "code": 200,
            "message": "ok",
            "data": result
        }
    except Exception as e:
        logger.error(f"删除热词失败: {e}")
        raise HTTPException(status_code=500, detail=f"删除热词失败: {str(e)}")


@app.post(
    "/hot-words/cleanup",
    summary="清理过期热词",
    tags=["热词统计"],
    description="清理Redis中过期的热词key"
)
async def cleanup_expired_hot_words():
    """
    清理过期的热词key
    
    Returns:
        清理结果
    """
    if not redis_service:
        raise HTTPException(status_code=503, detail="Redis服务不可用")
    
    try:
        result = redis_service.cleanup_expired_keys()
        return {
            "code": 200,
            "message": "ok",
            "data": result
        }
    except Exception as e:
        logger.error(f"清理过期热词失败: {e}")
        raise HTTPException(status_code=500, detail=f"清理过期热词失败: {str(e)}")


# 关联词推荐接口
@app.post(
    "/related-words",
    response_model=KeywordResponse,
    summary="关联词推荐",
    tags=["词汇推荐"],
    description="根据输入的关键词推荐相关的关联词"
)
async def get_related_words(request: KeywordRequest):
    """
    关联词推荐接口
    
    Args:
        request: 关键词请求，包含主题ID和关键词列表
        
    Returns:
        关联词推荐结果
    """
    if not redis_service:
        raise HTTPException(status_code=503, detail="Redis服务不可用")
    
    try:
        related_words = []
        
        # 遍历输入的关键词，查找关联词
        for keyword in request.keywords:
            word = keyword.words.strip()
            if not word:
                continue
            
            # 在Redis中查找关联词 (rw:前缀)
            related_key = f"rw:{word}"
            related_data = redis_service._get_sync_client().get(related_key)
            
            if related_data:
                try:
                    data = json.loads(related_data)
                    related_words.append(KeywordItem(
                        words=word,
                        count=keyword.count
                    ))
                except json.JSONDecodeError:
                    # 如果解析失败，仍然添加该词
                    related_words.append(KeywordItem(
                        words=word,
                        count=keyword.count
                    ))
        
        logger.info(f"关联词推荐完成 - 主题ID: {request.topic_id}, 找到关联词: {len(related_words)} 个")
        
        return KeywordResponse(
            code=200,
            message="ok",
            topic_id=request.topic_id,
            data=related_words
        )
        
    except Exception as e:
        logger.error(f"关联词推荐失败: {e}")
        raise HTTPException(status_code=500, detail=f"关联词推荐失败: {str(e)}")


# 新词发现接口
@app.post(
    "/new-words",
    response_model=KeywordResponse,
    summary="新词发现",
    tags=["词汇推荐"],
    description="根据输入的关键词发现新词（不在词表中的词汇）"
)
async def get_new_words(request: KeywordRequest):
    """
    新词发现接口
    
    Args:
        request: 关键词请求，包含主题ID和关键词列表
        
    Returns:
        新词发现结果（不在词表中的词汇）
    """
    if not redis_service:
        raise HTTPException(status_code=503, detail="Redis服务不可用")
    
    try:
        new_words = []
        redis_client = redis_service._get_sync_client()
        
        # 遍历输入的关键词，查找新词
        for keyword in request.keywords:
            word = keyword.words.strip()
            if not word:
                continue
            
            # 检查词汇是否在词表中（新词表nw:和关联词表rw:）
            new_word_key = f"nw:{word}"
            related_word_key = f"rw:{word}"
            
            # 如果词汇既不在新词表中，也不在关联词表中，则认为是新词
            new_word_exists = redis_client.exists(new_word_key)
            related_word_exists = redis_client.exists(related_word_key)
            
            if not new_word_exists and not related_word_exists:
                # 这是一个新词，添加到结果中
                new_words.append(KeywordItem(
                    words=word,
                    count=keyword.count
                ))
                logger.debug(f"发现新词: {word}")
            else:
                logger.debug(f"词汇已存在词表中: {word}")
        
        logger.info(f"新词发现完成 - 主题ID: {request.topic_id}, 找到新词: {len(new_words)} 个")
        
        return KeywordResponse(
            code=200,
            message="ok",
            topic_id=request.topic_id,
            data=new_words
        )
        
    except Exception as e:
        logger.error(f"新词发现失败: {e}")
        raise HTTPException(status_code=500, detail=f"新词发现失败: {str(e)}")


if __name__ == "__main__":
    # 打印配置信息
    logger.info("=" * 60)
    logger.info("🚀 事件摘要API服务启动 - DSPy版本")
    logger.info("=" * 60)
    logger.info(f"环境: {settings.environment}")
    logger.info(f"日志级别: {settings.log_level}")
    logger.info(f"服务地址: {settings.api_host}:{settings.api_port}")
    logger.info(f"最大并发数: {settings.max_workers}")
    logger.info(f"最大批量大小: {settings.max_batch_size}")
    logger.info(f"DSPy模型: {settings.dspy_model}")
    logger.info(f"DSPy API: {settings.dspy_api_base}")
    logger.info(f"Redis服务: {settings.redis_host}:{settings.redis_port}/{settings.redis_hot_words_db}")
    if settings.kafka_topic:
        logger.info(f"Kafka服务: {settings.kafka_clusters} -> {settings.kafka_topic}")
    else:
        logger.info("Kafka服务: 未配置")
    logger.info(f"时间标准化服务: {settings.time_standardization_url}")
    logger.info(f"请求超时: {settings.request_timeout}秒")
    logger.info("=" * 60)
    
    # 启动服务
    uvicorn.run(
        "main_dspy:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=settings.debug,
        log_level=settings.log_level.lower()
    )
