"""
预警事件查询API - FastAPI应用
"""
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html, get_redoc_html
from fastapi.staticfiles import StaticFiles
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field
from typing import Optional
from datetime import date
import logging
from dotenv import load_dotenv

from models import EventQueryParams, EventQueryResponse, WarningEvent
from es_service import init_es_service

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


if __name__ == "__main__":
    import uvicorn

    logger.info(f"启动预警事件查询API: {settings.api_host}:{settings.api_port}")
    uvicorn.run(
        "main:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=settings.debug
    )
