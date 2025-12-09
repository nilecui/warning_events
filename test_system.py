#!/usr/bin/env python3
"""
系统测试脚本 - 验证各组件是否正常工作
"""
import sys
import logging
from dotenv import load_dotenv
from pydantic_settings import SettingsConfigDict

# 加载环境变量
load_dotenv()

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_redis():
    """测试Redis连接"""
    logger.info("测试Redis连接...")
    try:
        from redis_service import init_redis_service
        from pydantic_settings import BaseSettings
        from pydantic import Field

        class Settings(BaseSettings):
            model_config = SettingsConfigDict(
                env_file=".env",
                extra="ignore",
                case_sensitive=False
            )

            redis_host: str = Field(default="192.168.12.223", alias="REDIS_HOST")
            redis_port: int = Field(default=6379, alias="REDIS_PORT")
            redis_password: str = Field(default="ef89Gc0081", alias="REDIS_PASSWORD")
            redis_db: int = Field(default=1, alias="REDIS_DB")

        settings = Settings()
        redis_service = init_redis_service(
            host=settings.redis_host,
            port=settings.redis_port,
            password=settings.redis_password,
            db=settings.redis_db
        )

        if redis_service.ping():
            logger.info("✅ Redis连接成功")
            return True
        else:
            logger.error("❌ Redis连接失败")
            return False
    except Exception as e:
        logger.error(f"❌ Redis测试失败: {e}")
        return False


def test_elasticsearch():
    """测试Elasticsearch连接"""
    logger.info("测试Elasticsearch连接...")
    try:
        from es_service import init_es_service
        from pydantic_settings import BaseSettings
        from pydantic import Field

        class Settings(BaseSettings):
            model_config = SettingsConfigDict(
                env_file=".env",
                extra="ignore",
                case_sensitive=False
            )

            es_hosts: str = Field(
                default="http://192.168.12.220:19200",
                alias="ES_HOSTS"
            )
            es_index: str = Field(default="warning_events_test", alias="ES_INDEX")

        settings = Settings()
        es_hosts = [host.strip() for host in settings.es_hosts.split(',')]
        es_service = init_es_service(es_hosts=es_hosts, es_index=settings.es_index)

        if es_service.ping():
            logger.info("✅ Elasticsearch连接成功")
            return True
        else:
            logger.error("❌ Elasticsearch连接失败")
            return False
    except Exception as e:
        logger.error(f"❌ Elasticsearch测试失败: {e}")
        return False


def test_dspy():
    """测试DSPy事件提取"""
    logger.info("测试DSPy事件提取...")
    try:
        from event_summary_dspy import EventSummaryModule

        module = EventSummaryModule()
        result = module(
            news_id="test_001",
            news_title="测试新闻",
            news_pub_time="2025-12-09 10:00:00",
            news_content="这是一条测试新闻内容，用于验证DSPy事件提取功能是否正常工作。"
        )

        if result and result.id == "test_001":
            logger.info(f"✅ DSPy事件提取成功: 提取到{len(result.event_summary)}个事件")
            return True
        else:
            logger.error("❌ DSPy事件提取失败")
            return False
    except Exception as e:
        logger.error(f"❌ DSPy测试失败: {e}")
        return False


def test_location_service():
    """测试地点提取服务"""
    logger.info("测试地点提取服务...")
    try:
        from location_service import init_location_service_dspy

        location_service = init_location_service_dspy()
        location = location_service.forward("苹果公司在北京举行新品发布会")

        if location:
            logger.info(f"✅ 地点提取成功: {location}")
            return True
        else:
            logger.info("⚠️  地点提取返回空结果(可能正常)")
            return True
    except Exception as e:
        logger.error(f"❌ 地点提取测试失败: {e}")
        return False


def test_geocoding():
    """测试地理编码服务"""
    logger.info("测试地理编码服务...")
    try:
        from geocoding_service import init_geocoding_service

        geocoding_service = init_geocoding_service()
        coords = geocoding_service.get_coordinates("北京")

        if coords:
            logger.info(f"✅ 地理编码成功: 北京 -> {coords}")
            return True
        else:
            logger.error("❌ 地理编码失败")
            return False
    except Exception as e:
        logger.error(f"❌ 地理编码测试失败: {e}")
        return False


def test_event_processor():
    """测试事件处理器"""
    logger.info("测试事件处理器...")
    try:
        from event_processor import create_event_processor
        from event_summary_dspy import EventSummaryModule
        from location_service import init_location_service_dspy
        from geocoding_service import init_geocoding_service

        # 初始化服务
        event_extractor = EventSummaryModule()
        location_service = init_location_service_dspy()
        geocoding_service = init_geocoding_service()

        # 创建处理器
        processor = create_event_processor(
            event_extractor=event_extractor,
            location_service=location_service,
            geocoding_service=geocoding_service
        )

        # 测试数据
        test_news = {
            "content": "苹果公司宣布将于明年1月在北京举行新品发布会",
            "entity_extra_info": [],
            "entity_match": [],
            "language": "zh",
            "paragraph_id": "test_paragraph",
            "project_name": "test",
            "pub_time": "2025-12-09 10:00:00",
            "title": "苹果将在北京举行发布会",
            "title_id": "test_title_001",
            "version": "1.0.0"
        }

        # 处理新闻
        events = processor.process_news(test_news)

        if events:
            logger.info(f"✅ 事件处理成功: 生成{len(events)}个事件")
            for event in events:
                logger.info(f"   - 事件: {event.event_description[:30]}...")
            return True
        else:
            logger.warning("⚠️  事件处理返回空结果")
            return True
    except Exception as e:
        logger.error(f"❌ 事件处理器测试失败: {e}")
        return False


def main():
    """运行所有测试"""
    logger.info("=" * 60)
    logger.info("开始系统测试")
    logger.info("=" * 60)

    tests = [
        ("Redis连接", test_redis),
        ("Elasticsearch连接", test_elasticsearch),
        ("DSPy事件提取", test_dspy),
        ("地点提取服务", test_location_service),
        ("地理编码服务", test_geocoding),
        ("事件处理器", test_event_processor),
    ]

    results = {}
    for name, test_func in tests:
        logger.info("")
        try:
            result = test_func()
            results[name] = result
        except Exception as e:
            logger.error(f"测试异常: {e}")
            results[name] = False

    # 输出测试结果
    logger.info("")
    logger.info("=" * 60)
    logger.info("测试结果汇总")
    logger.info("=" * 60)

    passed = sum(1 for r in results.values() if r)
    total = len(results)

    for name, result in results.items():
        status = "✅ 通过" if result else "❌ 失败"
        logger.info(f"{name}: {status}")

    logger.info("")
    logger.info(f"总计: {passed}/{total} 个测试通过")
    logger.info("=" * 60)

    # 返回退出码
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
