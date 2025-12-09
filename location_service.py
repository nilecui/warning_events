"""
地点提取服务 - DSPy实现
"""
import dspy
import logging
from typing import Optional
from pydantic_settings import BaseSettings, SettingsConfigDict
from dotenv import load_dotenv
from pydantic import Field

load_dotenv()

logger = logging.getLogger(__name__)


class Settings(BaseSettings):
    """DSPy配置"""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False
    )

    dspy_model: str = Field(default="openai/qwen3-4b-instruct", alias="DSPY_MODEL")
    dspy_api_key: str = Field(default="empty", alias="DSPY_API_KEY")
    dspy_api_base: str = Field(default="http://192.168.12.225:8583/v1", alias="DSPY_API_BASE")
    dspy_temperature: float = Field(default=0.2, alias="DSPY_TEMPERATURE")


# 配置DSPy
settings = Settings()
try:
    lm = dspy.LM(
        model=settings.dspy_model,
        api_key=settings.dspy_api_key,
        api_base=settings.dspy_api_base,
        temperature=settings.dspy_temperature
    )
    dspy.configure(lm=lm)
    logger.info(f"✅ DSPy LM配置成功: model={settings.dspy_model}")
except Exception as e:
    logger.error(f"❌ DSPy LM配置失败: {e}")
    raise


class LocationExtractorSignature(dspy.Signature):
    """地点提取签名"""
    event_description: str = dspy.InputField(desc="事件描述文本")
    location: str = dspy.OutputField(desc="提取的地点名称，只返回一个主要地点，如果没有地点则返回空字符串")


class LocationExtractorModule(dspy.Module):
    """地点提取模块"""

    def __init__(self):
        super().__init__()
        self.predictor = dspy.Predict(LocationExtractorSignature)

    def forward(self, event_description: str) -> Optional[str]:
        """
        提取地点

        Args:
            event_description: 事件描述

        Returns:
            地点名称
        """
        if not event_description or not event_description.strip():
            return None

        try:
            result = self.predictor(event_description=event_description)
            location = result.location.strip() if hasattr(result, 'location') else None

            if location and location.lower() not in ['无', 'none', 'null', '']:
                logger.debug(f"地点提取成功: {event_description[:50]}... -> {location}")
                return location
            else:
                logger.debug(f"未提取到地点: {event_description[:50]}...")
                return None
        except Exception as e:
            logger.error(f"地点提取失败: {e}, event_description={event_description[:50]}...")
            return None


# 全局实例
_location_extractor = None


def init_location_service_dspy() -> LocationExtractorModule:
    """
    初始化地点提取服务（DSPy版本）

    Returns:
        LocationExtractorModule实例
    """
    global _location_extractor
    if _location_extractor is None:
        _location_extractor = LocationExtractorModule()
        logger.info("✅ DSPy地点提取服务初始化成功")
    return _location_extractor


def get_location_service() -> LocationExtractorModule:
    """
    获取地点提取服务实例

    Returns:
        LocationExtractorModule实例
    """
    if _location_extractor is None:
        return init_location_service_dspy()
    return _location_extractor
