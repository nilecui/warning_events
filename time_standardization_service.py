"""
时间标准化服务
"""
import httpx
import logging
from typing import Optional
from datetime import datetime

logger = logging.getLogger(__name__)


class TimeStandardizationService:
    """时间标准化服务客户端"""

    def __init__(self, api_base_url: str, timeout: int = 30):
        """
        初始化时间标准化服务

        Args:
            api_base_url: API基础URL
            timeout: 请求超时时间(秒)
        """
        self.api_base_url = api_base_url.rstrip('/')
        self.timeout = timeout
        logger.info(f"时间标准化服务初始化: {self.api_base_url}")

    def standardize_time(self, text: str, reference_time: Optional[str] = None) -> Optional[str]:
        """
        标准化时间文本

        Args:
            text: 包含时间信息的文本
            reference_time: 参考时间，默认为当前时间

        Returns:
            标准化后的时间字符串，格式为 YYYY-MM-DD HH:MM:SS
        """
        if not text:
            return None

        try:
            # 如果没有提供参考时间，使用当前时间
            if not reference_time:
                reference_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            # 调用时间标准化API
            with httpx.Client(timeout=self.timeout) as client:
                response = client.post(
                    f"{self.api_base_url}/standardize",
                    json={
                        "text": text,
                        "reference_time": reference_time
                    }
                )

                if response.status_code == 200:
                    result = response.json()
                    standardized_time = result.get("standardized_time")
                    if standardized_time:
                        logger.debug(f"时间标准化成功: {text} -> {standardized_time}")
                        return standardized_time
                    else:
                        logger.warning(f"时间标准化返回空结果: {text}")
                        return None
                else:
                    logger.error(f"时间标准化API请求失败: status={response.status_code}, text={text}")
                    return None

        except Exception as e:
            logger.error(f"时间标准化异常: {e}, text={text}")
            return None

    def standardize_event_time(self, event_description: str, pub_time: str) -> Optional[str]:
        """
        标准化事件时间

        Args:
            event_description: 事件描述
            pub_time: 发布时间

        Returns:
            标准化后的事件时间
        """
        return self.standardize_time(event_description, pub_time)


def init_time_service(api_base_url: str, timeout: int = 30) -> TimeStandardizationService:
    """
    初始化时间标准化服务

    Args:
        api_base_url: API基础URL
        timeout: 请求超时时间

    Returns:
        TimeStandardizationService实例
    """
    return TimeStandardizationService(api_base_url, timeout)
