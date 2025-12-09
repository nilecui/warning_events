"""
地理编码服务 - 坐标查询和缓存
"""
import httpx
import logging
from typing import Optional, Dict
from redis_service import RedisService

logger = logging.getLogger(__name__)


class GeocodingService:
    """地理编码服务，使用Redis缓存坐标查询结果"""

    def __init__(
        self,
        redis_service: Optional[RedisService] = None,
        api_url: Optional[str] = None,
        timeout: int = 10
    ):
        """
        初始化地理编码服务

        Args:
            redis_service: Redis服务实例（用于缓存）
            api_url: 地理编码API的URL（可选）
            timeout: 请求超时时间(秒)
        """
        self.redis_service = redis_service
        self.api_url = api_url
        self.timeout = timeout
        self.cache_prefix = "geocoding:"
        self.cache_ttl = 86400 * 30  # 30天缓存

        logger.info("地理编码服务初始化完成")

    def get_coordinates(self, location: str) -> Optional[Dict[str, float]]:
        """
        获取地点的坐标

        Args:
            location: 地点名称

        Returns:
            坐标字典 {"lo": 经度, "la": 纬度} 或 None
        """
        if not location or not location.strip():
            return None

        location = location.strip()

        # 先从Redis缓存中查找
        if self.redis_service:
            cache_key = f"{self.cache_prefix}{location}"
            try:
                cached_coords = self.redis_service.get_json(cache_key)
                if cached_coords:
                    logger.debug(f"从缓存获取坐标: {location} -> {cached_coords}")
                    return cached_coords
            except Exception as e:
                logger.warning(f"从Redis缓存获取坐标失败: {e}")

        # 如果配置了API，则调用API获取坐标
        if self.api_url:
            try:
                coordinates = self._fetch_from_api(location)
                if coordinates:
                    # 缓存结果
                    self._cache_coordinates(location, coordinates)
                    return coordinates
            except Exception as e:
                logger.error(f"从API获取坐标失败: location={location}, error={e}")

        # 使用静态地点库（简化版，实际应该使用更完整的数据库）
        static_coords = self._get_static_coordinates(location)
        if static_coords:
            # 缓存结果
            self._cache_coordinates(location, static_coords)
            return static_coords

        logger.debug(f"未找到地点坐标: {location}")
        return None

    def _fetch_from_api(self, location: str) -> Optional[Dict[str, float]]:
        """
        从API获取坐标

        Args:
            location: 地点名称

        Returns:
            坐标字典
        """
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.get(
                    self.api_url,
                    params={"location": location}
                )
                if response.status_code == 200:
                    data = response.json()
                    if data.get("success"):
                        coords = data.get("coordinates")
                        if coords and "lo" in coords and "la" in coords:
                            logger.debug(f"从API获取坐标成功: {location} -> {coords}")
                            return coords
        except Exception as e:
            logger.error(f"API请求失败: {e}")

        return None

    def _get_static_coordinates(self, location: str) -> Optional[Dict[str, float]]:
        """
        从静态数据获取坐标

        Args:
            location: 地点名称

        Returns:
            坐标字典
        """
        # 简化版静态地点库（实际应该使用更完整的数据库）
        static_locations = {
            "北京": {"lo": 116.4074, "la": 39.9042},
            "上海": {"lo": 121.4737, "la": 31.2304},
            "广州": {"lo": 113.2644, "la": 23.1291},
            "深圳": {"lo": 114.0579, "la": 22.5431},
            "成都": {"lo": 104.0668, "la": 30.5728},
            "杭州": {"lo": 120.1551, "la": 30.2741},
            "重庆": {"lo": 106.5516, "la": 29.5630},
            "武汉": {"lo": 114.3055, "la": 30.5931},
            "西安": {"lo": 108.9398, "la": 34.3416},
            "天津": {"lo": 117.2010, "la": 39.0842},
            "南京": {"lo": 118.7969, "la": 32.0603},
            "苏州": {"lo": 120.5954, "la": 31.2989},
            "长沙": {"lo": 112.9388, "la": 28.2282},
            "郑州": {"lo": 113.6254, "la": 34.7466},
            "济南": {"lo": 117.1205, "la": 36.6519},
            "青岛": {"lo": 120.3826, "la": 36.0671},
            "太原": {"lo": 112.5489, "la": 37.8706},
            "东京": {"lo": 139.6917, "la": 35.6895},
            "纽约": {"lo": -74.0060, "la": 40.7128},
            "伦敦": {"lo": -0.1276, "la": 51.5074},
            "巴黎": {"lo": 2.3522, "la": 48.8566},
            "莫斯科": {"lo": 37.6173, "la": 55.7558},
            "新加坡": {"lo": 103.8198, "la": 1.3521},
            "首尔": {"lo": 126.9780, "la": 37.5665},
            "悉尼": {"lo": 151.2093, "la": -33.8688},
            "柏林": {"lo": 13.4050, "la": 52.5200},
            "罗马": {"lo": 12.4964, "la": 41.9028},
            "马德里": {"lo": -3.7038, "la": 40.4168},
            "华盛顿": {"lo": -77.0369, "la": 38.9072},
            "洛杉矶": {"lo": -118.2437, "la": 34.0522},
            "旧金山": {"lo": -122.4194, "la": 37.7749},
            "多伦多": {"lo": -79.3832, "la": 43.6532},
            "温哥华": {"lo": -123.1207, "la": 49.2827},
            "墨尔本": {"lo": 144.9631, "la": -37.8136},
            "香港": {"lo": 114.1694, "la": 22.3193},
            "台北": {"lo": 121.5654, "la": 25.0330},
            "曼谷": {"lo": 100.5018, "la": 13.7563},
            "新德里": {"lo": 77.2090, "la": 28.6139},
            "孟买": {"lo": 72.8777, "la": 19.0760},
            "迪拜": {"lo": 55.2708, "la": 25.2048},
            "伊斯坦布尔": {"lo": 28.9784, "la": 41.0082},
            "开罗": {"lo": 31.2357, "la": 30.0444},
            "约翰内斯堡": {"lo": 28.0473, "la": -26.2041},
            "里约热内卢": {"lo": -43.1729, "la": -22.9068},
            "圣保罗": {"lo": -46.6333, "la": -23.5505},
            "布宜诺斯艾利斯": {"lo": -58.3816, "la": -34.6037},
            "雅加达": {"lo": 106.8456, "la": -6.2088},
            "马尼拉": {"lo": 120.9842, "la": 14.5995},
            "河内": {"lo": 105.8342, "la": 21.0278},
            "胡志明市": {"lo": 106.6297, "la": 10.8231},
        }

        # 尝试精确匹配
        if location in static_locations:
            return static_locations[location]

        # 尝试模糊匹配（地点名称包含在查询中）
        for city, coords in static_locations.items():
            if city in location or location in city:
                logger.debug(f"模糊匹配地点: {location} -> {city}")
                return coords

        return None

    def _cache_coordinates(self, location: str, coordinates: Dict[str, float]):
        """
        缓存坐标到Redis

        Args:
            location: 地点名称
            coordinates: 坐标
        """
        if self.redis_service:
            cache_key = f"{self.cache_prefix}{location}"
            try:
                self.redis_service.set(cache_key, coordinates, ex=self.cache_ttl)
                logger.debug(f"缓存坐标: {location} -> {coordinates}")
            except Exception as e:
                logger.warning(f"缓存坐标失败: {e}")

    def clear_cache(self, location: Optional[str] = None):
        """
        清除缓存

        Args:
            location: 要清除的地点，如果为None则清除所有
        """
        # 注意: 清除所有缓存需要扫描所有键，这里简化处理
        if location and self.redis_service:
            cache_key = f"{self.cache_prefix}{location}"
            self.redis_service.delete(cache_key)
            logger.info(f"清除地点缓存: {location}")


def init_geocoding_service(
    redis_service: Optional[RedisService] = None,
    api_url: Optional[str] = None,
    timeout: int = 10
) -> GeocodingService:
    """
    初始化地理编码服务

    Args:
        redis_service: Redis服务实例
        api_url: 地理编码API URL
        timeout: 请求超时时间

    Returns:
        GeocodingService实例
    """
    return GeocodingService(redis_service, api_url, timeout)
