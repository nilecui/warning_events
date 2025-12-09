"""
Redis服务
"""
import redis
import logging
import json
from typing import List, Optional, Dict, Any

logger = logging.getLogger(__name__)


class RedisService:
    """Redis服务客户端"""

    def __init__(
        self,
        host: str,
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        decode_responses: bool = True
    ):
        """
        初始化Redis服务

        Args:
            host: Redis主机地址
            port: Redis端口
            db: 数据库编号
            password: 密码
            decode_responses: 是否解码响应
        """
        self.client = redis.Redis(
            host=host,
            port=port,
            db=db,
            password=password,
            decode_responses=decode_responses
        )
        logger.info(f"Redis服务初始化: {host}:{port}/{db}")

    def set(self, key: str, value: Any, ex: Optional[int] = None) -> bool:
        """
        设置键值

        Args:
            key: 键
            value: 值
            ex: 过期时间(秒)

        Returns:
            是否成功
        """
        try:
            if isinstance(value, (dict, list)):
                value = json.dumps(value, ensure_ascii=False)
            self.client.set(key, value, ex=ex)
            return True
        except Exception as e:
            logger.error(f"Redis设置失败: key={key}, error={e}")
            return False

    def get(self, key: str) -> Optional[str]:
        """
        获取值

        Args:
            key: 键

        Returns:
            值
        """
        try:
            return self.client.get(key)
        except Exception as e:
            logger.error(f"Redis获取失败: key={key}, error={e}")
            return None

    def get_json(self, key: str) -> Optional[Dict]:
        """
        获取JSON值

        Args:
            key: 键

        Returns:
            解析后的字典
        """
        try:
            value = self.get(key)
            if value:
                return json.loads(value)
            return None
        except Exception as e:
            logger.error(f"Redis获取JSON失败: key={key}, error={e}")
            return None

    def delete(self, key: str) -> bool:
        """
        删除键

        Args:
            key: 键

        Returns:
            是否成功
        """
        try:
            self.client.delete(key)
            return True
        except Exception as e:
            logger.error(f"Redis删除失败: key={key}, error={e}")
            return False

    def exists(self, key: str) -> bool:
        """
        检查键是否存在

        Args:
            key: 键

        Returns:
            是否存在
        """
        try:
            return self.client.exists(key) > 0
        except Exception as e:
            logger.error(f"Redis检查存在失败: key={key}, error={e}")
            return False

    def sadd(self, key: str, *values: str) -> int:
        """
        向集合添加成员

        Args:
            key: 集合键
            values: 成员值

        Returns:
            添加成功的成员数量
        """
        try:
            return self.client.sadd(key, *values)
        except Exception as e:
            logger.error(f"Redis集合添加失败: key={key}, error={e}")
            return 0

    def smembers(self, key: str) -> set:
        """
        获取集合所有成员

        Args:
            key: 集合键

        Returns:
            成员集合
        """
        try:
            return self.client.smembers(key)
        except Exception as e:
            logger.error(f"Redis获取集合失败: key={key}, error={e}")
            return set()

    def zadd(self, key: str, mapping: Dict[str, float]) -> int:
        """
        向有序集合添加成员

        Args:
            key: 有序集合键
            mapping: {成员: 分数}字典

        Returns:
            添加成功的成员数量
        """
        try:
            return self.client.zadd(key, mapping)
        except Exception as e:
            logger.error(f"Redis有序集合添加失败: key={key}, error={e}")
            return 0

    def zrevrange(self, key: str, start: int, end: int, withscores: bool = False) -> List:
        """
        获取有序集合成员(按分数从高到低)

        Args:
            key: 有序集合键
            start: 起始索引
            end: 结束索引
            withscores: 是否返回分数

        Returns:
            成员列表
        """
        try:
            return self.client.zrevrange(key, start, end, withscores=withscores)
        except Exception as e:
            logger.error(f"Redis获取有序集合失败: key={key}, error={e}")
            return []

    def zincrby(self, key: str, amount: float, value: str) -> float:
        """
        增加有序集合成员的分数

        Args:
            key: 有序集合键
            amount: 增量
            value: 成员

        Returns:
            新的分数
        """
        try:
            return self.client.zincrby(key, amount, value)
        except Exception as e:
            logger.error(f"Redis增加分数失败: key={key}, value={value}, error={e}")
            return 0.0

    def hset(self, name: str, key: str, value: Any) -> int:
        """
        设置哈希字段

        Args:
            name: 哈希名称
            key: 字段
            value: 值

        Returns:
            成功设置的字段数
        """
        try:
            if isinstance(value, (dict, list)):
                value = json.dumps(value, ensure_ascii=False)
            return self.client.hset(name, key, value)
        except Exception as e:
            logger.error(f"Redis哈希设置失败: name={name}, key={key}, error={e}")
            return 0

    def hget(self, name: str, key: str) -> Optional[str]:
        """
        获取哈希字段值

        Args:
            name: 哈希名称
            key: 字段

        Returns:
            字段值
        """
        try:
            return self.client.hget(name, key)
        except Exception as e:
            logger.error(f"Redis哈希获取失败: name={name}, key={key}, error={e}")
            return None

    def ping(self) -> bool:
        """
        测试连接

        Returns:
            是否连接成功
        """
        try:
            return self.client.ping()
        except Exception as e:
            logger.error(f"Redis连接测试失败: {e}")
            return False


def init_redis_service(
    host: str,
    port: int = 6379,
    db: int = 0,
    password: Optional[str] = None
) -> RedisService:
    """
    初始化Redis服务

    Args:
        host: Redis主机地址
        port: Redis端口
        db: 数据库编号
        password: 密码

    Returns:
        RedisService实例
    """
    return RedisService(host, port, db, password)
