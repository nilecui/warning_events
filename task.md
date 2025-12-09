# 任务

## 读取example目录中配置文件.env和main_dspy.py
## 采用celery框架，定时10S从kafka获取数据，数据结构如下：
{
  "content": "他们将参加TNI TA参谋和指挥学院（Dikreg Sesko）常规教育的准学生（Casis）的选拔。2026年于周二（2/12）在泗水",
  "entity_extra_info": [],
  "entity_match": [],
  "language": "zh",
  "paragraph_id": "3806dd70a5e69bdec494146747aeb515",
  "project_name": "060",
  "pub_time": "2025-12-09 11:19:00",
  "title": "Pangkoarmada II收到了2026年TA国军Dikreg Sesko的11辆Casis。",
  "title_id": "3806dd70a5e69bdec494146747aeb515",
  "version": "1.0.0"
}

## 通过dspy抽取预警事件

### 处理后数据结构如下：

{
  "event_id": "5ebd0cdc97fecb19eac188ccf9cbc5c4_03",
  "type": "2",
  "event_description": "太和镇太平里村推出果树认养模式，游客可认养果树并参与采摘，实现沉浸式农业体验。",
  "event_time": "2025-11-19",
  "pub_time": "2025-11-19 20:05:11",
  "news_id": [
    "5ebd0cdc97fecb19eac188ccf9cbc5c4"
  ],
  "title": "湖南桂阳：4.6万亩橙果迎丰收",
  "is_related_china": 1,
  "location": "太平里村",
  "coordinates": {
    "lo": 112.70,
    "la": 25.73
  }
}

### 数据结构中需要时间标准化调用

参考代码中的：    time_standardization_url: str = Field(default="http://192.168.12.225:8511", alias="TIME_STANDARDIZATION_URL")

# 初始化时间标准化服务
try:
    from time_standardization_service import init_time_service
    time_service = init_time_service(api_base_url=settings.time_standardization_url)
    logger.info("✅ 时间标准化服务初始化成功")
except Exception as e:
    logger.error(f"❌ 时间标准化服务初始化失败: {e}")
    time_service = None

## 抽取数据写入到ES
- 注意条件： 只有is_warning: bool = Field(default=False, description="是否为未来事件警告", example=False)的插入到es库中

ENABLE_ES_OUTPUT=true
ES_HOSTS=http://192.168.12.220:19200,http://192.168.12.221:19200,http://192.168.12.222:19200
ES_INDEX=warning_events_test

# 写一个fastapi的查询接口
- 可以查询当天的预警事件，并有一个fastapi接口可以测试
- 并且接口为离线的swagger



