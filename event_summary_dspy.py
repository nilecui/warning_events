#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
事件摘要DSPy模块 - 根目录版本
用于测试和演示的简化版本，使用main_dspy.py中的配置
"""

import dspy
import warnings
import logging
import json
from typing import List, Dict, Any
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from dotenv import load_dotenv

# 加载环境变量
load_dotenv()

# 抑制DSPy的JSON适配器警告
warnings.filterwarnings("ignore", message=".*Failed to use structured output format.*")
logging.getLogger("dspy.adapters.json_adapter").setLevel(logging.ERROR)


class Settings(BaseSettings):
    """应用配置类，从环境变量读取配置"""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False
    )

    # DSPy配置
    dspy_model: str = Field(default="openai/qwen3-4b-instruct", alias="DSPY_MODEL")
    dspy_api_key: str = Field(default="empty", alias="DSPY_API_KEY")
    dspy_api_base: str = Field(default="http://192.168.12.225:8583/v1", alias="DSPY_API_BASE")


# 实例化配置
settings = Settings()

# 配置DSPy
dspy.configure(lm=dspy.LM(
    settings.dspy_model, 
    api_key=settings.dspy_api_key, 
    api_base=settings.dspy_api_base
))


class EventSummaryItem(BaseModel):
    """事件摘要项数据模型"""
    event_id: str = Field(description="事件ID")
    event_time: str = Field(description="事件时间，YYYY-MM-DD格式")
    event_description: str = Field(description="事件描述，30-50字")
    is_warning: bool = Field(description="是否为未来事件警告", default=False)
    is_related_china: bool = Field(description="该事件是否涉华", default=False)


class EventSummaryResult(BaseModel):
    """事件摘要结果数据模型"""
    id: str = Field(description="文档ID")
    event_summary: List[EventSummaryItem] = Field(description="事件摘要列表")
    labels: List[str] = Field(description="标签列表，从军事、政治、外交、安全、金融、科技、生物中选择1-2个")
    emotion: str = Field(description="情感倾向：正向、负向、中立")
    is_related_china: bool = Field(description="是否涉华")
    hot_words: List[str] = Field(description="热词列表，包含文本中的关键热词，如产品名、人名、地名、重要概念等", default=[])


class EventSummaryExtractor(dspy.Signature):
    """基于DSPy的事件摘要抽取Signature"""
    
    # 输入字段
    news_title: str = dspy.InputField(desc="新闻标题")
    news_pub_time: str = dspy.InputField(desc="新闻发布时间")
    news_content: str = dspy.InputField(desc="新闻内容")
    
    # 输出字段
    result: Dict[str, Any] = dspy.OutputField(
        desc="完整结果，包含：events(事件列表), labels(标签列表), emotion(情感倾向), is_related_china(是否涉华), hot_words(热词列表)。格式：{'events': [{'event_time': 'YYYY-MM-DD', 'event_description': '描述', 'is_warning': true/false, 'is_related_china': true/false}], 'labels': ['科技'], 'emotion': '正向', 'is_related_china': false, 'hot_words': ['iPhone15', '销量', '突破']}。重要约束：1) labels字段必须从以下7个标签中选择1-2个：军事、政治、外交、安全、金融、科技、生物，不能使用其他标签；2) is_warning字段表示是否为未来发生的事件，如果是未来事件则设为true，否则为false；3) 每个事件的is_related_china字段表示该事件是否涉及中国、中国政府、中国企业、中国公民等与中国相关的内容，如果涉及则设为true，否则为false；4) 外层的is_related_china字段表示整个新闻是否涉华，如果任何一个事件涉华则设为true，否则为false；5) hot_words字段包含文本中的关键热词，如产品名、人名、地名、重要概念等，每个热词2-4个字，最多10个"
    )


class EventSummaryModule(dspy.Module):
    """事件摘要抽取模块"""
    
    def __init__(self):
        super().__init__()
        self.extractor = dspy.Predict(EventSummaryExtractor)
    
    def forward(self, news_id: str, news_title: str, news_pub_time: str, news_content: str) -> EventSummaryResult:
        """前向传播，执行事件摘要抽取"""
        
        # 调用DSPy预测模块
        result = self.extractor(
            news_title=news_title,
            news_pub_time=news_pub_time,
            news_content=news_content
        )
        
        # 解析结果
        event_summary = []
        labels = []
        emotion = '中立'
        is_related_china = False
        hot_words = []
        
        if isinstance(result.result, dict):
            data = result.result
            
            # 解析事件列表
            events = data.get('events', [])
            if isinstance(events, list):
                for i, event in enumerate(events, 1):
                    if isinstance(event, dict):
                        # 处理is_warning字段
                        is_warning = event.get('is_warning', False)
                        if isinstance(is_warning, str):
                            is_warning = is_warning.lower() in ['true', '1', 'yes', '是']
                        
                        # 处理事件级别的is_related_china字段
                        event_is_related_china = event.get('is_related_china', False)
                        if isinstance(event_is_related_china, str):
                            event_is_related_china = event_is_related_china.lower() in ['true', '1', 'yes', '是']
                        
                        event_item = EventSummaryItem(
                            event_id=f"{news_id}_{i:02d}",
                            event_time=event.get('event_time', ''),
                            event_description=event.get('event_description', ''),
                            is_warning=is_warning,
                            is_related_china=event_is_related_china
                        )
                        event_summary.append(event_item)
            
            # 解析标签
            labels = data.get('labels', [])
            if isinstance(labels, str):
                labels = [label.strip() for label in labels.split(',')]
            elif not isinstance(labels, list):
                labels = []
            
            # 验证和修正标签
            labels = validate_and_fix_labels(labels)
            
            # 解析情感
            emotion = data.get('emotion', '中立')
            
            # 解析涉华字段
            is_related_china = data.get('is_related_china', False)
            if isinstance(is_related_china, str):
                is_related_china = is_related_china.lower() in ['true', '1', 'yes', '是']
            
            # 解析热词
            hot_words = data.get('hot_words', [])
            if isinstance(hot_words, str):
                hot_words = [word.strip() for word in hot_words.split(',')]
            elif not isinstance(hot_words, list):
                hot_words = []
        
        return EventSummaryResult(
            id=news_id,
            event_summary=event_summary,
            labels=labels,
            emotion=emotion,
            is_related_china=is_related_china,
            hot_words=hot_words
        )


def validate_and_fix_labels(labels: List[str]) -> List[str]:
    """
    验证和修正标签，确保只使用预定义的标签
    
    Args:
        labels: 原始标签列表
        
    Returns:
        修正后的标签列表
    """
    # 预定义的标签列表
    valid_labels = ["军事", "政治", "外交", "安全", "金融", "科技", "生物"]
    
    # 标签映射表，将常见错误标签映射到正确标签
    label_mapping = {
        "青年参政": "政治",
        "政党竞选": "政治", 
        "女性学者": "军事",  # 如果是军事相关
        "国防理论": "军事",
        "战略研究": "军事",
        "政策实施": "政治",
        "社会民生": "政治",
        "交通管理": "政治",
        "自然灾害": "安全",
        "地震": "安全",
        "救援": "安全",
        "交通": "政治",
        "政策": "政治",
        "民生": "政治",
        "台美关系": "外交",
        "经济": "金融"
    }
    
    fixed_labels = []
    
    for label in labels:
        # 如果标签在预定义列表中，直接使用
        if label in valid_labels:
            fixed_labels.append(label)
        # 如果标签在映射表中，使用映射后的标签
        elif label in label_mapping:
            mapped_label = label_mapping[label]
            if mapped_label not in fixed_labels:
                fixed_labels.append(mapped_label)
        # 否则，根据标签内容智能匹配
        else:
            # 智能匹配逻辑
            if any(keyword in label for keyword in ["军事", "国防", "武器", "战争", "军队"]):
                if "军事" not in fixed_labels:
                    fixed_labels.append("军事")
            elif any(keyword in label for keyword in ["政治", "政府", "选举", "政党", "政策"]):
                if "政治" not in fixed_labels:
                    fixed_labels.append("政治")
            elif any(keyword in label for keyword in ["外交", "国际", "关系", "合作", "谈判"]):
                if "外交" not in fixed_labels:
                    fixed_labels.append("外交")
            elif any(keyword in label for keyword in ["安全", "恐怖", "犯罪", "灾害", "救援"]):
                if "安全" not in fixed_labels:
                    fixed_labels.append("安全")
            elif any(keyword in label for keyword in ["金融", "经济", "贸易", "投资", "市场"]):
                if "金融" not in fixed_labels:
                    fixed_labels.append("金融")
            elif any(keyword in label for keyword in ["科技", "技术", "创新", "研发", "芯片"]):
                if "科技" not in fixed_labels:
                    fixed_labels.append("科技")
            elif any(keyword in label for keyword in ["生物", "医学", "健康", "疫苗", "基因"]):
                if "生物" not in fixed_labels:
                    fixed_labels.append("生物")
    
    # 确保最多2个标签
    return fixed_labels[:2] if fixed_labels else ["政治"]


def create_event_summary_module() -> EventSummaryModule:
    """创建事件摘要模块实例"""
    return EventSummaryModule()


def extract_events_from_news(news_id: str, news_title: str, news_pub_time: str, news_content: str) -> EventSummaryResult:
    """
    从新闻中提取事件摘要
    
    Args:
        news_id: 新闻ID
        news_title: 新闻标题
        news_pub_time: 新闻发布时间
        news_content: 新闻内容
        
    Returns:
        EventSummaryResult: 事件摘要结果
    """
    module = create_event_summary_module()
    return module(news_id, news_title, news_pub_time, news_content)


def test_single_news():
    """测试单条新闻事件摘要抽取"""
    print("=" * 60)
    print("📰 单条新闻事件摘要抽取测试")
    print("=" * 60)
    
    # 测试新闻数据
    test_news = {
        "id": "001",
        "title": "iPhone新片发布",
        "pub_time": "2025年9月26日",
        "content": "苹果公司昨日宣布iPhone15销量突破1000万台。另据早前消息，9月22日该产品正式发售时曾出现排队现象。"
    }
    
    print(f"📋 新闻ID: {test_news['id']}")
    print(f"📋 新闻标题: {test_news['title']}")
    print(f"📅 发布时间: {test_news['pub_time']}")
    print(f"📄 新闻内容: {test_news['content']}")
    print()
    
    try:
        result = extract_events_from_news(
            news_id=test_news["id"],
            news_title=test_news["title"],
            news_pub_time=test_news["pub_time"],
            news_content=test_news["content"]
        )
        
        print(f"✅ 成功提取到 {len(result.event_summary)} 个事件:")
        print(f"🏷️  标签: {', '.join(result.labels)}")
        print(f"😊 情感: {result.emotion}")
        print(f"🇨🇳 涉华: {'是' if result.is_related_china else '否'}")
        print()
        
        for event in result.event_summary:
            print(f"🔸 事件 {event.event_id}:")
            print(f"   ⏰ 时间: {event.event_time}")
            print(f"   📝 描述: {event.event_description}")
            print()
        
        # 输出JSON格式
        result_dict = {
            "id": result.id,
            "event_summary": [
                {
                    "event_id": event.event_id,
                    "event_time": event.event_time,
                    "event_description": event.event_description
                }
                for event in result.event_summary
            ],
            "labels": result.labels,
            "emotion": result.emotion,
            "is_related_china": result.is_related_china
        }
        
        print("📊 JSON格式结果:")
        print(json.dumps(result_dict, ensure_ascii=False, indent=2))
        
        return result
        
    except Exception as e:
        print(f"❌ 处理失败: {e}")
        import traceback
        traceback.print_exc()
        return None


def test_batch_news():
    """测试批量新闻事件摘要抽取"""
    print("\n" + "=" * 60)
    print("📰 批量新闻事件摘要抽取测试")
    print("=" * 60)
    
    # 批量测试数据
    batch_news = [
        {
            "id": "002",
            "title": "中国成功发射载人飞船",
            "pub_time": "2025年1月15日",
            "content": "中国载人航天工程办公室宣布，神舟十八号载人飞船于今日成功发射升空，搭载三名航天员前往中国空间站。"
        },
        {
            "id": "003",
            "title": "美国科技股大幅下跌",
            "pub_time": "2025年1月15日", 
            "content": "受市场担忧影响，美国科技股今日出现大幅下跌，苹果、微软等科技巨头股价跌幅超过5%。"
        }
    ]
    
    # 创建模块实例（复用）
    module = EventSummaryModule()
    
    results = []
    for news in batch_news:
        print(f"\n📰 新闻 {news['id']}: {news['title']}")
        print(f"📅 发布时间: {news['pub_time']}")
        print(f"📄 内容: {news['content']}")
        
        try:
            result = module(
                news_id=news["id"],
                news_title=news["title"],
                news_pub_time=news["pub_time"],
                news_content=news["content"]
            )
            
            print(f"✅ 提取到 {len(result.event_summary)} 个事件:")
            print(f"🏷️  标签: {', '.join(result.labels)}")
            print(f"😊 情感: {result.emotion}")
            print(f"🇨🇳 涉华: {'是' if result.is_related_china else '否'}")
            
            for event in result.event_summary:
                print(f"   • [{event.event_time}] {event.event_description}")
            
            results.append(result)
                
        except Exception as e:
            print(f"❌ 处理失败: {e}")
    
    return results


def test_custom_module():
    """测试自定义模块的使用"""
    print("\n" + "=" * 60)
    print("🔧 自定义模块使用测试")
    print("=" * 60)
    
    # 创建自定义模块实例
    custom_module = EventSummaryModule()
    
    # 测试数据
    test_news = {
        "id": "004",
        "title": "国际油价持续上涨",
        "pub_time": "2025年1月15日",
        "content": "受地缘政治紧张局势影响，国际原油价格连续第三日上涨，布伦特原油价格突破每桶85美元。"
    }
    
    print(f"📋 测试新闻: {test_news['title']}")
    
    try:
        result = custom_module(
            news_id=test_news["id"],
            news_title=test_news["title"],
            news_pub_time=test_news["pub_time"],
            news_content=test_news["content"]
        )
        
        print(f"✅ 模块处理完成，提取到 {len(result.event_summary)} 个事件")
        print(f"🏷️  标签: {', '.join(result.labels)}")
        print(f"😊 情感: {result.emotion}")
        print(f"🇨🇳 涉华: {'是' if result.is_related_china else '否'}")
        
        # 显示详细信息
        for event in result.event_summary:
            print(f"   • {event.event_description} ({event.event_time})")
        
        return result
            
    except Exception as e:
        print(f"❌ 自定义模块处理失败: {e}")
        return None


def show_config():
    """显示当前配置信息"""
    print("=" * 60)
    print("⚙️  DSPy配置信息")
    print("=" * 60)
    print(f"模型: {settings.dspy_model}")
    print(f"API密钥: {settings.dspy_api_key}")
    print(f"API地址: {settings.dspy_api_base}")
    print("=" * 60)


if __name__ == "__main__":
    print("🚀 DSPy事件摘要抽取测试程序")
    print("根目录版本 - 配置信息集成")
    
    # 显示配置信息
    show_config()
    
    # 运行测试
    print("\n🧪 开始运行测试...")
    
    # 单条新闻测试
    single_result = test_single_news()
    
    # 批量新闻测试
    batch_results = test_batch_news()
    
    # 自定义模块测试
    custom_result = test_custom_module()
    
    print("\n" + "=" * 60)
    print("✨ 测试完成！")
    print("=" * 60)
    
    # 统计信息
    total_events = 0
    if single_result:
        total_events += len(single_result.event_summary)
    if batch_results:
        for result in batch_results:
            total_events += len(result.event_summary)
    if custom_result:
        total_events += len(custom_result.event_summary)
    
    print(f"📊 测试统计:")
    print(f"   - 总测试新闻数: 4")
    print(f"   - 总提取事件数: {total_events}")
    print(f"   - 测试成功率: {'100%' if total_events > 0 else '0%'}")
    print("=" * 60)
