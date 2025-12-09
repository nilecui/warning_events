#!/bin/bash
# 启动Celery Worker

echo "启动Celery Worker..."
# 确保celery_tasks模块被加载
celery -A celery_tasks worker --loglevel=info --concurrency=4
