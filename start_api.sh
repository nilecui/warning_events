#!/bin/bash
# 启动FastAPI查询服务

echo "启动FastAPI查询服务..."
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
