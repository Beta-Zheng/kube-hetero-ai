# 使用轻量的 Python 3.10 基础镜像，减小节点侧容器体积。
FROM python:3.10-slim

WORKDIR /app
# 先单独复制依赖清单并安装，利用 Docker 层缓存：仅当 requirements.txt
# 变化时才重新执行耗时的 pip 安装。
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY hetero_node_agent.py managed_engine.py metax_probe.py ./
# Agent 通过 FastAPI 在 8000 端口对外提供 /health、/metrics 及推理接口。
EXPOSE 8000

# 以 uvicorn 启动模块内的 app；0.0.0.0 保证容器内可被外部探针访问。
CMD ["python", "-m", "uvicorn", "hetero_node_agent:app", "--host", "0.0.0.0", "--port", "8000"]
