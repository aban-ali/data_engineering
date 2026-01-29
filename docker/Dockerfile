FROM python:3.10-slim

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV UV_SYSTEM_PYTHON=true

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jdk-headless \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml uv.lock ./
ENV UV_PROJECT_ENVIRONMENT=/opt/venv

RUN uv sync --frozen --no-install-project
ENV PATH="/opt/venv/bin:${PATH}"

# COPY src/ ./src
# COPY data/ ./data

# CMD ["python", "src/main.py"]

CMD ["bash"]    