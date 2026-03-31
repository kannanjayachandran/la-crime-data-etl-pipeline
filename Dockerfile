# LA Crime Data Pipeline — Dockerfile
FROM python:3.13-slim

WORKDIR /app

# UV
RUN pip install uv --no-cache-dir

# Dependencies and lock file
COPY pyproject.toml uv.lock ./

# Create virtual environment and install dependencies
RUN uv sync --no-dev

# Copy application source
COPY pipeline/ pipeline/
COPY sql/      sql/

# data/ and logs/ are mounted as volumes 
# Created here so the container works even without the volume mount.
RUN mkdir -p data/raw data/processed logs


CMD ["uv", "run", "python", "-m", "pipeline.main"]