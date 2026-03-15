# ─────────────────────────────────────────────────────────────────────────────
# LA Crime Data Pipeline — Dockerfile
# ─────────────────────────────────────────────────────────────────────────────
# Python 3.13-slim keeps the image small.
# UV manages the virtual environment and dependency resolution.
# ─────────────────────────────────────────────────────────────────────────────

FROM python:3.13-slim

WORKDIR /app

# Install uv
RUN pip install uv --no-cache-dir

# Copy dependency spec and lockfile first so Docker can cache the install layer.
# This layer is only invalidated when pyproject.toml or uv.lock change.
COPY pyproject.toml uv.lock ./

# Create a virtual environment and install production dependencies.
# --no-dev excludes pgcli and other dev tools from the runtime image.
RUN uv sync --no-dev

# Copy application source
COPY pipeline/ pipeline/
COPY sql/      sql/

# data/ and logs/ are mounted as volumes (see docker-compose.yml).
# Created here so the container works even without the volume mount.
RUN mkdir -p data/raw data/processed logs


CMD ["uv", "run", "python", "-m", "pipeline.main"]