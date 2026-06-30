FROM tabulario/spark-iceberg:latest

# Install uv by copying it from the official Astral image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

# Configure uv to compile bytecode and copy files (necessary for Docker volume boundaries)
ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy

# Copy pyproject.toml to install dependencies during build
COPY pyproject.toml /app/

# Sync dependencies without installing the project itself (as we mount the source code at runtime)
RUN uv sync --no-install-project

# Reset WORKDIR to the base image's default so ./entrypoint.sh resolves correctly on startup
WORKDIR /opt/spark
