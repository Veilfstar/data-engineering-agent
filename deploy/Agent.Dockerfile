FROM python:3.12.14-slim-bookworm@sha256:392307d22300de8b5986851a12d9176dfc0fc073e65bf6523ebd7dcbeb23564e
ENV UV_PYTHON_DOWNLOADS=never PATH="/opt/datus/.venv/bin:$PATH"
RUN pip install --no-cache-dir uv==0.11.25
WORKDIR /opt/datus
COPY . .
RUN uv sync --locked --no-dev
WORKDIR /project
ENTRYPOINT ["datus-api"]
