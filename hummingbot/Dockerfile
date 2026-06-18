FROM python:3.12-slim

WORKDIR /opt/hummingbot

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    git \
    && rm -rf /var/lib/apt/lists/*

# Install Hummingbot from source (pinned release)
RUN git clone --depth 1 --branch master https://github.com/hummingbot/hummingbot.git /opt/hummingbot/src \
    && cd /opt/hummingbot/src \
    && pip install --no-cache-dir -e .

# Install extra deps for our gateway
RUN pip install --no-cache-dir redis[hiredis] pyyaml

# Copy our custom Delta Exchange connector into the Hummingbot source tree
COPY connectors/delta_exchange/ /opt/hummingbot/src/hummingbot/connector/exchange/delta_exchange/

# Copy the gateway service
COPY hb_gateway.py /opt/hummingbot/hb_gateway.py

# Copy user strategy scripts mount point
RUN mkdir -p /opt/hummingbot/scripts /opt/hummingbot/conf /opt/hummingbot/logs

WORKDIR /opt/hummingbot

CMD ["python", "hb_gateway.py"]
