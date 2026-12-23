FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    chromium chromium-driver procps \
    fonts-liberation libnss3 libatk-bridge2.0-0 libatk1.0-0 \
    libcups2 libdrm2 libgbm1 libasound2 libxss1 libxcomposite1 \
    libxdamage1 libxrandr2 libpango-1.0-0 libcairo2 libxkbcommon0 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Đảm bảo quyền thực thi và quyền ghi cho uc patch
RUN chmod 755 /usr/bin/chromium /usr/bin/chromedriver

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

CMD ["python", "xoan-tele-bot.py"]
