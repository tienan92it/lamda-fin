FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Note: TA-Lib system dependencies not needed as we implement indicators manually
# If you need TA-Lib in the future, add these packages:
# wget build-essential libta-lib-dev

# Copy requirements file
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Create necessary directories
RUN mkdir -p /app/logs

# Expose port
EXPOSE 8000

# Default command
CMD ["uvicorn", "serving.api.main:app", "--host", "0.0.0.0", "--port", "8000"]

