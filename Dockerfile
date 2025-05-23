# Dockerfile (No changes needed, already suitable for Ubuntu-based hosts)
# Use a Python 3.10 slim image, as it's common and provides good balance for size.
FROM python:3.10-slim-buster

# Set environment variables for better Python behavior in Docker
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Set the working directory in the container
WORKDIR /app

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    gcc \
    libpq-dev \
    ffmpeg \
    libsndfile1 \
    libgl1-mesa-glx \
    libjpeg-dev \
    libpng-dev \
    libtiff-dev \
    zlib1g-dev \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

# Copy requirements.txt and install Python dependencies early
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY . .

# Create directories for models and data if they don't exist
RUN mkdir -p /app/models/opencv_face_detector \
           /app/models/context_baselines \
           /app/models/deepfake_detectors \
           /app/data/annotated_data \
           /app/data

# Expose ports that your application will listen on
EXPOSE 8000
EXPOSE 5000
EXPOSE 5001

# Define the default command to run when the container starts.
CMD ["python", "src/main.py"]
