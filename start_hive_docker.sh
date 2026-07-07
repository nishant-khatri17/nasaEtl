#!/bin/bash
# Builds and launches the Java 8 Hive container to evade Kryo reflection bugs

CONTAINER_NAME="nasa_hive_executor"
IMAGE_NAME="nasa_hive_java8"

echo "=================================================="
echo "    Launching Java 8 Hive Execution Container     "
echo "=================================================="

# Build the docker image locally
echo "[1/3] Building the Docker Image (this may take a few moments)..."
docker build -t $IMAGE_NAME -f Dockerfile.hive .

# Clean up any existing instances of this container
echo "[2/3] Cleaning up previous instances..."
docker rm -f $CONTAINER_NAME 2>/dev/null || true

# Run the container in the background, mapping the local project root to /project
echo "[3/3] Starting container '$CONTAINER_NAME' mapping local datasets..."
docker run -d \
  --name $CONTAINER_NAME \
  -v "$(pwd)":/project \
  $IMAGE_NAME

echo "Container is successfully running in the background!"
echo "Your Hive queries will now execute securely inside this isolated runtime."
