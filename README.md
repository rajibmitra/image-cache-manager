# image-cache-manager
A tool to manage the image cache in a kubernetes cluster 


Key Components:

DaemonSet - Runs on every node to manage local cache
Cache Manager - Go service that pre-pulls and manages image layers
Admission Webhook (optional) - Intercepts pod creation to optimize caching
Cache Policy Engine - Decides what to cache based on usage patterns
Metrics/Monitoring - Track cache hits, disk usage, etc.

Core Features:

Pre-pull frequently used images
Layer deduplication (Docker/containerd already does this, but we optimize which layers to keep)
LRU eviction when disk space is low
Warm cache for new nodes
Image usage analytics

Key Features:

✅ Automatic image discovery from running pods
✅ LRU eviction when cache is full
✅ Configurable cache size limits
✅ Support for containerd and Docker runtimes
✅ Prometheus metrics integration ready
✅ RBAC permissions included
✅ Persistent cache metadata

Next Steps:

Customize the configuration in the ConfigMap
Build the Docker image: make build
Push to your registry: make push IMAGE_NAME=your-registry/image-cache-manager
Deploy: make deploy
Monitor: make logs