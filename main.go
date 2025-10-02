package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"sort"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// CacheEntry represents a cached image with metadata
type CacheEntry struct {
	Image        string    `json:"image"`
	LastAccessed time.Time `json:"last_accessed"`
	PullTime     time.Time `json:"pull_time"`
	Size         int64     `json:"size"`
	AccessCount  int       `json:"access_count"`
	Layers       []string  `json:"layers"`
}

// CacheManager manages image caching on a node
type CacheManager struct {
	entries       map[string]*CacheEntry
	mu            sync.RWMutex
	maxCacheSize  int64
	currentSize   int64
	nodeName      string
	clientset     *kubernetes.Clientset
	runtime       string // "docker" or "containerd"
	cachePath     string
	stopCh        chan struct{}
	metricsServer *MetricsServer
}

// MetricsServer holds cache metrics
type MetricsServer struct {
	CacheHits   int64
	CacheMisses int64
	Evictions   int64
	PullErrors  int64
}

// Config holds system configuration
type Config struct {
	MaxCacheSize      int64
	PullConcurrency   int
	CheckInterval     time.Duration
	EvictionThreshold float64
	WarmCacheImages   []string
	Runtime           string
}

// NewCacheManager creates a new cache manager instance
func NewCacheManager(cfg *Config) (*CacheManager, error) {
	nodeName := os.Getenv("NODE_NAME")
	if nodeName == "" {
		nodeName = "unknown-node"
	}

	// Create Kubernetes client config:
	// try in-cluster first, fall back to kubeconfig for local dev
	config, err := rest.InClusterConfig()
	if err != nil {
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			home := os.Getenv("HOME")
			kubeconfig = fmt.Sprintf("%s/.kube/config", home)
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create kubeconfig: %v (in-cluster err: %v)", err, err)
		}
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create clientset: %v", err)
	}

	cm := &CacheManager{
		entries:       make(map[string]*CacheEntry),
		maxCacheSize:  cfg.MaxCacheSize,
		nodeName:      nodeName,
		clientset:     clientset,
		runtime:       cfg.Runtime,
		cachePath:     "/var/lib/image-cache",
		stopCh:        make(chan struct{}),
		metricsServer: &MetricsServer{},
	}

	// Load existing cache metadata
	if err := cm.loadCacheMetadata(); err != nil {
		log.Printf("Warning: failed to load cache metadata: %v", err)
	}

	return cm, nil
}

// Start begins the cache manager operations
func (cm *CacheManager) Start(ctx context.Context) error {
	log.Printf("Starting Image Cache Manager on node: %s", cm.nodeName)

	// Start image discovery goroutine
	go cm.discoverImages(ctx)

	// Start cache maintenance goroutine
	go cm.maintainCache(ctx)

	// Start metrics server
	go cm.serveMetrics()

	<-ctx.Done()
	close(cm.stopCh)
	return nil
}

// discoverImages watches for new pods and caches their images
func (cm *CacheManager) discoverImages(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cm.scanNodePods()
		}
	}
}

// scanNodePods scans pods on this node and caches their images
func (cm *CacheManager) scanNodePods() {
	pods, err := cm.clientset.CoreV1().Pods("").List(context.Background(), metav1.ListOptions{
		FieldSelector: fmt.Sprintf("spec.nodeName=%s", cm.nodeName),
	})
	if err != nil {
		log.Printf("Error listing pods: %v", err)
		return
	}

	imagesToCache := make(map[string]bool)
	for _, pod := range pods.Items {
		for _, container := range pod.Spec.Containers {
			imagesToCache[container.Image] = true
		}
		for _, container := range pod.Spec.InitContainers {
			imagesToCache[container.Image] = true
		}
	}

	// Cache images concurrently
	var wg sync.WaitGroup
	semaphore := make(chan struct{}, 3) // Limit concurrent pulls

	for image := range imagesToCache {
		wg.Add(1)
		go func(img string) {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			if err := cm.cacheImage(img); err != nil {
				log.Printf("Failed to cache image %s: %v", img, err)
			}
		}(image)
	}

	wg.Wait()
}

// cacheImage pulls and caches an image
func (cm *CacheManager) cacheImage(image string) error {
	cm.mu.RLock()
	entry, exists := cm.entries[image]
	cm.mu.RUnlock()

	if exists {
		// Update access time
		cm.mu.Lock()
		entry.LastAccessed = time.Now()
		entry.AccessCount++
		cm.mu.Unlock()
		cm.metricsServer.CacheHits++
		return nil
	}

	cm.metricsServer.CacheMisses++
	log.Printf("Pulling image: %s", image)

	startTime := time.Now()
	var cmd *exec.Cmd

	switch cm.runtime {
	case "containerd":
		cmd = exec.Command("ctr", "-n", "k8s.io", "images", "pull", image)
	case "docker":
		cmd = exec.Command("docker", "pull", image)
	default:
		return fmt.Errorf("unsupported runtime: %s", cm.runtime)
	}

	if err := cmd.Run(); err != nil {
		cm.metricsServer.PullErrors++
		return fmt.Errorf("failed to pull image: %v", err)
	}

	pullDuration := time.Since(startTime)
	log.Printf("Successfully pulled %s in %v", image, pullDuration)

	// Get image info
	size, layers, err := cm.getImageInfo(image)
	if err != nil {
		log.Printf("Warning: failed to get image info: %v", err)
		size = 0
		layers = []string{}
	}

	// Add to cache
	cm.mu.Lock()
	cm.entries[image] = &CacheEntry{
		Image:        image,
		LastAccessed: time.Now(),
		PullTime:     time.Now(),
		Size:         size,
		AccessCount:  1,
		Layers:       layers,
	}
	cm.currentSize += size
	cm.mu.Unlock()

	cm.saveCacheMetadata()

	// Check if eviction is needed
	if cm.currentSize > cm.maxCacheSize {
		cm.evictLRU()
	}

	return nil
}

// getImageInfo retrieves size and layer information for an image
func (cm *CacheManager) getImageInfo(image string) (int64, []string, error) {
	var cmd *exec.Cmd

	switch cm.runtime {
	case "containerd":
		cmd = exec.Command("ctr", "-n", "k8s.io", "images", "list", "--quiet")
	case "docker":
		cmd = exec.Command("docker", "images", image, "--format", "{{.Size}}")
	default:
		return 0, nil, fmt.Errorf("unsupported runtime")
	}

	output, err := cmd.Output()
	if err != nil {
		return 0, nil, err
	}

	// Simplified - in production, parse actual size and layers
	return int64(len(output)) * 1024 * 1024, []string{}, nil
}

// evictLRU removes least recently used images
func (cm *CacheManager) evictLRU() {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	// Sort entries by last accessed time
	type kv struct {
		Key   string
		Value *CacheEntry
	}

	var sorted []kv
	for k, v := range cm.entries {
		sorted = append(sorted, kv{k, v})
	}

	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Value.LastAccessed.Before(sorted[j].Value.LastAccessed)
	})

	// Evict until we're under threshold
	targetSize := int64(float64(cm.maxCacheSize) * 0.8)
	for _, item := range sorted {
		if cm.currentSize <= targetSize {
			break
		}

		log.Printf("Evicting image: %s (last accessed: %v)", item.Key, item.Value.LastAccessed)
		cm.removeImage(item.Key)
		cm.currentSize -= item.Value.Size
		delete(cm.entries, item.Key)
		cm.metricsServer.Evictions++
	}

	cm.saveCacheMetadata()
}

// removeImage removes an image from the node
func (cm *CacheManager) removeImage(image string) {
	var cmd *exec.Cmd

	switch cm.runtime {
	case "containerd":
		cmd = exec.Command("ctr", "-n", "k8s.io", "images", "remove", image)
	case "docker":
		cmd = exec.Command("docker", "rmi", image)
	}

	if err := cmd.Run(); err != nil {
		log.Printf("Failed to remove image %s: %v", image, err)
	}
}

// maintainCache performs periodic maintenance tasks
func (cm *CacheManager) maintainCache(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cm.performMaintenance()
		}
	}
}

// performMaintenance cleans up and optimizes the cache
func (cm *CacheManager) performMaintenance() {
	log.Println("Performing cache maintenance...")

	// Save metadata
	cm.saveCacheMetadata()

	// Log statistics
	cm.mu.RLock()
	totalImages := len(cm.entries)
	cm.mu.RUnlock()

	log.Printf("Cache stats: %d images, %d MB, Hits: %d, Misses: %d, Evictions: %d",
		totalImages,
		cm.currentSize/(1024*1024),
		cm.metricsServer.CacheHits,
		cm.metricsServer.CacheMisses,
		cm.metricsServer.Evictions,
	)
}

// saveCacheMetadata persists cache metadata to disk
func (cm *CacheManager) saveCacheMetadata() error {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	data, err := json.MarshalIndent(cm.entries, "", "  ")
	if err != nil {
		return err
	}

	os.MkdirAll(cm.cachePath, 0755)
	return os.WriteFile(fmt.Sprintf("%s/cache-metadata.json", cm.cachePath), data, 0644)
}

// loadCacheMetadata loads cache metadata from disk
func (cm *CacheManager) loadCacheMetadata() error {
	data, err := os.ReadFile(fmt.Sprintf("%s/cache-metadata.json", cm.cachePath))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	return json.Unmarshal(data, &cm.entries)
}

// serveMetrics starts a simple metrics server
func (cm *CacheManager) serveMetrics() {
	// In production, use Prometheus metrics
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		log.Printf("Metrics - Hits: %d, Misses: %d, Evictions: %d, Errors: %d",
			cm.metricsServer.CacheHits,
			cm.metricsServer.CacheMisses,
			cm.metricsServer.Evictions,
			cm.metricsServer.PullErrors,
		)
	}
}

func main() {
	config := &Config{
		MaxCacheSize:      50 * 1024 * 1024 * 1024, // 50 GB
		PullConcurrency:   3,
		CheckInterval:     30 * time.Second,
		EvictionThreshold: 0.9,
		Runtime:           "containerd", // or "docker"
		WarmCacheImages: []string{
			"nginx:latest",
			"redis:latest",
		},
	}

	manager, err := NewCacheManager(config)
	if err != nil {
		log.Fatalf("Failed to create cache manager: %v", err)
	}

	ctx := context.Background()
	if err := manager.Start(ctx); err != nil {
		log.Fatalf("Cache manager error: %v", err)
	}
}