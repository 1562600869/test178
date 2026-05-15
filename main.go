package main

import (
	"compress/gzip"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/ioutil"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Upstreams    []string
	Port         int
	MaxMemoryMB  int64
	CacheDir     string
}

type CacheEntry struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	ExpiresAt  time.Time
	Size       int64
}

type LRUCache struct {
	maxBytes    int64
	currentBytes int64
	cache       map[string]*lruNode
	head        *lruNode
	tail        *lruNode
	mu          sync.RWMutex
}

type lruNode struct {
	key   string
	value *CacheEntry
	prev  *lruNode
	next  *lruNode
}

type Stats struct {
	MemoryHits int64 `json:"memory_hits"`
	DiskHits   int64 `json:"disk_hits"`
	Misses     int64 `json:"misses"`
}

type CDNServer struct {
	config      *Config
	proxy       *ReverseProxy
	memCache    *LRUCache
	stats       *Stats
	statsMu     sync.RWMutex
}

func main() {
	var (
		upstreamFlag = flag.String("upstream", "", "Upstream origin server URL (comma-separated for multiple)")
		portFlag     = flag.Int("port", 8090, "Listen port")
		maxMemFlag   = flag.Int64("max-mem", 100, "Max memory cache size in MB")
		cacheDirFlag = flag.String("cache-dir", "./cache", "Disk cache directory")
	)
	flag.Parse()

	if *upstreamFlag == "" {
		log.Fatal("upstream is required")
	}

	upstreams := strings.Split(*upstreamFlag, ",")
	for i, u := range upstreams {
		upstreams[i] = strings.TrimSpace(u)
		if !strings.HasPrefix(upstreams[i], "http") {
			upstreams[i] = "http://" + upstreams[i]
		}
	}

	config := &Config{
		Upstreams:   upstreams,
		Port:        *portFlag,
		MaxMemoryMB: *maxMemFlag,
		CacheDir:    *cacheDirFlag,
	}

	server := NewCDNServer(config)
	log.Printf("CDN Edge Cache Server starting on :%d", config.Port)
	log.Printf("Upstreams: %v", config.Upstreams)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", config.Port), server))
}

func NewCDNServer(config *Config) *CDNServer {
	return &CDNServer{
		config:   config,
		proxy:    NewReverseProxy(config.Upstreams),
		memCache: NewLRUCache(config.MaxMemoryMB * 1024 * 1024),
		stats:    &Stats{},
	}
}

func (s *CDNServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/stats" && r.Method == "GET" {
		s.handleStats(w, r)
		return
	}
	if r.URL.Path == "/cache" && r.Method == "DELETE" {
		s.handleDeleteCache(w, r)
		return
	}

	cacheKey := s.buildCacheKey(r)
	acceptGzip := strings.Contains(r.Header.Get("Accept-Encoding"), "gzip")

	entry, fromMemory := s.getCache(cacheKey)
	if entry != nil && time.Now().Before(entry.ExpiresAt) {
		if fromMemory {
			s.statsMu.Lock()
			s.stats.MemoryHits++
			s.statsMu.Unlock()
		} else {
			s.statsMu.Lock()
			s.stats.DiskHits++
			s.statsMu.Unlock()
		}
		s.serveFromCache(w, r, entry, acceptGzip)
		return
	}

	s.statsMu.Lock()
	s.stats.Misses++
	s.statsMu.Unlock()

	s.proxy.ServeHTTP(w, r, func(resp *http.Response) error {
		return s.handleOriginResponse(r, resp, cacheKey)
	})
}

func (s *CDNServer) buildCacheKey(r *http.Request) string {
	key := r.URL.String()
	if vary := r.Header.Get("Vary"); vary != "" {
		for _, v := range strings.Split(vary, ",") {
			v = strings.TrimSpace(v)
			if val := r.Header.Get(v); val != "" {
				key += "|" + v + "=" + val
			}
		}
	}
	return key
}

func (s *CDNServer) getCache(key string) (*CacheEntry, bool) {
	s.memCache.mu.RLock()
	entry, ok := s.memCache.cache[key]
	s.memCache.mu.RUnlock()
	if ok {
		s.memCache.moveToFront(key)
		return entry.value, true
	}

	diskEntry := s.readDiskCache(key)
	if diskEntry != nil {
		s.memCache.Put(key, diskEntry)
		return diskEntry, false
	}

	return nil, false
}

func (s *CDNServer) shouldCompress(contentEncoding string) bool {
	if contentEncoding == "" {
		return true
	}
	ce := strings.ToLower(contentEncoding)
	if strings.Contains(ce, "gzip") {
		return false
	}
	if strings.Contains(ce, "identity") {
		return true
	}
	return false
}

func (s *CDNServer) serveFromCache(w http.ResponseWriter, r *http.Request, entry *CacheEntry, acceptGzip bool) {
	for k, vals := range entry.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}

	body := entry.Body
	contentEncoding := entry.Header.Get("Content-Encoding")
	if acceptGzip && s.shouldCompress(contentEncoding) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Del("Content-Length")
		w.WriteHeader(entry.StatusCode)
		gz := gzip.NewWriter(w)
		gz.Write(body)
		gz.Close()
		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(entry.StatusCode)
	w.Write(body)
}

func (s *CDNServer) handleOriginResponse(r *http.Request, resp *http.Response, cacheKey string) error {
	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	resp.Body.Close()

	cacheControl := resp.Header.Get("Cache-Control")
	if strings.Contains(cacheControl, "no-store") {
		resp.Body = ioutil.NopCloser(strings.NewReader(string(body)))
		return nil
	}

	maxAge := s.parseMaxAge(cacheControl)
	if maxAge <= 0 && !strings.Contains(cacheControl, "no-cache") {
		maxAge = 300
	}

	if strings.Contains(cacheControl, "no-cache") {
		maxAge = 0
	}

	entry := &CacheEntry{
		StatusCode: resp.StatusCode,
		Header:     resp.Header.Clone(),
		Body:       body,
		ExpiresAt:  time.Now().Add(time.Duration(maxAge) * time.Second),
		Size:       int64(len(body)),
	}

	s.memCache.Put(cacheKey, entry)
	s.writeDiskCache(cacheKey, entry)

	resp.Body = ioutil.NopCloser(strings.NewReader(string(body)))
	return nil
}

func (s *CDNServer) parseMaxAge(cacheControl string) int {
	if cacheControl == "" {
		return 0
	}

	directives := strings.Split(cacheControl, ",")
	for _, d := range directives {
		d = strings.TrimSpace(d)
		if strings.HasPrefix(d, "s-maxage=") {
			val, _ := strconv.Atoi(strings.TrimPrefix(d, "s-maxage="))
			return val
		}
		if strings.HasPrefix(d, "max-age=") {
			val, _ := strconv.Atoi(strings.TrimPrefix(d, "max-age="))
			return val
		}
	}
	return 0
}

func NewLRUCache(maxBytes int64) *LRUCache {
	return &LRUCache{
		maxBytes: maxBytes,
		cache:    make(map[string]*lruNode),
	}
}

func (l *LRUCache) Put(key string, entry *CacheEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if node, ok := l.cache[key]; ok {
		l.currentBytes -= node.value.Size
		node.value = entry
		l.currentBytes += entry.Size
		l.moveToFrontLocked(key)
		l.evict()
		return
	}

	node := &lruNode{
		key:   key,
		value: entry,
	}
	l.cache[key] = node

	if l.head == nil {
		l.head = node
		l.tail = node
	} else {
		node.next = l.head
		l.head.prev = node
		l.head = node
	}

	l.currentBytes += entry.Size
	l.evict()
}

func (l *LRUCache) moveToFront(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.moveToFrontLocked(key)
}

func (l *LRUCache) moveToFrontLocked(key string) {
	node := l.cache[key]
	if node == l.head {
		return
	}

	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	if node == l.tail {
		l.tail = node.prev
	}

	node.prev = nil
	node.next = l.head
	if l.head != nil {
		l.head.prev = node
	}
	l.head = node
}

func (l *LRUCache) evict() {
	for l.currentBytes > l.maxBytes && l.tail != nil {
		tail := l.tail
		l.currentBytes -= tail.value.Size
		delete(l.cache, tail.key)

		l.tail = tail.prev
		if l.tail != nil {
			l.tail.next = nil
		} else {
			l.head = nil
		}
	}
}

func (l *LRUCache) Remove(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	node, ok := l.cache[key]
	if !ok {
		return
	}

	l.currentBytes -= node.value.Size
	delete(l.cache, key)

	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	if node == l.head {
		l.head = node.next
	}
	if node == l.tail {
		l.tail = node.prev
	}
}

func (s *CDNServer) getDiskPath(key string) string {
	hash := sha1.Sum([]byte(key))
	hashStr := hex.EncodeToString(hash[:])
	return filepath.Join(
		s.config.CacheDir,
		hashStr[0:2],
		hashStr[2:4],
		hashStr[4:],
	)
}

func (s *CDNServer) writeDiskCache(key string, entry *CacheEntry) {
	path := s.getDiskPath(key)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return
	}

	data, err := json.Marshal(entry)
	if err != nil {
		return
	}

	tmpPath := path + ".tmp"
	if err := ioutil.WriteFile(tmpPath, data, 0644); err != nil {
		os.Remove(tmpPath)
		return
	}

	os.Rename(tmpPath, path)
}

func (s *CDNServer) readDiskCache(key string) *CacheEntry {
	path := s.getDiskPath(key)
	if strings.HasSuffix(path, ".tmp") {
		return nil
	}

	data, err := ioutil.ReadFile(path)
	if err != nil {
		return nil
	}

	var entry CacheEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return nil
	}

	return &entry
}

func (s *CDNServer) deleteDiskCache(key string) {
	path := s.getDiskPath(key)
	os.Remove(path)
	os.Remove(path + ".tmp")
}

type ReverseProxy struct {
	upstreams []*url.URL
	current   int
	mu        sync.Mutex
}

func NewReverseProxy(upstreamURLs []string) *ReverseProxy {
	upstreams := make([]*url.URL, len(upstreamURLs))
	for i, u := range upstreamURLs {
		parsed, _ := url.Parse(u)
		upstreams[i] = parsed
	}
	return &ReverseProxy{
		upstreams: upstreams,
	}
}

func (p *ReverseProxy) getNextUpstream() *url.URL {
	p.mu.Lock()
	defer p.mu.Unlock()
	u := p.upstreams[p.current]
	p.current = (p.current + 1) % len(p.upstreams)
	return u
}

func (p *ReverseProxy) ServeHTTP(w http.ResponseWriter, r *http.Request, callback func(*http.Response) error) {
	upstream := p.getNextUpstream()

	outReq := r.Clone(r.Context())
	outReq.URL.Scheme = upstream.Scheme
	outReq.URL.Host = upstream.Host
	outReq.Host = upstream.Host
	outReq.RequestURI = ""

	client := &http.Client{}
	resp, err := client.Do(outReq)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	if callback != nil {
		if err := callback(resp); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
	resp.Body.Close()
}

func (s *CDNServer) handleStats(w http.ResponseWriter, r *http.Request) {
	s.statsMu.RLock()
	defer s.statsMu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.stats)
}

func (s *CDNServer) handleDeleteCache(w http.ResponseWriter, r *http.Request) {
	targetURL := r.URL.Query().Get("url")
	if targetURL == "" {
		http.Error(w, "url parameter is required", http.StatusBadRequest)
		return
	}

	cacheKey := targetURL
	s.memCache.Remove(cacheKey)
	s.deleteDiskCache(cacheKey)

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Cache deleted for: %s", targetURL)
}
