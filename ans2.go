package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"
)

const (
	defaultQdrantURL   = "http://localhost:6333"
	articlesCollection = "articles"
	articleVectorDim   = 4
	bulkInsertBaseID   = 10_000
	bulkBatchSize      = 100
)

type qdrantClient struct {
	baseURL    string
	collection string
	httpClient *http.Client
}

type qdrantResponse struct {
	Result json.RawMessage `json:"result"`
	Status string          `json:"status"`
	Time   float64         `json:"time"`
	Error  string          `json:"error"`
}

type point struct {
	ID      int                    `json:"id"`
	Vector  []float32              `json:"vector"`
	Payload map[string]interface{} `json:"payload"`
}

type searchPoint struct {
	ID      interface{}            `json:"id"`
	Score   float64                `json:"score"`
	Payload map[string]interface{} `json:"payload"`
}

func newQdrantClient(baseURL, collection string) *qdrantClient {
	return &qdrantClient{
		baseURL:    baseURL,
		collection: collection,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}
}

func main() {
	ctx := context.Background()
	client := newQdrantClient(envOrDefault("QDRANT_URL", defaultQdrantURL), articlesCollection)

	if err := client.ensureCollection(ctx, articleVectorDim); err != nil {
		log.Fatalf("gagal menyiapkan collection: %v", err)
	}

	articles := []point{
		{
			ID:     1,
			Vector: []float32{0.9, 0.1, 0.3, 0.7},
			Payload: map[string]interface{}{"title": "Memahami Dasar Golang"},
		},
		{
			ID:     2,
			Vector: []float32{0.2, 0.8, 0.4, 0.3},
			Payload: map[string]interface{}{"title": "Membangun REST API"},
		},
		{
			ID:     3,
			Vector: []float32{0.5, 0.4, 0.8, 0.1},
			Payload: map[string]interface{}{"title": "Concurrency di Go"},
		},
	}

	if err := client.upsertPoints(ctx, articles); err != nil {
		log.Fatalf("gagal menyimpan artikel: %v", err)
	}

	title, err := client.searchMostSimilarTitle(ctx, []float32{0.1, 0.2, 0.3, 0.4})
	if err != nil {
		log.Fatalf("gagal melakukan pencarian: %v", err)
	}
	fmt.Printf("Artikel paling mirip: %s\n", title)

	vectors, payloads := generateEmbeddings(1000, 128)
	if err := client.BulkInsert(vectors, payloads); err != nil {
		log.Fatalf("bulk insert gagal: %v", err)
	}
	log.Println("Bulk insert selesai tanpa error")
}

func (c *qdrantClient) ensureCollection(ctx context.Context, dim int) error {
	body := map[string]interface{}{
		"vectors": map[string]interface{}{
			"size":     dim,
			"distance": "Cosine",
		},
	}
	_, status, err := c.request(ctx, http.MethodPut, fmt.Sprintf("/collections/%s", c.collection), body)
	if err != nil {
		if status == http.StatusConflict {
			return nil
		}
		return err
	}
	return nil
}

func (c *qdrantClient) upsertPoints(ctx context.Context, points []point) error {
	if len(points) == 0 {
		return nil
	}
	payload := map[string]interface{}{"points": points}
	_, _, err := c.request(ctx, http.MethodPut, fmt.Sprintf("/collections/%s/points", c.collection), payload)
	return err
}

func (c *qdrantClient) searchMostSimilarTitle(ctx context.Context, vector []float32) (string, error) {
	payload := map[string]interface{}{
		"vector":       vector,
		"limit":        1,
		"with_payload": true,
	}
	resp, _, err := c.request(ctx, http.MethodPost, fmt.Sprintf("/collections/%s/points/search", c.collection), payload)
	if err != nil {
		return "", err
	}
	var results []searchPoint
	if err := json.Unmarshal(resp.Result, &results); err != nil {
		return "", fmt.Errorf("gagal parsing hasil pencarian: %w", err)
	}
	if len(results) == 0 {
		return "", errors.New("tidak ada hasil pencarian")
	}
	title, _ := results[0].Payload["title"].(string)
	if title == "" {
		return "", errors.New("title tidak ditemukan pada payload")
	}
	return title, nil
}

// BulkInsert meng-upsert embedding secara konkuren dengan batch 100 data.
func (c *qdrantClient) BulkInsert(vectors [][]float32, payloads []map[string]interface{}) error {
	if len(vectors) != len(payloads) {
		return errors.New("jumlah vector dan payload harus sama")
	}
	if len(vectors) == 0 {
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	total := len(vectors)
	batches := (total + bulkBatchSize - 1) / bulkBatchSize
	errCh := make(chan error, batches)
	var wg sync.WaitGroup

	for start := 0; start < total; start += bulkBatchSize {
		end := start + bulkBatchSize
		if end > total {
			end = total
		}

		batch := make([]point, 0, end-start)
		for i := start; i < end; i++ {
			batch = append(batch, point{
				ID:      bulkInsertBaseID + i,
				Vector:  vectors[i],
				Payload: payloads[i],
			})
		}

		wg.Add(1)
		go func(batchPoints []point) {
			defer wg.Done()
			if ctx.Err() != nil {
				return
			}
			if err := c.upsertPoints(ctx, batchPoints); err != nil {
				select {
				case errCh <- err:
				default:
				}
				cancel()
			}
		}(batch)
	}

	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func (c *qdrantClient) request(ctx context.Context, method, path string, payload interface{}) (*qdrantResponse, int, error) {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, 0, fmt.Errorf("gagal serialisasi payload: %w", err)
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if len(respBody) == 0 {
		return &qdrantResponse{Status: resp.Status}, resp.StatusCode, nil
	}

	var parsed qdrantResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("gagal parsing response: %w (body: %s)", err, string(respBody))
	}

	if resp.StatusCode >= 400 || parsed.Status == "error" {
		if parsed.Error != "" {
			return nil, resp.StatusCode, errors.New(parsed.Error)
		}
		return nil, resp.StatusCode, fmt.Errorf("qdrant error: %s", resp.Status)
	}

	return &parsed, resp.StatusCode, nil
}

func generateEmbeddings(count, dim int) ([][]float32, []map[string]interface{}) {
	rand.Seed(time.Now().UnixNano())
	vectors := make([][]float32, count)
	payloads := make([]map[string]interface{}, count)
	for i := 0; i < count; i++ {
		vec := make([]float32, dim)
		for j := 0; j < dim; j++ {
			vec[j] = rand.Float32()
		}
		vectors[i] = vec
		payloads[i] = map[string]interface{}{
			"title": fmt.Sprintf("Embedding-%04d", i+1),
		}
	}
	return vectors, payloads
}

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}