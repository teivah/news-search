// Package voyage is a minimal client for Voyage AI's embeddings API
// (https://docs.voyageai.com/reference/embeddings-api).
package voyage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	endpoint = "https://api.voyageai.com/v1/embeddings"

	// Model and Dimension are pinned: articles and queries are compared by
	// cosine distance, which only means something if both sides come from
	// the same model at the same width. Dimension matches schema.sql.
	Model     = "voyage-4-lite"
	Dimension = 1024

	// Voyage embeds a text differently depending on which side of a
	// retrieval it is on.
	InputDocument = "document"
	InputQuery    = "query"
)

type Client struct {
	apiKey string
	http   *http.Client
}

func NewClient(apiKey string) *Client {
	return &Client{apiKey: apiKey, http: &http.Client{Timeout: 30 * time.Second}}
}

type request struct {
	Input           []string `json:"input"`
	Model           string   `json:"model"`
	InputType       string   `json:"input_type"`
	OutputDimension int      `json:"output_dimension"`
}

type response struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
		Index     int       `json:"index"`
	} `json:"data"`
}

// Embed returns one embedding per input, in the inputs' order.
func (c *Client) Embed(ctx context.Context, inputType string, inputs []string) ([][]float32, error) {
	body, err := json.Marshal(request{
		Input:           inputs,
		Model:           Model,
		InputType:       inputType,
		OutputDimension: Dimension,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("voyage: status %d: %s", resp.StatusCode, msg)
	}

	var out response
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("voyage: decode response: %w", err)
	}
	if len(out.Data) != len(inputs) {
		return nil, fmt.Errorf("voyage: %d embeddings for %d inputs", len(out.Data), len(inputs))
	}
	embeddings := make([][]float32, len(inputs))
	for _, d := range out.Data {
		if d.Index < 0 || d.Index >= len(inputs) {
			return nil, fmt.Errorf("voyage: embedding index %d out of range", d.Index)
		}
		embeddings[d.Index] = d.Embedding
	}
	return embeddings, nil
}
