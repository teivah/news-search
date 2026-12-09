// Package jev is a minimal client for TypeSafe's Jev "System One" API
// (https://docs.typesafe.ai/api), which answers questions about a state.
// Its score and yes/no ("noul") questions are used here.
package jev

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
	endpoint = "https://api.typesafe.ai/v1/systemone"
	// Model is pinned rather than the "jev-latest" alias, so stored grades
	// all come from the same judge.
	Model = "jev-1.13.0"

	question = "answer"
)

type Client struct {
	apiKey string
	http   *http.Client
}

func NewClient(apiKey string) *Client {
	return &Client{apiKey: apiKey, http: &http.Client{Timeout: 30 * time.Second}}
}

type request struct {
	State     any                    `json:"state"`
	Model     string                 `json:"model"`
	Questions map[string]jevQuestion `json:"questions"`
}

type jevQuestion struct {
	Type         string   `json:"type"` // "score" or "noul"
	Instructions string   `json:"instructions"`
	Criteria     []string `json:"criteria,omitempty"`
}

type answer struct {
	Score float64 `json:"score"`
	Noul  float64 `json:"noul"`
}

type response struct {
	Answers map[string]answer `json:"answers"`
}

// Score asks Jev to place state on the scale levels describes, lowest
// first, following instructions. It returns a level's index, 0 for the
// first, or a value between two.
func (c *Client) Score(ctx context.Context, state any, instructions string, levels []string) (float64, error) {
	a, err := c.ask(ctx, state, jevQuestion{Type: "score", Instructions: instructions, Criteria: levels})
	return a.Score, err
}

// YesNo asks Jev a yes/no question about state. It returns how sure Jev
// is that the answer is yes, from 0 to 1.
func (c *Client) YesNo(ctx context.Context, state any, instructions string) (float64, error) {
	a, err := c.ask(ctx, state, jevQuestion{Type: "noul", Instructions: instructions})
	return a.Noul, err
}

func (c *Client) ask(ctx context.Context, state any, q jevQuestion) (answer, error) {
	body, err := json.Marshal(request{
		State:     state,
		Model:     Model,
		Questions: map[string]jevQuestion{question: q},
	})
	if err != nil {
		return answer{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return answer{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return answer{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return answer{}, fmt.Errorf("jev: status %d: %s", resp.StatusCode, msg)
	}

	var out response
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return answer{}, fmt.Errorf("jev: decode response: %w", err)
	}
	a, ok := out.Answers[question]
	if !ok {
		return answer{}, fmt.Errorf("jev: no answer in response")
	}
	return a, nil
}
