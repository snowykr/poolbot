package youtube

import (
	"net/http"
	"time"

	"poolbot/internal/ytdlp"
)

type SearchClient struct {
	httpClient *http.Client
}

type InnertubeClient struct {
	httpClient *http.Client
}

func NewSearchClientFromEnv(timeout time.Duration) (*SearchClient, error) {
	client, err := ytdlp.HTTPClientFromEnv(timeout)
	if err != nil {
		return nil, err
	}
	return &SearchClient{httpClient: client}, nil
}

func (c *SearchClient) HTTPClient() *http.Client {
	if c == nil {
		return nil
	}
	return c.httpClient
}

func NewInnertubeClientFromEnv(timeout time.Duration) (*InnertubeClient, error) {
	client, err := ytdlp.HTTPClientFromEnv(timeout)
	if err != nil {
		return nil, err
	}
	return &InnertubeClient{httpClient: client}, nil
}

func (c *InnertubeClient) HTTPClient() *http.Client {
	if c == nil {
		return nil
	}
	return c.httpClient
}
