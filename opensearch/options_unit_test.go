package opensearch

import (
	"net/http"
	"testing"
	"time"

	opensearchV4 "github.com/opensearch-project/opensearch-go/v4"
	"github.com/opensearch-project/opensearch-go/v4/opensearchtransport"
	"github.com/stretchr/testify/assert"
	"github.com/tx7do/go-wind/log"
)

type fakeOSSelector struct{}

func (fakeOSSelector) Select(conns []*opensearchtransport.Connection) (*opensearchtransport.Connection, error) {
	if len(conns) == 0 {
		return nil, nil
	}
	return conns[0], nil
}

type fakeOSSigner struct{}

func (fakeOSSigner) SignRequest(*http.Request) error { return nil }
func (fakeOSSigner) OverrideSigningPort(uint16)      {}

func TestAllOptions(t *testing.T) {
	ft := &fakeOSTransport{}
	hdr := http.Header{"X-Custom": []string{"v"}}

	c := &Client{options: &opensearchV4.Config{}}
	opts := []Option{
		WithAddresses("http://fake.local:9200", "http://fake2.local:9200"),
		WithUsername("admin"),
		WithPassword("secret"),
		WithEnableMetrics(true),
		WithEnableDebugLogger(true),
		WithDiscoverNodesOnStart(true),
		WithDiscoverNodesInterval(30 * time.Second),
		WithDisableRetry(true),
		WithEnableRetryOnTimeout(true),
		WithMaxRetries(3),
		WithCompressRequestBody(true),
		WithTransport(ft),
		WithSelector(fakeOSSelector{}),
		WithConnectionPoolFunc(func(conns []*opensearchtransport.Connection, sel opensearchtransport.Selector) opensearchtransport.ConnectionPool {
			return opensearchtransport.NewConnectionPool(conns, sel)
		}),
		WithRetryOnStatus(429, 503),
		WithRetryBackoff(func(int) time.Duration { return time.Millisecond }),
		WithSigner(fakeOSSigner{}),

		WithCACert([]byte("cert")),
		WithHeader(hdr),
		WithLogger(log.GetLogger()),
	}
	for _, o := range opts {
		o(c)
	}

	cfg := c.options
	assert.Equal(t, []string{"http://fake.local:9200", "http://fake2.local:9200"}, cfg.Addresses)
	assert.Equal(t, "admin", cfg.Username)
	assert.Equal(t, "secret", cfg.Password)
	assert.True(t, cfg.EnableMetrics)
	assert.True(t, cfg.EnableDebugLogger)
	assert.NotNil(t, cfg.DiscoverNodesOnStart)
	assert.True(t, *cfg.DiscoverNodesOnStart)
	assert.Equal(t, 30*time.Second, cfg.DiscoverNodesInterval)
	assert.True(t, cfg.DisableRetry)
	assert.True(t, cfg.EnableRetryOnTimeout)
	assert.Equal(t, 3, cfg.MaxRetries)
	assert.True(t, cfg.CompressRequestBody)
	assert.NotNil(t, cfg.Transport)
	assert.NotNil(t, cfg.Selector)
	assert.NotNil(t, cfg.ConnectionPoolFunc)
	assert.Equal(t, []int{429, 503}, cfg.RetryOnStatus)
	assert.NotNil(t, cfg.RetryBackoff)
	assert.NotNil(t, cfg.Signer)
	assert.Equal(t, []byte("cert"), cfg.CACert)
	assert.Equal(t, hdr, cfg.Header)
}
