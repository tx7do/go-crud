package nebula

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewClient_ValidationGuards(t *testing.T) {
	_, err := NewClient()
	assert.ErrorIs(t, err, ErrInvalidRequest) // space is empty

	_, err = NewClient(WithSpace("demo"), WithHost(":badport"))
	assert.ErrorIs(t, err, ErrInvalidRequest)

	fe := &fakeExecutor{}
	cli, err := NewClient(WithSessionExecutor(fe))
	require.NoError(t, err)
	require.NoError(t, cli.guardService())
	cli.Close() // pool is nil, should not panic

	var c *Client
	_, err = c.Execute(context.Background(), "SHOW SPACES;", nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, c.guardService(), ErrClientNotInitialized)
	c.Close() // should not panic
}

func TestSplitHostPort(t *testing.T) {
	h, p, err := splitHostPort("127.0.0.1:9669")
	require.NoError(t, err)
	assert.Equal(t, "127.0.0.1", h)
	assert.Equal(t, 9669, p)

	h, p, err = splitHostPort("nebula.local")
	require.NoError(t, err)
	assert.Equal(t, "nebula.local", h)
	assert.Equal(t, 9669, p)

	_, _, err = splitHostPort(":9669")
	assert.Error(t, err)

	_, _, err = splitHostPort("127.0.0.1:bad")
	assert.Error(t, err)
}

func TestIntegration_Nebula(t *testing.T) {
	if os.Getenv("KRATOS_IT") == "" {
		t.Skip("set KRATOS_IT=1 with NEBULA_ADDR and NEBULA_SPACE to run integration test")
	}
	addr := os.Getenv("NEBULA_ADDR")
	space := os.Getenv("NEBULA_SPACE")
	if addr == "" || space == "" {
		t.Skip("NEBULA_ADDR and NEBULA_SPACE are required")
	}

	cli, err := NewClient(
		WithHost(addr),
		WithSpace(space),
	)
	require.NoError(t, err)
	defer cli.Close()

	rs, err := cli.Execute(context.Background(), "SHOW TAGS;", nil)
	require.NoError(t, err)
	assert.True(t, rs.IsSucceed())
}
