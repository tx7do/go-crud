package nebula

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestOptions(t *testing.T) {
	c := &Client{}

	WithHostAddresses([]string{"h1:9669", "h2:9670"})(c)
	assert.Equal(t, []string{"h1:9669", "h2:9670"}, c.hosts)
	WithHostAddresses(nil)(c)
	assert.Equal(t, []string{"h1:9669", "h2:9670"}, c.hosts)

	WithHost("127.0.0.1:9669")(c)
	assert.Equal(t, []string{"127.0.0.1:9669"}, c.hosts)
	WithHost("")(c)
	assert.Equal(t, []string{"127.0.0.1:9669"}, c.hosts)

	WithUsername("alice")(c)
	assert.Equal(t, "alice", c.username)

	WithPassword("secret")(c)
	assert.Equal(t, "secret", c.password)
	WithPassword("")(c)
	assert.Equal(t, "secret", c.password)

	WithSpace("demo")(c)
	assert.Equal(t, "demo", c.space)
	WithSpace("")(c)
	assert.Equal(t, "demo", c.space)

	WithTimeout(3 * time.Second)(c)
	assert.Equal(t, 3*time.Second, c.timeout)
	WithTimeout(0)(c)
	assert.Equal(t, 3*time.Second, c.timeout)

	WithMaxConnPoolSize(20)(c)
	assert.Equal(t, 20, c.maxConnPoolSize)
	WithMaxConnPoolSize(-1)(c)
	assert.Equal(t, 20, c.maxConnPoolSize)

	WithLogger(nil)(c) // should not panic
}

func TestNoopLogger(t *testing.T) {
	var l noopLogger
	l.Info("info")
	l.Warn("warn")
	l.Error("error")
	l.Fatal("fatal")
}
