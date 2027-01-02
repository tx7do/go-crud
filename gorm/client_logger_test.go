package gorm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	windlog "github.com/tx7do/go-wind/log"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// captureWindLogger 捕获 go-wind 全局日志输出的桩实现。
type captureWindLogger struct {
	lastLevel string
	lastMsg   string
	calls     int
}

func (l *captureWindLogger) Debug(_ context.Context, msg string, _ ...any) {
	l.lastLevel, l.lastMsg, l.calls = "DEBUG", msg, l.calls+1
}
func (l *captureWindLogger) Info(_ context.Context, msg string, _ ...any) {
	l.lastLevel, l.lastMsg, l.calls = "INFO", msg, l.calls+1
}
func (l *captureWindLogger) Warn(_ context.Context, msg string, _ ...any) {
	l.lastLevel, l.lastMsg, l.calls = "WARN", msg, l.calls+1
}
func (l *captureWindLogger) Error(_ context.Context, msg string, _ ...any) {
	l.lastLevel, l.lastMsg, l.calls = "ERROR", msg, l.calls+1
}
func (l *captureWindLogger) Enabled(windlog.Level) bool { return true }
func (l *captureWindLogger) With(_ ...any) windlog.Logger {
	return l
}

// withCaptureLogger 临时替换 go-wind 全局 logger，测试结束后恢复。
func withCaptureLogger(t *testing.T) *captureWindLogger {
	t.Helper()
	orig := windlog.GetLogger()
	cap := &captureWindLogger{}
	windlog.SetLogger(cap)
	t.Cleanup(func() { windlog.SetLogger(orig) })
	return cap
}

// TestGormLogger_DefaultWarn 验证默认 logger 等级为 Warn，且注入的
// wind logger 会附带 module 标签。
func TestGormLogger_DefaultWarn(t *testing.T) {
	cap := withCaptureLogger(t)

	l := NewGormLogger(cap)
	gl, ok := l.(*gormLogger)
	require.True(t, ok)
	assert.Equal(t, logger.Warn, gl.cfg.LogLevel)
	assert.True(t, gl.cfg.IgnoreRecordNotFoundError)
	assert.False(t, gl.cfg.Colorful)
	assert.Equal(t, 100*time.Millisecond, gl.cfg.SlowThreshold)
}

// TestGormLogger_LogMode 验证 LogMode 返回克隆且不影响原 logger。
func TestGormLogger_LogMode(t *testing.T) {
	l := NewGormLoggerWithLevel(nil, logger.Warn)
	cloned := l.LogMode(logger.Error)

	gl := l.(*gormLogger)
	cg := cloned.(*gormLogger)
	assert.Equal(t, logger.Warn, gl.cfg.LogLevel, "原 logger 不应被修改")
	assert.Equal(t, logger.Error, cg.cfg.LogLevel, "克隆 logger 应使用新等级")
	assert.NotSame(t, gl, cg)
}

// TestGormLogger_Levels 验证 Info/Warn/Error 按等级门控输出。
func TestGormLogger_Levels(t *testing.T) {
	ctx := context.Background()

	t.Run("等级低于阈值时不输出", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Error) // Error 级：Info/Warn 均被门控

		l.Info(ctx, "info %d", 1)
		l.Warn(ctx, "warn %d", 2)
		assert.Equal(t, 0, cap.calls)

		l.Error(ctx, "error %d", 3)
		assert.Equal(t, 1, cap.calls)
		assert.Equal(t, "ERROR", cap.lastLevel)
		assert.Equal(t, "error 3", cap.lastMsg, "应做 Sprintf 格式化")
	})

	t.Run("Info 级别输出全部", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Info)

		l.Info(ctx, "i %s", "a")
		l.Warn(ctx, "w")
		l.Error(ctx, "e")
		assert.Equal(t, 3, cap.calls)
		assert.Equal(t, "ERROR", cap.lastLevel)
	})
}

// TestGormLogger_Trace 覆盖 Trace 的各分支。
func TestGormLogger_Trace(t *testing.T) {
	ctx := context.Background()
	fc := func() (string, int64) { return "SELECT 1", 1 }

	t.Run("Silent 直接返回", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Silent)
		l.Trace(ctx, time.Now(), fc, nil)
		l.Trace(ctx, time.Now(), fc, errors.New("boom"))
		assert.Equal(t, 0, cap.calls)
	})

	t.Run("RecordNotFound 被忽略", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Error) // IgnoreRecordNotFoundError=true
		l.Trace(ctx, time.Now(), fc, gorm.ErrRecordNotFound)
		assert.Equal(t, 0, cap.calls, "忽略的 NotFound 不应输出")
	})

	t.Run("普通错误输出 Error", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Error)
		l.Trace(ctx, time.Now(), fc, errors.New("db broken"))
		require.Equal(t, 1, cap.calls)
		assert.Equal(t, "ERROR", cap.lastLevel)
		assert.Contains(t, cap.lastMsg, "[GORM]")
		assert.Contains(t, cap.lastMsg, "db broken")
	})

	t.Run("慢查询输出 Warn", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Warn)
		begin := time.Now().Add(-200 * time.Millisecond) // 超过 100ms 慢查询阈值
		l.Trace(ctx, begin, fc, nil)
		require.Equal(t, 1, cap.calls)
		assert.Equal(t, "WARN", cap.lastLevel)
		assert.Contains(t, cap.lastMsg, "[GORM][SLOW]")
	})

	t.Run("普通 SQL 仅 Info 级别输出", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Info)
		l.Trace(ctx, time.Now(), fc, nil)
		require.Equal(t, 1, cap.calls)
		assert.Equal(t, "INFO", cap.lastLevel)
		assert.Contains(t, cap.lastMsg, "sql=SELECT 1")
	})

	t.Run("Warn 级别下普通 SQL 不输出", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Warn)
		l.Trace(ctx, time.Now(), fc, nil)
		assert.Equal(t, 0, cap.calls)
	})

	t.Run("Error 级别下慢查询不输出", func(t *testing.T) {
		cap := withCaptureLogger(t)
		l := NewGormLoggerWithLevel(nil, logger.Error)
		begin := time.Now().Add(-200 * time.Millisecond)
		l.Trace(ctx, begin, fc, nil)
		assert.Equal(t, 0, cap.calls)
	})
}
