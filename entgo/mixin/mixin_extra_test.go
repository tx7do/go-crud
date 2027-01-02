package mixin

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"entgo.io/ent"

	"github.com/tx7do/go-crud/audit"
	"github.com/tx7do/go-crud/viewer"
)

// ---------------------------------------------------------------------------
// 测试用 fake mutation：实现 ent.Mutation，可配置字段/清除字段/Client 方法
// ---------------------------------------------------------------------------

type fakeMutation struct {
	op        ent.Op
	typ       string
	fields    map[string]ent.Value
	cleared   map[string]bool
	setFields map[string]ent.Value

	clientFn    func() []interface{}
	hasClient   bool
	edgeIDsFunc func(string) []int
}

func newFakeMutation(op ent.Op, typ string) *fakeMutation {
	return &fakeMutation{
		op:        op,
		typ:       typ,
		fields:    map[string]ent.Value{},
		cleared:   map[string]bool{},
		setFields: map[string]ent.Value{},
	}
}

func (m *fakeMutation) Op() ent.Op       { return m.op }
func (m *fakeMutation) Type() string     { return m.typ }
func (m *fakeMutation) Fields() []string { return keysOf(m.fields) }
func (m *fakeMutation) Field(f string) (ent.Value, bool) {
	v, ok := m.fields[f]
	return v, ok
}
func (m *fakeMutation) SetField(name string, value ent.Value) error {
	m.setFields[name] = value
	return nil
}
func (m *fakeMutation) AddedFields() []string               { return nil }
func (m *fakeMutation) AddedField(string) (ent.Value, bool) { return nil, false }
func (m *fakeMutation) AddField(string, ent.Value) error    { return nil }
func (m *fakeMutation) ClearedFields() []string             { return keysOf(m.cleared) }
func (m *fakeMutation) FieldCleared(name string) bool       { return m.cleared[name] }
func (m *fakeMutation) ClearField(name string) error        { m.cleared[name] = true; return nil }
func (m *fakeMutation) ResetField(name string) error        { delete(m.fields, name); return nil }
func (m *fakeMutation) AddedEdges() []string                { return nil }
func (m *fakeMutation) AddedIDs(string) []ent.Value         { return nil }
func (m *fakeMutation) RemovedEdges() []string              { return nil }
func (m *fakeMutation) RemovedIDs(string) []ent.Value       { return nil }
func (m *fakeMutation) ClearedEdges() []string              { return nil }
func (m *fakeMutation) EdgeCleared(string) bool             { return false }
func (m *fakeMutation) ClearEdge(string) error              { return nil }
func (m *fakeMutation) ResetEdge(string) error              { return nil }
func (m *fakeMutation) OldField(context.Context, string) (ent.Value, error) {
	return nil, errors.New("not supported")
}

// EdgeIDs 兼容生成的 mutation 提供的边 ID 查询（供 ensureComputedPath 兜底路径使用）
func (m *fakeMutation) EdgeIDs(name string) []int {
	if m.edgeIDsFunc != nil {
		return m.edgeIDsFunc(name)
	}
	return nil
}

// withClient 为 fake 挂上 Client() 方法（GetClientFromMutation 走该方法）
type clientAwareMutation struct {
	*fakeMutation
	client any
}

func (m *clientAwareMutation) Client() any { return m.client }

// ---------------------------------------------------------------------------
// 小工具
// ---------------------------------------------------------------------------

func keysOf[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// shouldAuditViewer 实现 viewer.Context 且 ShouldAudit() 可配置
type shouldAuditViewer struct {
	shouldAudit bool
	uid         int64
	tid         int64
}

func (s *shouldAuditViewer) UserID() int64                  { return s.uid }
func (s *shouldAuditViewer) TenantID() int64                { return s.tid }
func (s *shouldAuditViewer) OrgUnitID() int64               { return 0 }
func (s *shouldAuditViewer) Permissions() []string          { return nil }
func (s *shouldAuditViewer) Roles() []string                { return nil }
func (s *shouldAuditViewer) DataScope() []viewer.DataScope  { return nil }
func (s *shouldAuditViewer) TraceID() string                { return "trace-1" }
func (s *shouldAuditViewer) HasPermission(_, _ string) bool { return false }
func (s *shouldAuditViewer) IsPlatformContext() bool        { return false }
func (s *shouldAuditViewer) IsTenantContext() bool          { return s.tid > 0 }
func (s *shouldAuditViewer) IsSystemContext() bool          { return false }
func (s *shouldAuditViewer) ShouldAudit() bool              { return s.shouldAudit }

// spyAuditor 捕获审计条目
type spyAuditor struct {
	mu      sync.Mutex
	entries []*audit.Entry
}

func (s *spyAuditor) Record(_ context.Context, entry *audit.Entry) error {
	s.mu.Lock()
	s.entries = append(s.entries, entry)
	s.mu.Unlock()
	return nil
}

func (s *spyAuditor) Flush(_ context.Context) error { return nil }

func (s *spyAuditor) snapshot() []*audit.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*audit.Entry{}, s.entries...)
}

// waitForAudit 轮询等待异步 worker 把条目投递到 spyAuditor
func waitForAudit(t *testing.T, s *spyAuditor, want int) []*audit.Entry {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		got := s.snapshot()
		if len(got) >= want {
			return got
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("audit entries not delivered in time: want %d, got %d", want, len(s.snapshot()))
	return nil
}

// ---------------------------------------------------------------------------
// audit.go 内部函数
// ---------------------------------------------------------------------------

func TestGetPostValue(t *testing.T) {
	m := newFakeMutation(ent.OpCreate, "FakeMenu")
	m.fields["name"] = "hello"
	m.fields["password"] = "s3cret"
	m.fields["user_token"] = "tkn"

	changes := getPostValue(m)
	if changes["name"] != "hello" {
		t.Fatalf("plain field must pass through, got %v", changes["name"])
	}
	if changes["password"] != "********" {
		t.Fatalf("password must be masked, got %v", changes["password"])
	}
	if changes["user_token"] != "********" {
		t.Fatalf("token substring must be masked, got %v", changes["user_token"])
	}
	if len(changes) != 3 {
		t.Fatalf("unexpected change set: %v", changes)
	}

	// 空字段集合返回空 map
	if got := getPostValue(newFakeMutation(ent.OpCreate, "FakeMenu")); len(got) != 0 {
		t.Fatalf("empty mutation must yield empty map, got %v", got)
	}
}

func TestBuildPostDataFromValue(t *testing.T) {
	if buildPostDataFromValue(nil) != nil {
		t.Fatal("nil value must yield nil")
	}
	// 基本类型直接跳过
	if buildPostDataFromValue(42) != nil {
		t.Fatal("int value must yield nil")
	}
	if buildPostDataFromValue("str") != nil {
		t.Fatal("string value must yield nil")
	}

	// 结构体序列化为 map 并脱敏
	type row struct {
		ID       uint32 `json:"id"`
		Name     string `json:"name"`
		Password string `json:"password"`
	}
	got := buildPostDataFromValue(&row{ID: 1, Name: "x", Password: "p"})
	if got == nil {
		t.Fatal("struct value must serialize to map")
	}
	if got["name"] != "x" {
		t.Fatalf("non-sensitive field preserved, got %v", got["name"])
	}
	if got["password"] != "********" {
		t.Fatalf("password must be masked, got %v", got["password"])
	}

	// 无法序列化的值（channel）→ nil
	if buildPostDataFromValue(make(chan int)) != nil {
		t.Fatal("unmarshalable value must yield nil")
	}

	// 序列化为非对象 JSON（数组）→ Unmarshal 到 map 失败 → nil
	if buildPostDataFromValue([]string{"a", "b"}) != nil {
		t.Fatal("array JSON must yield nil")
	}
}

func TestExtractTargetID(t *testing.T) {
	if got := extractTargetID(nil); got != "" {
		t.Fatalf("nil → %q, want empty", got)
	}

	// 值类型 ID() 方法
	withMethod := auditRowWithMethod{id: 42}
	if got := extractTargetID(withMethod); got != "42" {
		t.Fatalf("value with ID() = %q, want 42", got)
	}
	// 指针 ID() 方法
	if got := extractTargetID(&withMethod); got != "42" {
		t.Fatalf("pointer with ID() = %q, want 42", got)
	}

	// 指针结构体字段 ID / Id
	p := &auditRowFields{ID: 77}
	if got := extractTargetID(p); got != "77" {
		t.Fatalf("ID field = %q, want 77", got)
	}
	q := &auditRowAltFields{Id: 88}
	if got := extractTargetID(q); got != "88" {
		t.Fatalf("Id field = %q, want 88", got)
	}

	// 非指针结构体字段 Id
	v := auditRowAltFields{Id: 99}
	if got := extractTargetID(v); got != "99" {
		t.Fatalf("value Id field = %q, want 99", got)
	}

	// 无方法无字段：回退到 fmt
	if got := extractTargetID("plain"); got != "plain" {
		t.Fatalf("fallback = %q, want plain", got)
	}
	if got := extractTargetID(&auditRowFields{}); got == "" {
		t.Log("empty struct fallback produced empty string")
	}
}

type auditRowWithMethod struct{ id uint32 }

func (r auditRowWithMethod) ID() uint32 { return r.id }

type auditRowFields struct {
	ID   uint32 `json:"id"`
	Name string `json:"name"`
}

type auditRowAltFields struct {
	Id   uint32
	Name string
}

func TestAddSensitiveField(t *testing.T) {
	AddSensitiveField("company_secret_key")
	if !isSensitiveField("company_secret_key") {
		t.Fatal("added sensitive field must be detected")
	}
	if !isSensitiveField("COMPANY_SECRET_KEY_X") {
		t.Fatal("detection must be case-insensitive")
	}
	if isSensitiveField("harmless") {
		t.Fatal("non-sensitive field must not match")
	}
}

// ---------------------------------------------------------------------------
// Audit Hooks：真实 hook 链路（含异步投递）
// ---------------------------------------------------------------------------

func TestAuditHook_PassthroughBranches(t *testing.T) {
	hook := Audit{}.Hooks()[0]

	t.Run("non-write op skips audit", func(t *testing.T) {
		m := newFakeMutation(0, "FakeMenu") // 非写操作
		next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
			return "done", nil
		})
		mutator := hook(next)
		v, err := mutator.Mutate(context.Background(), m)
		if err != nil || v != "done" {
			t.Fatalf("non-write op must pass through: v=%v err=%v", v, err)
		}
	})

	t.Run("missing viewer skips audit", func(t *testing.T) {
		m := newFakeMutation(ent.OpCreate, "FakeMenu")
		next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
			return "done", nil
		})
		if v, err := hook(next).Mutate(context.Background(), m); err != nil || v != "done" {
			t.Fatalf("missing viewer must pass through: v=%v err=%v", v, err)
		}
	})

	t.Run("viewer without audit skips", func(t *testing.T) {
		m := newFakeMutation(ent.OpCreate, "FakeMenu")
		ctx := viewer.WithContext(context.Background(), &shouldAuditViewer{shouldAudit: false})
		next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
			return "done", nil
		})
		if v, err := hook(next).Mutate(ctx, m); err != nil || v != "done" {
			t.Fatalf("ShouldAudit=false must pass through: v=%v err=%v", v, err)
		}
	})
}

func TestAuditHook_MutationErrorPropagates(t *testing.T) {
	hook := Audit{}.Hooks()[0]
	m := newFakeMutation(ent.OpDelete, "FakeMenu")
	ctx := viewer.WithContext(context.Background(), &shouldAuditViewer{shouldAudit: true})
	next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
		return nil, errors.New("db broken")
	})
	if _, err := hook(next).Mutate(ctx, m); err == nil || err.Error() != "db broken" {
		t.Fatalf("mutation error must propagate unchanged, got %v", err)
	}
}

func TestAuditHook_RecordsEntry(t *testing.T) {
	hook := Audit{}.Hooks()[0]
	spy := &spyAuditor{}

	m := newFakeMutation(ent.OpUpdate, "FakeMenu")
	m.fields["name"] = "renamed"

	ctx := viewer.WithContext(context.Background(), &shouldAuditViewer{shouldAudit: true, uid: 5, tid: 7})
	ctx = audit.WithAuditor(ctx, spy)

	next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
		return &auditRowFields{ID: 9, Name: "renamed"}, nil
	})

	v, err := hook(next).Mutate(ctx, m)
	if err != nil || v == nil {
		t.Fatalf("hook must return the value: v=%v err=%v", v, err)
	}

	entries := waitForAudit(t, spy, 1)
	entry := entries[0]
	if entry.Resource != "FakeMenu" {
		t.Fatalf("resource = %q", entry.Resource)
	}
	if entry.Operation != audit.Operation(ent.OpUpdate.String()) {
		t.Fatalf("operation = %q, want %q", entry.Operation, ent.OpUpdate.String())
	}
	if entry.TargetID != "9" {
		t.Fatalf("target id = %q, want 9", entry.TargetID)
	}
	if entry.TraceID != "trace-1" {
		t.Fatalf("trace id = %q", entry.TraceID)
	}
	if entry.UserID != 5 || entry.TenantID != 7 {
		t.Fatalf("user/tenant = %d/%d, want 5/7", entry.UserID, entry.TenantID)
	}
	if entry.Status != audit.StatusOK {
		t.Fatalf("status = %v", entry.Status)
	}
	// PostValue 来自返回实体（PostValue 由实体序列化而来）
	var post map[string]any
	if err := jsonUnmarshalCheck(entry.PostValue, &post); err != nil || post["id"] != float64(9) {
		t.Fatalf("post value must come from returned entity: %s (%v)", string(entry.PostValue), err)
	}
}

func TestAuditHook_FallsBackToMutationFields(t *testing.T) {
	hook := Audit{}.Hooks()[0]
	spy := &spyAuditor{}

	// value 是基本类型：buildPostDataFromValue 返回 nil，回退到 getPostValue(m)
	m := newFakeMutation(ent.OpCreate, "FakeMenu")
	m.fields["name"] = "bob"
	m.fields["email"] = "a@b.c"

	ctx := viewer.WithContext(context.Background(), &shouldAuditViewer{shouldAudit: true})
	ctx = audit.WithAuditor(ctx, spy)

	next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
		return 123, nil // 基本类型 → PostValue 走 mutation 字段
	})

	if _, err := hook(next).Mutate(ctx, m); err != nil {
		t.Fatalf("hook error: %v", err)
	}

	entries := waitForAudit(t, spy, 1)
	var post map[string]any
	if err := jsonUnmarshalCheck(entries[0].PostValue, &post); err != nil {
		t.Fatalf("post value must be mutation fields json: %v", err)
	}
	if post["name"] != "bob" {
		t.Fatalf("post name = %v", post["name"])
	}
	if post["email"] != "********" {
		t.Fatalf("post email must be masked, got %v", post["email"])
	}
}

func TestAuditHook_MissingAuditContextStillSucceeds(t *testing.T) {
	hook := Audit{}.Hooks()[0]
	m := newFakeMutation(ent.OpCreate, "FakeMenu")
	ctx := viewer.WithContext(context.Background(), &shouldAuditViewer{shouldAudit: true})

	next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
		return "ok", nil
	})
	v, err := hook(next).Mutate(ctx, m)
	if err != nil || v != "ok" {
		t.Fatalf("missing AuditContext must not fail the write: v=%v err=%v", v, err)
	}
}

func jsonUnmarshalCheck(b []byte, v any) error {
	if len(b) == 0 {
		return errors.New("empty json")
	}
	return json.Unmarshal(b, v)
}

// ---------------------------------------------------------------------------
// tree_path.go hooks
// ---------------------------------------------------------------------------

func TestValidatePathHook(t *testing.T) {
	hook := validatePathHook()
	next := ent.MutateFunc(func(_ context.Context, m ent.Mutation) (ent.Value, error) {
		return "saved", nil
	})
	mutator := hook(next)

	cases := []struct {
		name    string
		path    ent.Value
		wantErr bool
	}{
		{"valid path", "/1/2/", false},
		{"empty path", "", false},
		{"missing trailing slash", "/1/2", true},
		{"no leading slash", "1/2/", true},
		{"bare text", "abc", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newFakeMutation(ent.OpCreate, "FakeMenu")
			m.fields["path"] = tc.path
			_, err := mutator.Mutate(context.Background(), m)
			if tc.wantErr && err == nil {
				t.Fatalf("path %q must fail", tc.path)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("path %q must pass, got %v", tc.path, err)
			}
			if tc.wantErr && err != nil && !strings.Contains(err.Error(), "path") {
				t.Fatalf("error must mention path, got %v", err)
			}
		})
	}

	// path 未设置：直接放行
	m := newFakeMutation(ent.OpCreate, "FakeMenu")
	if _, err := mutator.Mutate(context.Background(), m); err != nil {
		t.Fatalf("unset path must pass, got %v", err)
	}
}

func TestEnsureComputedPath(t *testing.T) {
	t.Run("skips when path already set", func(t *testing.T) {
		m := &clientAwareMutation{fakeMutation: newFakeMutation(ent.OpCreate, "FakeMenu"), client: "cli"}
		m.fields["path"] = "/already/"
		ensureComputedPath(m)
		if _, ok := m.setFields["path"]; ok {
			t.Fatal("existing path must not be overwritten")
		}
	})

	t.Run("computes root path when no parent", func(t *testing.T) {
		m := &clientAwareMutation{fakeMutation: newFakeMutation(ent.OpCreate, "FakeMenu"), client: "cli"}
		ensureComputedPath(m)
		if got, _ := m.setFields["path"].(string); got != "/" {
			t.Fatalf("root path = %q, want /", got)
		}
	})

	t.Run("computes from parent_id in all numeric types", func(t *testing.T) {
		parents := []ent.Value{int(6), int32(6), int64(6), uint(6), uint32(6), uint64(6)}
		for _, p := range parents {
			m := &clientAwareMutation{fakeMutation: newFakeMutation(ent.OpCreate, "FakeMenu"), client: "cli"}
			m.fields["parent_id"] = p
			ensureComputedPath(m)
			got, _ := m.setFields["path"].(string)
			if got != "/6/" {
				t.Fatalf("parent %T → path %q, want /6/", p, got)
			}
		}
	})

	t.Run("computes from edge ids fallback", func(t *testing.T) {
		m := &clientAwareMutation{fakeMutation: newFakeMutation(ent.OpCreate, "FakeMenu"), client: "cli"}
		m.edgeIDsFunc = func(string) []int { return []int{9, 10} }
		ensureComputedPath(m)
		if got, _ := m.setFields["path"].(string); got != "/9/" {
			t.Fatalf("edge fallback path = %q, want /9/", got)
		}
	})

	t.Run("mutation without client does nothing", func(t *testing.T) {
		m := newFakeMutation(ent.OpCreate, "FakeMenu") // 无 Client 方法
		ensureComputedPath(m)
		if _, ok := m.setFields["path"]; ok {
			t.Fatal("no client → no SetField")
		}
	})

	t.Run("computedPathHook injects before mutate", func(t *testing.T) {
		hook := computedPathHook()
		nextCalled := false
		next := ent.MutateFunc(func(_ context.Context, _ ent.Mutation) (ent.Value, error) {
			nextCalled = true
			return "saved", nil
		})
		m := &clientAwareMutation{fakeMutation: newFakeMutation(ent.OpCreate, "FakeMenu"), client: "cli"}
		m.fields["parent_id"] = uint32(3)
		v, err := hook(next).Mutate(context.Background(), m)
		if err != nil || v != "saved" || !nextCalled {
			t.Fatalf("computedPathHook: v=%v err=%v nextCalled=%v", v, err, nextCalled)
		}
		if got, _ := m.setFields["path"].(string); got != "/3/" {
			t.Fatalf("hook must inject path, got %q", got)
		}
	})
}

// ---------------------------------------------------------------------------
// tree.go：Tree/Tree64 的 Fields 与 Edges（此前 0%）
// ---------------------------------------------------------------------------

type fakeTreeTable struct{}

func (fakeTreeTable) Type() {}

func TestTreeMixinFieldsAndEdges(t *testing.T) {
	fields := Tree[fakeTreeTable]{}.Fields()
	if len(fields) != 1 {
		t.Fatalf("Tree must contribute 1 field (parent_id), got %d", len(fields))
	}
	if got := fields[0].Descriptor().Name; got != "parent_id" {
		t.Fatalf("field name = %q", got)
	}

	edges := Tree[fakeTreeTable]{}.Edges()
	if len(edges) != 1 {
		t.Fatalf("Tree must contribute 1 edge pair, got %d", len(edges))
	}
	// To("children").From("parent").Unique().Field("parent_id") 返回 From 建的
	// 反向边：Descriptor().Name 是 "parent"，Ref 指向正向 "children"，并绑定 parent_id
	ed := edges[0].Descriptor()
	if ed.Name != "parent" {
		t.Fatalf("edge name = %q, want parent", ed.Name)
	}
	if ed.Ref == nil || ed.Ref.Name != "children" {
		t.Fatalf("edge ref = %+v, want children", ed.Ref)
	}
	if ed.Field != "parent_id" {
		t.Fatalf("edge field = %q, want parent_id", ed.Field)
	}

	fields64 := Tree64[fakeTreeTable]{}.Fields()
	if len(fields64) != 1 || fields64[0].Descriptor().Name != "parent_id" {
		t.Fatalf("Tree64 fields wrong: %+v", fields64)
	}
	if got := fields64[0].Descriptor().Info.Type; got == 0 {
		t.Log("Tree64 parent_id type descriptor empty")
	}
	edges64 := Tree64[fakeTreeTable]{}.Edges()
	if len(edges64) != 1 {
		t.Fatalf("Tree64 must contribute 1 edge pair, got %d", len(edges64))
	}
}

// ---------------------------------------------------------------------------
// ip_address.go：字段校验器
// ---------------------------------------------------------------------------

func TestIpAddressFieldValidator(t *testing.T) {
	fields := IpAddress{}.Fields()
	desc := fields[0].Descriptor()
	if desc.Name != "ip_address" {
		t.Fatalf("field name = %q", desc.Name)
	}
	if len(desc.Validators) == 0 {
		t.Fatal("ip_address must carry a validator")
	}
	// MaxLen(45) 也会追加一个 validator，逐个跑完全部 string 校验器
	var validators []func(string) error
	for _, v := range desc.Validators {
		if fn, ok := v.(func(string) error); ok {
			validators = append(validators, fn)
		}
	}
	if len(validators) == 0 {
		t.Fatal("ip_address must carry at least one func(string) error validator")
	}
	runAll := func(s string) error {
		for _, fn := range validators {
			if err := fn(s); err != nil {
				return err
			}
		}
		return nil
	}
	if err := runAll("192.168.1.1"); err != nil {
		t.Fatalf("valid ipv4 rejected: %v", err)
	}
	if err := runAll("::1"); err != nil {
		t.Fatalf("valid ipv6 rejected: %v", err)
	}
	if err := runAll(""); err != nil {
		t.Fatalf("empty ip must pass (NULL 语义): %v", err)
	}
	if err := runAll("not-an-ip"); err == nil {
		t.Fatal("invalid ip must be rejected")
	}
	if err := runAll("999.999.1.1"); err == nil {
		t.Fatal("malformed ipv4 must be rejected")
	}
}
