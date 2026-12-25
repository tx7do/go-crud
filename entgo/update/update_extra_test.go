package update

import (
	"strings"
	"testing"

	"entgo.io/ent/dialect/sql"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
)

type spyModifyBuilder struct {
	called int
}

func (b *spyModifyBuilder) Modify(fns ...func(*sql.UpdateBuilder)) *spyModifyBuilder {
	b.called += len(fns)
	return b
}

func TestUpdateHelpers_Coverage(t *testing.T) {
	// BuildSetNullUpdater empty -> nil
	if BuildSetNullUpdater(nil) != nil {
		t.Fatal("expected nil updater for empty fields")
	}

	// BuildSetNullUpdate skips invalid identifiers
	u := sql.Update("users")
	BuildSetNullUpdate(u, []string{"firstName", "123bad"})
	q, _ := u.Query()
	if !strings.Contains(q, "first_name") || strings.Contains(q, "123bad") {
		t.Fatalf("unexpected set null SQL: %s", q)
	}

	// escape helpers
	if got := escapeSQLIdentifier(`a"b`); got != `a""b` {
		t.Fatalf("escapeSQLIdentifier = %q", got)
	}
	if got := escapeSQLLiteral(`a\'b`); got != `a\\''b` {
		t.Fatalf("escapeSQLLiteral = %q", got)
	}

	// ExtractJsonFieldKeyValues nil / typed-nil
	if ExtractJsonFieldKeyValues(nil, []string{"a"}, true) != nil {
		t.Fatal("expected nil for nil msg")
	}
	var typedNil *structpb.Struct
	if ExtractJsonFieldKeyValues(typedNil, []string{"a"}, true) != nil {
		t.Fatal("expected nil for typed-nil msg")
	}

	// SetJsonFieldValueUpdateBuilder invalid column -> nil
	if SetJsonFieldValueUpdateBuilder("bad;col", nil, []string{"a"}, true) != nil {
		t.Fatal("expected nil for invalid column")
	}
	if SetJsonNullFieldUpdateBuilder("bad;col", nil, []string{"a"}) != nil {
		t.Fatal("expected nil for invalid column")
	}

	// ApplyNilFieldMask nil mask
	b := &spyModifyBuilder{}
	ApplyNilFieldMask(nil, nil, b)
	if b.called != 0 {
		t.Fatal("nil updateMask should not call Modify")
	}
	ApplyNilFieldMask(nil, &fieldmaskpb.FieldMask{Paths: []string{"a"}}, b)
}
