package influxdb

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/InfluxCommunity/influxdb3-go/v2/influxdb3"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestPointHelpers(t *testing.T) {
	// nil point safety
	if GetPointTag(nil, "a") != nil ||
		GetBoolPointTag(nil, "a") != nil ||
		GetUint32PointTag(nil, "a") != nil ||
		GetUint64PointTag(nil, "a") != nil ||
		GetEnumPointTag[int32](nil, "a", nil) != nil ||
		GetTimestampField(nil, "a") != nil ||
		GetUint32Field(nil, "a") != nil {
		t.Fatal("nil point helpers should all return nil")
	}

	now := time.Now().UTC().Truncate(time.Second)
	pt := influxdb3.NewPoint(
		"sensors",
		map[string]string{
			"host":   "node-1",
			"active": "true",
			"u32":    "42",
			"u64":    "9000",
			"badnum": "abc",
			"status": "OK",
			"empty":  "",
		},
		map[string]any{
			"ts":    now,
			"count": uint64(7),
			"zero":  uint64(0),
			"str":   "hello",
		},
		now,
	)

	if got := GetPointTag(pt, "host"); got == nil || *got != "node-1" {
		t.Fatalf("GetPointTag mismatch: %v", got)
	}
	if GetPointTag(pt, "empty") != nil || GetPointTag(pt, "missing") != nil {
		t.Fatal("expected nil for empty/missing tag")
	}
	if got := GetBoolPointTag(pt, "active"); got == nil || !*got {
		t.Fatalf("GetBoolPointTag mismatch: %v", got)
	}
	if got := GetUint32PointTag(pt, "u32"); got == nil || *got != 42 {
		t.Fatalf("GetUint32PointTag mismatch: %v", got)
	}
	if GetUint32PointTag(pt, "badnum") != nil {
		t.Fatal("expected nil for invalid uint32 tag")
	}
	if got := GetUint64PointTag(pt, "u64"); got == nil || *got != 9000 {
		t.Fatalf("GetUint64PointTag mismatch: %v", got)
	}
	if GetUint64PointTag(pt, "badnum") != nil {
		t.Fatal("expected nil for invalid uint64 tag")
	}

	type statusEnum int32
	enumMap := map[string]int32{"OK": 1}
	if got := GetEnumPointTag[statusEnum](pt, "status", enumMap); got == nil || *got != 1 {
		t.Fatalf("GetEnumPointTag mismatch: %v", got)
	}
	if GetEnumPointTag[statusEnum](pt, "host", enumMap) != nil {
		t.Fatal("expected nil for unknown enum tag")
	}

	if got := GetTimestampField(pt, "ts"); got == nil || !got.AsTime().Equal(now) {
		t.Fatalf("GetTimestampField mismatch: %v", got)
	}
	if GetTimestampField(pt, "str") != nil || GetTimestampField(pt, "missing") != nil {
		t.Fatal("expected nil for non-timestamp/missing field")
	}
	if got := GetUint32Field(pt, "count"); got == nil || *got != 7 {
		t.Fatalf("GetUint32Field mismatch: %v", got)
	}
	if GetUint32Field(pt, "zero") != nil || GetUint32Field(pt, "missing") != nil {
		t.Fatal("expected nil for zero/missing uint32 field")
	}
}

func TestScalarHelpersAndBuildQuery(t *testing.T) {
	tr, fa := true, false
	if BoolToString(nil) != "false" || BoolToString(&tr) != "true" || BoolToString(&fa) != "false" {
		t.Fatal("BoolToString mismatch")
	}
	u := uint64(123)
	if Uint64ToString(nil) != "0" || Uint64ToString(&u) != "123" {
		t.Fatal("Uint64ToString mismatch")
	}

	q, args := BuildQuery("cpu", map[string]any{"host": "h1"}, map[string]string{"host": "="}, []string{"usage"})
	if !strings.Contains(q, "SELECT usage FROM cpu WHERE host = ?") || len(args) != 1 || args[0] != "h1" {
		t.Fatalf("BuildQuery mismatch: q=%q args=%v", q, args)
	}
	qAll, _ := BuildQuery("cpu", nil, nil, nil)
	if qAll != "SELECT * FROM cpu" {
		t.Fatalf("BuildQuery empty mismatch: %q", qAll)
	}

	qp := BuildQueryWithParams("cpu", map[string]any{"host": "'h1'"}, nil, []string{"usage"})
	if !strings.Contains(qp, "SELECT usage FROM cpu WHERE host = 'h1'") {
		t.Fatalf("BuildQueryWithParams mismatch: %q", qp)
	}

	if _, err := ConvertAnyToPointsSafe([]any{"bad"}); err == nil {
		t.Fatal("expected error for non-point element")
	}
	pt := influxdb3.NewPointWithMeasurement("m")
	pts, err := ConvertAnyToPointsSafe([]any{pt})
	if err != nil || len(pts) != 1 {
		t.Fatalf("ConvertAnyToPointsSafe mismatch: pts=%v err=%v", pts, err)
	}

	for _, v := range []any{int64(1), int(2), uint64(3), float64(4), float32(5), uint32(6), int32(7), uint(8)} {
		if _, ok := numericToInt64(v); !ok {
			t.Fatalf("numericToInt64 failed for %T", v)
		}
	}
	if _, ok := numericToInt64("nope"); ok {
		t.Fatal("numericToInt64 should reject string")
	}
}

func TestStructToPoint(t *testing.T) {
	type sensor struct {
		Measurement string    `influx:"measurement"`
		DeviceID    string    `influx:"tag"`
		Temp        float64   `influx:"field"`
		Count       int64     `influx:"field"`
		Ok          bool      `influx:"field"`
		Note        string    `influx:"field"`
		At          time.Time `influx:"field"`
		TS          time.Time `influx:"time"`
	}

	now := time.Now().UTC().Truncate(time.Second)
	pt, err := StructToPoint(&sensor{
		Measurement: "sensors",
		DeviceID:    "dev-1",
		Temp:        23.5,
		Count:       3,
		Ok:          true,
		Note:        "ok",
		At:          now,
		TS:          now,
	})
	if err != nil {
		t.Fatalf("StructToPoint err: %v", err)
	}
	if pt.GetMeasurement() != "sensors" {
		t.Fatalf("unexpected measurement: %q", pt.GetMeasurement())
	}
	if tag, ok := pt.GetTag("device_id"); !ok || tag != "dev-1" {
		t.Fatalf("unexpected tag device_id: %q %v", tag, ok)
	}

	// error cases
	if _, err := StructToPoint("not-a-struct"); err == nil {
		t.Fatal("expected error for non-struct")
	}
	if _, err := StructToPoint(&struct {
		M string `influx:"measurement"`
	}{}); err == nil {
		t.Fatal("expected error for empty measurement")
	}
	if _, err := StructToPoint(&struct {
		M   string `influx:"measurement"`
		Tag int    `influx:"tag"`
	}{M: "m"}); err == nil {
		t.Fatal("expected error for non-string tag")
	}
}

func TestProtoMessageToPoint_AndMapperNilClient(t *testing.T) {
	if _, err := ProtoMessageToPoint(nil, nil); err == nil {
		t.Fatal("expected error for nil proto message")
	}
	// Timestamp message lacks measurement field -> returns clear error
	ts := timestamppb.New(time.Now().UTC())
	if _, err := ProtoMessageToPoint(ts, nil); err == nil {
		t.Fatal("expected error when measurement is missing")
	}

	if !hasTagHint("env_tag") || !hasTagHint("tag_env") || hasTagHint("name") || hasTagHint("") {
		t.Fatal("hasTagHint mismatch")
	}

	// 回归测试：Insert/BatchInsert/Query 传入 nil *Client 不应 panic
	type item struct{}
	if err := Insert[item](context.Background(), nil, &item{}, nil); err != ErrClientNotConnected {
		t.Fatalf("Insert(nil client) err=%v, want ErrClientNotConnected", err)
	}
	if err := BatchInsert[item](context.Background(), nil, []*item{{}}, nil); err != ErrClientNotConnected {
		t.Fatalf("BatchInsert(nil client) err=%v, want ErrClientNotConnected", err)
	}
	if _, err := Query[item](context.Background(), nil, "SELECT 1", nil); err != ErrClientNotConnected {
		t.Fatalf("Query(nil client) err=%v, want ErrClientNotConnected", err)
	}
}
