package generator

import (
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

func TestMapToDynamicPB(t *testing.T) {
	spec, err := proto.LoadFiles([]string{"../../testdata/proto/echo.proto"})
	if err != nil {
		t.Fatalf("failed to load proto: %v", err)
	}

	op := spec.Services[0].Operations[0]
	mDesc, ok := op.RawDescriptor.(protoreflect.MethodDescriptor)
	if !ok {
		t.Fatalf("expected MethodDescriptor")
	}

	reqDesc := mDesc.Input()
	msg := dynamicpb.NewMessage(reqDesc)

	data := map[string]interface{}{
		"id":    "test-123",
		"text":  "hello world",
		"count": int64(42),
	}

	err = MapToDynamicPB(data, msg)
	if err != nil {
		t.Fatalf("MapToDynamicPB failed: %v", err)
	}

	fields := reqDesc.Fields()
	idVal := msg.Get(fields.ByName("id")).String()
	textVal := msg.Get(fields.ByName("text")).String()
	countVal := msg.Get(fields.ByName("count")).Int()

	if idVal != "test-123" {
		t.Errorf("expected id 'test-123', got %q", idVal)
	}
	if textVal != "hello world" {
		t.Errorf("expected text 'hello world', got %q", textVal)
	}
	if countVal != 42 {
		t.Errorf("expected count 42, got %d", countVal)
	}
}
