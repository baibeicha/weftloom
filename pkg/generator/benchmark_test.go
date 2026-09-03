package generator

import (
	"testing"

	"github.com/baibeicha/weftloom/internal/spec/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

func BenchmarkGenerate(b *testing.B) {
	spec, err := proto.LoadFiles([]string{"../../testdata/proto/echo.proto"})
	if err != nil {
		b.Fatalf("failed to load proto: %v", err)
	}

	op := spec.Services[0].Operations[0]

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Generate(op.Input, nil)
	}
}

func BenchmarkMapToDynamicPB(b *testing.B) {
	spec, err := proto.LoadFiles([]string{"../../testdata/proto/echo.proto"})
	if err != nil {
		b.Fatalf("failed to load proto: %v", err)
	}

	op := spec.Services[0].Operations[0]
	mDesc := op.RawDescriptor.(protoreflect.MethodDescriptor)
	reqDesc := mDesc.Input()
	msg := dynamicpb.NewMessage(reqDesc)

	data := map[string]interface{}{
		"id":    "item-12345",
		"text":  "hello world load test",
		"count": int64(100),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg.Reset()
		_ = MapToDynamicPB(data, msg)
	}
}

func BenchmarkDynamicPBToMap(b *testing.B) {
	spec, err := proto.LoadFiles([]string{"../../testdata/proto/echo.proto"})
	if err != nil {
		b.Fatalf("failed to load proto: %v", err)
	}

	op := spec.Services[0].Operations[0]
	mDesc := op.RawDescriptor.(protoreflect.MethodDescriptor)
	reqDesc := mDesc.Input()
	msg := dynamicpb.NewMessage(reqDesc)

	data := map[string]interface{}{
		"id":    "item-12345",
		"text":  "hello world load test",
		"count": int64(100),
	}
	_ = MapToDynamicPB(data, msg)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = DynamicPBToMap(msg)
	}
}