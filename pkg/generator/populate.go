package generator

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MapToDynamicPB populates a dynamicpb.Message directly from generated map data.
// It bypasses json.Marshal / protojson.Unmarshal roundtrip for optimal performance.
func MapToDynamicPB(data interface{}, msg *dynamicpb.Message) error {
	if data == nil || msg == nil {
		return nil
	}

	m, ok := data.(map[string]interface{})
	if !ok {
		return fmt.Errorf("expected map[string]interface{}, got %T", data)
	}

	msgDesc := msg.Type().Descriptor()
	fields := msgDesc.Fields()

	for k, v := range m {
		if v == nil {
			continue
		}

		fd := fields.ByName(protoreflect.Name(k))
		if fd == nil {
			fd = fields.ByJSONName(k)
		}
		if fd == nil {
			continue
		}

		val, err := convertToProtoValue(v, fd, msg)
		if err != nil {
			return fmt.Errorf("field %s: %w", k, err)
		}
		msg.Set(fd, val)
	}

	return nil
}

// DynamicPBToMap converts a dynamicpb.Message to a map[string]interface{}.
func DynamicPBToMap(msg *dynamicpb.Message) map[string]interface{} {
	if msg == nil {
		return nil
	}
	result := make(map[string]interface{})
	msg.Range(func(fd protoreflect.FieldDescriptor, val protoreflect.Value) bool {
		name := string(fd.Name())
		result[name] = protoValueToInterface(val, fd)
		return true
	})
	return result
}

func protoValueToInterface(val protoreflect.Value, fd protoreflect.FieldDescriptor) interface{} {
	if fd.IsList() {
		list := val.List()
		res := make([]interface{}, list.Len())
		for i := 0; i < list.Len(); i++ {
			res[i] = protoSingleValueToInterface(list.Get(i), fd)
		}
		return res
	}
	if fd.IsMap() {
		mapVal := val.Map()
		res := make(map[string]interface{})
		mapVal.Range(func(mk protoreflect.MapKey, mv protoreflect.Value) bool {
			res[mk.String()] = protoSingleValueToInterface(mv, fd.MapValue())
			return true
		})
		return res
	}
	return protoSingleValueToInterface(val, fd)
}

func protoSingleValueToInterface(val protoreflect.Value, fd protoreflect.FieldDescriptor) interface{} {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return val.Bool()
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return int64(val.Int())
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return val.Int()
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return int64(val.Uint())
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return int64(val.Uint())
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return val.Float()
	case protoreflect.StringKind:
		return val.String()
	case protoreflect.BytesKind:
		return val.Bytes()
	case protoreflect.EnumKind:
		num := val.Enum()
		enumVal := fd.Enum().Values().ByNumber(num)
		if enumVal != nil {
			return string(enumVal.Name())
		}
		return int64(num)
	case protoreflect.MessageKind, protoreflect.GroupKind:
		if childMsg, ok := val.Message().Interface().(*dynamicpb.Message); ok {
			return DynamicPBToMap(childMsg)
		}
		return val.Interface()
	default:
		return val.Interface()
	}
}

func convertToProtoValue(v interface{}, fd protoreflect.FieldDescriptor, parentMsg *dynamicpb.Message) (protoreflect.Value, error) {
	if fd.IsList() {
		arr, ok := v.([]interface{})
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected []interface{} for repeated field, got %T", v)
		}
		list := parentMsg.NewField(fd).List()
		for _, item := range arr {
			if item == nil {
				continue
			}
			elemVal, err := convertSingleValue(item, fd)
			if err != nil {
				return protoreflect.Value{}, err
			}
			list.Append(elemVal)
		}
		return protoreflect.ValueOfList(list), nil
	}

	if fd.IsMap() {
		m, ok := v.(map[string]interface{})
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected map[string]interface{} for map field, got %T", v)
		}
		mapVal := parentMsg.NewField(fd).Map()
		keyDesc := fd.MapKey()
		valDesc := fd.MapValue()

		for mk, mv := range m {
			kVal, err := convertMapKey(mk, keyDesc)
			if err != nil {
				return protoreflect.Value{}, err
			}
			vVal, err := convertSingleValue(mv, valDesc)
			if err != nil {
				return protoreflect.Value{}, err
			}
			mapVal.Set(kVal.MapKey(), vVal)
		}
		return protoreflect.ValueOfMap(mapVal), nil
	}

	return convertSingleValue(v, fd)
}

func convertMapKey(k string, keyDesc protoreflect.FieldDescriptor) (protoreflect.Value, error) {
	switch keyDesc.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(k), nil
	case protoreflect.BoolKind:
		b, err := strconv.ParseBool(k)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfBool(b), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		i, err := strconv.ParseInt(k, 10, 32)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfInt32(int32(i)), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		i, err := strconv.ParseInt(k, 10, 64)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfInt64(i), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		u, err := strconv.ParseUint(k, 10, 32)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfUint32(uint32(u)), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		u, err := strconv.ParseUint(k, 10, 64)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfUint64(u), nil
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported map key kind %v", keyDesc.Kind())
	}
}

func convertSingleValue(v interface{}, fd protoreflect.FieldDescriptor) (protoreflect.Value, error) {
	if v == nil {
		return protoreflect.Value{}, nil
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		if b, ok := v.(bool); ok {
			return protoreflect.ValueOfBool(b), nil
		}
		return protoreflect.Value{}, fmt.Errorf("expected bool, got %T", v)

	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		i, err := toInt64(v)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfInt32(int32(i)), nil

	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		i, err := toInt64(v)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfInt64(i), nil

	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		i, err := toInt64(v)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfUint32(uint32(i)), nil

	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		i, err := toInt64(v)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfUint64(uint64(i)), nil

	case protoreflect.FloatKind:
		f, err := toFloat64(v)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfFloat32(float32(f)), nil

	case protoreflect.DoubleKind:
		f, err := toFloat64(v)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfFloat64(f), nil

	case protoreflect.StringKind:
		if s, ok := v.(string); ok {
			return protoreflect.ValueOfString(s), nil
		}
		return protoreflect.ValueOfString(fmt.Sprintf("%v", v)), nil

	case protoreflect.BytesKind:
		switch typed := v.(type) {
		case []byte:
			return protoreflect.ValueOfBytes(typed), nil
		case string:
			decoded, err := base64.StdEncoding.DecodeString(typed)
			if err == nil {
				return protoreflect.ValueOfBytes(decoded), nil
			}
			return protoreflect.ValueOfBytes([]byte(typed)), nil
		default:
			return protoreflect.Value{}, fmt.Errorf("expected bytes or string, got %T", v)
		}

	case protoreflect.EnumKind:
		enumDesc := fd.Enum()
		switch typed := v.(type) {
		case string:
			val := enumDesc.Values().ByName(protoreflect.Name(typed))
			if val != nil {
				return protoreflect.ValueOfEnum(val.Number()), nil
			}
			if num, err := strconv.Atoi(typed); err == nil {
				return protoreflect.ValueOfEnum(protoreflect.EnumNumber(num)), nil
			}
			if enumDesc.Values().Len() > 0 {
				return protoreflect.ValueOfEnum(enumDesc.Values().Get(0).Number()), nil
			}
			return protoreflect.Value{}, fmt.Errorf("unknown enum value %q for %s", typed, enumDesc.FullName())
		case int:
			return protoreflect.ValueOfEnum(protoreflect.EnumNumber(typed)), nil
		case int32:
			return protoreflect.ValueOfEnum(protoreflect.EnumNumber(typed)), nil
		case int64:
			return protoreflect.ValueOfEnum(protoreflect.EnumNumber(typed)), nil
		case float64:
			return protoreflect.ValueOfEnum(protoreflect.EnumNumber(int32(typed))), nil
		default:
			return protoreflect.Value{}, fmt.Errorf("unexpected enum type %T", v)
		}

	case protoreflect.MessageKind, protoreflect.GroupKind:
		targetMsgDesc := fd.Message()
		fullMsgName := string(targetMsgDesc.FullName())

		switch fullMsgName {
		case "google.protobuf.Timestamp":
			if str, ok := v.(string); ok {
				if t, err := time.Parse(time.RFC3339Nano, str); err == nil {
					ts := timestamppb.New(t)
					return protoreflect.ValueOfMessage(ts.ProtoReflect()), nil
				}
				if t, err := time.Parse(time.RFC3339, str); err == nil {
					ts := timestamppb.New(t)
					return protoreflect.ValueOfMessage(ts.ProtoReflect()), nil
				}
			}
		case "google.protobuf.Duration":
			if str, ok := v.(string); ok {
				if d, err := time.ParseDuration(str); err == nil {
					dur := durationpb.New(d)
					return protoreflect.ValueOfMessage(dur.ProtoReflect()), nil
				}
			}
		}

		childMsg := dynamicpb.NewMessage(targetMsgDesc)
		if err := MapToDynamicPB(v, childMsg); err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfMessage(childMsg), nil

	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported protoreflect kind %v", fd.Kind())
	}
}

func toInt64(v interface{}) (int64, error) {
	switch typed := v.(type) {
	case int:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case int64:
		return typed, nil
	case uint:
		return int64(typed), nil
	case uint32:
		return int64(typed), nil
	case uint64:
		return int64(typed), nil
	case float64:
		return int64(typed), nil
	case float32:
		return int64(typed), nil
	case string:
		return strconv.ParseInt(typed, 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to integer", v)
	}
}

func toFloat64(v interface{}) (float64, error) {
	switch typed := v.(type) {
	case float64:
		return typed, nil
	case float32:
		return float64(typed), nil
	case int:
		return float64(typed), nil
	case int32:
		return float64(typed), nil
	case int64:
		return float64(typed), nil
	case uint:
		return float64(typed), nil
	case uint32:
		return float64(typed), nil
	case uint64:
		return float64(typed), nil
	case string:
		return strconv.ParseFloat(typed, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float", v)
	}
}
