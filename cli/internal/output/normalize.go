package output

import (
	"encoding/json"
	"reflect"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var protoMarshaler = protojson.MarshalOptions{
	EmitUnpopulated: false,
	Multiline:       false,
}

// Normalize converts a value to map[string]any via JSON round-trip.
// Supports proto.Message and arbitrary Go structs/maps.
func Normalize(v any) (any, error) {
	var jsonBytes []byte
	var err error

	switch msg := v.(type) {
	case proto.Message:
		jsonBytes, err = protoMarshaler.Marshal(msg)
	default:
		jsonBytes, err = json.Marshal(timesToUTC(v))
	}
	if err != nil {
		return nil, err
	}

	var result any
	if err := json.Unmarshal(jsonBytes, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// NormalizeMap converts a value to map[string]any. Use for single objects.
func NormalizeMap(v any) (map[string]any, error) {
	raw, err := Normalize(v)
	if err != nil {
		return nil, err
	}
	if m, ok := raw.(map[string]any); ok {
		return m, nil
	}
	return map[string]any{"value": raw}, nil
}

// NormalizeList converts a slice of values to []any (each element normalized).
func NormalizeList[T any](items []T) ([]any, error) {
	result := make([]any, 0, len(items))
	for _, item := range items {
		m, err := Normalize(item)
		if err != nil {
			return nil, err
		}
		result = append(result, m)
	}
	return result, nil
}

// timesToUTC returns a copy of v with each time.Time in UTC. Warehouses return
// timestamps in their session time zone, and a time.Time marshals with its
// offset. Only typed time.Time values change: a string that looks like a
// timestamp is data, such as a text column of dwhctl query, and stays as it is.
func timesToUTC(v any) any {
	if v == nil {
		return nil
	}
	return toUTC(reflect.ValueOf(v)).Interface()
}

var timeType = reflect.TypeOf(time.Time{})

func toUTC(v reflect.Value) reflect.Value {
	if v.Type() == timeType {
		return reflect.ValueOf(v.Interface().(time.Time).UTC())
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(toUTC(v.Elem()))
		return out
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(toUTC(v.Elem()))
		return out
	case reflect.Struct:
		// The copy keeps the unexported fields. Only the exported fields marshal.
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := range v.NumField() {
			if f := out.Field(i); f.CanSet() {
				f.Set(toUTC(v.Field(i)))
			}
		}
		return out
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			out.Index(i).Set(toUTC(v.Index(i)))
		}
		return out
	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(toUTC(v.Index(i)))
		}
		return out
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		iter := v.MapRange()
		for iter.Next() {
			out.SetMapIndex(iter.Key(), toUTC(iter.Value()))
		}
		return out
	default:
		return v
	}
}
