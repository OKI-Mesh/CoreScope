package config

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
)

// unknownKeys lists the keys in raw, as dotted paths, that the type t has no
// field for. encoding/json drops such keys without a word, so a misspelled or
// mis-nested key leaves its setting at the default and nothing says so. Keys
// that start with an underscore are operator notes and are never reported.
// Matching ignores case, as encoding/json does.
func unknownKeys(raw json.RawMessage, t reflect.Type, path string) []string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	var out []string
	switch t.Kind() {
	case reflect.Struct:
		var obj map[string]json.RawMessage
		if json.Unmarshal(raw, &obj) != nil {
			return nil
		}
		fields := jsonFields(t)
		for _, key := range sortedKeys(obj) {
			if strings.HasPrefix(key, "_") {
				continue
			}
			field, ok := fields[strings.ToLower(key)]
			if !ok {
				out = append(out, join(path, key))
				continue
			}
			out = append(out, unknownKeys(obj[key], field, join(path, key))...)
		}
	case reflect.Map:
		var obj map[string]json.RawMessage
		if json.Unmarshal(raw, &obj) != nil {
			return nil
		}
		for _, key := range sortedKeys(obj) {
			out = append(out, unknownKeys(obj[key], t.Elem(), join(path, key))...)
		}
	case reflect.Slice:
		var items []json.RawMessage
		if json.Unmarshal(raw, &items) != nil {
			return nil
		}
		for _, item := range items {
			out = append(out, unknownKeys(item, t.Elem(), path+"[]")...)
		}
	}
	return out
}

// jsonFields maps each lowercased JSON name of the struct t to its type.
func jsonFields(t reflect.Type) map[string]reflect.Type {
	fields := make(map[string]reflect.Type, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		fields[strings.ToLower(name)] = f.Type
	}
	return fields
}

func sortedKeys(m map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}
