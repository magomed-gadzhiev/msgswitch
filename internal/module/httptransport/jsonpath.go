package httptransport

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// jsonPath достаёт значение из разобранного JSON по dotted-path:
// "sid", "data.message_id", "items.0.id" (числовой сегмент — индекс массива).
// Возвращает строку; числа конвертируются без потери точности
// (декодирование с UseNumber).
func jsonPath(root any, path string) (string, error) {
	cur := root
	for _, seg := range strings.Split(path, ".") {
		switch node := cur.(type) {
		case map[string]any:
			v, ok := node[seg]
			if !ok {
				return "", fmt.Errorf("ключ %q не найден", path)
			}
			cur = v
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return "", fmt.Errorf("сегмент %q — не индекс массива", seg)
			}
			cur = node[idx]
		default:
			return "", fmt.Errorf("путь %q обрывается на скаляре", path)
		}
	}
	switch v := cur.(type) {
	case string:
		return v, nil
	case json.Number:
		return v.String(), nil
	case bool:
		return strconv.FormatBool(v), nil
	case nil:
		return "", fmt.Errorf("значение %q — null", path)
	default:
		return "", fmt.Errorf("значение %q — не строка/число", path)
	}
}

// decodeJSONNumbered разбирает JSON, сохраняя числа как json.Number.
func decodeJSONNumbered(data []byte) (any, error) {
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}
