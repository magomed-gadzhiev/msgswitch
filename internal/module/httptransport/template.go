package httptransport

import (
	"fmt"
	"strings"
)

// expand заменяет в шаблоне подстановки вида {{name}} на значения из vars.
// Неизвестное имя — ошибка: опечатка в конфиге не должна тихо отправлять
// провайдеру пустое значение. Экранирование зависит от контекста (form-поля
// кодирует url.Values, путь — caller через url.PathEscape не нужен: сегменты
// пути задаются оператором в шаблоне целиком и содержат только vars-значения,
// которые после подстановки проходят через url.Parse как есть).
func expand(tpl string, vars map[string]string) (string, error) {
	var b strings.Builder
	for {
		open := strings.Index(tpl, "{{")
		if open < 0 {
			b.WriteString(tpl)
			return b.String(), nil
		}
		close := strings.Index(tpl[open:], "}}")
		if close < 0 {
			return "", fmt.Errorf("незакрытая подстановка {{... в %q", tpl[open:])
		}
		close += open

		b.WriteString(tpl[:open])
		name := strings.TrimSpace(tpl[open+2 : close])
		val, ok := vars[name]
		if !ok {
			return "", fmt.Errorf("неизвестная переменная {{%s}} (доступны: %v)", name, sortedKeys(vars))
		}
		b.WriteString(val)
		tpl = tpl[close+2:]
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// сортировка для детерминизма сообщения об ошибке
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}
