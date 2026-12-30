package shared

import (
	"database/sql/driver"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNullJSON_ScanAndValue — NULL-устойчивый скан и запись для nullable
// JSONB (providers.config, миграция 000147). Голый json.RawMessage падает
// на NULL ("unsupported Scan ... <nil>").
func TestNullJSON_ScanAndValue(t *testing.T) {
	t.Parallel()

	t.Run("NULL сканируется в nil без ошибки", func(t *testing.T) {
		var j NullJSON
		require.NoError(t, j.Scan(nil))
		assert.Nil(t, []byte(j))
		v, err := j.Value()
		require.NoError(t, err)
		assert.Nil(t, v, "nil → SQL NULL")
	})

	t.Run("байты и строки сканируются", func(t *testing.T) {
		var j NullJSON
		require.NoError(t, j.Scan([]byte(`{"a":1}`)))
		assert.JSONEq(t, `{"a":1}`, string(j))

		var j2 NullJSON
		require.NoError(t, j2.Scan(`{"b":"x"}`))
		assert.JSONEq(t, `{"b":"x"}`, string(j2))
	})

	t.Run("неподдерживаемый тип даёт ошибку", func(t *testing.T) {
		var j NullJSON
		require.Error(t, j.Scan(42))
	})

	t.Run("Value возвращает строку для записи в jsonb", func(t *testing.T) {
		j := NullJSON(`{"x":true}`)
		v, err := j.Value()
		require.NoError(t, err)
		s, ok := v.(string)
		require.True(t, ok, "Value должен быть string (путь записи как у routing_rules)")
		assert.JSONEq(t, `{"x":true}`, s)
	})
}

// TestNullJSON_JSONRoundTrip — в JSON API NullJSON остаётся JSON-значением
// (MarshalJSON/UnmarshalJSON делегированы json.RawMessage), а не base64.
func TestNullJSON_JSONRoundTrip(t *testing.T) {
	t.Parallel()

	type wrapper struct {
		Config NullJSON `json:"config,omitempty"`
	}

	raw, err := json.Marshal(wrapper{Config: NullJSON(`{"base_url":"https://x"}`)})
	require.NoError(t, err)
	assert.JSONEq(t, `{"config":{"base_url":"https://x"}}`, string(raw),
		"config должен маршалиться как JSON-объект")

	var w wrapper
	require.NoError(t, json.Unmarshal([]byte(`{"config":{"k":[1,2]}}`), &w))
	assert.JSONEq(t, `{"k":[1,2]}`, string(w.Config))

	// omitempty: пустой NullJSON опускается
	raw, err = json.Marshal(wrapper{})
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(raw))

	// driver.Valuer удовлетворён через Value()
	var _ driver.Valuer = NullJSON(nil)
}
