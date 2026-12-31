package httptransport

import "encoding/base64"

// basicToken кодирует username:password для заголовка Authorization: Basic.
func basicToken(user, pass string) string {
	return base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
}
